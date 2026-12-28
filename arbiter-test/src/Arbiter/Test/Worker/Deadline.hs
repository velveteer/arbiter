{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeFamilies #-}

-- | Heartbeat guard, lease fence, and job deadline tests, instantiated for each backend.
module Arbiter.Test.Worker.Deadline (deadlineSpec) where

import Arbiter.Core.Admin qualified as Admin
import Arbiter.Core.Exceptions (JobForceCancelled (..))
import Arbiter.Core.HighLevel (QueueOperation)
import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.DLQ (DLQJob (..))
import Arbiter.Core.Job.Id (JobId (..))
import Arbiter.Core.Job.Insert (insertedJob)
import Arbiter.Core.Job.Schema (jobQueueTable)
import Arbiter.Core.Job.Types
  ( JobRead
  , JobWrite
  , ObservabilityHooks (..)
  , UnavailableEvent (unavailableReason)
  , defaultJob
  , defaultObservabilityHooks
  , lastError
  , payload
  , primaryKey
  , setGroupKey
  , setMaxAttempts
  )
import Arbiter.Core.MonadArbiter (ResultOf)
import Arbiter.Core.Trace (capturingContextIO)
import Arbiter.Worker.Config
  ( BatchCallbacks (..)
  , Outcome (..)
  , WorkerConfig (..)
  , ackAll
  , batchedWorkerConfig
  , transactionalWorkerConfig
  , workerId
  )
import Arbiter.Worker.Config qualified as Config
import Arbiter.Worker.Heartbeat (PoolGuard, newHeartbeatGuard)
import Arbiter.Worker.Heartbeat.Guard (Batch (..), guardBatch, leaseExpiredReason, reclaimedReason, runHeartbeatGuard)
import Arbiter.Worker.Logger (LogConfig (..), LogDestination (..), defaultLogConfig, silentLogConfig)
import Arbiter.Worker.Pool (runWorkerPool)
import Control.Concurrent (threadDelay)
import Control.Exception (SomeException, fromException, uninterruptibleMask_)
import Control.Monad (void, when)
import Control.Monad.Class.MonadTime.SI qualified as SI
import Control.Monad.IO.Class (MonadIO, liftIO)
import Data.ByteString (ByteString)
import Data.Either (isRight)
import Data.Foldable (for_, toList, traverse_)
import Data.IORef (IORef, atomicModifyIORef', newIORef, readIORef, writeIORef)
import Data.Int (Int64)
import Data.List (partition)
import Data.List.NonEmpty (NonEmpty ((:|)))
import Data.Maybe (fromMaybe, isJust)
import Data.Text (Text)
import Data.Text qualified as T
import Data.Time (UTCTime, getCurrentTime)
import GHC.Clock (getMonotonicTime)
import Test.Hspec (Spec, before, describe, it, shouldBe, shouldReturn, shouldSatisfy)
import UnliftIO (MonadUnliftIO, bracket_, finally, mask_, tryAny, withRunInIO)
import UnliftIO.Async (async, poll, waitCatch, withAsync)

import Arbiter.Test.Ids (jobKey)
import Arbiter.Test.Poll (bumpRef, waitUntil)
import Arbiter.Test.Setup (execute_, withConn)
import Arbiter.Test.Worker.Backend (TestBackend (..))
import Arbiter.Test.Worker.Rows (flagCancelled, holdRowLock, reclaimJob, releaseRow, rowCount, takeClaimHolder)

-- | Longer than any deadline under test.
handlerSleepMicros :: Int
handlerSleepMicros = 30_000_000

-- | Cleanup slow enough that the heartbeat outlives the fence throw.
unwindMicros :: Int
unwindMicros = 4_000_000

-- | Masked interval longer than the deadline.
maskedMicros :: Int
maskedMicros = 4_000_000

-- | A heartbeat hook slow enough to cover another batch's whole deadline.
slowHookMicros :: Int
slowHookMicros = 8_000_000

-- | Longer than 'maskedMicros'.
stuckRegistrationMillis :: Int
stuckRegistrationMillis = 8_000

-- | A pause after the registration returns.
afterRegistrationMicros :: Int
afterRegistrationMicros = 500_000

-- | How long two sibling handlers run.
siblingRunMicros :: Int
siblingRunMicros = 6_000_000

-- | A pause for both sibling batches to register before the cancel.
beforeCancelMicros :: Int
beforeCancelMicros = 700_000

-- | How long a sibling batch's row stays locked.
rowLockMicros :: Int
rowLockMicros = 4_000_000

-- | The window, in seconds after the lock, in which the free batch has to beat.
lockedBeatFrom, lockedBeatTo :: Double
lockedBeatFrom = 1
lockedBeatTo = 3.5

-- | How long a grouped handler runs after enqueuing into its group.
groupedHandlerMicros :: Int
groupedHandlerMicros = 2_500_000

-- | A pause into the first handler's run before the fenced job is inserted.
beforeFencedInsertMicros :: Int
beforeFencedInsertMicros = 1_300_000

-- | The most seconds a fenced job may take to reach the DLQ.
fenceBudgetSeconds :: Double
fenceBudgetSeconds = 5

-- | How long a poll waits for the worker to reach a state.
waitMillis :: Int
waitMillis = 10_000

-- | 'waitMillis' for a state a backoff or a fence delays.
slowWaitMillis :: Int
slowWaitMillis = 15_000

-- | 'waitMillis' for a DLQ move.
dlqWaitMillis :: Int
dlqWaitMillis = 20_000

-- | Make a transaction that deletes a job sleep two seconds in its commit.
withSlowCommit :: Text -> Text -> ByteString -> IO a -> IO a
withSlowCommit schema table connStr = bracket_ (statements install) (statements remove)
  where
    statements sqls = withConn connStr $ \conn -> traverse_ (execute_ conn) sqls
    function = schema <> ".slow_commit()"
    install =
      [ "CREATE FUNCTION "
          <> function
          <> " RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(2); RETURN NULL; END $$"
      , "CREATE CONSTRAINT TRIGGER slow_commit AFTER DELETE ON "
          <> jobQueueTable schema table
          <> " DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION "
          <> function
      ]
    remove = ["DROP FUNCTION " <> function <> " CASCADE"]

-- | Run @action@ with the batch registered with the guard, as the pool does.
withJobsHeartbeat
  :: (MonadUnliftIO m)
  => PoolGuard payload
  -> UTCTime
  -> NonEmpty (JobRead payload)
  -> m [JobRead payload]
  -> m a
  -> m a
withJobsHeartbeat guard startTime jobs pending action = do
  inherit <- capturingContextIO
  claimedAt <- liftIO SI.getMonotonicTime
  withRunInIO $ \run -> guardBatch guard (Batch jobs (run pending) claimedAt startTime inherit) (run action)

-- | Deadline suite. The queue under test declares @()@ as its result type.
deadlineSpec
  :: forall payload m env
   . ( Eq payload
     , QueueOperation m payload
     , ResultOf m payload ~ ()
     )
  => TestBackend payload m env
  -> Spec
deadlineSpec TestBackend {schema, table, connStr, mkSimple, mkEnv, runM} =
  before mkEnv $ do
    describe "Guard registration" $ do
      it "interrupts a blocked claim hook at the duration deadline before the handler starts" $ \env -> do
        handlerCalls <- newIORef (0 :: Int)
        hookCalls <- newIORef (0 :: Int)
        let handler _ = liftIO $ bumpRef handlerCalls
            hooks =
              defaultObservabilityHooks
                { onJobClaimed = \_ _ -> liftIO $ do
                    bumpRef hookCalls
                    threadDelay handlerSleepMicros
                }
        void (insertedId env)
        base :: WorkerConfig m payload <- transactionalWorkerConfig 1 handler
        let config =
              base
                { pollInterval = 0.05
                , visibilityTimeout = 3
                , jobHeartbeatInterval = 1
                , maxJobDuration = Just 0.5
                , observabilityHooks = hooks
                , logConfig = silentLogConfig
                }
        withAsync (runM env $ runWorkerPool config) $ \_ -> do
          waitUntil 5_000 $ not . null <$> listDLQ env
          readIORef hookCalls `shouldReturn` 1
          readIORef handlerCalls `shouldReturn` 0

      it "returns once a signal in flight meets the unregister" $ \env -> do
        job <- inserted env (defaultJob (mkSimple "slow"))
        config <- transactionalWorkerConfig 1 idleHandler
        guard <- runM env (newHeartbeatGuard config {maxJobDuration = Just 1, logConfig = silentLogConfig})
        startTime <- getCurrentTime
        withAsync (runHeartbeatGuard guard) $ \_ -> do
          registration <-
            async . runM env . mask_ $ do
              withJobsHeartbeat guard startTime (job :| []) (pure []) (liftIO (uninterruptibleMask_ (threadDelay maskedMicros)))
              liftIO (threadDelay afterRegistrationMicros)
          waitUntil stuckRegistrationMillis (isJust <$> poll registration)
          outcome <- waitCatch registration
          outcome `shouldSatisfy` isRight

    describe "Shared extend" $ do
      it "stops only the batch whose job another worker reclaimed" $ \env -> do
        startedRef <- newIORef ([] :: [Int64])
        finishedRef <- newIORef ([] :: [Int64])
        reasonsRef <- newIORef ([] :: [(Int64, Text)])
        beatsRef <- newIORef ([] :: [(Int64, Double)])
        let handler :: JobRead payload -> m ()
            handler job = liftIO $ do
              atomicModifyIORef' startedRef (\started -> (jobKey job : started, ()))
              threadDelay siblingRunMicros
              atomicModifyIORef' finishedRef (\finished -> (jobKey job : finished, ()))
            hooks :: ObservabilityHooks m payload
            hooks =
              defaultObservabilityHooks
                { onJobHeartbeat = \job _ ->
                    liftIO (stamp beatsRef job)
                , onJobUnavailable = \job event ->
                    liftIO $ atomicModifyIORef' reasonsRef (\seen -> ((jobKey job, unavailableReason event) : seen, ()))
                }
        stolenId <- insertedId env
        keptId <- insertedId env

        config <- transactionalWorkerConfig 2 handler
        let workerConfig =
              config
                { pollInterval = 0.2
                , visibilityTimeout = 20
                , jobHeartbeatInterval = 1
                , observabilityHooks = hooks
                , logConfig = silentLogConfig
                }

        withAsync (runM env $ runWorkerPool workerConfig) $ \_ -> do
          waitUntil waitMillis $ (== 2) . length <$> readIORef startedRef
          reclaimJob connStr schema table stolenId
          waitUntil waitMillis $ not . null <$> readIORef reasonsRef
          reclaimedAt <- getMonotonicTime
          waitUntil slowWaitMillis $ not . null <$> readIORef finishedRef
          reasons <- readIORef reasonsRef
          reasons `shouldBe` [(stolenId, reclaimedReason)]
          finished <- readIORef finishedRef
          finished `shouldBe` [keptId]
          beats <- readIORef beatsRef
          [() | (jobId, at) <- beats, jobId == keptId, at > reclaimedAt] `shouldSatisfy` (not . null)

    describe "Shared guard" $ do
      it "stops only the batch whose live claim the cancel names" $ \env -> do
        config <- transactionalWorkerConfig 1 idleHandler
        let guardConfig = config {jobHeartbeatInterval = 0.5, visibilityTimeout = 20, logConfig = silentLogConfig}
        handedId <- insertedPlainId env
        _ <- insertedPlainId env
        batch <- runM env (HL.claimNextVisibleJobsAs (type payload) 2 20 (workerId config))
        (handed, kept) <- case partition ((== handedId) . jobKey) batch of
          ([job], [sibling]) -> pure (job, sibling)
          _ -> fail "expected two claimed jobs"
        releaseRow connStr schema table handedId
        reclaimed <- runM env (HL.claimNextVisibleJobsAs (type payload) 1 20 (workerId config)) >>= single
        guard <- runM env (newHeartbeatGuard guardConfig)
        startTime <- getCurrentTime
        withAsync (runHeartbeatGuard guard) $ \_ -> do
          keeper <-
            async . runM env $
              withJobsHeartbeat guard startTime (handed :| [kept]) (pure [kept]) (liftIO (threadDelay siblingRunMicros))
          holder <-
            async . runM env $
              withJobsHeartbeat guard startTime (reclaimed :| []) (pure [reclaimed]) (liftIO (threadDelay siblingRunMicros))
          threadDelay beforeCancelMicros
          flagCancelled connStr schema table handedId
          holderOutcome <- waitCatch holder
          keeperOutcome <- waitCatch keeper
          either isForceCancelled (const False) holderOutcome `shouldBe` True
          keeperOutcome `shouldSatisfy` isRight

      it "beats a batch while a sibling batch's row is locked" $ \env -> do
        startedRef <- newIORef ([] :: [Int64])
        beatsRef <- newIORef ([] :: [(Int64, Double)])
        let handler :: JobRead payload -> m ()
            handler job = liftIO $ do
              atomicModifyIORef' startedRef (\started -> (jobKey job : started, ()))
              threadDelay handlerSleepMicros
            hooks :: ObservabilityHooks m payload
            hooks = defaultObservabilityHooks {onJobHeartbeat = \job _ -> liftIO (stamp beatsRef job)}
        lockedId <- insertedId env
        freeId <- insertedId env
        config <- transactionalWorkerConfig 2 handler
        let workerConfig =
              config
                { pollInterval = 0.2
                , visibilityTimeout = 20
                , jobHeartbeatInterval = 1
                , observabilityHooks = hooks
                , logConfig = silentLogConfig
                }
        withAsync (runM env $ runWorkerPool workerConfig) $ \_ -> do
          waitUntil waitMillis $ (== 2) . length <$> readIORef startedRef
          lockedFrom <- getMonotonicTime
          holdRowLock connStr schema table lockedId rowLockMicros
          beats <- readIORef beatsRef
          [() | (jobId, at) <- beats, jobId == freeId, at > lockedFrom + lockedBeatFrom, at < lockedFrom + lockedBeatTo]
            `shouldSatisfy` (not . null)

      it "extends a grouped job whose handler enqueued into its group" $ \env -> do
        loggedRef <- newIORef ([] :: [Text])
        finishedRef <- newIORef (0 :: Int)
        let handler :: JobRead payload -> m ()
            handler job =
              when (payload job == mkSimple "slow") $ do
                void (HL.insertJob (setGroupKey (Just "shared") (defaultJob (mkSimple "child"))))
                liftIO (threadDelay groupedHandlerMicros)
                liftIO (bumpRef finishedRef)
            capture _level msg _ctx = atomicModifyIORef' loggedRef (\messages -> (msg : messages, ()))
        parent <- inserted env (setGroupKey (Just "shared") (setMaxAttempts (Just 1) (defaultJob (mkSimple "slow"))))
        config :: WorkerConfig m payload <- transactionalWorkerConfig 1 handler
        let workerConfig =
              config
                { pollInterval = 0.2
                , visibilityTimeout = 20
                , jobHeartbeatInterval = 1
                , logConfig = defaultLogConfig {logDestination = LogCallback capture}
                }
        withAsync (runM env $ runWorkerPool workerConfig) $ \_ -> do
          waitUntil waitMillis $ (== 1) <$> readIORef finishedRef
          waitUntil waitMillis $ (== 0) <$> rowCount connStr schema table (jobKey parent)
          logged <- readIORef loggedRef
          filter (T.isInfixOf "deadlock" . T.toLower) logged `shouldBe` []
          dlq <- listDLQ env
          map (primaryKey . jobSnapshot) dlq `shouldBe` []

    describe "Job deadline" $ do
      it "interrupts a handler that outruns the maximum job duration" $ \env -> do
        startedRef <- newIORef (0 :: Int)
        finishedRef <- newIORef (0 :: Int)
        let handler :: JobRead payload -> m ()
            handler _job = liftIO $ do
              bumpRef startedRef
              threadDelay handlerSleepMicros
              bumpRef finishedRef

        void (insertedId env)

        config :: WorkerConfig m payload <- transactionalWorkerConfig 1 handler
        let workerConfig =
              config
                { pollInterval = 0.2
                , maxJobDuration = Just 1
                , logConfig = silentLogConfig
                }

        withAsync (runM env $ runWorkerPool workerConfig) $ \_ -> do
          waitUntil waitMillis $ (== 1) <$> readIORef startedRef
          waitUntil dlqWaitMillis $ not . null <$> listDLQ env
          dlq <- listDLQ env
          finished <- readIORef finishedRef
          finished `shouldBe` 0
          map (lastError . jobSnapshot) dlq
            `shouldBe` [Just "claim hooks and handler ran past the maximum job duration of 1s"]

      for_
        [ ("in its handler's transaction", transactionalWorkerConfig 1 (\_ -> pure ()))
        , ("after its handler", Config.workerConfig 1 (\_ -> pure (Done ())))
        ]
        $ \(label, mkConfig) ->
          it ("reports success for a job acked " <> label <> " when the deadline passes during the commit") $ \env -> do
            outcomes <- newIORef []
            let note outcome = liftIO (atomicModifyIORef' outcomes (\seen -> (outcome : seen, ())))
                hooks =
                  defaultObservabilityHooks
                    { onJobSuccess = \_ _ -> note "success"
                    , onJobUnavailable = \_ _ -> note "unavailable"
                    , onJobRetry = \_ _ -> note "retry"
                    }
            void (insertedId env)
            config :: WorkerConfig m payload <- mkConfig
            let slowConfig =
                  config
                    { pollInterval = 0.2
                    , maxJobDuration = Just 1
                    , observabilityHooks = hooks
                    , logConfig = silentLogConfig
                    }
            withSlowCommit schema table connStr . withAsync (runM env $ runWorkerPool slowConfig) $ \_ ->
              waitUntil waitMillis $ not . null <$> readIORef outcomes
            readIORef outcomes `shouldReturn` ["success" :: Text]

      it "fences a batch on time while another batch's heartbeat hook is slow" $ \env -> do
        startedRef <- newIORef ([] :: [(Int64, Double)])
        let handler :: JobRead payload -> m ()
            handler job = liftIO $ do
              now <- getMonotonicTime
              atomicModifyIORef' startedRef (\started -> ((jobKey job, now) : started, ()))
              threadDelay handlerSleepMicros
        slowId <- insertedId env
        let hooks :: ObservabilityHooks m payload
            hooks =
              defaultObservabilityHooks
                { onJobHeartbeat = \job _ ->
                    when (primaryKey job == JobId slowId) (liftIO (threadDelay slowHookMicros))
                }

        config <- transactionalWorkerConfig 2 handler
        let workerConfig =
              config
                { pollInterval = 0.2
                , visibilityTimeout = 20
                , jobHeartbeatInterval = 1
                , maxJobDuration = Just 2
                , observabilityHooks = hooks
                , logConfig = silentLogConfig
                }

        withAsync (runM env $ runWorkerPool workerConfig) $ \_ -> do
          waitUntil waitMillis $ (== 1) . length <$> readIORef startedRef
          threadDelay beforeFencedInsertMicros
          fencedId <- insertedId env
          waitUntil waitMillis $ (== 2) . length <$> readIORef startedRef
          waitUntil slowWaitMillis $ any ((== fencedId) . jobKey . jobSnapshot) <$> listDLQ env
          fencedAt <- getMonotonicTime
          started <- readIORef startedRef
          let startedAt = fromMaybe 0 (lookup fencedId started)
          (fencedAt - startedAt) `shouldSatisfy` (< fenceBudgetSeconds)

      it "reports stopping a handler that had already finalized its batch" $ \env -> do
        loggedRef <- newIORef ([] :: [Text])
        finishedRef <- newIORef (0 :: Int)
        let handler
              :: NonEmpty (JobRead payload)
              -> BatchCallbacks m payload ()
              -> m ()
            handler jobs callbacks = do
              ackAll callbacks (toList jobs)
              liftIO $ do
                threadDelay handlerSleepMicros
                bumpRef finishedRef
            capture _level msg _ctx = atomicModifyIORef' loggedRef (\messages -> (msg : messages, ()))

        void (insertedPlainId env)

        config <- batchedWorkerConfig 1 1 handler
        let workerConfig =
              config
                { pollInterval = 0.2
                , maxJobDuration = Just 1
                , logConfig = defaultLogConfig {logDestination = LogCallback capture}
                }

        withAsync (runM env $ runWorkerPool workerConfig) $ \_ -> do
          waitUntil slowWaitMillis $ any ("finalized" `T.isInfixOf`) <$> readIORef loggedRef
          finished <- readIORef finishedRef
          finished `shouldBe` 0
          logged <- readIORef loggedRef
          filter ("maximum job duration" `T.isInfixOf`) logged `shouldSatisfy` (not . null)

      it "keeps beating while a masked handler holds off the deadline" $ \env -> do
        startedRef <- newIORef (Nothing :: Maybe Double)
        finishedRef <- newIORef (0 :: Int)
        beatsRef <- newIORef ([] :: [Double])
        let handler :: JobRead payload -> m ()
            handler _job = liftIO $ do
              getMonotonicTime >>= writeIORef startedRef . Just
              uninterruptibleMask_ (threadDelay maskedMicros)
              threadDelay handlerSleepMicros
              bumpRef finishedRef
            hooks :: ObservabilityHooks m payload
            hooks = defaultObservabilityHooks {onJobHeartbeat = \_ _ -> recordBeat beatsRef}

        void (insertedId env)

        config <- transactionalWorkerConfig 1 handler
        let workerConfig =
              config
                { pollInterval = 0.2
                , maxJobDuration = Just 1
                , visibilityTimeout = 6
                , jobHeartbeatInterval = 1
                , observabilityHooks = hooks
                , logConfig = silentLogConfig
                }

        withAsync (runM env $ runWorkerPool workerConfig) $ \_ -> do
          waitUntil waitMillis $ isJust <$> readIORef startedRef
          waitUntil dlqWaitMillis $ not . null <$> listDLQ env
          started <- maybe 0 id <$> readIORef startedRef
          beats <- readIORef beatsRef
          finished <- readIORef finishedRef
          finished `shouldBe` 0
          length (filter (< started + maskedSeconds) beats) `shouldSatisfy` (>= 2)

      it "interrupts a handler that catches sync exceptions" $ \env -> do
        startedRef <- newIORef (0 :: Int)
        finishedRef <- newIORef (0 :: Int)
        let handler :: JobRead payload -> m ()
            handler _job = liftIO $ do
              bumpRef startedRef
              void (tryAny (threadDelay handlerSleepMicros))
              bumpRef finishedRef

        void (insertedId env)

        config :: WorkerConfig m payload <- transactionalWorkerConfig 1 handler
        let workerConfig =
              config
                { pollInterval = 0.2
                , maxJobDuration = Just 1
                , logConfig = silentLogConfig
                }

        withAsync (runM env $ runWorkerPool workerConfig) $ \_ -> do
          waitUntil waitMillis $ (== 1) <$> readIORef startedRef
          waitUntil dlqWaitMillis $ not . null <$> listDLQ env
          finished <- readIORef finishedRef
          finished `shouldBe` 0

      it "keeps the lease while a fenced handler unwinds" $ \env -> do
        startedRef <- newIORef (Nothing :: Maybe Double)
        finishedRef <- newIORef (0 :: Int)
        beatsRef <- newIORef ([] :: [Double])
        reasonsRef <- newIORef ([] :: [Text])
        let handler :: JobRead payload -> m ()
            handler _job =
              liftIO
                ( do
                    getMonotonicTime >>= writeIORef startedRef . Just
                    threadDelay handlerSleepMicros
                    bumpRef finishedRef
                )
                `finally` liftIO (threadDelay unwindMicros)
            hooks :: ObservabilityHooks m payload
            hooks =
              defaultObservabilityHooks
                { onJobHeartbeat = \_ _ -> recordBeat beatsRef
                , onJobUnavailable = \_ event ->
                    liftIO $ atomicModifyIORef' reasonsRef (\seen -> (unavailableReason event : seen, ()))
                }

        void (insertedId env)

        config <- transactionalWorkerConfig 1 handler
        let workerConfig =
              config
                { pollInterval = 0.2
                , maxJobDuration = Just 1
                , visibilityTimeout = 3
                , jobHeartbeatInterval = 1
                , observabilityHooks = hooks
                , logConfig = silentLogConfig
                }

        withAsync (runM env $ runWorkerPool workerConfig) $ \_ -> do
          waitUntil waitMillis $ isJust <$> readIORef startedRef
          waitUntil dlqWaitMillis $ not . null <$> listDLQ env
          started <- maybe 0 id <$> readIORef startedRef
          beats <- readIORef beatsRef
          reasons <- readIORef reasonsRef
          finished <- readIORef finishedRef
          finished `shouldBe` 0
          reasons `shouldBe` []
          dlq <- listDLQ env
          map (lastError . jobSnapshot) dlq
            `shouldBe` [Just "claim hooks and handler ran past the maximum job duration of 1s"]
          length (filter (> started + 1) beats) `shouldSatisfy` (>= 2)

    describe "Lease fence" $ do
      it "does not carry the fence past a row its extend did not move" $ \env -> do
        startedRef <- newIORef (0 :: Int)
        finishedRef <- newIORef (0 :: Int)
        reasonsRef <- newIORef ([] :: [Text])
        let handler :: JobRead payload -> m ()
            handler _job = liftIO $ do
              bumpRef startedRef
              threadDelay handlerSleepMicros
              bumpRef finishedRef
            hooks :: ObservabilityHooks m payload
            hooks =
              defaultObservabilityHooks
                { onJobUnavailable = \_ event ->
                    liftIO $ atomicModifyIORef' reasonsRef (\seen -> (unavailableReason event : seen, ()))
                }

        void (insertedPlainId env)

        config <- transactionalWorkerConfig 1 handler
        let workerConfig =
              config
                { pollInterval = 0.2
                , visibilityTimeout = 5
                , jobHeartbeatInterval = 2
                , observabilityHooks = hooks
                , logConfig = silentLogConfig
                }

        withAsync (runM env $ runWorkerPool workerConfig) $ \_ -> do
          waitUntil waitMillis $ (== 1) <$> readIORef startedRef
          takeClaimHolder connStr schema table
          waitUntil slowWaitMillis $ not . null <$> readIORef reasonsRef
          finished <- readIORef finishedRef
          finished `shouldBe` 0
          reasons <- readIORef reasonsRef
          reasons `shouldBe` [leaseExpiredReason]
  where
    inserted :: env -> JobWrite payload -> IO (JobRead payload)
    inserted env job = runM env (HL.insertJob job) >>= maybe (fail "insert returned no job") pure . insertedJob
    insertedPlainId :: env -> IO Int64
    insertedPlainId env = jobKey <$> inserted env (defaultJob (mkSimple "slow"))
    insertedId :: env -> IO Int64
    insertedId env = jobKey <$> inserted env (setMaxAttempts (Just 1) (defaultJob (mkSimple "slow")))
    idleHandler :: JobRead payload -> m ()
    idleHandler _job = pure ()
    listDLQ :: env -> IO [DLQJob payload]
    listDLQ env = runM env (Admin.listDLQJobs (type payload) 10 0)

maskedSeconds :: Double
maskedSeconds = fromIntegral maskedMicros / 1_000_000

recordBeat :: (MonadIO m) => IORef [Double] -> m ()
recordBeat beatsRef = liftIO $ getMonotonicTime >>= \now -> atomicModifyIORef' beatsRef (\beats -> (now : beats, ()))

single :: [a] -> IO a
single [x] = pure x
single _ = fail "expected exactly one job"

isForceCancelled :: SomeException -> Bool
isForceCancelled exc = isJust (fromException exc :: Maybe JobForceCancelled)

stamp :: IORef [(Int64, Double)] -> JobRead payload -> IO ()
stamp ref job = getMonotonicTime >>= \now -> atomicModifyIORef' ref (\seen -> ((jobKey job, now) : seen, ()))
