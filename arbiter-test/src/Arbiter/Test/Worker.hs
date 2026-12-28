{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeFamilies #-}
{-# OPTIONS_GHC -Wno-x-partial #-}

-- | Worker conformance suites, instantiated for each backend.
-- Build the schema with 'Arbiter.Test.Setup.setupOnce' with notify on. Empty it in
-- 'mkEnv' and 'mkFreshEnv' with 'Arbiter.Test.Setup.cleanupData' or
-- 'Arbiter.Test.Setup.cleanupOnce'.
module Arbiter.Test.Worker
  ( workerSpec
  , listenerSpec
  , multiQueueListenerSpec
  , deadlineSpec
  , cronSpec
  , reclaimSpec
  , connectionRecoverySpec
  , lifecycleSpec
  , TestBackend (..)
  , statementCommand
  ) where

import Arbiter.Core.Admin qualified as Admin
import Arbiter.Core.Backoff (Jitter (NoJitter), constantBackoff, maxRetryDelay, withJitter)
import Arbiter.Core.Codec (Col (..), col, pval)
import Arbiter.Core.Exceptions
  ( JobCancelBranchException (..)
  , JobCancelTreeException (..)
  , JobDeadLetterException (..)
  , JobException (..)
  , JobGoneException (..)
  , JobScopedFailure (..)
  , throwCancelBranch
  , throwCancelTree
  , throwDeadLetter
  , throwJobGone
  , throwReleaseAfter
  , throwReleaseAfterLease
  , throwRetry
  , throwRetryAfter
  , throwScopedFailure
  )
import Arbiter.Core.HighLevel (QueueOperation)
import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.Archive qualified as Archive
import Arbiter.Core.Job.DLQ qualified as DLQ
import Arbiter.Core.Job.Dedup (DedupKey (..))
import Arbiter.Core.Job.Id (JobId (..))
import Arbiter.Core.Job.Insert (InsertResult (..), insertedJob)
import Arbiter.Core.Job.Schema qualified as Schema
import Arbiter.Core.Job.Types
  ( ClaimEvent (claimStartedAt)
  , DeadLetterEvent (deadLetterError)
  , FailureEvent (failureFinishedAt, failureStartedAt)
  , JobRead
  , ObservabilityHooks (..)
  , RetryEvent (retryDelay)
  , SuccessEvent (successFinishedAt, successStartedAt)
  , attempts
  , claimedBy
  , dayRetention
  , defaultJob
  , defaultObservabilityHooks
  , groupKey
  , isRollup
  , jobKind
  , kindOf
  , lastError
  , notVisibleUntil
  , parentId
  , payload
  , payloadKeys
  , primaryKey
  , setArchiveFor
  , setBackoff
  , setDedupKey
  , setGroupKey
  , setMaxAttempts
  , setNotVisibleUntil
  )
import Arbiter.Core.JobTree ((<~~))
import Arbiter.Core.JobTree qualified as JT
import Arbiter.Core.Listen qualified as Listen
import Arbiter.Core.MonadArbiter
  ( MonadArbiter
  , RegistryOf
  , ResultOf
  , executeStatement
  , getListener
  , getSchema
  , withDbTransaction
  )
import Arbiter.Core.QueueRegistry (RegistryTables)
import Arbiter.Core.Sql.Query (raw)
import Arbiter.Worker (MaintenanceConfig (..), childResults, runWorkerPools, withMaintenance)
import Arbiter.Worker.Config
  ( BatchCallbacks
  , WorkerConfig (..)
  , ack
  , ackAll
  , ackAllWith
  , ackWith
  , batchedWorkerConfig
  , cancelBranch
  , cancelTree
  , deadLetter
  , deadLetterAll
  , releaseAfter
  , releaseAfterLease
  , retry
  , retryAfter
  , retryAll
  , spawn
  , transactionalWorkerConfig
  )
import Arbiter.Worker.Pool (runWorkerPool)
import Control.Concurrent (threadDelay)
import Control.Exception qualified as E
import Control.Monad (join, void, when)
import Control.Monad.IO.Class (MonadIO, liftIO)
import Data.Aeson (toJSON)
import Data.ByteString (ByteString)
import Data.Foldable (for_, toList, traverse_)
import Data.IORef (IORef, atomicModifyIORef', atomicWriteIORef, newIORef, readIORef, writeIORef)
import Data.Int (Int32, Int64)
import Data.List (find, partition)
import Data.List.NonEmpty (NonEmpty (..))
import Data.Map.Strict qualified as Map
import Data.Maybe (fromMaybe, isJust, isNothing, mapMaybe)
import Data.Text (Text)
import Data.Text qualified as T
import Data.Text.Encoding qualified as TE
import Data.Time (addUTCTime, getCurrentTime)
import Database.PostgreSQL.Simple (Only (..))
import Database.PostgreSQL.Simple qualified as PG
import Database.PostgreSQL.Simple.Types (Identifier (..))
import Test.Hspec
import UnliftIO (atomically, bracket, newEmptyMVar, putMVar, takeMVar, throwIO, try)
import UnliftIO.Async (AsyncCancelled (..), concurrently_, race, wait, withAsync)

import Arbiter.Test.Ids (jobKey, storedPayload)
import Arbiter.Test.Poll (bumpRef, waitUntil)
import Arbiter.Test.Setup (execQuery, listenerConnectionCount, quietHubLog, terminateBackendsMatching, withConn)
import Arbiter.Test.Worker.Backend (TestBackend (..))
import Arbiter.Test.Worker.ConnectionRecovery (connectionRecoverySpec)
import Arbiter.Test.Worker.Cron (cronSpec)
import Arbiter.Test.Worker.Deadline (deadlineSpec)
import Arbiter.Test.Worker.Lifecycle (lifecycleSpec)
import Arbiter.Test.Worker.Reclaim (reclaimSpec)

-- | How long each handler runs in the worker-count test.
concurrentHandlerMicros :: Int
concurrentHandlerMicros = 500_000

-- | A reaper pass every half second.
everyHalfSecond :: MaintenanceConfig m -> MaintenanceConfig m
everyHalfSecond maintenance = maintenance {maintenanceInterval = 0.5}

-- | A pause for the worker to settle the job and run its hooks.
settleMicros :: Int
settleMicros = 300_000

-- | How long each handler runs in the multi-group test.
groupHandlerMicros :: Int
groupHandlerMicros = 1_000_000

-- | A handler run longer than the test.
longHandlerMicros :: Int
longHandlerMicros = 10_000_000

-- | Longer than two visibility timeouts. The heartbeat keeps the leases alive.
leaseOutlastMicros :: Int
leaseOutlastMicros = 8_000_000

-- | A pause for late hooks after the queue drains.
afterDrainMicros :: Int
afterDrainMicros = 200_000

-- | A short handler run.
shortHandlerMicros :: Int
shortHandlerMicros = 200_000

-- | A handler run that covers several heartbeat ticks.
heartbeatHandlerMicros :: Int
heartbeatHandlerMicros = 3_000_000

-- | A batch handler run that covers several heartbeat ticks.
batchHeartbeatHandlerMicros :: Int
batchHeartbeatHandlerMicros = 6_000_000

-- | A pause after the inserts, before the worker starts.
beforeStartMicros :: Int
beforeStartMicros = 100_000

-- | Longer than one heartbeat tick.
heartbeatTickMicros :: Int
heartbeatTickMicros = 1_500_000

-- | A success hook slow enough for a heartbeat tick to run during it.
slowSuccessHookMicros :: Int
slowSuccessHookMicros = 400_000

-- | How long the spawn transaction stays open after the spawn.
spawnHoldMicros :: Int
spawnHoldMicros = 300_000

-- | A pause for the listener to subscribe.
listenerStartMicros :: Int
listenerStartMicros = 1_000_000

-- | A pause for the listener to reconnect and subscribe again.
reconnectMicros :: Int
reconnectMicros = 3_000_000

-- | A pause in which a wrong wake-up would show.
strayWakeMicros :: Int
strayWakeMicros = 500_000

-- | Run a command through 'executeStatement' and discard its row count.
statementCommand :: (MonadArbiter m) => Text -> m ()
statementCommand = void . executeStatement . raw

-- | Worker-pool suite. The queue under test declares @Maybe [Text]@ as its result type.
workerSpec
  :: forall payload m env
   . ( Eq payload
     , QueueOperation m payload
     , RegistryTables (RegistryOf m)
     , ResultOf m payload ~ Maybe [Text]
     , Show payload
     )
  => TestBackend payload m env
  -> Spec
workerSpec TestBackend {mkSimple, mkFailing, mkEnv, runM} = before mkEnv $ do
  describe "Worker Pool" $ do
    it "processes jobs successfully" $ \env -> do
      completedRef <- newIORef []
      config <- mkConfig $ \job ->
        liftIO $ atomicModifyIORef' completedRef $ \jobs -> (payload job : jobs, ())
      let jobs =
            [ setGroupKey (Just "g1") $ defaultJob (mkSimple "Job 1")
            , setGroupKey (Just "g2") $ defaultJob (mkSimple "Job 2")
            , setGroupKey (Just "g3") $ defaultJob (mkSimple "Job 3")
            ]

      runM env $ traverse_ HL.insertJob jobs

      withAsync (runM env $ runWorkerPool config {workerCount = 3, pollInterval = 0.1}) $ \_ -> do
        waitUntil 10_000 $ (== 3) . length <$> readIORef completedRef
        completed <- readIORef completedRef
        length completed `shouldBe` 3
        completed `shouldMatchList` [mkSimple "Job 1", mkSimple "Job 2", mkSimple "Job 3"]

    it "claims again soon after a held row leaves its claim empty" $ \env -> do
      completedRef <- newIORef (0 :: Int)
      config <- mkConfig $ \_job -> liftIO (bumpRef completedRef)
      Inserted inserted <- runM env $ HL.insertJob (defaultJob (mkSimple "held"))
      held <- newEmptyMVar
      release <- newEmptyMVar
      let holder = runM env . withDbTransaction $ do
            schemaName <- getSchema
            let tbl = Schema.jobQueueTable schemaName (HL.queueTable (type payload) m)
            void $
              execQuery ("SELECT id FROM " <> tbl <> " WHERE id = ? FOR UPDATE") [pval CInt8 (jobKey inserted)] (col "id" CInt8)
            liftIO (putMVar held () >> takeMVar release)
      withAsync holder $ \holding -> do
        race (wait holding) (takeMVar held) >>= either (const (expectationFailure "the lock holder ended early")) pure
        withAsync (runM env $ runWorkerPool config {workerCount = 1, pollInterval = 60}) $ \_ -> do
          threadDelay strayWakeMicros
          readIORef completedRef `shouldReturn` 0
          putMVar release ()
          wait holding
          waitUntil 30_000 $ (== 1) <$> readIORef completedRef

    it "respects worker count concurrency limit" $ \env -> do
      activeRef <- newIORef (0 :: Int)
      maxActiveRef <- newIORef (0 :: Int)
      completedRef <- newIORef (0 :: Int)
      config <- mkConfig $ \_job -> do
        active <- liftIO $ atomicModifyIORef' activeRef $ \count -> let count' = count + 1 in (count', count')
        liftIO $ atomicModifyIORef' maxActiveRef $ \maxN -> (max maxN active, ())
        liftIO $ threadDelay concurrentHandlerMicros
        liftIO $ atomicModifyIORef' activeRef $ \count -> (count - 1, ())
        liftIO $ bumpRef completedRef
      let jobs =
            map
              (\index -> setGroupKey (Just (T.pack $ "g" <> show index)) $ defaultJob (mkSimple (T.pack $ "Job " <> show @Int index)))
              [1 .. 10]

      runM env $ traverse_ HL.insertJob jobs

      withAsync (runM env $ runWorkerPool config {workerCount = 3, pollInterval = 0.05}) $ \_ -> do
        waitUntil 10_000 $ (== 10) <$> readIORef completedRef
        completed <- readIORef completedRef
        completed `shouldBe` 10
        maxActive <- readIORef maxActiveRef
        maxActive `shouldSatisfy` (> 1)
        maxActive `shouldSatisfy` (<= 3)

    it "retries failed jobs up to max attempts" $ \env -> do
      attemptsRef <- newIORef (0 :: Int)
      -- The handler throws on the first two attempts.
      config <- mkConfig $ \_job -> do
        attempt <- liftIO $ atomicModifyIORef' attemptsRef $ \count -> (count + 1, count + 1)
        when (attempt < 3) $ throwRetry "Not yet!"
      let job = setBackoff (Just (constantBackoff 0)) $ setMaxAttempts (Just 5) $ setGroupKey (Just "g1") $ defaultJob (mkFailing 3)

      void $ runM env $ HL.insertJob job

      withAsync (runM env $ runWorkerPool config {workerCount = 1, pollInterval = 0.1}) $ \_ -> do
        waitUntil 15_000 $ (== 3) <$> readIORef attemptsRef
        attempts' <- readIORef attemptsRef
        attempts' `shouldBe` 3

    it "moves jobs to DLQ after max attempts" $ \env -> do
      config <- mkConfig $ \_job -> throwRetry "Always fails"
      let job = setMaxAttempts (Just 1) $ setGroupKey (Just "g1") $ defaultJob (mkSimple "Doomed")

      void $ runM env $ HL.insertJob job

      withAsync (runM env $ runWorkerPool config {workerCount = 1, pollInterval = 0.1}) $ \_ -> do
        waitUntil 10_000 $ do
          dlqJobs <- dlqAll env
          pure (length dlqJobs == 1)
        dlqJobs <- dlqAll env
        length dlqJobs `shouldBe` 1
        let dlqJob = head dlqJobs
        storedPayload (DLQ.jobSnapshot dlqJob) `shouldBe` mkSimple "Doomed"
        attempts (DLQ.jobSnapshot dlqJob) `shouldBe` 1

    it "archives a completed job when archiveFor is set" $ \env -> do
      config <- mkConfig $ \_job -> pure ()
      void
        $ runM env
        $ HL.insertJob (setArchiveFor (Just dayRetention) $ setGroupKey (Just "g1") $ defaultJob (mkSimple "arch-done"))

      withAsync (runM env $ runWorkerPool config {workerCount = 1, pollInterval = 0.1}) $ \_ -> do
        waitUntil 10_000 $ isJust <$> archivedNamed env "arch-done"
        arch <- archived env
        map (payload . Archive.jobSnapshot) arch `shouldBe` [mkSimple "arch-done"]
        map (jobKind . payloadKeys . Archive.jobSnapshot) arch
          `shouldBe` [kindOf (mkSimple "arch-done" :: payload)]

    it "fetches an archived job by id" $ \env -> do
      config <- mkConfig $ \_job -> pure ()
      void
        $ runM env
        $ HL.insertJob (setArchiveFor (Just dayRetention) $ setGroupKey (Just "gk") $ defaultJob (mkSimple "arch-byid"))

      withAsync (runM env $ runWorkerPool config {workerCount = 1, pollInterval = 0.1}) $ \_ -> do
        waitUntil 10_000 $ isJust <$> archivedNamed env "arch-byid"
        arch <- archived env
        let jid = primaryKey (Archive.jobSnapshot (head arch))
        found <- runM env $ Admin.getArchiveJobById @payload jid
        fmap (payload . Archive.jobSnapshot) found `shouldBe` Just (mkSimple "arch-byid")
        miss <- runM env $ Admin.getArchiveJobById @payload (JobId 999_999)
        (miss :: Maybe (Archive.ArchiveJob payload)) `shouldBe` Nothing

    it "lists archived jobs by group key" $ \env -> do
      config <- mkConfig $ \_job -> pure ()
      let jobs =
            [ setArchiveFor (Just dayRetention) $ setGroupKey (Just "ga") $ defaultJob (mkSimple "g-a")
            , setArchiveFor (Just dayRetention) $ setGroupKey (Just "ga") $ defaultJob (mkSimple "g-b")
            , setArchiveFor (Just dayRetention) $ setGroupKey (Just "gb") $ defaultJob (mkSimple "other")
            ]
      runM env $ traverse_ HL.insertJob jobs

      withAsync (runM env $ runWorkerPool config {workerCount = 1, pollInterval = 0.1}) $ \_ -> do
        waitUntil 10_000 $ do
          inGa <- runM env $ Admin.listArchiveJobsByGroup (type payload) "ga" 100 0
          pure (length inGa == 2)
        inGa <- runM env $ Admin.listArchiveJobsByGroup (type payload) "ga" 100 0
        map (payload . Archive.jobSnapshot) inGa `shouldMatchList` [mkSimple "g-a", mkSimple "g-b"]

    it "does not archive a job whose archiveFor is Nothing" $ \env -> do
      doneRef <- newIORef False
      config <- mkConfig $ \_job -> liftIO $ writeIORef doneRef True
      void $ runM env $ HL.insertJob (setArchiveFor Nothing $ setGroupKey (Just "g1") $ defaultJob (mkSimple "no-arch"))

      withAsync (runM env $ runWorkerPool config {workerCount = 1, pollInterval = 0.1}) $ \_ -> do
        waitUntil 10_000 $ readIORef doneRef
        threadDelay settleMicros
        arch <- archived env
        map (payload . Archive.jobSnapshot) arch `shouldBe` []

    it "reaper purges archived jobs past their archiveFor window" $ \env -> do
      config <- mkConfig $ \_job -> pure ()
      void $ runM env $ HL.insertJob (setArchiveFor (Just 1) $ setGroupKey (Just "g1") $ defaultJob (mkSimple "arch-purge"))

      withAsync
        (runM env $ runWorkerPools (withMaintenance everyHalfSecond config {workerCount = 1, pollInterval = 0.1}))
        $ \_ -> do
          -- First archived, then purged once it ages past the 1s window.
          waitUntil 10_000 $ isJust <$> archivedNamed env "arch-purge"
          waitUntil 15_000 $ isNothing <$> archivedNamed env "arch-purge"

    it "re-enqueues an archived job, keeping the archive row" $ \env -> do
      config <- mkConfig $ \_job -> pure ()
      void
        $ runM env
        $ HL.insertJob (setArchiveFor (Just dayRetention) $ setGroupKey (Just "rg") $ defaultJob (mkSimple "re-job"))

      withAsync (runM env $ runWorkerPool config {workerCount = 1, pollInterval = 0.1}) $ \_ -> do
        let countReJob arch = length (filter ((== mkSimple "re-job") . payload . Archive.jobSnapshot) arch)
        waitUntil 10_000 $ do
          arch <- archived env
          pure (countReJob arch == 1)
        arch <- archived env
        let archiveId = Archive.archivePrimaryKey (head arch)
        reEnq <- runM env $ Admin.reEnqueueFromArchive @payload archiveId
        (payload <$> reEnq) `shouldBe` Just (mkSimple "re-job")
        -- Original archive row is kept. The re-run is processed and archived too.
        waitUntil 10_000 $ do
          arch2 <- archived env
          pure (countReJob arch2 == 2)

    it "purges an archived job by id" $ \env -> do
      config <- mkConfig $ \_job -> pure ()
      void
        $ runM env
        $ HL.insertJob (setArchiveFor (Just dayRetention) $ setGroupKey (Just "pg") $ defaultJob (mkSimple "purge-one"))

      withAsync (runM env $ runWorkerPool config {workerCount = 1, pollInterval = 0.1}) $ \_ -> do
        waitUntil 10_000 $ isJust <$> archivedNamed env "purge-one"
        arch <- archived env
        let archiveId = Archive.archivePrimaryKey (head arch)
        deleted <- runM env $ Admin.deleteArchiveJob @payload archiveId
        deleted `shouldBe` 1
        arch2 <- archived env
        map (payload . Archive.jobSnapshot) arch2 `shouldBe` []

    it "bulk-purges archived jobs" $ \env -> do
      config <- mkConfig $ \_job -> pure ()
      let jobs =
            [ setArchiveFor (Just dayRetention) $ setGroupKey (Just "b1") $ defaultJob (mkSimple "bp-1")
            , setArchiveFor (Just dayRetention) $ setGroupKey (Just "b2") $ defaultJob (mkSimple "bp-2")
            ]
      runM env $ traverse_ HL.insertJob jobs

      withAsync (runM env $ runWorkerPool config {workerCount = 1, pollInterval = 0.1}) $ \_ -> do
        waitUntil 10_000 $ do
          arch <- archived env
          pure (length arch == 2)
        arch <- archived env
        let pks = map Archive.archivePrimaryKey arch
        deleted <- runM env $ Admin.deleteArchiveJobsBatch @payload pks
        deleted `shouldBe` 2
        arch2 <- archived env
        map (payload . Archive.jobSnapshot) arch2 `shouldBe` []

    it "DLQ-retried job retains archiveFor and is archived on later success" $ \env -> do
      callsRef <- newIORef (0 :: Int)
      config <- mkConfig $ \_job -> do
        call <- liftIO $ atomicModifyIORef' callsRef (\count -> (count + 1, count + 1))
        when (call == 1) $ throwDeadLetter "fail first time"
      void
        $ runM env
        $ HL.insertJob
          (setArchiveFor (Just dayRetention) $ setMaxAttempts (Just 1) $ setGroupKey (Just "da") $ defaultJob (mkSimple "dlq-arch"))

      withAsync (runM env $ runWorkerPool config {workerCount = 1, pollInterval = 0.1}) $ \_ -> do
        waitUntil 10_000 $ do
          dlq <- dlqAll env
          pure (any ((== mkSimple "dlq-arch") . storedPayload . DLQ.jobSnapshot) dlq)
        dlq <- dlqAll env
        let dlqId = DLQ.dlqPrimaryKey (head dlq)
        void $ runM env $ Admin.retryFromDLQ @payload dlqId
        -- On the retry it succeeds. archive_for survived the DLQ round-trip. The job is archived.
        waitUntil 10_000 $ isJust <$> archivedNamed env "dlq-arch"

    it "archives the row but stores no result for a Nothing result" $ \env -> do
      cfg :: WorkerConfig m payload <-
        transactionalWorkerConfig 1 (\_job -> pure (Nothing :: Maybe [Text]))
      void $ runM env $ HL.insertJob (setArchiveFor (Just dayRetention) $ defaultJob (mkSimple "null-result"))

      withAsync (runM env $ runWorkerPool cfg {workerCount = 1, pollInterval = 0.1}) $ \_ -> do
        waitUntil 10_000 $ isJust <$> archivedNamed env "null-result"
        mine <- archivedNamed env "null-result"
        (Archive.archivedResult =<< mine) `shouldBe` Nothing

    it "stores the wrapped value for a Just result" $ \env -> do
      cfg :: WorkerConfig m payload <-
        transactionalWorkerConfig 1 (\_job -> pure (Just ["kept"] :: Maybe [Text]))
      void $ runM env $ HL.insertJob (setArchiveFor (Just dayRetention) $ defaultJob (mkSimple "just-result"))

      withAsync (runM env $ runWorkerPool cfg {workerCount = 1, pollInterval = 0.1}) $ \_ -> do
        waitUntil 10_000 $ isJust <$> archivedNamed env "just-result"
        mine <- archivedNamed env "just-result"
        (Archive.archivedResult =<< mine) `shouldBe` Just (toJSON ["kept" :: Text])

    it "does not archive a result when archiveFor is unset" $ \env -> do
      doneRef <- newIORef False
      cfg :: WorkerConfig m payload <-
        transactionalWorkerConfig
          1
          (\_job -> liftIO (writeIORef doneRef True) >> pure (Just ["unkept"] :: Maybe [Text]))
      void $ runM env $ HL.insertJob (defaultJob (mkSimple "no-arch-result"))

      withAsync (runM env $ runWorkerPool cfg {workerCount = 1, pollInterval = 0.1}) $ \_ -> do
        waitUntil 10_000 $ readIORef doneRef
        threadDelay settleMicros
        arch <- archived env
        map (payload . Archive.jobSnapshot) arch `shouldBe` []

    it "stores a child's result in the tree and leaves its archive row bare" $ \env -> do
      cfg :: WorkerConfig m payload <-
        transactionalWorkerConfig 1 (\_job -> pure (Just ["child-result"] :: Maybe [Text]))
      let child = setArchiveFor (Just dayRetention) $ defaultJob (mkSimple "arch-child")
      void $ runM env $ HL.insertJobTree $ defaultJob (mkSimple "arch-root") <~~ (child :| [])

      withAsync (runM env $ runWorkerPool cfg {workerCount = 2, pollInterval = 0.1}) $ \_ -> do
        waitUntil 10_000 $ isJust <$> archivedNamed env "arch-child"
        childRow <- archivedNamed env "arch-child"
        (Archive.archivedResult =<< childRow) `shouldBe` Nothing

    it "preserves the attempt count on the archived row" $ \env -> do
      callsRef <- newIORef (0 :: Int)
      config <- mkConfig $ \_job -> do
        call <- liftIO $ atomicModifyIORef' callsRef (\count -> (count + 1, count + 1))
        when (call == 1) $ throwRetry "fail once"
      void
        $ runM env
        $ HL.insertJob
          ( setArchiveFor (Just dayRetention)
              $ setMaxAttempts (Just 5)
              $ setGroupKey (Just "aa")
              $ defaultJob (mkSimple "arch-attempts")
          )

      withAsync (runM env $ runWorkerPool config {workerCount = 1, pollInterval = 0.1}) $ \_ -> do
        waitUntil 15_000 $ isJust <$> archivedNamed env "arch-attempts"
        mine <- archivedNamed env "arch-attempts"
        -- Claimed twice, one retryable failure and then success. The ack-copy
        -- carries attempts = 2.
        fmap (attempts . Archive.jobSnapshot) mine `shouldBe` Just 2

    it "preserves a child's parent linkage on its archived row" $ \env -> do
      cfg :: WorkerConfig m payload <-
        transactionalWorkerConfig 1 (\_job -> pure (Just ["ok"] :: Maybe [Text]))
      let child = setArchiveFor (Just dayRetention) $ defaultJob (mkSimple "pl-child")
          root = setArchiveFor (Just dayRetention) $ defaultJob (mkSimple "pl-root")
      void $ runM env $ HL.insertJobTree $ root <~~ (child :| [])

      withAsync (runM env $ runWorkerPool cfg {workerCount = 2, pollInterval = 0.1}) $ \_ -> do
        let snap name arch = Archive.jobSnapshot <$> find ((== mkSimple name) . payload . Archive.jobSnapshot) arch
        waitUntil 10_000 $ do
          arch <- archived env
          pure (isJust (snap "pl-child" arch) && isJust (snap "pl-root" arch))
        arch <- archived env
        -- The child's archived parent_id points at the root's original job id.
        (parentId =<< snap "pl-child" arch) `shouldBe` (primaryKey <$> snap "pl-root" arch)

    it "reaper purges only expired archived rows, keeping live ones" $ \env -> do
      config <- mkConfig $ \_job -> pure ()
      runM env $
        traverse_
          HL.insertJob
          [ setArchiveFor (Just 1) $ setGroupKey (Just "pe1") $ defaultJob (mkSimple "purge-expired")
          , setArchiveFor (Just dayRetention) $ setGroupKey (Just "pe2") $ defaultJob (mkSimple "purge-kept")
          ]

      withAsync (runM env $ runWorkerPools (withMaintenance everyHalfSecond config {workerCount = 1, pollInterval = 0.1})) $ \_ -> do
        let has name arch = any ((== mkSimple name) . payload . Archive.jobSnapshot) arch
        waitUntil 10_000 $ do
          arch <- archived env
          pure (has "purge-expired" arch && has "purge-kept" arch)
        waitUntil 15_000 $ do
          arch <- archived env
          pure (not (has "purge-expired" arch))
        arch <- archived env
        has "purge-kept" arch `shouldBe` True

    it "does not archive a job whose archiveFor is zero" $ \env -> do
      doneRef <- newIORef False
      config <- mkConfig $ \_job -> liftIO $ writeIORef doneRef True
      void $ runM env $ HL.insertJob (setArchiveFor (Just 0) $ setGroupKey (Just "z1") $ defaultJob (mkSimple "zero-arch"))

      withAsync (runM env $ runWorkerPool config {workerCount = 1, pollInterval = 0.1}) $ \_ -> do
        waitUntil 10_000 $ readIORef doneRef
        threadDelay settleMicros
        arch <- archived env
        map (payload . Archive.jobSnapshot) arch `shouldBe` []

    it "processes all jobs from different groups" $ \env -> do
      processingRef <- newIORef []
      config <- mkConfig $ \job -> do
        liftIO $ atomicModifyIORef' processingRef $ \groups -> (groupKey job : groups, ())
        liftIO $ threadDelay groupHandlerMicros
      let jobs =
            [ setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-1")
            , setGroupKey (Just "g2") $ defaultJob (mkSimple "G2-1")
            , setGroupKey (Just "g3") $ defaultJob (mkSimple "G3-1")
            ]

      runM env $ traverse_ HL.insertJob jobs

      withAsync (runM env $ runWorkerPool config {workerCount = 3, pollInterval = 0.05}) $ \_ -> do
        waitUntil 10_000 $ (== 3) . length <$> readIORef processingRef
        processed <- readIORef processingRef
        length processed `shouldBe` 3
        processed `shouldMatchList` [Just "g1", Just "g2", Just "g3"]

    it "retries once then DLQs at maxAttempts 2" $ \env -> do
      attemptsRef <- newIORef (0 :: Int)
      retryRef <- newIORef (0 :: Int)
      dlqRef <- newIORef (0 :: Int)
      let hooks =
            defaultObservabilityHooks
              { onJobRetry = \_ _ -> liftIO $ bumpRef retryRef
              , onJobFailedAndMovedToDLQ = \_ _ -> liftIO $ bumpRef dlqRef
              }
      config <- mkConfig $ \_job -> do
        liftIO $ bumpRef attemptsRef
        throwRetry "always fails"

      let job = setMaxAttempts (Just 2) $ setGroupKey (Just "g1") $ defaultJob (mkSimple "Boundary")
      void $ runM env $ HL.insertJob job

      withAsync
        (runM env $ runWorkerPool config {workerCount = 1, pollInterval = 0.1, observabilityHooks = hooks})
        $ \_ -> do
          waitUntil 10_000 $ (== 1) <$> readIORef retryRef
          dlqAfterFirst <- dlqAll env
          length dlqAfterFirst `shouldBe` 0

          waitUntil 10_000 $ (== 1) <$> readIORef dlqRef
          dlqJobs <- dlqAll env
          length dlqJobs `shouldBe` 1
          attempts (DLQ.jobSnapshot (head dlqJobs)) `shouldBe` 2
          readIORef attemptsRef `shouldReturn` 2
          readIORef retryRef `shouldReturn` 1

    it "permanent exception goes straight to DLQ on first attempt" $ \env -> do
      retryCalls <- newIORef (0 :: Int)
      dlqCalls <- newIORef (0 :: Int)
      let hooks =
            defaultObservabilityHooks
              { onJobRetry = \_ _ -> liftIO $ bumpRef retryCalls
              , onJobFailedAndMovedToDLQ = \_ _ -> liftIO $ bumpRef dlqCalls
              }
      config <- mkConfig $ \_job -> throwDeadLetter "Unrecoverable error"

      void $ runM env $ HL.insertJob (defaultJob (mkSimple "PermanentFail"))

      withAsync (runM env $ runWorkerPool config {workerCount = 1, pollInterval = 0.1, observabilityHooks = hooks}) $ \_ -> do
        waitUntil 10_000 $ (== 1) <$> readIORef dlqCalls
        retryCount <- readIORef retryCalls
        retryCount `shouldBe` 0
        dlqJobs <- dlqAll env
        length dlqJobs `shouldBe` 1
        storedPayload (DLQ.jobSnapshot (head dlqJobs)) `shouldBe` mkSimple "PermanentFail"
        attempts (DLQ.jobSnapshot (head dlqJobs)) `shouldBe` 1

    it "an unwrapped permanent exception goes straight to DLQ on first attempt" $ \env -> do
      config <- mkConfig $ \_job -> liftIO $ throwIO (JobDeadLetterException "unwrapped")
      void $ runM env $ HL.insertJob (defaultJob (mkSimple "UnwrappedPermanent"))
      withAsync (runM env $ runWorkerPool config {workerCount = 1, pollInterval = 0.1}) $ \_ -> do
        waitUntil 5_000 $ (== 1) . length <$> dlqAll env
        map (attempts . DLQ.jobSnapshot) <$> dlqAll env `shouldReturn` [1]

    it "an unwrapped cancel exception deletes the job" $ \env -> do
      config <- mkConfig $ \job ->
        liftIO $
          if payload job == mkSimple "UnwrappedTree"
            then throwIO (JobCancelTreeException "unwrapped")
            else throwIO (JobCancelBranchException "unwrapped")
      inserted <-
        runM env $ mapMaybe insertedJob <$> traverse (HL.insertJob . defaultJob . mkSimple) ["UnwrappedTree", "UnwrappedBranch"]
      withAsync (runM env $ runWorkerPool config {workerCount = 1, pollInterval = 0.1}) $ \_ -> do
        waitUntil 5_000 $ not . or <$> runM env (traverse (HL.jobExists @payload . primaryKey) inserted)
        dlqAll env `shouldReturn` []

    it "heartbeat keeps leases alive when every worker holds a long transaction" $ \env -> do
      -- workerCnt stays below the shared pool size, leaving connections for
      -- heartbeat queries.
      let workerCnt = 3
      let jobNames = ["long-" <> T.pack (show @Int index) | index <- [1 .. workerCnt]]
      runM env $ traverse_ (\name -> void $ HL.insertJob (defaultJob (mkSimple name))) jobNames
      config <- mkConfig $ \_job -> liftIO $ threadDelay longHandlerMicros

      withAsync
        ( runM env $
            runWorkerPool
              config
                { workerCount = workerCnt
                , visibilityTimeout = 3
                , jobHeartbeatInterval = 1
                , pollInterval = 0.1
                }
        )
        $ \_ -> do
          threadDelay leaseOutlastMicros
          reclaimed <-
            runM env $
              HL.claimNextVisibleJobs (type payload) workerCnt 3
          length reclaimed `shouldBe` 0

    it "completing a job acks it and fires onJobSuccess" $ \env -> do
      successRef <- newIORef ([] :: [Int64])
      let handler (job :| _) cbs = ack cbs job
          hooks =
            defaultObservabilityHooks
              { onJobSuccess = \job _ -> liftIO $ atomicModifyIORef' successRef $ \seen -> (jobKey job : seen, ())
              }
      void $ runM env $ HL.insertJob (defaultJob (mkSimple "ManualAckSuccess"))
      config <- mkBatchedConfig 1 1 handler
      let manualConfig = config {pollInterval = 0.1, observabilityHooks = hooks}

      withAsync (runM env $ runWorkerPool manualConfig) $ \_ ->
        waitUntil 10_000 $ (== 0) <$> runM env (Admin.countJobs (type payload))

      runM env (Admin.countJobs (type payload)) `shouldReturn` 0
      successes <- readIORef successRef
      length successes `shouldBe` 1

    it "completing a reclaimed job skips without firing onJobSuccess" $ \env -> do
      successRef <- newIORef ([] :: [Int64])
      let handler (job :| _) cbs = do
            void $ HL.ackJob job
            ack cbs job
          hooks =
            defaultObservabilityHooks
              { onJobSuccess = \job _ -> liftIO $ atomicModifyIORef' successRef $ \seen -> (jobKey job : seen, ())
              }
      void $ runM env $ HL.insertJob (defaultJob (mkSimple "ManualReclaimed"))
      config <- mkBatchedConfig 1 1 handler
      let manualConfig = config {pollInterval = 0.1, observabilityHooks = hooks}

      withAsync (runM env $ runWorkerPool manualConfig) $ \_ -> do
        waitUntil 10_000 $ (== 0) <$> runM env (Admin.countJobs (type payload))
        threadDelay afterDrainMicros

      successes <- readIORef successRef
      length successes `shouldBe` 0

    it "failing a job acked elsewhere skips without firing onJobRetry" $ \env -> do
      retryRef <- newIORef ([] :: [Int64])
      let handler (job :| _) _cbs = do
            void $ HL.ackJob job
            throwRetry "failed after the job was gone"
          hooks =
            defaultObservabilityHooks
              { onJobRetry = \job _ -> liftIO $ atomicModifyIORef' retryRef $ \seen -> (jobKey job : seen, ())
              }
      void $ runM env $ HL.insertJob (setMaxAttempts (Just 5) $ defaultJob (mkSimple "FailedAfterGone"))
      config <- mkBatchedConfig 1 1 handler
      let manualConfig = config {pollInterval = 0.1, observabilityHooks = hooks}

      withAsync (runM env $ runWorkerPool manualConfig) $ \_ -> do
        waitUntil 10_000 $ (== 0) <$> runM env (Admin.countJobs (type payload))
        threadDelay afterDrainMicros

      readIORef retryRef `shouldReturn` []

    it "ackWith and ackAllWith store each job's result on its archive row" $ \env -> do
      let handler jobs cbs = do
            let (single, batch) = partition ((== mkSimple "aw-1") . payload) (toList jobs)
            traverse_ (\job -> ackWith cbs job (Just ["first"])) single
            ackAllWith cbs (map (\job -> (job, Just ["rest"])) batch)
      runM env $
        traverse_
          (\name -> void $ HL.insertJob (setArchiveFor (Just dayRetention) $ setGroupKey (Just "aw") $ defaultJob (mkSimple name)))
          ["aw-1", "aw-2", "aw-3"]
      config <- mkBatchedConfig 1 3 handler

      withAsync (runM env $ runWorkerPool config {pollInterval = 0.1}) $ \_ ->
        waitUntil 10_000 $ (== 0) <$> runM env (Admin.countJobs (type payload))

      arch <- archived env
      let resultFor name = Archive.archivedResult =<< find ((== mkSimple name) . payload . Archive.jobSnapshot) arch
      resultFor "aw-1" `shouldBe` Just (toJSON ["first" :: Text])
      resultFor "aw-2" `shouldBe` Just (toJSON ["rest" :: Text])
      resultFor "aw-3" `shouldBe` Just (toJSON ["rest" :: Text])

    it "ackWith stores each result only on its own job's archive row" $ \env -> do
      let resultOf job = Just [T.pack (show (primaryKey job))]
          handler jobs cbs = traverse_ (\job -> ackWith cbs job (resultOf job)) (toList jobs)
      runM env $
        traverse_
          (\name -> void $ HL.insertJob (setArchiveFor (Just dayRetention) $ setGroupKey (Just "ow") $ defaultJob (mkSimple name)))
          ["ow-1", "ow-2", "ow-3"]
      config <- mkBatchedConfig 1 3 handler

      withAsync (runM env $ runWorkerPool config {pollInterval = 0.1}) $ \_ ->
        waitUntil 10_000 $ (== 0) <$> runM env (Admin.countJobs (type payload))

      arch <- archived env
      length arch `shouldBe` 3
      for_ arch $ \row ->
        Archive.archivedResult row `shouldBe` Just (toJSON (resultOf (Archive.jobSnapshot row)))

    it "a batch ack archives only the jobs with a positive archiveFor" $ \env -> do
      runM env $
        traverse_
          (\(name, window) -> void $ HL.insertJob (setArchiveFor window $ setGroupKey (Just "pw") $ defaultJob (mkSimple name)))
          [("pw-kept", Just dayRetention), ("pw-zero", Just 0), ("pw-unset", Nothing)]
      config <- mkBatchedConfig 1 3 (\jobs cbs -> ackAll cbs (toList jobs))

      withAsync (runM env $ runWorkerPool config {pollInterval = 0.1}) $ \_ ->
        waitUntil 10_000 $ (== 0) <$> runM env (Admin.countJobs (type payload))

      arch <- archived env
      map (payload . Archive.jobSnapshot) arch `shouldBe` [mkSimple "pw-kept"]

    it "re-enqueues only the named archive row" $ \env -> do
      config <- mkConfig $ \_job -> pure ()
      runM env $
        traverse_
          (\name -> void $ HL.insertJob (setArchiveFor (Just dayRetention) $ setGroupKey (Just name) $ defaultJob (mkSimple name)))
          ["one-a", "one-b"]

      withAsync (runM env $ runWorkerPool config {workerCount = 1, pollInterval = 0.1}) $ \_ ->
        waitUntil 10_000 $ (== 2) . length <$> archived env

      Just row <- archivedNamed env "one-a"
      void $ runM env $ Admin.reEnqueueFromArchive @payload (Archive.archivePrimaryKey row)
      queued <- runM env $ Admin.listJobs (type payload) 100 0
      map payload queued `shouldBe` [mkSimple "one-a"]

    it "bulk-purges only the named archive rows" $ \env -> do
      config <- mkConfig $ \_job -> pure ()
      runM env $
        traverse_
          (\name -> void $ HL.insertJob (setArchiveFor (Just dayRetention) $ setGroupKey (Just name) $ defaultJob (mkSimple name)))
          ["bn-gone", "bn-kept"]

      withAsync (runM env $ runWorkerPool config {workerCount = 1, pollInterval = 0.1}) $ \_ ->
        waitUntil 10_000 $ (== 2) . length <$> archived env

      Just row <- archivedNamed env "bn-gone"
      deleted <- runM env $ Admin.deleteArchiveJobsBatch @payload [Archive.archivePrimaryKey row]
      deleted `shouldBe` 1
      arch <- archived env
      map (payload . Archive.jobSnapshot) arch `shouldBe` [mkSimple "bn-kept"]

  describe "Group Ordering" $ do
    it "processes jobs in the same group serially" $ \env -> do
      orderRef <- newIORef []
      activeRef <- newIORef (0 :: Int)
      maxActiveRef <- newIORef (0 :: Int)
      config <- mkConfig $ \job -> do
        active <- liftIO $ atomicModifyIORef' activeRef $ \count -> let count' = count + 1 in (count', count')
        liftIO $ atomicModifyIORef' maxActiveRef $ \maxN -> (max maxN active, ())
        liftIO $ threadDelay shortHandlerMicros
        liftIO $ atomicModifyIORef' orderRef $ \order -> (payload job : order, ())
        liftIO $ atomicModifyIORef' activeRef $ \count -> (count - 1, ())
      let jobs =
            [ setGroupKey (Just "g1") $ defaultJob (mkSimple "First")
            , setGroupKey (Just "g1") $ defaultJob (mkSimple "Second")
            , setGroupKey (Just "g1") $ defaultJob (mkSimple "Third")
            ]

      runM env $ traverse_ HL.insertJob jobs

      withAsync (runM env $ runWorkerPool config {workerCount = 3, pollInterval = 0.05}) $ \_ -> do
        waitUntil 10_000 $ (== 3) . length <$> readIORef orderRef
        order <- readIORef orderRef
        length order `shouldBe` 3
        reverse order `shouldBe` [mkSimple "First", mkSimple "Second", mkSimple "Third"]
        maxActive <- readIORef maxActiveRef
        maxActive `shouldBe` 1

  describe "Observability Hooks" $ do
    it "onJobClaimed is called with start time when job is claimed" $ \env -> do
      claimedRef <- newIORef []
      successRef <- newIORef []
      let hooks =
            defaultObservabilityHooks
              { onJobClaimed = \job event -> liftIO $ atomicModifyIORef' claimedRef $ \jobs -> ((primaryKey job, claimStartedAt event) : jobs, ())
              , onJobSuccess = \_ event -> liftIO $ atomicModifyIORef' successRef $ \times -> (successStartedAt event : times, ())
              }
      config <- mkConfig $ \_job -> pure ()
      let configWithHooks = config {observabilityHooks = hooks, workerCount = 1, pollInterval = 0.1}

      let job = setGroupKey (Just "g1") $ defaultJob (mkSimple "Test")
      Inserted inserted <- runM env $ HL.insertJob job

      withAsync (runM env $ runWorkerPool configWithHooks) $ \_ -> do
        waitUntil 10_000 $ (== 1) . length <$> readIORef claimedRef
        claimed <- readIORef claimedRef
        length claimed `shouldBe` 1
        waitUntil 10_000 $ (== 1) . length <$> readIORef successRef
        successTimes <- readIORef successRef
        let (claimedId, claimedStart) = head claimed
        -- onJobClaimed fires for the claimed job, before processing starts.
        claimedId `shouldBe` primaryKey inserted
        claimedStart `shouldSatisfy` (<= head successTimes)

    it "onJobSuccess is called with start and end times" $ \env -> do
      successRef <- newIORef []
      let hooks =
            defaultObservabilityHooks
              { onJobSuccess = \job event ->
                  liftIO $ atomicModifyIORef' successRef $ \results -> ((primaryKey job, successStartedAt event, successFinishedAt event) : results, ())
              }
      config <- mkConfig $ \_job -> liftIO $ threadDelay shortHandlerMicros
      let configWithHooks = config {observabilityHooks = hooks, workerCount = 1, pollInterval = 0.1}

      let job = setGroupKey (Just "g1") $ defaultJob (mkSimple "Test")
      void $ runM env $ HL.insertJob job

      withAsync (runM env $ runWorkerPool configWithHooks) $ \_ -> do
        waitUntil 10_000 $ (== 1) . length <$> readIORef successRef
        results <- readIORef successRef
        length results `shouldBe` 1
        let (_, startTime, endTime) = head results
        endTime `shouldSatisfy` (> startTime)

    it "onJobFailure is called with start and end times on failure" $ \env -> do
      failureRef <- newIORef []
      successRef <- newIORef (0 :: Int)
      let hooks =
            defaultObservabilityHooks
              { onJobFailure = \job event ->
                  liftIO $ atomicModifyIORef' failureRef $ \results -> ((primaryKey job, failureStartedAt event, failureFinishedAt event) : results, ())
              , onJobSuccess = \_ _ -> liftIO $ bumpRef successRef
              }
      config <- mkConfig $ \_job -> do
        liftIO $ threadDelay shortHandlerMicros
        throwRetry "Test failure"
      let configWithHooks = config {observabilityHooks = hooks, workerCount = 1, pollInterval = 0.1}

      let job = setMaxAttempts (Just 1) $ setGroupKey (Just "g1") $ defaultJob (mkSimple "Test")
      void $ runM env $ HL.insertJob job

      withAsync (runM env $ runWorkerPool configWithHooks) $ \_ -> do
        waitUntil 10_000 $ (== 1) . length <$> readIORef failureRef
        results <- readIORef failureRef
        length results `shouldBe` 1
        let (_, startTime, endTime) = head results
        endTime `shouldSatisfy` (> startTime)
        -- A failing job never fires the success hook.
        readIORef successRef >>= (`shouldBe` 0)

    it "onJobHeartbeat is called periodically during job execution" $ \env -> do
      heartbeatRef <- newIORef (0 :: Int)
      let hooks =
            defaultObservabilityHooks
              { onJobHeartbeat = \_ _ ->
                  liftIO $ bumpRef heartbeatRef
              }
      config <- mkConfig $ \_job -> liftIO $ threadDelay heartbeatHandlerMicros
      let configWithHooks =
            config
              { observabilityHooks = hooks
              , workerCount = 1
              , pollInterval = 0.1
              , jobHeartbeatInterval = 1
              }

      let job = setGroupKey (Just "g1") $ defaultJob (mkSimple "LongRunning")
      void $ runM env $ HL.insertJob job

      withAsync (runM env $ runWorkerPool configWithHooks) $ \_ -> do
        waitUntil 10_000 $ (>= 2) <$> readIORef heartbeatRef
        heartbeatCount <- readIORef heartbeatRef
        heartbeatCount `shouldSatisfy` (>= 2)

    it "onJobRetry is called with backoff delay on retriable failure" $ \env -> do
      retryRef <- newIORef []
      let hooks =
            defaultObservabilityHooks
              { onJobRetry = \job event ->
                  liftIO $ atomicModifyIORef' retryRef $ \seen -> ((primaryKey job, retryDelay event) : seen, ())
              }
      config <- mkConfig $ \_job -> throwRetry "retry me"
      let configWithHooks = config {observabilityHooks = hooks, workerCount = 1, pollInterval = 0.1}

      let job = setMaxAttempts (Just 3) $ setGroupKey (Just "g1") $ defaultJob (mkSimple "RetryHook")
      void $ runM env $ HL.insertJob job

      withAsync (runM env $ runWorkerPool configWithHooks) $ \_ -> do
        waitUntil 15_000 $ (== 2) . length <$> readIORef retryRef
        retries <- readIORef retryRef
        length retries `shouldBe` 2
        traverse_ (\(_, backoff) -> backoff `shouldSatisfy` (> 0)) retries

    it "a failed job retries after its own backoff" $ \env -> do
      retryRef <- newIORef []
      let hooks =
            defaultObservabilityHooks
              { onJobRetry = \_ event -> liftIO $ atomicModifyIORef' retryRef $ \seen -> (retryDelay event : seen, ())
              }
          hourly = withJitter NoJitter (constantBackoff 3600)
      config <- mkConfig $ \_job -> throwRetry "boom"
      void $ runM env $ HL.insertJob (setBackoff (Just hourly) $ defaultJob (mkSimple "own-backoff"))

      withAsync (runM env $ runWorkerPool config {observabilityHooks = hooks, workerCount = 1, pollInterval = 0.1}) $ \_ ->
        waitUntil 10_000 $ not . null <$> readIORef retryRef

      readIORef retryRef `shouldReturn` [3600]

    it "throwRetryAfter retries after its delay in place of the backoff" $ \env -> do
      retryRef <- newIORef []
      let hooks =
            defaultObservabilityHooks
              { onJobRetry = \_ event -> liftIO $ atomicModifyIORef' retryRef $ \seen -> (retryDelay event : seen, ())
              }
      config <- mkConfig $ \_job -> throwRetryAfter 3600 "rate limited"
      Inserted inserted <-
        runM env $
          HL.insertJob (setMaxAttempts (Just 3) $ setBackoff (Just (constantBackoff 0)) $ defaultJob (mkSimple "retry-after"))
      before' <- getCurrentTime

      withAsync
        ( runM env $
            runWorkerPool
              config
                { observabilityHooks = hooks
                , workerCount = 1
                , pollInterval = 0.1
                }
        )
        $ \_ -> waitUntil 10_000 $ not . null <$> readIORef retryRef

      readIORef retryRef `shouldReturn` [3600]
      Just parked <- runM env (HL.getJobById @payload (primaryKey inserted))
      attempts parked `shouldBe` 1
      lastError parked `shouldBe` Just "rate limited"
      notVisibleUntil parked `shouldSatisfy` maybe False (> addUTCTime 3500 before')

    it "caps a retry delay at one year and keeps its message" $ \env -> do
      retryRef <- newIORef []
      let hooks =
            defaultObservabilityHooks
              { onJobRetry = \_ event -> liftIO $ atomicModifyIORef' retryRef $ \seen -> (retryDelay event : seen, ())
              }
      config <- mkConfig $ \_job -> throwRetryAfter 1e13 "much later"
      Inserted inserted <- runM env $ HL.insertJob (setMaxAttempts (Just 3) $ defaultJob (mkSimple "retry-far"))
      withAsync (runM env $ runWorkerPool config {observabilityHooks = hooks, workerCount = 1, pollInterval = 0.1}) $ \_ ->
        waitUntil 10_000 $ not . null <$> readIORef retryRef
      readIORef retryRef `shouldReturn` [maxRetryDelay]
      Just parked <- runM env (HL.getJobById @payload (primaryKey inserted))
      lastError parked `shouldBe` Just "much later"

    it "throwReleaseAfter parks the job without using an attempt" $ \env -> do
      callsRef <- newIORef (0 :: Int)
      config <- mkConfig $ \_job -> do
        liftIO $ bumpRef callsRef
        throwReleaseAfter 3600
      Inserted inserted <- runM env $ HL.insertJob (defaultJob (mkSimple "release-after"))
      before' <- getCurrentTime
      let parked = do
            Just job <- runM env (HL.getJobById @payload (primaryKey inserted))
            pure (attempts job == 0 && isNothing (claimedBy job) && maybe False (> addUTCTime 3500 before') (notVisibleUntil job))

      withAsync (runM env $ runWorkerPool config {workerCount = 1, pollInterval = 0.1}) $ \_ ->
        waitUntil 10_000 parked

      readIORef callsRef `shouldReturn` 1
      Just job <- runM env (HL.getJobById @payload (primaryKey inserted))
      lastError job `shouldBe` Nothing

    it "onJobFailedAndMovedToDLQ is called when job exhausts retries" $ \env -> do
      dlqRef <- newIORef []
      let hooks =
            defaultObservabilityHooks
              { onJobFailedAndMovedToDLQ = \job event ->
                  liftIO $ atomicModifyIORef' dlqRef $ \seen -> ((deadLetterError event, primaryKey job) : seen, ())
              }
      config <- mkConfig $ \_job -> throwRetry "always fails"
      let configWithHooks = config {observabilityHooks = hooks, workerCount = 1, pollInterval = 0.1}

      let job = setMaxAttempts (Just 1) $ setGroupKey (Just "g1") $ defaultJob (mkSimple "DLQHook")
      void $ runM env $ HL.insertJob job

      withAsync (runM env $ runWorkerPool configWithHooks) $ \_ -> do
        waitUntil 10_000 $ (== 1) . length <$> readIORef dlqRef
        dlqCalls <- readIORef dlqRef
        length dlqCalls `shouldBe` 1
        let (errMsg, _) = head dlqCalls
        errMsg `shouldBe` "always fails"

  describe "Batched Job Mode" $ do
    it "processes a batch of jobs from the same group together" $ \env -> do
      batchesRef <- newIORef []
      let batchHandler jobs cbs = do
            let payloads = map payload (toList jobs)
            liftIO $ atomicModifyIORef' batchesRef $ \batches -> (payloads : batches, ())
            traverse_ (ack cbs) jobs
      let jobs =
            [ setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-1")
            , setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-2")
            , setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-3")
            ]
      runM env $ traverse_ HL.insertJob jobs
      config <- mkBatchedConfig 1 10 batchHandler
      let batchedConfig = config {pollInterval = 0.050}
      threadDelay beforeStartMicros

      withAsync (runM env $ runWorkerPool batchedConfig) $ \_ -> do
        waitUntil 10_000 $ (== 1) . length <$> readIORef batchesRef
        batches <- readIORef batchesRef
        length batches `shouldBe` 1
        let processedJobs = head batches
        processedJobs `shouldMatchList` [mkSimple "G1-1", mkSimple "G1-2", mkSimple "G1-3"]

    it "processes multiple groups as separate batches" $ \env -> do
      batchesRef <- newIORef []
      let batchHandler jobs cbs = do
            let payloads = map payload (toList jobs)
            liftIO $ atomicModifyIORef' batchesRef $ \batches -> (payloads : batches, ())
            traverse_ (ack cbs) jobs
      let jobs =
            [ setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-1")
            , setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-2")
            , setGroupKey (Just "g2") $ defaultJob (mkSimple "G2-1")
            , setGroupKey (Just "g2") $ defaultJob (mkSimple "G2-2")
            ]
      runM env $ traverse_ HL.insertJob jobs
      config <- mkBatchedConfig 2 10 batchHandler
      let batchedConfig = config {pollInterval = 0.050}
      threadDelay beforeStartMicros

      withAsync (runM env $ runWorkerPool batchedConfig) $ \_ -> do
        waitUntil 10_000 $ (== 2) . length <$> readIORef batchesRef
        batches <- readIORef batchesRef
        length batches `shouldBe` 2

    it "respects batch size limit" $ \env -> do
      batchSizesRef <- newIORef []
      let batchHandler jobs cbs = do
            let batchSize = length jobs
            liftIO $ atomicModifyIORef' batchSizesRef $ \sizes -> (batchSize : sizes, ())
            traverse_ (ack cbs) jobs
      let jobs =
            [ setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-1")
            , setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-2")
            , setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-3")
            , setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-4")
            , setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-5")
            ]
      runM env $ traverse_ HL.insertJob jobs
      config <- mkBatchedConfig 1 2 batchHandler
      let batchedConfig = config {pollInterval = 0.050}
      threadDelay beforeStartMicros

      withAsync (runM env $ runWorkerPool batchedConfig) $ \_ -> do
        waitUntil 10_000 $ (== 3) . length <$> readIORef batchSizesRef
        batchSizes <- readIORef batchSizesRef
        batchSizes `shouldMatchList` [2, 2, 1]

    it "retries entire batch on failure" $ \env -> do
      attemptsRef <- newIORef (0 :: Int)
      let batchHandler jobs cbs = do
            atts <- liftIO $ atomicModifyIORef' attemptsRef $ \count -> (count + 1, count + 1)
            if atts < 2 then throwRetry "Batch failed!" else traverse_ (ack cbs) jobs
      let jobs =
            [ setMaxAttempts (Just 3) $ setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-1")
            , setMaxAttempts (Just 3) $ setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-2")
            ]
      runM env $ traverse_ HL.insertJob jobs
      config <- mkBatchedConfig 1 10 batchHandler
      let batchedConfig = config {pollInterval = 0.050}
      threadDelay beforeStartMicros

      withAsync (runM env $ runWorkerPool batchedConfig) $ \_ -> do
        waitUntil 15_000 $ (== 2) <$> readIORef attemptsRef
        atts <- readIORef attemptsRef
        atts `shouldBe` 2

    it "moves entire batch to DLQ on max failures" $ \env -> do
      let batchHandler _jobs _cbs = throwRetry "Always fails"
      let jobs =
            [ setMaxAttempts (Just 1) $ setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-1")
            , setMaxAttempts (Just 1) $ setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-2")
            ]
      runM env $ traverse_ HL.insertJob jobs
      config <- mkBatchedConfig 1 10 batchHandler
      let batchedConfig = config {pollInterval = 0.050}
      threadDelay beforeStartMicros

      withAsync (runM env $ runWorkerPool batchedConfig) $ \_ -> do
        waitUntil 10_000 $ do
          dlqJobs <- dlqAll env
          pure (length dlqJobs == 2)
        dlqJobs <- dlqAll env
        length dlqJobs `shouldBe` 2
        map (storedPayload . DLQ.jobSnapshot) dlqJobs `shouldMatchList` [mkSimple "G1-1", mkSimple "G1-2"]

    it "uses each job's own maxAttempts in a batch" $ \env -> do
      let batchHandler _jobs _cbs = throwRetry "Always fails"
      let jobs =
            [ setMaxAttempts (Just 2) $ setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-1")
            , setMaxAttempts (Just 3) $ setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-2")
            ]
      runM env $ traverse_ (HL.insertJob . setBackoff (Just (constantBackoff 0))) jobs
      config <- mkBatchedConfig 1 10 batchHandler
      let batchedConfig = config {pollInterval = 0.050}
      threadDelay beforeStartMicros

      withAsync (runM env $ runWorkerPool batchedConfig) $ \_ -> do
        waitUntil 15_000 $ do
          dlqJobs <- dlqAll env
          pure (length dlqJobs == 2)
        dlqJobs <- dlqAll env
        length dlqJobs `shouldBe` 2
        let dlqFor name = find ((== mkSimple name) . storedPayload . DLQ.jobSnapshot) dlqJobs
        fmap (attempts . DLQ.jobSnapshot) (dlqFor "G1-1") `shouldBe` Just 2
        fmap (attempts . DLQ.jobSnapshot) (dlqFor "G1-2") `shouldBe` Just 3

    it "completed jobs survive a throwReleaseAfterLease while the rest reprocess" $ \env -> do
      callCountRef <- newIORef (0 :: Int)
      seenRef <- newIORef ([] :: [[payload]])
      completedRef <- newIORef ([] :: [payload])
      let batchHandler jobs cbs = do
            call <- liftIO $ atomicModifyIORef' callCountRef $ \count -> (count + 1, count + 1)
            liftIO $ atomicModifyIORef' seenRef $ \batches -> (map payload (toList jobs) : batches, ())
            let finish job = do
                  ack cbs job
                  liftIO $ atomicModifyIORef' completedRef $ \seen -> (payload job : seen, ())
            if call == 1
              then do
                traverse_ finish (filter ((== mkSimple "G1-1") . payload) (toList jobs))
                throwReleaseAfterLease
              else traverse_ finish jobs
      let jobs =
            [ setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-1")
            , setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-2")
            , setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-3")
            ]
      runM env $ traverse_ HL.insertJob jobs
      config <- mkBatchedConfig 1 10 batchHandler
      let batchedConfig = config {pollInterval = 0.1, visibilityTimeout = 2, jobHeartbeatInterval = 1}
      threadDelay beforeStartMicros

      withAsync (runM env $ runWorkerPool batchedConfig) $ \_ -> do
        let names = map mkSimple ["G1-1", "G1-2", "G1-3"]
        waitUntil 15_000 $ do
          completed <- readIORef completedRef
          pure $ all (`elem` completed) names
        seen <- readIORef seenRef
        let occurrences name = length (filter (name `elem`) seen)
        occurrences (mkSimple "G1-1") `shouldBe` 1
        occurrences (mkSimple "G1-2") `shouldSatisfy` (>= 2)
        occurrences (mkSimple "G1-3") `shouldSatisfy` (>= 2)

    it "retryAfter and releaseAfter park their jobs for the delay" $ \env -> do
      let batchHandler jobs cbs = for_ jobs $ \job ->
            if payload job == mkSimple "cb-retry-after"
              then retryAfter cbs job 3600 "slow down"
              else releaseAfter cbs job 3600
      Inserted retried <-
        runM env $
          HL.insertJob (setGroupKey (Just "cba") $ setBackoff (Just (constantBackoff 0)) $ defaultJob (mkSimple "cb-retry-after"))
      Inserted released <- runM env $ HL.insertJob (setGroupKey (Just "cba") $ defaultJob (mkSimple "cb-release-after"))
      config <- mkBatchedConfig 1 10 batchHandler
      before' <- getCurrentTime
      let fetch job = runM env (HL.getJobById @payload (primaryKey job))
          parkedPast job = maybe False (> addUTCTime 3500 before') (notVisibleUntil job)
          settled = do
            Just retriedRow <- fetch retried
            Just releasedRow <- fetch released
            pure
              (isNothing (claimedBy retriedRow) && isNothing (claimedBy releasedRow) && parkedPast retriedRow && parkedPast releasedRow)

      withAsync (runM env $ runWorkerPool config {pollInterval = 0.1}) $ \_ ->
        waitUntil 10_000 settled

      Just retriedRow <- fetch retried
      Just releasedRow <- fetch released
      (attempts retriedRow, lastError retriedRow) `shouldBe` (1, Just "slow down")
      (attempts releasedRow, lastError releasedRow) `shouldBe` (0, Nothing)

    it "throwReleaseAfterLease in single-job mode reprocesses without recording a failure" $ \env -> do
      callsRef <- newIORef (0 :: Int)
      config <- mkConfig $ \_job -> do
        call <- liftIO $ atomicModifyIORef' callsRef (\count -> (count + 1, count + 1))
        when (call == 1) throwReleaseAfterLease
      void $ runM env $ HL.insertJob (defaultJob (mkSimple "tn-single"))

      withAsync
        (runM env $ runWorkerPool config {workerCount = 1, pollInterval = 0.1, visibilityTimeout = 2, jobHeartbeatInterval = 1})
        $ \_ -> do
          waitUntil 15_000 $ (>= 2) <$> readIORef callsRef
          dlq <- dlqAll env
          filter (== mkSimple "tn-single") (map (storedPayload . DLQ.jobSnapshot) dlq) `shouldBe` []

    it "calls heartbeat for all jobs in batch" $ \env -> do
      heartbeatJobsRef <- newIORef []
      let hooks =
            defaultObservabilityHooks
              { onJobHeartbeat = \job _ ->
                  liftIO $ atomicModifyIORef' heartbeatJobsRef $ \jobs -> (primaryKey job : jobs, ())
              }
      let batchHandler jobs cbs = do
            liftIO $ threadDelay batchHeartbeatHandlerMicros
            traverse_ (ack cbs) jobs
      let jobs =
            [ setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-1")
            , setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-2")
            ]
      insertedJobs <- runM env $ mapMaybe insertedJob <$> HL.insertJobsBatch jobs
      let jobIds = map primaryKey insertedJobs
      config <- mkBatchedConfig 1 10 batchHandler
      let batchedConfig = config {observabilityHooks = hooks, pollInterval = 0.050, jobHeartbeatInterval = 1}
      threadDelay beforeStartMicros

      withAsync (runM env $ runWorkerPool batchedConfig) $ \_ -> do
        let countFor jid = length . filter (== jid) <$> readIORef heartbeatJobsRef
        waitUntil 10_000 $ do
          job1Count <- countFor (head jobIds)
          job2Count <- countFor (jobIds !! 1)
          pure (job1Count >= 2 && job2Count >= 2)
        job1Before <- countFor (head jobIds)
        job2Before <- countFor (jobIds !! 1)
        waitUntil 3_000 $ do
          job1After <- countFor (head jobIds)
          job2After <- countFor (jobIds !! 1)
          pure (job1After > job1Before && job2After > job2Before)

    it "a throw fails only the jobs not yet completed" $ \env -> do
      failuresRef <- newIORef ([] :: [Int64])
      successRef <- newIORef ([] :: [Int64])
      let hooks =
            defaultObservabilityHooks
              { onJobFailure = \job _ ->
                  liftIO $ atomicModifyIORef' failuresRef $ \seen -> (jobKey job : seen, ())
              , onJobSuccess = \job _ ->
                  liftIO $ atomicModifyIORef' successRef $ \seen -> (jobKey job : seen, ())
              }
      let batchHandler jobs cbs = do
            traverse_ (ack cbs) (take 2 (toList jobs))
            throwRetry "Third job failed"
      let jobs =
            [ setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-1")
            , setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-2")
            , setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-3")
            ]
      runM env $ traverse_ HL.insertJob jobs
      config <- mkBatchedConfig 1 10 batchHandler
      let batchedConfig = config {pollInterval = 0.050, observabilityHooks = hooks}
      threadDelay beforeStartMicros

      withAsync (runM env $ runWorkerPool batchedConfig) $ \_ -> do
        waitUntil 10_000 $ (== 1) . length <$> readIORef failuresRef
        failures <- readIORef failuresRef
        length failures `shouldBe` 1
        successes <- readIORef successRef
        length successes `shouldBe` 2

    it "completing every job in a batch removes them from the queue" $ \env -> do
      processedRef <- newIORef False
      let batchHandler jobs cbs = do
            traverse_ (ack cbs) jobs
            liftIO $ atomicModifyIORef' processedRef $ \_ -> (True, ())
      let jobs =
            [ setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-1")
            , setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-2")
            ]
      runM env $ traverse_ HL.insertJob jobs
      config <- mkBatchedConfig 1 10 batchHandler
      let batchedConfig = config {pollInterval = 0.050}
      threadDelay beforeStartMicros

      withAsync (runM env $ runWorkerPool batchedConfig) $ \_ -> do
        waitUntil 10_000 $ readIORef processedRef
        processed <- readIORef processedRef
        processed `shouldBe` True
        remainingJobs <- runM env (HL.claimNextVisibleJobs (type payload) 10 60)
        length remainingJobs `shouldBe` 0

    it "ackAll bulk-acks the batch and fires onJobSuccess for each" $ \env -> do
      successRef <- newIORef ([] :: [Int64])
      let hooks =
            defaultObservabilityHooks
              { onJobSuccess = \job _ -> liftIO $ atomicModifyIORef' successRef $ \seen -> (jobKey job : seen, ())
              }
      let batchHandler jobs cbs = ackAll cbs (toList jobs)
      let jobs =
            [ setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-1")
            , setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-2")
            , setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-3")
            ]
      runM env $ traverse_ HL.insertJob jobs
      config <- mkBatchedConfig 1 10 batchHandler
      let batchedConfig = config {pollInterval = 0.050, observabilityHooks = hooks}
      threadDelay beforeStartMicros

      withAsync (runM env $ runWorkerPool batchedConfig) $ \_ -> do
        waitUntil 10_000 $ (== 3) . length <$> readIORef successRef
        successes <- readIORef successRef
        length successes `shouldBe` 3
        runM env (Admin.countJobs (type payload)) `shouldReturn` 0

    it "deadLetter callback DLQs one job while the rest complete" $ \env -> do
      successRef <- newIORef ([] :: [payload])
      let hooks =
            defaultObservabilityHooks
              { onJobSuccess = \job _ -> liftIO $ atomicModifyIORef' successRef $ \seen -> (payload job : seen, ())
              }
      let batchHandler jobs cbs =
            traverse_
              (\job -> if payload job == mkSimple "fp-bad" then deadLetter cbs job "bad input" else ack cbs job)
              (toList jobs)
      let jobs =
            [ setGroupKey (Just "fp") $ defaultJob (mkSimple "fp-good1")
            , setGroupKey (Just "fp") $ defaultJob (mkSimple "fp-bad")
            , setGroupKey (Just "fp") $ defaultJob (mkSimple "fp-good2")
            ]
      runM env $ traverse_ HL.insertJob jobs
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync (runM env $ runWorkerPool config {pollInterval = 0.05, observabilityHooks = hooks}) $ \_ -> do
        waitUntil 10_000 $ (== 2) . length <$> readIORef successRef
        dlq <- dlqAll env
        filter (== mkSimple "fp-bad") (map (storedPayload . DLQ.jobSnapshot) dlq) `shouldBe` [mkSimple "fp-bad"]
        successes <- readIORef successRef
        successes `shouldMatchList` [mkSimple "fp-good1", mkSimple "fp-good2"]

    it "retry callback retries a job and DLQs it at its maxAttempts" $ \env -> do
      callsRef <- newIORef (0 :: Int)
      let batchHandler jobs cbs = do
            liftIO $ bumpRef callsRef
            traverse_ (\job -> retry cbs job "transient") (toList jobs)
      let jobs = [setMaxAttempts (Just 2) $ setGroupKey (Just "fr") $ defaultJob (mkSimple "fr-job")]
      runM env $ traverse_ HL.insertJob jobs
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync (runM env $ runWorkerPool config {pollInterval = 0.05}) $ \_ -> do
        waitUntil 15_000 $ do
          dlq <- dlqAll env
          pure (any ((== mkSimple "fr-job") . storedPayload . DLQ.jobSnapshot) dlq)
        dlq <- dlqAll env
        fmap (attempts . DLQ.jobSnapshot) (find ((== mkSimple "fr-job") . storedPayload . DLQ.jobSnapshot) dlq)
          `shouldBe` Just 2
        calls <- readIORef callsRef
        calls `shouldBe` 2

    it "deadLetterAll DLQs every job it names while the rest complete" $ \env -> do
      failureRef <- newIORef ([] :: [payload])
      let hooks =
            defaultObservabilityHooks
              { onJobFailedAndMovedToDLQ = \job _ -> liftIO $ atomicModifyIORef' failureRef $ \seen -> (payload job : seen, ())
              }
          isBad = (`elem` [mkSimple "fpa-bad1", mkSimple "fpa-bad2"]) . payload
          batchHandler jobs cbs = do
            let (bad, good) = partition isBad (toList jobs)
            deadLetterAll cbs bad "bad input"
            ackAll cbs good
      runM env $
        traverse_
          (\name -> HL.insertJob (setGroupKey (Just "fpa") $ defaultJob (mkSimple name)))
          ["fpa-good", "fpa-bad1", "fpa-bad2"]
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync (runM env $ runWorkerPool config {pollInterval = 0.05, observabilityHooks = hooks}) $ \_ ->
        waitUntil 10_000 $ (== 0) <$> runM env (Admin.countJobs (type payload))
      dlq <- dlqAll env
      map (storedPayload . DLQ.jobSnapshot) dlq `shouldMatchList` [mkSimple "fpa-bad1", mkSimple "fpa-bad2"]
      readIORef failureRef >>= (`shouldMatchList` [mkSimple "fpa-bad1", mkSimple "fpa-bad2"])

    it "retryAll retries every job and DLQs each at its maxAttempts" $ \env -> do
      callsRef <- newIORef (0 :: Int)
      let batchHandler jobs cbs = do
            liftIO $ bumpRef callsRef
            retryAll cbs (toList jobs) "transient"
      runM env $
        traverse_
          (\name -> HL.insertJob (setMaxAttempts (Just 2) $ setGroupKey (Just "fra") $ defaultJob (mkSimple name)))
          ["fra-1", "fra-2"]
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync (runM env $ runWorkerPool config {pollInterval = 0.05}) $ \_ ->
        waitUntil 15_000 $ (== 2) . length <$> dlqAll env
      dlq <- dlqAll env
      map (attempts . DLQ.jobSnapshot) dlq `shouldBe` [2, 2]
      readIORef callsRef `shouldReturn` 2

    it "release callback leaves a job to be reprocessed with no failure" $ \env -> do
      callsRef <- newIORef (0 :: Int)
      let batchHandler jobs cbs = do
            call <- liftIO $ atomicModifyIORef' callsRef (\count -> (count + 1, count + 1))
            if call == 1 then traverse_ (releaseAfterLease cbs) (toList jobs) else traverse_ (ack cbs) (toList jobs)
      let jobs = [setGroupKey (Just "nk") $ defaultJob (mkSimple "nk-job")]
      runM env $ traverse_ HL.insertJob jobs
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync
        (runM env $ runWorkerPool config {pollInterval = 0.1, visibilityTimeout = 2, jobHeartbeatInterval = 1})
        $ \_ -> do
          waitUntil 15_000 $ (>= 2) <$> readIORef callsRef
          dlq <- dlqAll env
          filter (== mkSimple "nk-job") (map (storedPayload . DLQ.jobSnapshot) dlq) `shouldBe` []

    it "release hands back the attempt the claim consumed" $ \env -> do
      callsRef <- newIORef (0 :: Int)
      seenAttemptsRef <- newIORef (Nothing :: Maybe Int)
      let batchHandler jobs cbs = do
            call <- liftIO $ atomicModifyIORef' callsRef (\count -> (count + 1, count + 1))
            let (firstJob :| _) = jobs
            if call == 1
              then traverse_ (releaseAfterLease cbs) (toList jobs)
              else do
                liftIO $ writeIORef seenAttemptsRef (Just (fromIntegral (attempts firstJob)))
                traverse_ (ack cbs) (toList jobs)
      let jobs = [setGroupKey (Just "nka") $ defaultJob (mkSimple "nk-attempts")]
      runM env $ traverse_ HL.insertJob jobs
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync
        (runM env $ runWorkerPool config {pollInterval = 0.1, visibilityTimeout = 2, jobHeartbeatInterval = 1})
        $ \_ -> do
          waitUntil 15_000 $ (>= 2) <$> readIORef callsRef
          -- The claim on call 1 set attempts to 1. The release gave that attempt
          -- back. The reclaim on call 2 sees attempts == 1 again.
          seen <- readIORef seenAttemptsRef
          seen `shouldBe` Just 1

    it "release does not fire onJobSuccess" $ \env -> do
      successRef <- newIORef ([] :: [Int64])
      callsRef <- newIORef (0 :: Int)
      let hooks =
            defaultObservabilityHooks
              { onJobSuccess = \job _ -> liftIO $ atomicModifyIORef' successRef $ \seen -> (jobKey job : seen, ())
              }
      let batchHandler jobs cbs = do
            call <- liftIO $ atomicModifyIORef' callsRef (\count -> (count + 1, count + 1))
            if call == 1 then traverse_ (releaseAfterLease cbs) (toList jobs) else traverse_ (ack cbs) (toList jobs)
      let jobs = [setGroupKey (Just "nks") $ defaultJob (mkSimple "nk-success")]
      runM env $ traverse_ HL.insertJob jobs
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync
        ( runM env $
            runWorkerPool config {pollInterval = 0.1, visibilityTimeout = 2, jobHeartbeatInterval = 1, observabilityHooks = hooks}
        )
        $ \_ -> do
          waitUntil 15_000 $ (>= 2) <$> readIORef callsRef
          threadDelay settleMicros
          successes <- readIORef successRef
          -- The release (call 1) fires no success hook. Only the ack (call 2) does.
          length successes `shouldBe` 1

    it "a released job leaves its batch siblings running past the next heartbeat" $ \env -> do
      successRef <- newIORef ([] :: [payload])
      callsRef <- newIORef (0 :: Int)
      let hooks =
            defaultObservabilityHooks
              { onJobSuccess = \job _ -> liftIO $ atomicModifyIORef' successRef $ \seen -> (payload job : seen, ())
              }
      let isReleased job = payload job == mkSimple "hb-released"
          batchHandler jobs cbs = do
            liftIO $ bumpRef callsRef
            traverse_ (releaseAfterLease cbs) (filter isReleased (toList jobs))
            -- Outlast a heartbeat tick. The tick reads the release's given-back attempt as a steal.
            liftIO $ threadDelay heartbeatTickMicros
            traverse_ (ack cbs) (filter (not . isReleased) (toList jobs))
      let jobs =
            [ setGroupKey (Just "hb") $ defaultJob (mkSimple "hb-released")
            , setGroupKey (Just "hb") $ defaultJob (mkSimple "hb-kept1")
            , setGroupKey (Just "hb") $ defaultJob (mkSimple "hb-kept2")
            ]
      runM env $ traverse_ HL.insertJob jobs
      config <- mkBatchedConfig 1 10 batchHandler
      let batchedConfig =
            config
              { pollInterval = 0.05
              , visibilityTimeout = 10
              , jobHeartbeatInterval = 0.5
              , observabilityHooks = hooks
              }

      withAsync (runM env $ runWorkerPool batchedConfig) $ \_ -> do
        waitUntil 15_000 $ (>= 2) . length <$> readIORef successRef
        successes <- readIORef successRef
        successes `shouldMatchList` [mkSimple "hb-kept1", mkSimple "hb-kept2"]
        -- One call finished the batch. A second means the heartbeat killed the first.
        readIORef callsRef `shouldReturn` 1

    it "keeps a bulk-acked batch successful across a heartbeat tick" $ \env -> do
      -- Window 1. ackAll deletes every row at once. A tick during the success
      -- hooks finds them gone.
      successRef <- newIORef ([] :: [payload])
      unavailableRef <- newIORef ([] :: [payload])
      let hooks =
            defaultObservabilityHooks
              { onJobSuccess = \job _ -> liftIO $ do
                  threadDelay slowSuccessHookMicros
                  atomicModifyIORef' successRef $ \seen -> (payload job : seen, ())
              , onJobUnavailable = \job _ ->
                  liftIO $ atomicModifyIORef' unavailableRef $ \seen -> (payload job : seen, ())
              }
          batchHandler jobs cbs = ackAll cbs (toList jobs)
      let jobs =
            [ setGroupKey (Just "hbg") $ defaultJob (mkSimple "hbg-1")
            , setGroupKey (Just "hbg") $ defaultJob (mkSimple "hbg-2")
            , setGroupKey (Just "hbg") $ defaultJob (mkSimple "hbg-3")
            ]
      runM env $ traverse_ HL.insertJob jobs
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync
        ( runM env $
            runWorkerPool
              config
                { pollInterval = 0.05
                , visibilityTimeout = 10
                , jobHeartbeatInterval = 0.2
                , observabilityHooks = hooks
                }
        )
        $ \_ -> do
          waitUntil 15_000 $ (>= 3) . length <$> readIORef successRef
          threadDelay settleMicros
          readIORef successRef >>= (`shouldMatchList` map mkSimple ["hbg-1", "hbg-2", "hbg-3"])
          readIORef unavailableRef `shouldReturn` []

    it "keeps an acked job successful when a sibling is force-cancelled" $ \env -> do
      -- Window 1b.
      successRef <- newIORef ([] :: [payload])
      unavailableRef <- newIORef ([] :: [payload])
      cancelledRef <- newIORef ([] :: [payload])
      ackedRef <- newIORef False
      let hooks =
            defaultObservabilityHooks
              { onJobSuccess = \job _ ->
                  liftIO $ atomicModifyIORef' successRef $ \seen -> (payload job : seen, ())
              , onJobUnavailable = \job _ ->
                  liftIO $ atomicModifyIORef' unavailableRef $ \seen -> (payload job : seen, ())
              , onJobCancelled = \job _ ->
                  liftIO $ atomicModifyIORef' cancelledRef $ \seen -> (payload job : seen, ())
              }
          batchHandler jobs cbs = do
            traverse_ (ack cbs) (find ((== mkSimple "fca-done") . payload) jobs)
            liftIO $ atomicModifyIORef' ackedRef (const (True, ()))
            liftIO $ threadDelay longHandlerMicros
      let jobs =
            [ setGroupKey (Just "fca") $ defaultJob (mkSimple "fca-done")
            , setGroupKey (Just "fca") $ defaultJob (mkSimple "fca-cancelled")
            ]
      runM env $ traverse_ HL.insertJob jobs
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync
        ( runM env $
            runWorkerPool
              config
                { pollInterval = 0.05
                , visibilityTimeout = 10
                , jobHeartbeatInterval = 0.2
                , observabilityHooks = hooks
                }
        )
        $ \_ -> do
          waitUntil 15_000 $ readIORef ackedRef
          remaining <- runM env $ Admin.listJobs (type payload) 100 0
          Just victim <- pure (find ((== mkSimple "fca-cancelled") . payload) remaining)
          void $ runM env (HL.forceCancelJob @payload (primaryKey victim))
          waitUntil 15_000 $ (== 1) . length <$> readIORef cancelledRef
          threadDelay settleMicros

      readIORef successRef >>= (`shouldBe` [mkSimple "fca-done"])
      readIORef cancelledRef >>= (`shouldBe` [mkSimple "fca-cancelled"])
      readIORef unavailableRef >>= (`shouldBe` [])

    it "keeps a retried job's failure its own when a sibling is force-cancelled" $ \env -> do
      -- Window 2b.
      retriedRef <- newIORef ([] :: [payload])
      unavailableRef <- newIORef ([] :: [payload])
      cancelledRef <- newIORef ([] :: [payload])
      failedRef <- newIORef False
      let hooks =
            defaultObservabilityHooks
              { onJobRetry = \job _ ->
                  liftIO $ atomicModifyIORef' retriedRef $ \seen -> (payload job : seen, ())
              , onJobUnavailable = \job _ ->
                  liftIO $ atomicModifyIORef' unavailableRef $ \seen -> (payload job : seen, ())
              , onJobCancelled = \job _ ->
                  liftIO $ atomicModifyIORef' cancelledRef $ \seen -> (payload job : seen, ())
              }
          batchHandler jobs cbs = do
            traverse_
              (\job -> retry cbs job "transient")
              (find ((== mkSimple "fcr-retried") . payload) jobs)
            liftIO $ atomicModifyIORef' failedRef (const (True, ()))
            liftIO $ threadDelay longHandlerMicros
      let jobs =
            [ -- Parks the retry past the test.
              setGroupKey (Just "fcr") $ setBackoff (Just (constantBackoff 60)) $ defaultJob (mkSimple "fcr-retried")
            , setGroupKey (Just "fcr") $ defaultJob (mkSimple "fcr-cancelled")
            ]
      runM env $ traverse_ HL.insertJob jobs
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync
        ( runM env $
            runWorkerPool
              config
                { pollInterval = 0.05
                , visibilityTimeout = 10
                , jobHeartbeatInterval = 0.2
                , observabilityHooks = hooks
                }
        )
        $ \_ -> do
          waitUntil 15_000 $ readIORef failedRef
          remaining <- runM env $ Admin.listJobs (type payload) 100 0
          Just victim <- pure (find ((== mkSimple "fcr-cancelled") . payload) remaining)
          void $ runM env (HL.forceCancelJob @payload (primaryKey victim))
          waitUntil 15_000 $ (== 1) . length <$> readIORef cancelledRef
          threadDelay settleMicros

      readIORef retriedRef >>= (`shouldBe` [mkSimple "fcr-retried"])
      readIORef cancelledRef >>= (`shouldBe` [mkSimple "fcr-cancelled"])
      -- The retry is written and recorded. The finalizer has nothing to re-settle.
      readIORef unavailableRef >>= (`shouldBe` [])

    it "reports a release the claim no longer covers" $ \env -> do
      unavailableRef <- newIORef ([] :: [payload])
      let hooks =
            defaultObservabilityHooks
              { onJobUnavailable = \job _ ->
                  liftIO $ atomicModifyIORef' unavailableRef $ \seen -> (payload job : seen, ())
              }
          batchHandler jobs cbs = do
            -- Lapse the lease and let the next claim take the token. The release then
            -- matches no row.
            traverse_ (void . HL.setVisibilityTimeout 0) (toList jobs)
            void (HL.claimNextVisibleJobs (type payload) 10 60)
            traverse_ (releaseAfterLease cbs) (toList jobs)
      let jobs = [setGroupKey (Just "nkg") $ defaultJob (mkSimple "nk-gone")]
      runM env $ traverse_ HL.insertJob jobs
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync
        ( runM env $
            runWorkerPool config {pollInterval = 0.1, visibilityTimeout = 10, jobHeartbeatInterval = 1, observabilityHooks = hooks}
        )
        $ \_ ->
          waitUntil 15_000 $ (mkSimple "nk-gone" `elem`) <$> readIORef unavailableRef

    it "a thrown JobGoneException skips retry and leaves the job to reprocess" $ \env -> do
      callsRef <- newIORef (0 :: Int)
      let batchHandler jobs cbs = do
            call <- liftIO $ atomicModifyIORef' callsRef (\count -> (count + 1, count + 1))
            if call == 1
              then throwJobGone "stolen mid-batch"
              else traverse_ (ack cbs) (toList jobs)
      let jobs = [setGroupKey (Just "st") $ defaultJob (mkSimple "stolen-job")]
      runM env $ traverse_ HL.insertJob jobs
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync
        (runM env $ runWorkerPool config {pollInterval = 0.1, visibilityTimeout = 2, jobHeartbeatInterval = 1})
        $ \_ -> do
          -- The steal skips retry. The job reprocesses and the second pass acks
          -- it. It never lands in the DLQ.
          waitUntil 15_000 $ (>= 2) <$> readIORef callsRef
          waitUntil 15_000 $ (== 0) <$> runM env (Admin.countJobs (type payload))
          dlq <- dlqAll env
          filter (== mkSimple "stolen-job") (map (storedPayload . DLQ.jobSnapshot) dlq) `shouldBe` []

    it "an outer rollback after ack reprocesses the job" $ \env -> do
      callsRef <- newIORef (0 :: Int)
      let batchHandler jobs cbs = do
            call <- liftIO $ atomicModifyIORef' callsRef (\count -> (count + 1, count + 1))
            if call == 1
              then withDbTransaction $ do
                traverse_ (ack cbs) (toList jobs)
                throwRetry "rolling back the ack"
              else traverse_ (ack cbs) (toList jobs)
      let jobs = [setMaxAttempts (Just 5) $ setGroupKey (Just "sp") $ defaultJob (mkSimple "sp-job")]
      runM env $ traverse_ HL.insertJob jobs
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync
        (runM env $ runWorkerPool config {pollInterval = 0.1, visibilityTimeout = 2, jobHeartbeatInterval = 1})
        $ \_ -> do
          waitUntil 15_000 $ (>= 2) <$> readIORef callsRef
          waitUntil 15_000 $ (== 0) <$> runM env (Admin.countJobs (type payload))

    it "reprocesses a rolled-back bulk ack and reports each savepoint release" $ \env -> do
      callsRef <- newIORef (0 :: Int)
      successesRef <- newIORef (0 :: Int)
      batchSizesRef <- newIORef ([] :: [Int])
      let hooks =
            defaultObservabilityHooks
              { onJobSuccess = \_ _ ->
                  liftIO $ bumpRef successesRef
              }
          batchHandler jobs cbs = do
            call <- liftIO $ atomicModifyIORef' callsRef (\count -> (count + 1, count + 1))
            liftIO $ atomicModifyIORef' batchSizesRef (\sizes -> (length jobs : sizes, ()))
            if call == 1
              then withDbTransaction $ do
                ackAllWith cbs [(job, Just ["rolled back"]) | job <- toList jobs]
                throwRetry "rolling back the batch"
              else ackAllWith cbs [(job, Just ["committed"]) | job <- toList jobs]
      let archivedJob name = setArchiveFor (Just dayRetention) $ setGroupKey (Just "sp-bulk") $ defaultJob (mkSimple name)
      runM env $ traverse_ (void . HL.insertJob . archivedJob) ["sp-bulk-1", "sp-bulk-2"]
      config <- mkBatchedConfig 1 2 batchHandler

      withAsync
        ( runM env $
            runWorkerPool
              config
                { pollInterval = 0.1
                , visibilityTimeout = 2
                , jobHeartbeatInterval = 1
                , observabilityHooks = hooks
                }
        )
        $ \_ -> do
          waitUntil 15_000 $ (>= 2) <$> readIORef callsRef
          waitUntil 15_000 $ (== 0) <$> runM env (Admin.countJobs (type payload))
          waitUntil 5_000 $ (>= 4) <$> readIORef successesRef

      arch <- archived env
      let resultFor name = Archive.archivedResult =<< find ((== mkSimple name) . payload . Archive.jobSnapshot) arch
      resultFor "sp-bulk-1" `shouldBe` Just (toJSON ["committed" :: Text])
      resultFor "sp-bulk-2" `shouldBe` Just (toJSON ["committed" :: Text])
      readIORef batchSizesRef `shouldReturn` [2, 2]
      readIORef successesRef `shouldReturn` 4

    it "cancelTree callback deletes the entire tree" $ \env -> do
      Right (root :| _) <-
        runM env
          $ HL.insertJobTree
          $ defaultJob (mkSimple "ct-root")
            <~~ (defaultJob (mkSimple "ct-c1") :| [defaultJob (mkSimple "ct-c2")])
      let rootId = primaryKey root
      let batchHandler jobs cbs = traverse_ (\job -> cancelTree cbs job "abort") (toList jobs)
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync (runM env $ runWorkerPool config {pollInterval = 0.05}) $ \_ ->
        waitUntil 10_000 $ do
          mJob <- runM env $ HL.getJobById @payload rootId
          pure (isNothing mJob)

    it "reports a sibling the batch's own cancelTree deleted as cancelled" $ \env -> do
      cancelledRef <- newIORef ([] :: [payload])
      unavailableRef <- newIORef ([] :: [payload])
      batchSizesRef <- newIORef ([] :: [Int])
      let hooks =
            defaultObservabilityHooks
              { onJobUnavailable = \job _ ->
                  liftIO $ atomicModifyIORef' unavailableRef $ \seen -> (payload job : seen, ())
              , onJobCancelled = \job _ ->
                  liftIO $ atomicModifyIORef' cancelledRef $ \seen -> (payload job : seen, ())
              }
          named name = find ((== mkSimple name) . payload)
          batchHandler jobs cbs = do
            liftIO $ atomicModifyIORef' batchSizesRef (\sizes -> (length jobs : sizes, ()))
            traverse_ (\job -> cancelTree cbs job "abort") (named "cts-c1" jobs)
            traverse_ (ack cbs) (named "cts-c2" jobs)
          child name = setGroupKey (Just "cts") $ defaultJob (mkSimple name)
      Right _ <-
        runM env
          $ HL.insertJobTree
          $ defaultJob (mkSimple "cts-root") <~~ (child "cts-c1" :| [child "cts-c2"])
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync (runM env $ runWorkerPool config {pollInterval = 0.05, observabilityHooks = hooks}) $ \_ ->
        waitUntil 10_000 $ do
          cancelled <- readIORef cancelledRef
          unavailable <- readIORef unavailableRef
          pure (length cancelled + length unavailable >= 2)

      readIORef batchSizesRef `shouldReturn` [2]
      readIORef unavailableRef `shouldReturn` []
      readIORef cancelledRef >>= (`shouldMatchList` [mkSimple "cts-c1", mkSimple "cts-c2"])

    it "reports a sibling a scoped tree cancel deleted as cancelled" $ \env -> do
      cancelledRef <- newIORef ([] :: [payload])
      unavailableRef <- newIORef ([] :: [payload])
      batchSizesRef <- newIORef ([] :: [Int])
      let hooks =
            defaultObservabilityHooks
              { onJobUnavailable = \job _ ->
                  liftIO $ atomicModifyIORef' unavailableRef $ \seen -> (payload job : seen, ())
              , onJobCancelled = \job _ ->
                  liftIO $ atomicModifyIORef' cancelledRef $ \seen -> (payload job : seen, ())
              }
          named name = find ((== mkSimple name) . payload)
          batchHandler jobs _cbs = do
            liftIO $ atomicModifyIORef' batchSizesRef (\sizes -> (length jobs : sizes, ()))
            throwScopedFailure (JobCancelTree (JobCancelTreeException "abort")) (map jobKey (toList (named "sts-c1" jobs)))
          child name = setGroupKey (Just "sts") $ defaultJob (mkSimple name)
      Right _ <-
        runM env
          $ HL.insertJobTree
          $ defaultJob (mkSimple "sts-root") <~~ (child "sts-c1" :| [child "sts-c2"])
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync (runM env $ runWorkerPool config {pollInterval = 0.05, observabilityHooks = hooks}) $ \_ ->
        waitUntil 10_000 $ do
          cancelled <- readIORef cancelledRef
          unavailable <- readIORef unavailableRef
          pure (length cancelled + length unavailable >= 2)

      readIORef batchSizesRef `shouldReturn` [2]
      readIORef unavailableRef `shouldReturn` []
      readIORef cancelledRef >>= (`shouldMatchList` [mkSimple "sts-c1", mkSimple "sts-c2"])

    it "cancelBranch callback deletes the job's branch" $ \env -> do
      Right (root :| _) <-
        runM env
          $ HL.insertJobTree
          $ defaultJob (mkSimple "cb-root")
            <~~ (defaultJob (mkSimple "cb-c1") :| [defaultJob (mkSimple "cb-c2")])
      let rootId = primaryKey root
      let batchHandler jobs cbs = traverse_ (\job -> cancelBranch cbs job "branch failed") (toList jobs)
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync (runM env $ runWorkerPool config {pollInterval = 0.05}) $ \_ ->
        waitUntil 10_000 $ do
          mJob <- runM env $ HL.getJobById @payload rootId
          pure (isNothing mJob)

    it "uncompleted jobs remain in the queue after the handler returns" $ \env -> do
      processedRef <- newIORef False
      let batchHandler jobs cbs = do
            ack cbs (head (toList jobs))
            liftIO $ atomicModifyIORef' processedRef $ \_ -> (True, ())
      let jobs =
            [ setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-1")
            , setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-2")
            ]
      runM env $ traverse_ HL.insertJob jobs
      config <- mkBatchedConfig 1 10 batchHandler
      let batchedConfig = config {pollInterval = 0.050}
      threadDelay beforeStartMicros

      withAsync (runM env $ runWorkerPool batchedConfig) $ \_ ->
        waitUntil 10_000 $ readIORef processedRef

      readIORef processedRef >>= (`shouldBe` True)
      runM env (Admin.countJobs (type payload)) `shouldReturn` 1

    it "ungrouped jobs are batched together (not as singletons)" $ \env -> do
      batchSizesRef <- newIORef []
      let batchHandler jobs cbs = do
            let batchSize = length jobs
            liftIO $ atomicModifyIORef' batchSizesRef $ \sizes -> (batchSize : sizes, ())
            traverse_ (ack cbs) jobs
      let jobs =
            [ defaultJob (mkSimple "Ungrouped-1")
            , defaultJob (mkSimple "Ungrouped-2")
            , defaultJob (mkSimple "Ungrouped-3")
            ]
      runM env $ traverse_ HL.insertJob jobs
      config <- mkBatchedConfig 3 10 batchHandler
      let batchedConfig = config {pollInterval = 0.050}
      threadDelay beforeStartMicros

      withAsync (runM env $ runWorkerPool batchedConfig) $ \_ -> do
        waitUntil 10_000 $ (== 1) . length <$> readIORef batchSizesRef
        batchSizes <- readIORef batchSizesRef
        length batchSizes `shouldBe` 1
        batchSizes `shouldMatchList` [3]

    it "mixed grouped and ungrouped jobs are batched correctly" $ \env -> do
      batchPayloadsRef <- newIORef []
      let batchHandler jobs cbs = do
            let payloads = map payload (toList jobs)
            liftIO $ atomicModifyIORef' batchPayloadsRef $ \batches -> (payloads : batches, ())
            traverse_ (ack cbs) jobs
      let jobs =
            [ setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-1")
            , setGroupKey (Just "g1") $ defaultJob (mkSimple "G1-2")
            , defaultJob (mkSimple "Ungrouped-1")
            , defaultJob (mkSimple "Ungrouped-2")
            , setGroupKey (Just "g2") $ defaultJob (mkSimple "G2-1")
            ]
      runM env $ traverse_ HL.insertJob jobs
      config <- mkBatchedConfig 4 10 batchHandler
      let batchedConfig = config {pollInterval = 0.050}
      threadDelay beforeStartMicros

      withAsync (runM env $ runWorkerPool batchedConfig) $ \_ -> do
        waitUntil 10_000 $ (== 3) . length <$> readIORef batchPayloadsRef
        batches <- readIORef batchPayloadsRef
        length batches `shouldBe` 3
        let batchSizes = map length batches
        batchSizes `shouldMatchList` [2, 2, 1]
        let g1Batch = filter (\batch -> mkSimple "G1-1" `elem` batch) batches
        length g1Batch `shouldBe` 1
        head g1Batch `shouldMatchList` [mkSimple "G1-1", mkSimple "G1-2"]

  describe "Spawned Children" $ do
    it "spawn suspends the job and wakes it once its children are done" $ \env -> do
      roundsRef <- newIORef ([] :: [Bool])
      let batchHandler jobs cbs = traverse_ each (toList jobs)
            where
              each job = do
                liftIO $ atomicModifyIORef' roundsRef (\rs -> (rs <> [isRollup job], ()))
                if isRollup job || payload job /= mkSimple "sp1-root"
                  then ack cbs job
                  else
                    spawn cbs job $
                      defaultJob (mkSimple "sp1-c1") :| [defaultJob (mkSimple "sp1-c2")]
      runM env $ void $ HL.insertJob (defaultJob (mkSimple "sp1-root"))
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync (runM env $ runWorkerPool config {pollInterval = 0.05}) $ \_ ->
        waitUntil 15_000 $ (== 0) <$> runM env (Admin.countJobs (type payload))
      rounds <- readIORef roundsRef
      length rounds `shouldBe` 4
      length (filter id rounds) `shouldBe` 1

    it "a spawn round hands back the attempt its claim consumed" $ \env -> do
      seenRef <- newIORef (Nothing :: Maybe Int32)
      failedRef <- newIORef False
      let batchHandler jobs cbs = traverse_ each (toList jobs)
            where
              each job
                | isRollup job = ack cbs job
                | payload job == mkSimple "sp2-child" = do
                    parent <- traverse (HL.getJobById @payload) (parentId job)
                    liftIO $ writeIORef seenRef (fmap attempts (join parent))
                    ack cbs job
                | otherwise = do
                    failedOnce <- liftIO $ atomicModifyIORef' failedRef (\done -> (True, done))
                    if failedOnce
                      then spawn cbs job (defaultJob (mkSimple "sp2-child") :| [])
                      else retry cbs job "sp2 first round"
      runM env
        $ void
        $ HL.insertJob (setMaxAttempts (Just 4) $ setBackoff (Just (constantBackoff 0)) $ defaultJob (mkSimple "sp2-root"))
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync (runM env $ runWorkerPool config {pollInterval = 0.05}) $ \_ ->
        waitUntil 15_000 $ (== 0) <$> runM env (Admin.countJobs (type payload))
      readIORef seenRef `shouldReturn` Just 1

    it "a finalizer round that spawns again unfolds a recursion" $ \env -> do
      seenRef <- newIORef ([] :: [Text])
      let chain = ["sp3-0", "sp3-1", "sp3-2", "sp3-3"]
          nameOf job = fromMaybe "?" (find (\name -> payload job == mkSimple name) chain)
          childOf name = lookup name (zip (drop 1 chain) chain)
          batchHandler jobs cbs = traverse_ each (toList jobs)
            where
              each job = do
                let name = nameOf job
                liftIO $ atomicModifyIORef' seenRef (\names -> (names <> [name], ()))
                case (isRollup job, childOf name) of
                  (False, Just kid) -> spawn cbs job (defaultJob (mkSimple kid) :| [])
                  _ -> ack cbs job
      runM env $ void $ HL.insertJob (defaultJob (mkSimple "sp3-3"))
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync (runM env $ runWorkerPool config {pollInterval = 0.05}) $ \_ ->
        waitUntil 20_000 $ (== 0) <$> runM env (Admin.countJobs (type payload))
      seen <- readIORef seenRef
      seen `shouldBe` ["sp3-3", "sp3-2", "sp3-1", "sp3-0", "sp3-1", "sp3-2", "sp3-3"]

    it "drains a group whose head spawns children into it" $ \env -> do
      let inGroup = setGroupKey (Just "spg")
          batchHandler jobs cbs = traverse_ each (toList jobs)
            where
              each job
                | isRollup job || payload job /= mkSimple "sp5-head" = ack cbs job
                | otherwise =
                    spawn cbs job $
                      inGroup (defaultJob (mkSimple "sp5-c1")) :| [inGroup (defaultJob (mkSimple "sp5-c2"))]
      runM env $
        traverse_
          (void . HL.insertJob . inGroup . defaultJob . mkSimple)
          ["sp5-head", "sp5-sib1", "sp5-sib2"]
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync (runM env $ runWorkerPool config {pollInterval = 0.05}) $ \_ -> do
        waitUntil 20_000 $ (== 0) <$> runM env (Admin.countJobs (type payload))
        runM env $ void $ HL.insertJob (inGroup (defaultJob (mkSimple "sp5-after")))
        waitUntil 20_000 $ (== 0) <$> runM env (Admin.countJobs (type payload))

    it "a release after a spawn hands back nothing further" $ \env -> do
      seenRef <- newIORef (Nothing :: Maybe Int32)
      failedRef <- newIORef False
      let batchHandler jobs cbs = traverse_ each (toList jobs)
            where
              each job
                | isRollup job = ack cbs job
                | payload job == mkSimple "sp7-child" = do
                    parent <- traverse (HL.getJobById @payload) (parentId job)
                    liftIO $ writeIORef seenRef (fmap attempts (join parent))
                    ack cbs job
                | otherwise = do
                    failedOnce <- liftIO $ atomicModifyIORef' failedRef (\done -> (True, done))
                    if failedOnce
                      then do
                        spawn cbs job (defaultJob (mkSimple "sp7-child") :| [])
                        releaseAfterLease cbs job
                      else retry cbs job "sp7 first round"
      runM env
        $ void
        $ HL.insertJob (setMaxAttempts (Just 4) $ setBackoff (Just (constantBackoff 0)) $ defaultJob (mkSimple "sp7-root"))
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync (runM env $ runWorkerPool config {pollInterval = 0.05}) $ \_ ->
        waitUntil 15_000 $ (== 0) <$> runM env (Admin.countJobs (type payload))
      readIORef seenRef `shouldReturn` Just 1

    it "a spawned child in the DLQ still wakes the finalizer" $ \env -> do
      finalizedRef <- newIORef False
      let batchHandler jobs cbs = traverse_ each (toList jobs)
            where
              each job
                | isRollup job = ack cbs job >> liftIO (writeIORef finalizedRef True)
                | payload job == mkSimple "sp4-child" = deadLetter cbs job "child gave up"
                | otherwise = spawn cbs job (defaultJob (mkSimple "sp4-child") :| [])
      runM env $ void $ HL.insertJob (setMaxAttempts (Just 2) $ defaultJob (mkSimple "sp4-root"))
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync (runM env $ runWorkerPool config {pollInterval = 0.05}) $ \_ ->
        waitUntil 15_000 $ readIORef finalizedRef
      dlq <- dlqAll env
      map (storedPayload . DLQ.jobSnapshot) dlq `shouldBe` [mkSimple "sp4-child"]

    it "a DLQ move reads the rollup state the spawn wrote, not the claim's" $ \env -> do
      spawnedRef <- newIORef (Nothing :: Maybe Int64)
      let batchHandler jobs cbs = traverse_ each (toList jobs)
            where
              each job
                | isRollup job = ack cbs job
                | payload job == mkSimple "sp16-child" = do
                    parent <- liftIO (readIORef spawnedRef)
                    for_ parent $ \pid -> void (HL.moveToDLQ @payload "operator pulled the tree" =<< needJob (JobId pid))
                    ack cbs job
                | otherwise = do
                    liftIO $ writeIORef spawnedRef (Just (jobKey job))
                    spawn cbs job (defaultJob (mkSimple "sp16-child") :| [])
              needJob pid = do
                found <- HL.getJobById @payload pid
                maybe (error "sp16 parent vanished") pure found
      runM env $ void $ HL.insertJob (setMaxAttempts (Just 5) $ defaultJob (mkSimple "sp16-root"))
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync (runM env $ runWorkerPool config {pollInterval = 0.05}) $ \_ ->
        waitUntil 20_000 $ (== 0) <$> runM env (Admin.countJobs (type payload))
      dlq <- dlqAll env
      map (storedPayload . DLQ.jobSnapshot) dlq
        `shouldMatchList` [mkSimple "sp16-root", mkSimple "sp16-child"]
      runM env $ void $ Admin.deleteDLQJobsBatch @payload (map DLQ.dlqPrimaryKey dlq)

    it "a permanent failure after a spawn leaves the finalizer standing" $ \env -> do
      roundsRef <- newIORef (0 :: Int)
      let batchHandler jobs cbs = traverse_ each (toList jobs)
            where
              each job
                | isRollup job = liftIO (bumpRef roundsRef) >> ack cbs job
                | payload job == mkSimple "sp8-child" = ack cbs job
                | otherwise = do
                    spawn cbs job (defaultJob (mkSimple "sp8-child") :| [])
                    deadLetter cbs job "the handler changed its mind"
      runM env $ void $ HL.insertJob (setMaxAttempts (Just 5) $ defaultJob (mkSimple "sp8-root"))
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync (runM env $ runWorkerPool config {pollInterval = 0.05}) $ \_ ->
        waitUntil 20_000 $ (== 0) <$> runM env (Admin.countJobs (type payload))
      readIORef roundsRef `shouldReturn` 1
      dlq <- dlqAll env
      map (storedPayload . DLQ.jobSnapshot) dlq `shouldBe` []

    it "an ack or a second spawn after a spawn is ignored" $ \env -> do
      roundsRef <- newIORef (0 :: Int)
      let batchHandler jobs cbs = traverse_ each (toList jobs)
            where
              each job
                | isRollup job = liftIO (bumpRef roundsRef) >> ack cbs job
                | payload job == mkSimple "sp11-child" = ack cbs job
                | otherwise = do
                    spawn cbs job (defaultJob (mkSimple "sp11-child") :| [])
                    spawn cbs job (defaultJob (mkSimple "sp11-extra") :| [])
                    ack cbs job
      runM env $ void $ HL.insertJob (setMaxAttempts (Just 5) $ defaultJob (mkSimple "sp11-root"))
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync (runM env $ runWorkerPool config {pollInterval = 0.05}) $ \_ ->
        waitUntil 20_000 $ (== 0) <$> runM env (Admin.countJobs (type payload))
      readIORef roundsRef `shouldReturn` 1

    it "a dedup conflict on one child commits nothing and spares its batch siblings" $ \env -> do
      siblingRef <- newIORef ([] :: [Int32])
      later <- addUTCTime 3600 <$> getCurrentTime
      let inGroup = setGroupKey (Just "sp12g")
          taken =
            setNotVisibleUntil (Just later)
              . setDedupKey (Just (IgnoreDuplicate "sp12-key"))
              $ defaultJob (mkSimple "sp12-c2")
          kids =
            defaultJob (mkSimple "sp12-c1")
              :| [setDedupKey (Just (IgnoreDuplicate "sp12-key")) (defaultJob (mkSimple "sp12-c2"))]
          batchHandler jobs cbs = traverse_ each (toList jobs)
            where
              each job
                | isRollup job = ack cbs job
                | payload job == mkSimple "sp12-sib" = do
                    liftIO $ atomicModifyIORef' siblingRef (\seen -> (seen <> [attempts job], ()))
                    ack cbs job
                | otherwise = spawn cbs job kids
      runM env $ do
        void $ HL.insertJob taken
        void $ HL.insertJob (setMaxAttempts (Just 1) $ inGroup $ defaultJob (mkSimple "sp12-spawner"))
        void $ HL.insertJob (setMaxAttempts (Just 2) $ inGroup $ defaultJob (mkSimple "sp12-sib"))
      config <- mkBatchedConfig 1 2 batchHandler

      let settled = do
            dlq <- dlqAll env
            jobs <- runM env (Admin.listJobs (type payload) 10 0)
            pure (not (null dlq) && all (isNothing . claimedBy) [job | job <- jobs, payload job == mkSimple "sp12-sib"])
      dlq <-
        withAsync (runM env $ runWorkerPool config {pollInterval = 0.05}) $ \_ -> do
          waitUntil 20_000 settled
          dlqAll env
      map (storedPayload . DLQ.jobSnapshot) dlq `shouldBe` [mkSimple "sp12-spawner"]
      remaining <- runM env (Admin.listJobs (type payload) 10 0)
      let byName name = [job | job <- remaining, payload job == mkSimple name]
      map attempts (byName "sp12-sib") `shouldBe` [0]
      byName "sp12-c1" `shouldBe` []
      map payload remaining `shouldMatchList` [mkSimple "sp12-c2", mkSimple "sp12-sib"]
      readIORef siblingRef `shouldReturn` []
      runM env $ void $ HL.cancelJobsBatch @payload (map primaryKey remaining)

    it "a later round does not see an earlier round's dead-lettered child" $ \env -> do
      sizesRef <- newIORef ([] :: [Int])
      roundKindsRef <- newIORef ([] :: [[Either Text (ResultOf m payload)]])
      let batchHandler jobs cbs = traverse_ each (toList jobs)
            where
              each job
                | payload job == mkSimple "sp13-c1" = deadLetter cbs job "c1 gave up"
                | payload job == mkSimple "sp13-c2" = ackWith cbs job (Just ["c2 done"])
                | isRollup job = do
                    (seen, _) <- childResults job
                    liftIO $ atomicModifyIORef' roundKindsRef (\ks -> (ks <> [Map.elems seen], ()))
                    rounds <-
                      liftIO $ atomicModifyIORef' sizesRef (\sizes -> (sizes <> [Map.size seen], sizes))
                    if null rounds
                      then spawn cbs job (defaultJob (mkSimple "sp13-c2") :| [])
                      else ack cbs job
                | otherwise = spawn cbs job (defaultJob (mkSimple "sp13-c1") :| [])
      runM env $ void $ HL.insertJob (setMaxAttempts (Just 5) $ defaultJob (mkSimple "sp13-root"))
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync (runM env $ runWorkerPool config {pollInterval = 0.05}) $ \_ ->
        waitUntil 20_000 $ (== 0) <$> runM env (Admin.countJobs (type payload))
      readIORef sizesRef `shouldReturn` [1, 1]
      rounds <- readIORef roundKindsRef
      rounds `shouldBe` [[Left "c1 gave up"], [Right (Just ["c2 done"])]]

    it "cancelJob refuses a job that spawned children" $ \env -> do
      spawnedRef <- newIORef (Nothing :: Maybe Int64)
      cancelledRef <- newIORef (Nothing :: Maybe Int64)
      let batchHandler jobs cbs = traverse_ each (toList jobs)
            where
              each job
                | isRollup job = ack cbs job
                | payload job == mkSimple "sp14-child" = do
                    parent <- liftIO (readIORef spawnedRef)
                    for_ parent $ \pid -> do
                      refused <- HL.cancelJob @payload (JobId pid)
                      liftIO (writeIORef cancelledRef (Just refused))
                    ack cbs job
                | otherwise = do
                    liftIO $ writeIORef spawnedRef (Just (jobKey job))
                    spawn cbs job (defaultJob (mkSimple "sp14-child") :| [])
      runM env $ void $ HL.insertJob (setMaxAttempts (Just 5) $ defaultJob (mkSimple "sp14-root"))
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync (runM env $ runWorkerPool config {pollInterval = 0.05}) $ \_ ->
        waitUntil 20_000 $ (== 0) <$> runM env (Admin.countJobs (type payload))
      readIORef cancelledRef `shouldReturn` Just 0

    it "a replace-dedup insert does not move a child out of its tree" $ \env -> do
      let child = setDedupKey (Just (ReplaceDuplicate "sp15-key")) (defaultJob (mkSimple "sp15-child"))
      inserted <-
        runM env $
          HL.insertJobTree (defaultJob (mkSimple "sp15-root") <~~ (child :| []))
      childId <- case inserted of
        Right (_ :| [kid]) -> pure (primaryKey kid)
        other -> expectationFailure ("unexpected tree insert: " <> show (fmap (fmap primaryKey) other)) >> pure (JobId 0)
      runM env $ void $ HL.insertJob (setDedupKey (Just (ReplaceDuplicate "sp15-key")) (defaultJob (mkSimple "sp15-thief")))
      stillMine <- runM env (HL.getJobById @payload childId)
      fmap parentId stillMine `shouldSatisfy` maybe False isJust
      for_ (stillMine >>= parentId) $ \rootId -> runM env $ void $ HL.cancelJobCascade @payload rootId
      runM env (Admin.countJobs (type payload)) `shouldReturn` 0

    it "a bulk ack after a spawn stores no result" $ \env -> do
      seenRef <- newIORef (Nothing :: Maybe [Either Text (ResultOf m payload)])
      let batchHandler jobs cbs = traverse_ each (toList jobs)
            where
              each job
                | payload job == mkSimple "sp17-root" = do
                    (seen, _) <- childResults job
                    liftIO $ writeIORef seenRef (Just (Map.elems seen))
                    ack cbs job
                | payload job == mkSimple "sp17-mid" =
                    if isRollup job
                      then ack cbs job
                      else do
                        spawn cbs job (defaultJob (mkSimple "sp17-leaf") :| [])
                        ackAllWith cbs [(job, Just ["premature"])]
                | otherwise = ack cbs job
      runM env
        $ void
        $ HL.insertJobTree
        $ setMaxAttempts (Just 5) (defaultJob (mkSimple "sp17-root"))
          <~~ (setMaxAttempts (Just 5) (defaultJob (mkSimple "sp17-mid")) :| [])
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync (runM env $ runWorkerPool config {pollInterval = 0.05}) $ \_ ->
        waitUntil 20_000 $ (== 0) <$> runM env (Admin.countJobs (type payload))
      readIORef seenRef `shouldReturn` Just []

    it "a DLQ move racing a spawn commit takes the new children with it" $ \env -> do
      spawnHeld <- newEmptyMVar
      runM env $ void $ HL.insertJob (setMaxAttempts (Just 5) (defaultJob (mkSimple "sp18-root")))
      claimed <- runM env (HL.claimNextVisibleJobs (type payload) 1 60)
      let job = head claimed
      concurrently_
        ( runM env $ withDbTransaction $ do
            void $ HL.spawnChildren job (defaultJob (mkSimple "sp18-child") :| [])
            liftIO $ putMVar spawnHeld ()
            liftIO $ threadDelay spawnHoldMicros
        )
        ( takeMVar spawnHeld
            >> void (runM env (HL.moveToDLQ "operator pulled the tree" job))
        )
      dlq <- dlqAll env
      map (storedPayload . DLQ.jobSnapshot) dlq
        `shouldMatchList` [mkSimple "sp18-root", mkSimple "sp18-child"]
      runM env (Admin.countJobs (type payload)) `shouldReturn` 0
      runM env $ void $ Admin.deleteDLQJobsBatch @payload (map DLQ.dlqPrimaryKey dlq)

    it "refuses a spawn on a job this worker no longer holds" $ \env -> do
      runM env $ void $ HL.insertJob (setMaxAttempts (Just 5) (defaultJob (mkSimple "sp19-root")))
      claimed <- runM env (HL.claimNextVisibleJobs (type payload) 1 60)
      let job = head claimed
      runM env $ withDbTransaction $ do
        void $ HL.spawnChildren job (defaultJob (mkSimple "sp19-child") :| [])
        void $ HL.ackJob job
      suspended <- runM env (HL.getJobById @payload (primaryKey job))
      late <-
        traverse (\held -> try (runM env (void (HL.spawnChildren held (defaultJob (mkSimple "sp19-late") :| []))))) suspended
      case late of
        Just (Left (JobGoneException _ ids)) -> ids `shouldBe` [jobKey job]
        _ -> expectationFailure "a spawn on a suspended job was not refused as gone"
      runM env $ void $ HL.cancelJobCascade @payload (primaryKey job)
      runM env (Admin.countJobs (type payload)) `shouldReturn` 0

    it "a scoped failure naming no job of the batch fails the batch" $ \env -> do
      let stranger = 0
          batchHandler _jobs _cbs =
            liftIO $ throwScopedFailure (JobDeadLetter (JobDeadLetterException "names another batch")) [stranger]
      runM env $ void $ HL.insertJob (setMaxAttempts (Just 1) $ defaultJob (mkSimple "sp20-root"))
      config <- mkBatchedConfig 1 10 batchHandler

      dlq <-
        withAsync (runM env $ runWorkerPool config {pollInterval = 0.05}) $ \_ -> do
          waitUntil 20_000 $ not . null <$> dlqAll env
          dlqAll env
      map (storedPayload . DLQ.jobSnapshot) dlq `shouldBe` [mkSimple "sp20-root"]
      runM env $ void $ Admin.deleteDLQJobsBatch @payload (map DLQ.dlqPrimaryKey dlq)

    it "children of one spawn that share a dedup key collapse into one" $ \env -> do
      childrenRef <- newIORef (0 :: Int)
      let kids =
            setDedupKey (Just (IgnoreDuplicate "sp21-key")) (defaultJob (mkSimple "sp21-c1"))
              :| [setDedupKey (Just (IgnoreDuplicate "sp21-key")) (defaultJob (mkSimple "sp21-c2"))]
          batchHandler jobs cbs = traverse_ each (toList jobs)
            where
              each job
                | isRollup job = ack cbs job
                | payload job == mkSimple "sp21-root" = spawn cbs job kids
                | otherwise = liftIO (bumpRef childrenRef) >> ack cbs job
      runM env $ void $ HL.insertJob (setMaxAttempts (Just 2) $ defaultJob (mkSimple "sp21-root"))
      config <- mkBatchedConfig 1 10 batchHandler

      withAsync (runM env $ runWorkerPool config {pollInterval = 0.05}) $ \_ ->
        waitUntil 20_000 $ (== 0) <$> runM env (Admin.countJobs (type payload))
      readIORef childrenRef `shouldReturn` 1
      dlq <- dlqAll env
      map (storedPayload . DLQ.jobSnapshot) dlq `shouldBe` []

    it "refuses a second spawn on a job whose round is uncommitted" $ \env -> do
      runM env $ void $ HL.insertJob (setMaxAttempts (Just 5) (defaultJob (mkSimple "sp22-root")))
      claimed <- runM env (HL.claimNextVisibleJobs (type payload) 1 60)
      let job = head claimed
      again <-
        try $ runM env $ withDbTransaction $ do
          void $ HL.spawnChildren job (defaultJob (mkSimple "sp22-first") :| [])
          void $ HL.spawnChildren job (defaultJob (mkSimple "sp22-second") :| [])
      case again of
        Left (JobScopedFailure (JobRetry _) ids) -> ids `shouldBe` [jobKey job]
        _ -> expectationFailure "a second spawn before the ack was not refused"
      runM env (Admin.countJobs (type payload)) `shouldReturn` 1
      runM env $ void $ HL.cancelJobCascade @payload (primaryKey job)
      runM env (Admin.countJobs (type payload)) `shouldReturn` 0

  describe "Tree and Branch Cancel" $ do
    it "throwCancelTree deletes the entire tree (not DLQ'd)" $ \env -> do
      runM env
        $ void
        $ HL.insertJobTree
        $ JT.rollup
          (defaultJob (mkSimple "tc-root"))
          ( JT.rollup
              (defaultJob (mkSimple "tc-mid"))
              (JT.leaf (defaultJob (mkSimple "tc-leaf1")) :| [JT.leaf (defaultJob (mkSimple "tc-leaf2"))])
              :| []
          )
      config <- mkConfig $ \job ->
        when (payload job == mkSimple "tc-leaf1") $ liftIO (throwCancelTree "abort everything")

      withAsync (runM env $ runWorkerPool config {workerCount = 1, pollInterval = 0.1}) $ \_ ->
        waitUntil 10_000 $ null <$> runM env (Admin.listJobs (type payload) 100 0)

      let treePayloads =
            [ mkSimple "tc-root"
            , mkSimple "tc-mid"
            , mkSimple "tc-leaf1"
            , mkSimple "tc-leaf2"
            ]
      jobs <- runM env $ Admin.listJobs (type payload) 100 0
      traverse_ (\treePayload -> map payload jobs `shouldNotContain` [treePayload]) treePayloads
      dlqJobs <- dlqAll env
      traverse_ (\treePayload -> map (storedPayload . DLQ.jobSnapshot) dlqJobs `shouldNotContain` [treePayload]) treePayloads

    it "reports each job of a force-cancelled batch exactly once" $ \env -> do
      cancelledRef <- newIORef ([] :: [Int64])
      startedRef <- newIORef (0 :: Int)
      let hooks =
            defaultObservabilityHooks
              { onJobCancelled = \job _ ->
                  liftIO $ atomicModifyIORef' cancelledRef (\seen -> (jobKey job : seen, ()))
              }
          handler jobs _cbs = do
            liftIO $ atomicWriteIORef startedRef $! length jobs
            liftIO $ threadDelay longHandlerMicros
      Right (parent :| children) <-
        runM env
          $ HL.insertJobTree
          $ JT.rollup
            (defaultJob (mkSimple "fc-parent"))
            (JT.leaf (defaultJob (mkSimple "fc-1")) :| [JT.leaf (defaultJob (mkSimple "fc-2"))])
      config <- mkBatchedConfig 1 10 handler

      withAsync
        (runM env $ runWorkerPool config {pollInterval = 0.1, jobHeartbeatInterval = 0.2, observabilityHooks = hooks})
        $ \_ -> do
          waitUntil 10_000 $ (== 2) <$> readIORef startedRef
          void $ runM env (HL.forceCancelJob @payload (primaryKey parent))
          waitUntil 10_000 $ (== 2) . length <$> readIORef cancelledRef
          threadDelay settleMicros

      cancelled <- readIORef cancelledRef
      cancelled `shouldMatchList` map jobKey children

    it "throwCancelBranch deletes branch but resumes grandparent" $ \env -> do
      rootProcessedRef <- newIORef False
      runM env
        $ void
        $ HL.insertJobTree
        $ JT.rollup
          (defaultJob (mkSimple "bc-root"))
          ( JT.rollup
              (defaultJob (mkSimple "bc-mid"))
              (JT.leaf (defaultJob (mkSimple "bc-leaf1")) :| [JT.leaf (defaultJob (mkSimple "bc-leaf2"))])
              :| []
          )
      config <- mkConfig $ \job ->
        if payload job == mkSimple "bc-leaf1"
          then liftIO (throwCancelBranch "abort this branch")
          else when (payload job == mkSimple "bc-root") $
            liftIO $
              atomicModifyIORef' rootProcessedRef $
                \_ -> (True, ())

      withAsync (runM env $ runWorkerPool config {workerCount = 1, pollInterval = 0.1}) $ \_ ->
        waitUntil 10_000 $ readIORef rootProcessedRef

      readIORef rootProcessedRef `shouldReturn` True
      dlqJobs <- dlqAll env
      let allPayloads = [mkSimple "bc-root", mkSimple "bc-mid", mkSimple "bc-leaf1", mkSimple "bc-leaf2"]
      traverse_ (\treePayload -> map (storedPayload . DLQ.jobSnapshot) dlqJobs `shouldNotContain` [treePayload]) allPayloads
  where
    mkConfig :: (JobRead payload -> m ()) -> IO (WorkerConfig m payload)
    mkConfig action = transactionalWorkerConfig 10 (\job -> action job >> pure (Nothing :: Maybe [Text]))
    archived :: env -> IO [Archive.ArchiveJob payload]
    archived env = runM env (Admin.listArchiveJobs (type payload) 100 0)
    archivedNamed :: env -> Text -> IO (Maybe (Archive.ArchiveJob payload))
    archivedNamed env name = find ((== mkSimple name) . payload . Archive.jobSnapshot) <$> archived env
    dlqAll :: env -> IO [DLQ.DLQJob payload]
    dlqAll env = runM env (Admin.listDLQJobs (type payload) 100 0)
    mkBatchedConfig
      :: Int
      -> Int
      -> (NonEmpty (JobRead payload) -> BatchCallbacks m payload (ResultOf m payload) -> m ())
      -> IO (WorkerConfig m payload)
    mkBatchedConfig = batchedWorkerConfig

-- | Env-owned LISTEN hub suite. A poll-only test runs jobs with the listener removed.
-- The queue under test declares @()@ as its result type.
-- The queue table needs notify triggers and 'mkEnv' must give an env with a shared listener.
-- It terminates other connections on the database whose LISTEN query names the schema.
listenerSpec
  :: forall payload m env
   . ( QueueOperation m payload
     , ResultOf m payload ~ ()
     )
  => TestBackend payload m env
  -> Spec
listenerSpec TestBackend {schema, connStr, mkSimple, mkEnv, pollOnly, runM} =
  describe "listener" $ do
    before mkEnv $ do
      it "wakes the dispatcher on NOTIFY under a high poll interval" $ \env -> do
        ref <- newIORef (0 :: Int)
        config :: WorkerConfig m payload <- runM env $ transactionalWorkerConfig 1 (bumping ref)
        let workerConfig = config {workerCount = 1, pollInterval = 300}
        withAsync (runM env $ runWorkerPool workerConfig) $ \_ -> do
          threadDelay listenerStartMicros
          runM env $ void $ HL.insertJob $ setGroupKey (Just "g1") $ defaultJob (mkSimple "notify")
          waitUntil 5_000 $ (== 1) <$> readIORef ref
          readIORef ref >>= (`shouldBe` 1)

      it "re-subscribes after a reconnect under a high poll interval" $ \env -> do
        ref <- newIORef (0 :: Int)
        config :: WorkerConfig m payload <- runM env $ transactionalWorkerConfig 1 (bumping ref)
        let workerConfig = config {workerCount = 1, pollInterval = 300}
        withAsync (runM env $ runWorkerPool workerConfig) $ \_ -> do
          threadDelay listenerStartMicros
          terminateBackendsMatching connStr ("LISTEN%" <> schema <> "%")
          threadDelay reconnectMicros
          runM env $ void $ HL.insertJob $ setGroupKey (Just "g1") $ defaultJob (mkSimple "after-reconnect")
          waitUntil 8_000 $ (== 1) <$> readIORef ref
          readIORef ref >>= (`shouldBe` 1)

      it "shares one listener connection across registrants on the same env" $ \env ->
        withSharedListener (runM env getListener) $ \listener -> do
          let chanA = TE.encodeUtf8 (schema <> "_dedup_a")
              chanB = TE.encodeUtf8 (schema <> "_dedup_b")
          Listen.withChannels listener quietHubLog [(chanA, ignoreNotif)] $ \readyA ->
            Listen.withChannels listener quietHubLog [(chanB, ignoreNotif)] $ \readyB -> do
              waitUntil 5_000 (atomically readyA)
              waitUntil 5_000 (atomically readyB)
              listenerConnectionCount connStr schema >>= (`shouldBe` 1)

      it "keeps a shared channel live after an overlapping registrant leaves" $ \env ->
        withSharedListener (runM env getListener) $ \listener -> do
          ref <- newIORef (0 :: Int)
          let sharedName = schema <> "_shrink_shared"
              extraName = schema <> "_shrink_extra"
              sharedChan = TE.encodeUtf8 sharedName
              extraChan = TE.encodeUtf8 extraName
          Listen.withChannels listener quietHubLog [(sharedChan, bumpNotif ref)] $ \readyOuter -> do
            waitUntil 5_000 (atomically readyOuter)
            -- The inner registrant adds an extra channel, then leaves, shrinking the
            -- desired set back to the shared channel and issuing an UNLISTEN.
            Listen.withChannels listener quietHubLog [(sharedChan, ignoreNotif), (extraChan, ignoreNotif)] $ \readyInner ->
              waitUntil 5_000 (atomically readyInner)
            notifyChannel connStr sharedName
            waitUntil 5_000 $ (== 1) <$> readIORef ref
            readIORef ref >>= (`shouldBe` 1)

      it "isolates a throwing channel handler from the others" $ \env ->
        withSharedListener (runM env getListener) $ \listener -> do
          good <- newIORef (0 :: Int)
          warned <- newIORef (0 :: Int)
          let hubLog = quietHubLog {Listen.hubWarn = \_ -> bumpRef warned}
              goodName = schema <> "_iso_good"
              badName = schema <> "_iso_bad"
              handlers =
                [ (TE.encodeUtf8 badName, \_ -> ioError (userError "boom"))
                , (TE.encodeUtf8 goodName, bumpNotif good)
                ]
          Listen.withChannels listener hubLog handlers $ \ready -> do
            waitUntil 5_000 (atomically ready)
            notifyChannel connStr badName
            waitUntil 5_000 $ (== 1) <$> readIORef warned
            notifyChannel connStr goodName
            waitUntil 5_000 $ (== 1) <$> readIORef good
            readIORef good >>= (`shouldBe` 1)

      it "keeps the hub running when a handler or its logger throws AsyncCancelled" $ \env ->
        withSharedListener (runM env getListener) $ \listener -> do
          good <- newIORef (0 :: Int)
          warned <- newIORef (0 :: Int)
          let cancelled = E.throwIO AsyncCancelled
              hubLog = quietHubLog {Listen.hubWarn = \_ -> bumpRef warned >> cancelled}
              goodName = schema <> "_cancelled_good"
              badName = schema <> "_cancelled_bad"
              lateName = schema <> "_cancelled_late"
              handlers =
                [ (TE.encodeUtf8 badName, const cancelled)
                , (TE.encodeUtf8 goodName, bumpNotif good)
                ]
          Listen.withChannels listener hubLog handlers $ \ready -> do
            waitUntil 5_000 (atomically ready)
            notifyChannel connStr badName
            waitUntil 5_000 $ (== 1) <$> readIORef warned
            notifyChannel connStr goodName
            waitUntil 5_000 $ (== 1) <$> readIORef good
            Listen.withChannels listener quietHubLog [(TE.encodeUtf8 lateName, ignoreNotif)] $ \lateReady ->
              waitUntil 5_000 (atomically lateReady)

    before (pollOnly <$> mkEnv) $
      it "processes jobs poll-only when the listener is disabled" $ \env -> do
        ref <- newIORef (0 :: Int)
        config :: WorkerConfig m payload <- runM env $ transactionalWorkerConfig 1 (bumping ref)
        let workerConfig = config {workerCount = 1, pollInterval = 0.2}
        withAsync (runM env $ runWorkerPool workerConfig) $ \_ -> do
          runM env $ void $ HL.insertJob $ setGroupKey (Just "g1") $ defaultJob (mkSimple "poll")
          waitUntil 10_000 $ (== 1) <$> readIORef ref
          readIORef ref >>= (`shouldBe` 1)

-- | Run against the env's shared listener, failing when the env is poll-only.
withSharedListener :: IO (Maybe Listen.Listener) -> (Listen.Listener -> IO ()) -> IO ()
withSharedListener getShared continue =
  getShared >>= maybe (expectationFailure "expected a shared listener, got poll-only") continue

-- | Channel handler that ignores the notification.
ignoreNotif :: Listen.Notification -> IO ()
ignoreNotif = const (pure ())

-- | Channel handler that bumps a counter.
bumpNotif :: IORef Int -> Listen.Notification -> IO ()
bumpNotif ref = const (bumpRef ref)

-- | Job action that bumps a counter.
bumping :: (MonadIO m) => IORef Int -> JobRead p -> m ()
bumping ref _job = liftIO (bumpRef ref)

-- | Env-owned LISTEN hub suite for two queues sharing one env, one worker pool per
-- queue. Checks that a shared hub wakes each pool for its own queue only. The backend's queue is
-- queue A. Queue A gets its notify trigger from 'Arbiter.Test.Setup.setupOnce' with
-- notify on. Queue B gets its notify trigger from 'Arbiter.Test.Setup.addQueueTable'
-- with notify on. 'mkFreshEnv' must give an env with a listener.
multiQueueListenerSpec
  :: forall payloadA payloadB m env
   . ( QueueOperation m payloadA
     , QueueOperation m payloadB
     , ResultOf m payloadA ~ ()
     , ResultOf m payloadB ~ ()
     )
  => TestBackend payloadA m env
  -> Text
  -- ^ Queue B table name, also its LISTEN channel prefix.
  -> (Text -> payloadB)
  -- ^ Construct a queue B payload.
  -> Spec
multiQueueListenerSpec TestBackend {table = tableA, connStr, mkSimple = mkPayloadA, mkFreshEnv, destroyEnv, runM} tableB mkPayloadB =
  around (bracket mkFreshEnv destroyEnv) $
    describe "multi-queue listener" $ do
      it "wakes each pool only for its own queue's jobs under a high poll interval" $ \env -> do
        refA <- newIORef (0 :: Int)
        refB <- newIORef (0 :: Int)
        cfgA :: WorkerConfig m payloadA <-
          runM env $ transactionalWorkerConfig 1 (bumping refA :: JobRead payloadA -> m ())
        cfgB :: WorkerConfig m payloadB <-
          runM env $ transactionalWorkerConfig 1 (bumping refB :: JobRead payloadB -> m ())
        let poolA = cfgA {workerCount = 1, pollInterval = 300}
            poolB = cfgB {workerCount = 1, pollInterval = 300}
        withAsync (runM env $ runWorkerPool poolA) $ \_ ->
          withAsync (runM env $ runWorkerPool poolB) $ \_ -> do
            threadDelay listenerStartMicros
            runM env $ void $ HL.insertJob (defaultJob (mkPayloadA "a1"))
            waitUntil 5_000 $ (== 1) <$> readIORef refA
            threadDelay strayWakeMicros
            readIORef refB >>= (`shouldBe` 0)

            runM env $ void $ HL.insertJob (defaultJob (mkPayloadB "b1"))
            waitUntil 5_000 $ (== 1) <$> readIORef refB
            threadDelay strayWakeMicros
            readIORef refA >>= (`shouldBe` 1)

      it "routes a NOTIFY only to the owning queue's channel handler" $ \env ->
        withSharedListener (runM env getListener) $ \listener -> do
          refA <- newIORef (0 :: Int)
          refB <- newIORef (0 :: Int)
          let chanA = TE.encodeUtf8 (Schema.notificationChannelForTable tableA)
              chanB = TE.encodeUtf8 (Schema.notificationChannelForTable tableB)
              handlers =
                [ (chanA, bumpNotif refA)
                , (chanB, bumpNotif refB)
                ]
          Listen.withChannels listener quietHubLog handlers $ \ready -> do
            waitUntil 5_000 (atomically ready)
            notifyChannel connStr (Schema.notificationChannelForTable tableA)
            waitUntil 5_000 $ (== 1) <$> readIORef refA
            threadDelay strayWakeMicros
            readIORef refA >>= (`shouldBe` 1)
            readIORef refB >>= (`shouldBe` 0)

-- | Issue a raw @NOTIFY@ on a channel over a throwaway connection.
notifyChannel :: ByteString -> Text -> IO ()
notifyChannel connStr chan =
  withConn connStr $ \conn ->
    void $ PG.execute conn "NOTIFY ?" (Only (Identifier chan))
