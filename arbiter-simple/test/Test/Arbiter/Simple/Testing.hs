{-# LANGUAGE DeriveAnyClass #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeFamilies #-}

-- | Outcome handlers, run through the queue drain of "Arbiter.Worker.Testing".
module Test.Arbiter.Simple.Testing (spec) where

import Arbiter.Core.Admin qualified as Admin
import Arbiter.Core.Exceptions (throwDeadLetter)
import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.Archive qualified as Archive
import Arbiter.Core.Job.Schema (jobQueueTable)
import Arbiter.Core.Job.Types
  ( JobRead
  , ObservabilityHooks (..)
  , attempts
  , dayRetention
  , defaultJob
  , defaultObservabilityHooks
  , isRollup
  , lastError
  , payload
  , primaryKey
  , setArchiveFor
  , setMaxAttempts
  , setNotVisibleUntil
  )
import Arbiter.Core.MonadArbiter (executeStatement)
import Arbiter.Core.QueuePayload (QueuePayload)
import Arbiter.Core.QueueRegistry (JobPayloadRegistry (..), QueueWithResult, registrySchema)
import Arbiter.Core.Sql.Query (raw)
import Arbiter.Test.Setup (cleanupData, cleanupOnce, createPoolOf, setupOnce, withConn)
import Arbiter.Worker.Config
  ( BatchCallbacks (..)
  , Outcome (..)
  , OutcomeHandler
  , WorkerConfig (..)
  , batchedWorkerConfig
  , transactionalWorkerConfig
  , workerConfig
  )
import Arbiter.Worker.Logger (silentLogConfig)
import Arbiter.Worker.Testing (Settled (..), drainQueue, enqueuedJobs)
import Control.Monad (void, when)
import Control.Monad.IO.Class (liftIO)
import Data.Aeson (FromJSON, ToJSON, toJSON)
import Data.Bifunctor (first)
import Data.ByteString (ByteString)
import Data.Foldable (for_, toList, traverse_)
import Data.List.NonEmpty (NonEmpty (..))
import Data.Maybe (isJust)
import Data.Pool (withResource)
import Data.Text (Text)
import Data.Text qualified as T
import Data.Time (UTCTime (..), addUTCTime, diffUTCTime, fromGregorian, getCurrentTime, nominalDay)
import Database.PostgreSQL.Simple qualified as PG
import GHC.Generics (Generic)
import System.IO.Unsafe (unsafePerformIO)
import Test.Hspec (Spec, beforeAll, it, shouldBe, shouldMatchList, shouldSatisfy)
import UnliftIO (IORef, bracket, newEmptyMVar, newIORef, putMVar, readIORef, takeMVar, withAsync, writeIORef)
import UnliftIO.Concurrent (threadDelay)

import Arbiter.Simple (SimpleDb, createSimpleEnv, destroySimpleEnv, runSimpleDb)
import Arbiter.Simple qualified as ArbS

data Task
  = Finish Text
  | FailOnce
  | FailLater
  | Reject
  | ThrowReject
  | GiveBack
  | EnqueueMore
  | CommitWrite
  | CommitThrow
  | CommitSql
  | CommitSqlThrow
  | CommitRefused
  | CommitStolen
  | SpawnStolen
  | SpawnOne Task
  | StopTree
  | StopBranch
  deriving stock (Eq, Generic, Show)
  deriving anyclass (FromJSON, QueuePayload, ToJSON)

type TaskRegistry =
  Registry
    "arbiter_testing_test"
    '[QueueWithResult "testing_tasks" Task Text]

type TaskDb = SimpleDb TaskRegistry IO

testSchema :: Text
testSchema = registrySchema TaskRegistry

taskTable :: Text
taskTable = "testing_tasks"

runTask :: OutcomeHandler TaskDb Task
runTask job = case payload job of
  Finish label -> pure (Done label)
  FailOnce -> pure (Retry "try again")
  FailLater -> pure (RetryAfter 90 "busy")
  Reject -> pure (DeadLetter "bad input")
  ThrowReject -> throwDeadLetter "threw"
  GiveBack -> pure (ReleaseAfter nominalDay)
  EnqueueMore -> Done "enqueued" <$ HL.insertJob (defaultJob (Finish "more"))
  CommitWrite -> pure (Commit ("written" <$ write))
  CommitThrow -> pure (Commit (write *> throwDeadLetter "write failed"))
  SpawnOne task
    | isRollup job -> pure (Done "child finished")
    | otherwise -> pure (Spawn (defaultJob task :| []))
  StopTree -> pure (CancelTree "stop")
  StopBranch -> pure (CancelBranch "stop")
  SpawnStolen -> Spawn (child :| []) <$ moveClaim job
  CommitSql -> pure (Commit ("logged" <$ writeLog))
  CommitSqlThrow -> pure (Commit (writeLog *> throwDeadLetter "log failed"))
  CommitRefused -> pure (Commit ("refused" <$ (writeLog *> writeLog)))
  CommitStolen -> Commit ("stolen" <$ write) <$ moveClaim job
  where
    child = defaultJob (Finish "child")
    write = HL.insertJob (setNotVisibleUntil (Just farFuture) (defaultJob (Finish "write")))
    farFuture = UTCTime (fromGregorian 2100 1 1) 0

-- | Insert a row with the application's own SQL, on the transaction's connection.
writeLog :: TaskDb ()
writeLog = ArbS.withConn $ \conn ->
  void . liftIO $ PG.execute_ conn "INSERT INTO arbiter_testing_test.task_log DEFAULT VALUES"

-- | Create the log table afresh, with the given column.
createLog :: PG.Query -> TaskDb ()
createLog column = ArbS.withConn $ \conn -> void . liftIO $ do
  void $ PG.execute_ conn "DROP TABLE IF EXISTS arbiter_testing_test.task_log"
  PG.execute_ conn ("CREATE TABLE arbiter_testing_test.task_log (" <> column <> ")")

-- | Expect this number of log rows.
logged :: Int -> TaskDb ()
logged expected = do
  rows <- ArbS.withConn $ \conn -> liftIO $ PG.query_ conn "SELECT count(*) FROM arbiter_testing_test.task_log"
  liftIO $ rows `shouldBe` [PG.Only expected]

-- | Expect these payloads in the queue, oldest first.
leaves :: [Task] -> TaskDb ()
leaves expected = enqueuedJobs Task >>= liftIO . (`shouldBe` expected) . map payload

-- | A result that keeps the CPU busy for two seconds, then sets the flag. A blocking
-- wait would be interruptible under a mask.
slowResult :: IORef Bool -> JobRead Task -> Text
slowResult finished job = unsafePerformIO $ do
  start <- getCurrentTime
  let spin = do
        now <- getCurrentTime
        when (diffUTCTime now start < 2) spin
  spin
  T.pack (show (primaryKey job)) <$ writeIORef finished True

-- | Move a job's claim token, as another worker's claim does.
moveClaim :: JobRead Task -> TaskDb ()
moveClaim job =
  void . executeStatement . raw $
    "UPDATE "
      <> jobQueueTable testSchema taskTable
      <> " SET claim_seq = claim_seq + 1 WHERE id = "
      <> T.pack (show (primaryKey job))

spec :: ByteString -> Spec
spec connStr =
  beforeAll (setupOnce connStr testSchema taskTable False) $ do
    it "settles each outcome" $ withTasks $ do
      traverse_
        (HL.insertJob . defaultJob)
        [Finish "a", FailLater, Reject, ThrowReject]
      drained <- drain
      liftIO $
        drained
          `shouldBe` [ (Finish "a", Completed)
                     , (FailLater, Retrying 90)
                     , (Reject, DeadLettered "bad input")
                     , (ThrowReject, DeadLettered "threw")
                     ]
      leaves [FailLater]

    it "stores a Done result on the archive entry" $ withTasks $ do
      void $ HL.insertJob (setArchiveFor (Just dayRetention) (defaultJob (Finish "kept")))
      void drain
      archived <- Admin.listArchiveJobs Task 10 0
      liftIO $ map Archive.archivedResult archived `shouldBe` [Just (toJSON ("kept" :: Text))]

    for_ settlingModes $ \(mode, configFor) ->
      it ("retries a job whose unstored result throws, through " <> mode) $ withTasks $ do
        void $ HL.insertJob (defaultJob (Finish "bad"))
        config <- configFor (\job -> error ("bad result for " <> show (payload job)))
        drained <- drainQueue config {logConfig = silentLogConfig}
        liftIO $ [payload job | (job, Retrying _) <- drained] `shouldBe` [Finish "bad"]
        leaves [Finish "bad"]

    it "interrupts a slow Done result at maxJobDuration" $ withTasks $ do
      void $ HL.insertJob (setArchiveFor (Just dayRetention) (defaultJob (Finish "slow")))
      finished <- newIORef False
      config <- workerConfig 1 (pure . Done . slowResult finished)
      drained <- drainQueue config {logConfig = silentLogConfig, maxJobDuration = Just 0.5}
      liftIO $ [payload job | (job, Retrying _) <- drained] `shouldBe` [Finish "slow"]
      readIORef finished >>= liftIO . (`shouldBe` False)

    it "starts a drained job's lease after the wait for a pool connection" $ do
      cleanupOnce connStr testSchema taskTable
      pool <- createPoolOf 1 connStr
      env <- ArbS.disableListener <$> ArbS.createSimpleEnvWithPool TaskRegistry pool
      void $ runSimpleDb env (HL.insertJob (defaultJob (Finish "waited")))
      config <- workerConfig 1 runTask
      held <- newEmptyMVar
      let holder = withResource pool $ \_ -> putMVar held () >> threadDelay 1_500_000
          shortLease = config {logConfig = silentLogConfig, visibilityTimeout = 1, jobHeartbeatInterval = 0.5}
      drained <- withAsync holder $ \_ -> takeMVar held >> runSimpleDb env (drainQueue shortLease)
      map (first payload) drained `shouldBe` [(Finish "waited", Completed)]
      destroySimpleEnv env

    it "commits a Commit's writes with the ack" $ withTasks $ do
      void $ HL.insertJob (setArchiveFor (Just dayRetention) (defaultJob CommitWrite))
      drained <- drain
      liftIO $ drained `shouldBe` [(CommitWrite, Completed)]
      leaves [Finish "write"]
      archived <- Admin.listArchiveJobs Task 10 0
      liftIO $ map Archive.archivedResult archived `shouldBe` [Just (toJSON ("written" :: Text))]

    it "rolls back a Commit's writes when its action throws" $ withTasks $ do
      void $ HL.insertJob (defaultJob CommitThrow)
      drained <- drain
      liftIO $ drained `shouldBe` [(CommitThrow, DeadLettered "write failed")]
      leaves []

    it "commits or rolls back SQL that a Commit runs through withConn" $ withTasks $ do
      createLog "id BIGSERIAL"
      traverse_ (HL.insertJob . defaultJob) [CommitSql, CommitSqlThrow]
      drained <- drain
      liftIO $ drained `shouldBe` [(CommitSql, Completed), (CommitSqlThrow, DeadLettered "log failed")]
      logged 1

    it "retries a Commit whose transaction fails to commit" $ withTasks $ do
      createLog "id INT DEFAULT 1 UNIQUE DEFERRABLE INITIALLY DEFERRED"
      void $ HL.insertJob (defaultJob CommitRefused)
      drained <- drain
      liftIO $ map fst drained `shouldBe` [CommitRefused]
      liftIO $
        map snd drained `shouldSatisfy` \case
          [Retrying _] -> True
          _ -> False
      left <- enqueuedJobs Task
      liftIO $ map (isJust . lastError) left `shouldBe` [True]

    it "keeps a Commit when its success hook runs SQL that fails" $ withTasks $ do
      createLog "id BIGSERIAL"
      void $ HL.insertJob (defaultJob CommitSql)
      config <- workerConfig 1 runTask
      let failingHook = defaultObservabilityHooks {onJobSuccess = \_ _ -> void (executeStatement (raw "SELECT no_such_column"))}
      void $ drainQueue config {logConfig = silentLogConfig, observabilityHooks = failingHook}
      leaves []
      logged 1

    it "rolls back and retries a Commit that maxJobDuration interrupts" $ withTasks $ do
      createLog "id BIGSERIAL"
      wrote <- newIORef False
      void $ HL.insertJob (defaultJob CommitSql)
      config <- workerConfig 1 $ \(_ :: JobRead Task) ->
        pure (Commit ("slow" <$ (writeLog *> writeIORef wrote True *> threadDelay 10_000_000)))
      drained <- drainQueue config {logConfig = silentLogConfig, maxJobDuration = Just 0.5}
      liftIO $ [() | (_, Retrying _) <- drained] `shouldBe` [()]
      readIORef wrote >>= liftIO . (`shouldBe` True)
      left <- enqueuedJobs Task
      liftIO $ map (\job -> (payload job, attempts job)) left `shouldBe` [(CommitSql, 1)]
      logged 0

    it "rolls back a Commit's writes when the claim is lost" $ withTasks $ do
      void $ HL.insertJob (defaultJob CommitStolen)
      drained <- drain
      liftIO $ drained `shouldBe` []
      leaves [CommitStolen]

    it "runs a job again after the children it spawns" $ withTasks $ do
      let parent = SpawnOne (Finish "child")
      void $ HL.insertJob (defaultJob parent)
      drained <- drain
      liftIO $ drained `shouldBe` [(parent, Spawned), (Finish "child", Completed), (parent, Completed)]
      leaves []

    for_ spawningModes $ \(mode, config) ->
      it ("reports a job that spawns children through " <> mode) $ withTasks $ do
        let parent = SpawnOne (Finish "child")
        void $ HL.insertJob (defaultJob parent)
        drained <- config >>= \cfg -> drainQueue cfg {logConfig = silentLogConfig}
        liftIO $
          [(payload job, settled) | (job, settled) <- drained]
            `shouldBe` [(parent, Spawned), (Finish "child", Completed), (parent, Completed)]

    it "spawns no children when the claim is lost" $ withTasks $ do
      void $ HL.insertJob (defaultJob SpawnStolen)
      drained <- drain
      liftIO $ drained `shouldBe` []
      leaves [SpawnStolen]

    it "deletes the whole tree on CancelTree" $ withTasks $ do
      let middle = SpawnOne StopTree
          root = SpawnOne middle
      void $ HL.insertJob (defaultJob root)
      drained <- drain
      liftIO $ drained `shouldBe` [(root, Spawned), (middle, Spawned), (StopTree, Cancelled "stop")]
      leaves []

    it "deletes the parent's branch on CancelBranch and runs the root again" $ withTasks $ do
      let middle = SpawnOne StopBranch
          root = SpawnOne middle
      void $ HL.insertJob (defaultJob root)
      drained <- drain
      liftIO $
        drained
          `shouldBe` [(root, Spawned), (middle, Spawned), (StopBranch, Cancelled "stop"), (root, Completed)]
      leaves []

    it "moves a Retry on the last attempt to the DLQ" $ withTasks $ do
      void $ HL.insertJob (setMaxAttempts (Just 1) (defaultJob FailOnce))
      drained <- drain
      liftIO $ drained `shouldBe` [(FailOnce, DeadLettered "try again")]

    it "gives a released job its attempt back" $ withTasks $ do
      void $ HL.insertJob (defaultJob GiveBack)
      drained <- drain
      liftIO $ drained `shouldBe` []
      left <- enqueuedJobs Task
      liftIO $ map attempts left `shouldBe` [0]

    it "drains the jobs a handler enqueues" $ withTasks $ do
      void $ HL.insertJob (defaultJob EnqueueMore)
      drained <- drain
      liftIO $ drained `shouldBe` [(EnqueueMore, Completed), (Finish "more", Completed)]

    it "leaves a scheduled job until it is promoted" $ withTasks $ do
      later <- addUTCTime nominalDay <$> liftIO getCurrentTime
      void $ HL.insertJob (setNotVisibleUntil (Just later) (defaultJob (Finish "later")))
      early <- drain
      liftIO $ early `shouldBe` []
      queued <- enqueuedJobs Task
      liftIO $ map payload queued `shouldMatchList` [Finish "later"]
      traverse_ (HL.promoteJob @Task . primaryKey) queued
      drained <- drain
      liftIO $ drained `shouldBe` [(Finish "later", Completed)]
      leaves []
  where
    spawningModes :: [(String, TaskDb (WorkerConfig TaskDb Task))]
    spawningModes =
      [ ("spawnChildren", transactionalWorkerConfig 1 (\_conn job -> "" <$ for_ (childOf job) (HL.spawnChildren job)))
      ,
        ( "the spawn callback"
        , batchedWorkerConfig 1 1 (\jobs cbs -> for_ jobs (\job -> maybe (ack cbs job) (spawn cbs job) (childOf job)))
        )
      ]
    childOf job = case payload job of
      SpawnOne task | not (isRollup job) -> Just (defaultJob task :| [])
      _ -> Nothing
    settlingModes :: [(String, (JobRead Task -> Text) -> TaskDb (WorkerConfig TaskDb Task))]
    settlingModes =
      [ ("Done", \result -> workerConfig 1 (pure . Done . result))
      , ("Commit", \result -> workerConfig 1 (pure . Commit . pure . result))
      , ("a transactional handler", \result -> transactionalWorkerConfig 1 (\_conn -> pure . result))
      ,
        ( "ackWith"
        , \result -> batchedWorkerConfig 1 1 (\jobs callbacks -> for_ jobs (\job -> ackWith callbacks job (result job)))
        )
      ,
        ( "ackAllWith"
        , \result -> batchedWorkerConfig 1 1 (\jobs callbacks -> ackAllWith callbacks [(job, result job) | job <- toList jobs])
        )
      ]

    withTasks :: TaskDb a -> IO a
    withTasks body = do
      withConn connStr (cleanupData testSchema taskTable)
      bracket (createSimpleEnv TaskRegistry connStr) destroySimpleEnv (`runSimpleDb` body)

    drain = do
      config <- workerConfig 1 runTask
      map (first payload) <$> drainQueue config {logConfig = silentLogConfig}
