{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeFamilies #-}
{-# OPTIONS_GHC -Wno-x-partial -Wno-incomplete-uni-patterns #-}

-- | Parameterized operations test suite, instantiated for each 'MonadArbiter' backend.
module Arbiter.Test.Operations
  ( operationsSpec
  ) where

import Arbiter.Core.Admin qualified as Admin
import Arbiter.Core.Backoff (Jitter (NoJitter), constantBackoff, exponentialBackoff, linearBackoff, withJitter)
import Arbiter.Core.Codec (Col (..), col, jobRowCodec, pval)
import Arbiter.Core.DedupWindows (arbiterDedupWindowsTable)
import Arbiter.Core.Exceptions (InternalException (..), JobGoneException (..), ParsingException (..))
import Arbiter.Core.HighLevel (SetVisibilityResult (..))
import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.Archive (archivePrimaryKey)
import Arbiter.Core.Job.Archive qualified as Archive
import Arbiter.Core.Job.DLQ qualified as DLQ
import Arbiter.Core.Job.Id (DLQId (..))
import Arbiter.Core.Job.Insert (InsertResult (..), SkipReason (..), insertedJob)
import Arbiter.Core.Job.Schema qualified as Schema
import Arbiter.Core.Job.Types
import Arbiter.Core.JobResult (EncodeJobResult)
import Arbiter.Core.JobTree ((<~~))
import Arbiter.Core.JobTree qualified as JT
import Arbiter.Core.MonadArbiter (MonadArbiter, RegistryOf, ResultOf, getSchema, withDbTransaction)
import Arbiter.Core.MonadArbiter qualified as MA
import Arbiter.Core.Operations qualified as Ops
import Arbiter.Core.QueueRegistry (TableForPayload)
import Arbiter.Core.Sql.Claim qualified as Claim
import Arbiter.Core.Sql.DLQ qualified as Tmpl
import Arbiter.Core.Sql.Groups qualified as GroupsTmpl
import Arbiter.Core.Sql.Query (Piece (..), Query (..), mkQuery)
import Arbiter.Core.Sql.Tree qualified as TreeTmpl
import Control.Concurrent (threadDelay)
import Control.Concurrent.MVar (newEmptyMVar, putMVar, takeMVar)
import Control.Monad (void, when)
import Control.Monad.IO.Class (liftIO)
import Data.Aeson qualified as Aeson
import Data.Aeson.Key qualified as Key
import Data.ByteString (ByteString)
import Data.Foldable (for_, traverse_)
import Data.Int (Int32, Int64)
import Data.List (find, genericLength, nub, sort)
import Data.List.NonEmpty (NonEmpty (..))
import Data.List.NonEmpty qualified as NE
import Data.Map.Strict qualified as Map
import Data.Maybe (isJust, listToMaybe, mapMaybe)
import Data.Text (Text)
import Data.Text qualified as T
import Data.Time (addUTCTime, getCurrentTime)
import Data.Traversable (for)
import Data.UUID.Types qualified as UUID
import GHC.TypeLits (KnownSymbol)
import System.Timeout (timeout)
import Test.Hspec
import UnliftIO (withRunInIO)
import UnliftIO.Async (concurrently, wait, withAsync)
import UnliftIO.Exception (finally, throwIO, try, tryAny)

import Arbiter.Test.Concurrency (findDuplicates)
import Arbiter.Test.Ids (jobKey, storedPayload)
import Arbiter.Test.Poll (waitUntil)
import Arbiter.Test.Setup (execQuery, execStatement, execute_, truncateToMicros, withConn)

-- | Past a 0.5 s lease.
pastHalfSecondLeaseMicros :: Int
pastHalfSecondLeaseMicros = 600_000

-- | Past a 1 s lease.
pastLeaseMicros :: Int
pastLeaseMicros = 1_100_000

-- | Shorter than the half-second statement it interrupts.
interruptMicros :: Int
interruptMicros = 100_000

-- | An id that no job row has.
absentJobId :: Int64
absentJobId = 999_999

-- | Build a test suite for the given 'MonadArbiter' runner.
-- Build the schema with 'Arbiter.Test.Setup.setupOnce' and empty it before each test with 'Arbiter.Test.Setup.cleanupData'.
operationsSpec
  :: forall payload m env
   . ( EncodeJobResult (ResultOf m payload)
     , Eq payload
     , HL.QueueOperation m payload
     , Show payload
     )
  => ByteString
  -- ^ PostgreSQL connection string
  -> (Text -> payload)
  -- ^ Constructor for a test payload. Its 'Arbiter.Core.QueuePayload.jobKinds' must give a label.
  -> (Text -> ResultOf m payload)
  -- ^ Constructor for the queue's declared handler result
  -> (forall a. env -> m a -> IO a)
  -- ^ Runner for monad actions
  -> SpecWith env
operationsSpec connStr mkMessage mkResult runM = do
  -- Test helpers
  let claimJobs env count = runM env (HL.claimNextVisibleJobs (type payload) count 60) :: IO [JobRead payload]
      claimJobsAs env count worker = runM env (HL.claimNextVisibleJobsAs (type payload) count 60 worker) :: IO [JobRead payload]
      getJob env jobId = runM env (HL.getJobById @payload jobId)
      assertSuspended env jobId = do
        Just job <- getJob env jobId
        suspended job `shouldBe` True
      assertNotSuspended env jobId = do
        Just job <- getJob env jobId
        suspended job `shouldBe` False
      assertGone env jobId = do
        fetched <- getJob env jobId
        fetched `shouldBe` Nothing
      dlqAll env = runM env (Admin.listDLQJobs (type payload) 10 0) :: IO [DLQ.DLQJob payload]
      dlqNamed name = find ((== mkMessage name) . storedPayload . DLQ.jobSnapshot)
      claimedFor job = find ((== primaryKey job) . primaryKey)
      deleteCancelledAs env owner jobs =
        runM env $ do
          schemaName <- getSchema
          Ops.deleteCancelledJobs schemaName (HL.queueTable (type payload) m) (Ops.HeldBy owner jobs)
      sweepCancelled env jobIds =
        runM env $ do
          schemaName <- getSchema
          Ops.deleteCancelledJobs schemaName (HL.queueTable (type payload) m) (Ops.LapsedOnly jobIds)
      groupsTable = do
        schemaName <- getSchema
        pure (Schema.jobQueueGroupsTable schemaName (HL.queueTable (type payload) m))
      -- Run an action, up to 10s, while another transaction holds a group's summary.
      whileInserting :: env -> Text -> m a -> IO (Maybe a)
      whileInserting env key action = do
        held <- newEmptyMVar
        release <- newEmptyMVar
        let holder = runM env . withDbTransaction $ do
              void (HL.insertJob (defaultGroupedJob key (mkMessage "held-next")))
              liftIO (putMVar held () >> takeMVar release)
        withAsync holder $ \holding -> do
          takeMVar held
          outcome <- timeout 10_000_000 (runM env action)
          putMVar release ()
          outcome <$ wait holding
      -- Run an action, up to 10s, while another transaction holds a job's row lock.
      whileRowLocked :: env -> Int64 -> m a -> IO (Maybe a)
      whileRowLocked env jobId action = do
        held <- newEmptyMVar
        release <- newEmptyMVar
        let holder = runM env . withDbTransaction $ do
              schemaName <- getSchema
              let tbl = Schema.jobQueueTable schemaName (HL.queueTable (type payload) m)
              void $ execQuery ("SELECT id FROM " <> tbl <> " WHERE id = ? FOR UPDATE") [pval CInt8 jobId] (col "id" CInt8)
              liftIO (putMVar held () >> takeMVar release)
        withAsync holder $ \holding -> do
          takeMVar held
          outcome <- timeout 10_000_000 (runM env action)
          putMVar release ()
          outcome <$ wait holding
      backendPid = execQuery "SELECT pg_backend_pid() AS pid" [] (col "pid" CInt4)
      -- Run the first action in a transaction that commits once the second waits on it.
      commitOnceWaitedOn :: env -> m a -> m b -> IO (a, b)
      commitOnceWaitedOn env first = actOnceWaitedOn env first (pure ())
      -- The same, with one more action in the first transaction before it commits.
      actOnceWaitedOn :: env -> m a -> m () -> m b -> IO (a, b)
      actOnceWaitedOn env first next second = do
        held <- newEmptyMVar
        started <- newEmptyMVar
        release <- newEmptyMVar
        let holder = runM env . withDbTransaction $ do
              result <- first
              backendPid >>= liftIO . putMVar held
              liftIO (takeMVar release)
              result <$ next
            waiter = runM env . withDbTransaction $ do
              backendPid >>= liftIO . putMVar started
              second
            waits holders waiters =
              or
                <$> execQuery
                  "SELECT ? = ANY(pg_blocking_pids(?)) AS waiting"
                  [pval CInt4 pid | pid <- holders <> waiters]
                  (col "waiting" CBool)
        withAsync holder $ \holding -> do
          holders <- takeMVar held
          withAsync waiter $ \waiting -> do
            waiters <- takeMVar started
            waitUntil 10_000 (runM env (waits holders waiters))
            putMVar release ()
            (,) <$> wait holding <*> wait waiting
      -- Move a group's other jobs ahead of this one.
      outrank env key jobId =
        runM env $ do
          schemaName <- getSchema
          let tbl = Schema.jobQueueTable schemaName (HL.queueTable (type payload) m)
          void $
            execStatement
              ("UPDATE " <> tbl <> " SET attempts = 1, priority = -1 WHERE group_key = ? AND id <> ?")
              [pval CText key, pval CInt8 jobId]
      insertTree env tree = runM env (HL.insertJobTree tree) >>= either (const (fail "the tree was refused")) pure
      rollupOver parent = JT.rollup (defaultJob (mkMessage parent))
      rollupOf parent children = rollupOver parent (JT.leaf . defaultJob . mkMessage <$> children)
      insertRollup env parent children = insertTree env (rollupOf parent children)
      setColumns tableOf idColumn env assignments jobId =
        runM env $ do
          schemaName <- getSchema
          let tbl = tableOf schemaName (HL.queueTable (type payload) m)
          void $
            execStatement
              ("UPDATE " <> tbl <> " SET " <> assignments <> " WHERE " <> idColumn <> " = ?")
              [pval CInt8 jobId]
      setOnJob = setColumns Schema.jobQueueTable "id"
      setOnDLQ = setColumns Schema.jobQueueDLQTable "job_id"
      setOnArchive = setColumns Schema.jobQueueArchiveTable "job_id"
      deleteRowDirectly env jobId =
        runM env $ do
          schemaName <- getSchema
          let tbl = Schema.jobQueueTable schemaName (HL.queueTable (type payload) m)
          void $ execStatement ("DELETE FROM " <> tbl <> " WHERE id = ?") [pval CInt8 jobId]
      lockedFromRoot env jobIds =
        runM env . withDbTransaction $ do
          schemaName <- getSchema
          let tbl = Schema.jobQueueTable schemaName (HL.queueTable (type payload) m)
          void $ MA.executeQuery (TreeTmpl.lockJobTreesFromRootSQL schemaName (HL.queueTable (type payload) m) jobIds)
          sum
            <$> execQuery
              ("SELECT count(*) AS locked FROM " <> tbl <> " WHERE xmax = pg_current_xact_id()::xid")
              []
              (col "locked" CInt8)
      driftGroupCount env key count =
        runM env $ do
          tbl <- groupsTable
          void $
            execStatement
              ("UPDATE " <> tbl <> " SET job_count = ? WHERE group_key = ?")
              [pval CInt4 count, pval CText key]
      groupColumn column env key =
        runM env $ do
          tbl <- groupsTable
          rows <- execQuery ("SELECT " <> column <> " FROM " <> tbl <> " WHERE group_key = ?") [pval CText key] (col column CInt4)
          pure (listToMaybe rows :: Maybe Int32)
      groupCount = groupColumn "job_count"
      groupHasNextDue env key =
        runM env $ do
          tbl <- groupsTable
          rows <-
            execQuery
              ("SELECT next_due IS NOT NULL AS due FROM " <> tbl <> " WHERE group_key = ?")
              [pval CText key]
              (col "due" CBool)
          pure (listToMaybe rows :: Maybe Bool)
      groupReadyCount = groupColumn "ready_count"

  describe "transaction whose body catches a failed statement" $ do
    let insertThenFail name = do
          void (HL.insertJob (defaultJob (mkMessage name)))
          void (tryAny (execQuery "SELECT 1 / 0 AS quotient" [] (col "quotient" CInt4)))

    it "fails, and writes nothing" $ \env -> do
      runM env (withDbTransaction (insertThenFail "lost")) `shouldThrow` refusedCommit
      claimJobs env 10 `shouldReturn` []

    it "fails as a nested transaction, and leaves the outer one usable" $ \env -> do
      nested <- runM env . withDbTransaction $ do
        nested <- try (withDbTransaction (insertThenFail "lost"))
        void (HL.insertJob (defaultJob (mkMessage "after-nested")))
        pure nested
      nested `shouldSatisfy` either refusedCommit (const False)
      map payload <$> claimJobs env 10 `shouldReturn` [mkMessage "after-nested"]

  describe "held connection" $ do
    let connectionPid = execQuery "SELECT pg_backend_pid() AS pid" [] (col "pid" CInt4)
        transactionId = execQuery "SELECT pg_current_xact_id()::text AS xid" [] (col "xid" CText)

    it "runs every statement on one connection, with no transaction" $ \env -> do
      (pids, xids) <- runM env . MA.withHeldConnection $ do
        first <- connectionPid
        firstXid <- transactionId
        second <- withDbTransaction connectionPid
        secondXid <- transactionId
        pure ([first, second], [firstXid, secondXid])
      length (nub pids) `shouldBe` 1
      length (nub xids) `shouldBe` 2

    it "starts a real transaction inside, and keeps an outer one" $ \env -> do
      let insertThenThrow name = do
            void (HL.insertJob (defaultJob (mkMessage name)))
            throwIO (userError "stop")
      runM env (MA.withHeldConnection (withDbTransaction (insertThenThrow "inside"))) `shouldThrow` anyIOException
      runM env (withDbTransaction (MA.withHeldConnection (insertThenThrow "outside"))) `shouldThrow` anyIOException
      claimJobs env 10 `shouldReturn` []

    it "keeps a connection with an interrupted statement out of the pool" $ \env -> do
      let slowQuery = execQuery "SELECT 1 AS one FROM pg_sleep(0.5)" [] (col "one" CInt4)
      interrupted <- runM env . MA.withHeldConnection $ withRunInIO (\run -> timeout interruptMicros (run slowQuery))
      interrupted `shouldBe` Nothing
      runM env connectionPid >>= (`shouldSatisfy` (== 1) . length)

  describe "NUL in text" $ do
    it "stores a failure message with its NUL replaced" $ \env -> do
      traverse_ (runM env . HL.insertJob . defaultJob . mkMessage) ["nul-retry", "nul-dead", "nul-batch"]
      claimed <- claimJobs env 10
      let named name = maybe (fail "no such job") pure (find ((== mkMessage name) . payload) claimed)
      retried <- named "nul-retry"
      dead <- named "nul-dead"
      batched <- named "nul-batch"
      runM env (HL.retryJobAfter 60 "a\0b" retried) `shouldReturn` 1
      runM env (HL.moveToDLQ "a\0b" dead) `shouldReturn` 1
      length <$> runM env (HL.moveToDLQBatch [(batched, "a\0b")]) `shouldReturn` 1
      (>>= lastError) <$> getJob env (primaryKey retried) `shouldReturn` Just "a\xFFFD\&b"
      map (lastError . DLQ.jobSnapshot) <$> dlqAll env `shouldReturn` replicate 2 (Just "a\xFFFD\&b")

    it "refuses a dedup key that has one" $ \env -> do
      let keyed key = setDedupKey (Just (IgnoreDuplicate key)) (defaultJob (mkMessage "nul-key"))
      runM env (void (HL.insertJob (keyed "key\0a"))) `shouldThrow` anyException

  describe "job kind" $ do
    it "stores the label its payload derives" $ \env -> do
      let job = setGroupKey (Just "kind-store") $ defaultJob (mkMessage "labelled")
      Inserted inserted <- runM env (HL.insertJob job)
      jobKind (payloadKeys inserted) `shouldBe` kindOf (mkMessage "labelled" :: payload)
      jobKind (payloadKeys inserted) `shouldNotBe` Nothing

    it "narrows a listing to one label" $ \env -> do
      let job = setGroupKey (Just "kind-filter") $ defaultJob (mkMessage "filtered")
      void $ runM env (HL.insertJob job)
      Just kind <- pure (kindOf (mkMessage "filtered" :: payload))
      matched <- runM env (Admin.listJobsFiltered (type payload) [Ops.FilterKind kind] 10 0)
      map payload matched `shouldBe` [mkMessage "filtered"]
      missed <- runM env (Admin.listJobsFiltered (type payload) [Ops.FilterKind "NoSuchKind"] 10 0)
      missed `shouldBe` []

    it "counts queue depth by label" $ \env -> do
      let counted = mkMessage "counted" :: payload
      void $ runM env (HL.insertJob (setGroupKey (Just "kind-count") (defaultJob counted)))
      void $ runM env (HL.insertJob (setGroupKey (Just "kind-count") (defaultJob counted)))
      Just kind <- pure (kindOf counted)
      stats <- runM env (Admin.getQueueStats (type payload))
      Map.lookup kind (Ops.kindCounts stats) `shouldBe` Just 2

    it "counts dead letters by label" $ \env -> do
      let dead = mkMessage "dead-counted" :: payload
      void $ runM env (HL.insertJob (setGroupKey (Just "kind-dlq-a") (defaultJob dead)))
      void $ runM env (HL.insertJob (setGroupKey (Just "kind-dlq-b") (defaultJob dead)))
      claimed <- claimJobs env 2
      traverse_ (void . runM env . HL.moveToDLQ "boom") claimed
      Just kind <- pure (kindOf dead)
      stats <- runM env (Admin.getQueueStats (type payload))
      Map.lookup kind (Ops.dlqKindCounts stats) `shouldBe` Just 2
      Ops.dlqJobs stats `shouldBe` 2

    it "carries the label into the dead-letter queue" $ \env -> do
      let job = setGroupKey (Just "kind-dlq") $ defaultJob (mkMessage "dead")
      void $ runM env (HL.insertJob job)
      claimed <- claimJobs env 1
      void $ runM env (HL.moveToDLQ "boom" (head claimed))
      Just kind <- pure (kindOf (mkMessage "dead" :: payload))
      dead <-
        runM env (Admin.listDLQFiltered (type payload) [Ops.FilterKind kind] 10 0) :: IO [DLQ.DLQJob payload]
      map (jobKind . payloadKeys . DLQ.jobSnapshot) dead `shouldBe` [Just kind]

  describe "JobFilter across tables" $ do
    it "matches the main table's id for a job id filter" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (setGroupKey (Just "filter-job-id") (defaultJob (mkMessage "by-job-id"))))
      matched <- runM env (Admin.listJobsFiltered (type payload) [Ops.FilterJobId (primaryKey inserted)] 10 0)
      map primaryKey matched `shouldBe` [primaryKey inserted]
      counted <- runM env (Admin.countJobsFiltered (type payload) [Ops.FilterJobId (primaryKey inserted)])
      counted `shouldBe` 1

    it "matches only parentless jobs for a roots-only filter" $ \env -> do
      root :| [_child] <- insertRollup env "filter-root" ("filter-child" :| [])
      Inserted standalone <- runM env (HL.insertJob (defaultJob (mkMessage "filter-standalone")))
      matched <- runM env (Admin.listJobsFiltered (type payload) [Ops.FilterRootsOnly] 10 0)
      map primaryKey matched `shouldMatchList` [primaryKey root, primaryKey standalone]

    it "matches nothing for a completion filter on the main table" $ \env -> do
      void $ runM env (HL.insertJob (setGroupKey (Just "filter-completed") (defaultJob (mkMessage "not-completed"))))
      now <- getCurrentTime
      let filters = [Ops.FilterCompletedBefore (addUTCTime 60 now)]
      listed <- runM env (Admin.listJobsFiltered (type payload) filters 10 0)
      listed `shouldBe` []
      counted <- runM env (Admin.countJobsFiltered (type payload) filters)
      counted `shouldBe` 0

    it "matches nothing for a status or completion filter on the DLQ" $ \env -> do
      void $ runM env (HL.insertJob (setGroupKey (Just "filter-dlq") (defaultJob (mkMessage "dead-filtered"))))
      claimed <- claimJobs env 1
      void $ runM env (HL.moveToDLQ "boom" (head claimed))
      now <- getCurrentTime
      byStatus <-
        runM env (Admin.listDLQFiltered (type payload) [Ops.FilterStatus Ready] 10 0) :: IO [DLQ.DLQJob payload]
      byStatus `shouldBe` []
      byCompletion <- runM env (Admin.countDLQFiltered (type payload) [Ops.FilterCompletedBefore (addUTCTime 60 now)])
      byCompletion `shouldBe` 0

    it "narrows the archive by job id and completion time" $ \env -> do
      Inserted inserted <-
        runM env (HL.insertJob (setArchiveFor (Just dayRetention) (defaultJob (mkMessage "archive-filtered"))))
      claimed <- claimJobs env 1
      void $ runM env (HL.ackJob (head claimed))
      Just archived <- runM env (Admin.getArchiveJobById @payload (primaryKey inserted))
      now <- getCurrentTime
      let byJob = Ops.FilterJobId (primaryKey inserted)
      matched <-
        runM env (Admin.listArchiveFiltered (type payload) [byJob, Ops.FilterCompletedBefore (addUTCTime 60 now)] 10 0)
      map archivePrimaryKey matched `shouldBe` [archivePrimaryKey archived]
      counted <- runM env (Admin.countArchiveFiltered (type payload) [byJob])
      counted `shouldBe` 1
      later <- runM env (Admin.countArchiveFiltered (type payload) [byJob, Ops.FilterCompletedAfter (addUTCTime 60 now)])
      later `shouldBe` 0
      byStatus <- runM env (Admin.countArchiveFiltered (type payload) [byJob, Ops.FilterStatus Ready])
      byStatus `shouldBe` 0

  describe "a group among other work" $ do
    it "ranks at the job it runs next, not its most urgent job" $ \env -> do
      Inserted retrying <- runM env (HL.insertJob (setPriority 10 (defaultGroupedJob "rank-retry" (mkMessage "retrying"))))
      Inserted _urgent <- runM env (HL.insertJob (setPriority 0 (defaultGroupedJob "rank-retry" (mkMessage "urgent"))))
      Inserted ungrouped <- runM env (HL.insertJob (setPriority 1 (defaultJob (mkMessage "ungrouped"))))
      setOnJob env "attempts = 1" (jobKey retrying)
      map primaryKey <$> claimJobs env 1 `shouldReturn` [primaryKey ungrouped]
      map primaryKey <$> claimJobs env 1 `shouldReturn` [primaryKey retrying]
    it "keeps the rank of its retried job when an urgent job joins it" $ \env -> do
      Inserted retrying <- runM env (HL.insertJob (setPriority 10 (defaultGroupedJob "rank-retry" (mkMessage "retrying"))))
      setOnJob env "attempts = 1" (jobKey retrying)
      Inserted _urgent <- runM env (HL.insertJob (setPriority 0 (defaultGroupedJob "rank-retry" (mkMessage "urgent"))))
      Inserted ungrouped <- runM env (HL.insertJob (setPriority 1 (defaultJob (mkMessage "ungrouped"))))
      map primaryKey <$> claimJobs env 1 `shouldReturn` [primaryKey ungrouped]
      map primaryKey <$> claimJobs env 1 `shouldReturn` [primaryKey retrying]

  describe "a claim beside a group whose first job is held or scheduled" $ do
    let grouped key name prio = setPriority prio (defaultGroupedJob key (mkMessage name))
        batchedIds = fmap (map primaryKey . concatMap NE.toList)
    it "gives a one-job claim the next group" $ \env -> do
      Inserted locked <- runM env (HL.insertJob (grouped "head-held" "held" (-5)))
      Inserted free <- runM env (HL.insertJob (grouped "head-free" "free" 0))
      whileRowLocked env (jobKey locked) (map primaryKey <$> HL.claimNextVisibleJobs (type payload) 1 60)
        `shouldReturn` Just [primaryKey free]
    it "gives a one-job claim an ungrouped job" $ \env -> do
      Inserted locked <- runM env (HL.insertJob (grouped "head-held" "held" (-5)))
      Inserted free <- runM env (HL.insertJob (setPriority 0 (defaultJob (mkMessage "ungrouped"))))
      whileRowLocked env (jobKey locked) (map primaryKey <$> HL.claimNextVisibleJobs (type payload) 1 60)
        `shouldReturn` Just [primaryKey free]
    it "gives a batched claim the next group" $ \env -> do
      Inserted locked <- runM env (HL.insertJob (grouped "head-held" "held" (-5)))
      Inserted free <- runM env (HL.insertJob (grouped "head-free" "free" 0))
      whileRowLocked env (jobKey locked) (batchedIds (HL.claimNextVisibleJobsBatched (type payload) 2 1 60))
        `shouldReturn` Just [primaryKey free]
    it "takes no later job of that group" $ \env -> do
      Inserted locked <- runM env (HL.insertJob (grouped "head-held" "first" (-5)))
      Inserted _later <- runM env (HL.insertJob (grouped "head-held" "second" (-5)))
      whileRowLocked env (jobKey locked) (batchedIds (HL.claimNextVisibleJobsBatched (type payload) 2 1 60))
        `shouldReturn` Just []
      map primaryKey <$> claimJobs env 1 `shouldReturn` [primaryKey locked]
    it "stops a group's batch at a later job another transaction holds" $ \env -> do
      Inserted first <- runM env (HL.insertJob (grouped "batch-held" "first" 0))
      Inserted second <- runM env (HL.insertJob (grouped "batch-held" "second" 0))
      Inserted _third <- runM env (HL.insertJob (grouped "batch-held" "third" 0))
      whileRowLocked env (jobKey second) (batchedIds (HL.claimNextVisibleJobsBatched (type payload) 3 1 60))
        `shouldReturn` Just [primaryKey first]
    it "still runs a group's ready job ahead of its scheduled first job" $ \env -> do
      now <- getCurrentTime
      Inserted _scheduled <-
        runM env (HL.insertJob (setNotVisibleUntil (Just (addUTCTime 3600 now)) (grouped "head-sched" "scheduled" (-5))))
      Inserted ready <- runM env (HL.insertJob (grouped "head-sched" "ready" 0))
      runM env (batchedIds (HL.claimNextVisibleJobsBatched (type payload) 2 1 60)) `shouldReturn` [primaryKey ready]

  describe "a due job of higher priority than the jobs due before it" $ do
    let due offset prio job = do
          now <- getCurrentTime
          pure (setNotVisibleUntil (Just (addUTCTime offset now)) (setPriority prio job))
        checkUrgentFirst env mkJob = do
          older <- traverse (\n -> due (-3600) 10 (mkJob ("due-older-" <> T.pack (show n)))) [1 .. 5 :: Int]
          void $ runM env (HL.insertJobsBatch older)
          Inserted middle <- runM env . HL.insertJob =<< due (-600) 5 (mkJob "due-middle")
          Inserted urgent <- runM env . HL.insertJob =<< due (-60) 0 (mkJob "due-urgent")
          Inserted ready <- runM env (HL.insertJob (setPriority 1 (mkJob "due-ready")))
          for_ [urgent, ready, middle] $ \expected ->
            map primaryKey <$> claimJobs env 1 `shouldReturn` [primaryKey expected]
          length <$> claimJobs env 10 `shouldReturn` length older
    it "runs first among ungrouped jobs" $ \env ->
      checkUrgentFirst env (defaultJob . mkMessage)
    it "runs first among groups" $ \env ->
      checkUrgentFirst env (\name -> defaultGroupedJob name (mkMessage name))

  describe "claimNextVisibleJobs" $ do
    it "stores an archive retention in whole seconds, rounded up and within range" $ \env ->
      for_ [(1.2, 2), (3600, 3600), (1e12, 2147483647)] $ \(retention, stored) -> do
        Inserted job <- runM env (HL.insertJob (setArchiveFor (Just retention) (defaultJob (mkMessage "retention"))))
        archiveFor job `shouldBe` Just stored

    it "ungrouped and grouped jobs compete fairly by insertion order" $ \env -> do
      -- Insert interleaved: ungrouped get lower IDs than grouped
      void $ runM env (HL.insertJob (defaultJob (mkMessage "U1")))
      void $ runM env (HL.insertJob (defaultGroupedJob "fairness-single-a" (mkMessage "G1")))
      void $ runM env (HL.insertJob (defaultJob (mkMessage "U2")))
      void $ runM env (HL.insertJob (defaultGroupedJob "fairness-single-b" (mkMessage "G2")))
      void $ runM env (HL.insertJob (defaultJob (mkMessage "U3")))

      -- Claim 3 out of 5. The 3 lowest ids come out.
      claimed <- claimJobs env 3

      length claimed `shouldBe` 3
      let ungroupedCount = length $ filter (\job -> groupKey job == Nothing) claimed
      let groupedCount = length $ filter (\job -> groupKey job /= Nothing) claimed
      -- U1 (id=1), G1 (id=2), U2 (id=3) claimed. G2 (id=4) and U3 (id=5) left
      ungroupedCount `shouldBe` 2
      groupedCount `shouldBe` 1
      map payload claimed `shouldBe` [mkMessage "U1", mkMessage "G1", mkMessage "U2"]

  describe "ackJob" $ do
    it "allows next job in group to be claimed after ack" $ \env -> do
      let job1 = setGroupKey (Just "ack-next-test") $ defaultJob (mkMessage "First")
          job2 = setGroupKey (Just "ack-next-test") $ defaultJob (mkMessage "Second")

      void $ runM env (HL.insertJob job1)
      void $ runM env (HL.insertJob job2)

      -- Claim first job
      claimed1 <- claimJobs env 1
      length claimed1 `shouldBe` 1
      payload (head claimed1) `shouldBe` mkMessage "First"
      claimJobs env 1 `shouldReturn` []

      -- Ack it
      void $ runM env (HL.ackJob (head claimed1))

      -- The second job is claimable now
      claimed2 <- claimJobs env 1
      length claimed2 `shouldBe` 1
      payload (head claimed2) `shouldBe` mkMessage "Second"

    it "does not complete a force-cancel-flagged job" $ \env -> do
      -- A handler that acks after force-cancel has flagged its job does not complete it.
      let job = defaultJob (mkMessage "cancel-then-ack")
      Inserted inserted <- runM env (HL.insertJob job)
      claimed <- runM env (HL.claimNextVisibleJobsAs (type payload) 1 60 UUID.nil)
      length claimed `shouldBe` 1

      flagged <- runM env (HL.forceCancelJob @payload (primaryKey inserted))
      flagged `shouldBe` 1

      acked <- runM env (HL.ackJob (head claimed))
      acked `shouldBe` 0

      -- The flagged row survives, left for the cancel path to reap.
      getJob env (primaryKey inserted) >>= (`shouldSatisfy` isJust)

    it "force-cancels every job in a group and leaves other groups alone" $ \env -> do
      let grouped key name = setGroupKey (Just key) (defaultJob (mkMessage name))
      traverse_ (runM env . HL.insertJob) [grouped "fcg" "fcg-1", grouped "fcg" "fcg-2", grouped "other" "other-1"]
      claimed <- runM env (HL.claimNextVisibleJobsAs (type payload) 1 60 UUID.nil)
      map groupKey claimed `shouldBe` [Just "fcg"]

      runM env (HL.forceCancelGroup (type payload) "fcg") `shouldReturn` 2
      -- The claimed job stays, flagged, for its worker to reap.
      runM env (Admin.countJobsByGroup (type payload) "fcg") `shouldReturn` 1
      runM env (Admin.countJobsByGroup (type payload) "other") `shouldReturn` 1

    it "leaves a force-cancel-flagged job for the worker holding its lease" $ \env -> do
      -- Deleting it elsewhere takes the flag away before its holder can read it.
      let owner = UUID.nil
          other = UUID.fromWords 1 1 1 1
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "cancel-lease-owner")))
      let jobId = primaryKey inserted
      claimed <- runM env (HL.claimNextVisibleJobsAs (type payload) 1 60 owner)
      length claimed `shouldBe` 1

      flagged <- runM env (HL.forceCancelJob @payload jobId)
      flagged `shouldBe` 1

      deleteCancelledAs env other claimed >>= (`shouldBe` [])
      getJob env jobId >>= (`shouldSatisfy` isJust)

      deleteCancelledAs env owner claimed >>= (`shouldBe` [unJobId jobId])
      assertGone env jobId

    -- Both claims stamp the same worker. Only the later one holds the lease.
    let flagStaleAndCurrent env owner name = do
          Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage name)))
          let jobId = primaryKey inserted
          stale <- runM env (HL.claimNextVisibleJobsAs (type payload) 1 0 owner)
          map primaryKey stale `shouldBe` [jobId]
          current <- claimJobsAs env 1 owner
          map primaryKey current `shouldBe` [jobId]
          runM env (HL.forceCancelJob @payload jobId) `shouldReturn` 1
          pure (jobId, stale, current)

    it "leaves a force-cancel-flagged job to the later claim of the same worker" $ \env -> do
      let owner = UUID.nil
      (jobId, stale, current) <- flagStaleAndCurrent env owner "cancel-stale-claim"

      deleteCancelledAs env owner stale >>= (`shouldBe` [])
      getJob env jobId >>= (`shouldSatisfy` isJust)

      deleteCancelledAs env owner current >>= (`shouldBe` [unJobId jobId])
      assertGone env jobId

    it "leaves a lapsed force-cancel-flagged job to its holder when an earlier claim deletes" $ \env -> do
      let owner = UUID.nil
      (jobId, stale, current) <- flagStaleAndCurrent env owner "cancel-stale-lapsed"
      Just flaggedRow <- getJob env jobId
      void $ runM env (HL.setVisibilityTimeout 0 flaggedRow)

      deleteCancelledAs env owner stale >>= (`shouldBe` [])
      getJob env jobId >>= (`shouldSatisfy` isJust)

      deleteCancelledAs env owner current >>= (`shouldBe` [unJobId jobId])
      assertGone env jobId

  describe "releaseJob" $ do
    it "refunds one attempt however often the same claim releases" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "release-repeat")))
      firstClaim <- claimJobsAs env 1 UUID.nil
      void $ runM env (HL.setVisibilityTimeout 0 (head firstClaim))
      held <- claimJobsAs env 1 UUID.nil
      map attempts held `shouldBe` [2]

      runM env (HL.releaseJobAfterLease (head held)) `shouldReturn` 1
      runM env (HL.releaseJobAfterLease (head held)) `shouldReturn` 0

      Just reread <- getJob env (primaryKey inserted)
      attempts reread `shouldBe` 1
      claimedBy reread `shouldBe` Nothing

    it "a released job is not counted in flight" $ \env -> do
      Inserted _inserted <- runM env (HL.insertJob (defaultJob (mkMessage "release-status")))
      firstClaim <- claimJobsAs env 1 UUID.nil
      void $ runM env (HL.setVisibilityTimeout 0 (head firstClaim))
      held <- claimJobsAs env 1 UUID.nil
      map attempts held `shouldBe` [2]
      runM env (HL.releaseJobAfterLease (head held)) `shouldReturn` 1

      stats <- runM env (Admin.getQueueStats (type payload))
      Admin.inFlightJobs stats `shouldBe` 0
      Admin.backoffJobs stats `shouldBe` 1

    it "lets a group continue past a released first attempt, but not past a retry" $ \env -> do
      let grouped key name = defaultGroupedJob key (mkMessage name)
          claimOne = runM env (HL.claimNextVisibleJobs (type payload) 1 60) :: IO [JobRead payload]
      void $ runM env (HL.insertJobsBatch [grouped "released" "first", grouped "released" "second"])
      [released] <- claimOne
      runM env (HL.releaseJobAfter 3600 released) `shouldReturn` 1
      map payload <$> claimOne `shouldReturn` [mkMessage "second"]
      void $ runM env (HL.insertJobsBatch [grouped "retried" "third", grouped "retried" "fourth"])
      [retried] <- claimOne
      runM env (HL.retryJobAfter 3600 "busy" retried) `shouldReturn` 1
      map payload <$> claimOne `shouldReturn` []

    it "releases a batch in one statement, leaving a reclaimed job alone" $ \env -> do
      Inserted jobA <- runM env (HL.insertJob (defaultJob (mkMessage "release-batch-a")))
      Inserted jobB <- runM env (HL.insertJob (defaultJob (mkMessage "release-batch-b")))
      held <- claimJobsAs env 2 UUID.nil
      map attempts held `shouldBe` [1, 1]

      Just heldB <- pure (find ((== primaryKey jobB) . primaryKey) held)
      void $ runM env (HL.setVisibilityTimeout 0 heldB)
      stolen <- claimJobsAs env 1 (UUID.fromWords 4 4 4 4)
      map primaryKey stolen `shouldBe` [primaryKey jobB]

      runM env (HL.releaseJobsBatchAfterLease held) >>= (`shouldBe` [primaryKey jobA])
      Just rereadA <- getJob env (primaryKey jobA)
      Just rereadB <- getJob env (primaryKey jobB)
      attempts rereadA `shouldBe` 0
      attempts rereadB `shouldBe` 2

  it "counts a retry or release delay from the call, not from the start of the transaction" $ \env -> do
    void $ runM env (HL.insertJobsBatch (map (defaultJob . mkMessage) ["delay-retry", "delay-release", "delay-batch"]))
    [retried, released, batched] <- claimJobs env 3
    called <- runM env . withDbTransaction $ do
      liftIO (threadDelay 1_000_000)
      calledAt <- liftIO getCurrentTime
      void (HL.retryJobAfter 3600 "busy" retried)
      void (HL.releaseJobAfter 3600 released)
      void (HL.releaseJobsBatchAfter 3600 [batched])
      pure calledAt
    for_ [retried, released, batched] $ \job -> do
      Just reread <- getJob env (primaryKey job)
      notVisibleUntil reread `shouldSatisfy` maybe False (> addUTCTime 3599.5 called)

  describe "releaseJobAfter" $ do
    it "parks the job for the delay and refunds the attempt" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "release-after")))
      [held] <- claimJobs env 1
      before' <- getCurrentTime

      runM env (HL.releaseJobAfter 3600 held) `shouldReturn` 1

      Just reread <- getJob env (primaryKey inserted)
      attempts reread `shouldBe` 0
      claimedBy reread `shouldBe` Nothing
      notVisibleUntil reread `shouldSatisfy` maybe False (> addUTCTime 3500 before')
      claimJobs env 1 `shouldReturn` []

    it "parks a batch for the delay" $ \env -> do
      Inserted jobA <- runM env (HL.insertJob (defaultJob (mkMessage "release-after-batch-a")))
      Inserted jobB <- runM env (HL.insertJob (defaultJob (mkMessage "release-after-batch-b")))
      held <- claimJobs env 2
      before' <- getCurrentTime

      sort <$> runM env (HL.releaseJobsBatchAfter 3600 held) `shouldReturn` sort [primaryKey jobA, primaryKey jobB]

      for_ [jobA, jobB] $ \job -> do
        Just reread <- getJob env (primaryKey job)
        attempts reread `shouldBe` 0
        notVisibleUntil reread `shouldSatisfy` maybe False (> addUTCTime 3500 before')
      claimJobs env 2 `shouldReturn` []

    it "makes the job visible at once for a zero delay" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "release-after-zero")))
      [held] <- claimJobs env 1
      runM env (HL.releaseJobAfter 0 held) `shouldReturn` 1
      map primaryKey <$> claimJobs env 1 `shouldReturn` [primaryKey inserted]

  describe "refreshGroups" $ do
    it "covers the keys past the ones a pass already walked" $ \env -> do
      let keys = ["grp-cursor-a", "grp-cursor-b", "grp-cursor-c"]
          groupsWindow limit cursor =
            runM env $ do
              schemaName <- getSchema
              MA.executeQuery (GroupsTmpl.groupsWindowSQL schemaName (HL.queueTable (type payload) m) limit cursor)
      runM env $ for_ keys $ \key -> void (HL.insertJob (defaultGroupedJob key (mkMessage key)))

      groupsWindow 2 Nothing >>= (`shouldBe` take 2 keys)
      groupsWindow 2 (Just "grp-cursor-b") >>= (`shouldBe` drop 2 keys)
      groupsWindow 2 (Just "grp-cursor-c") >>= (`shouldBe` [])

    it "reclaims an emptied group the cursor has already passed" $ \env -> do
      let emptied = "grp-reclaim-a"
          laterKeys = ["grp-reclaim-b", "grp-reclaim-c"]
      runM env $ for_ (emptied : laterKeys) $ \key -> void (HL.insertJob (defaultGroupedJob key (mkMessage key)))
      claimed <- claimJobs env 1
      void $ runM env (HL.ackJob (head claimed))

      -- Acking the only job resets the summary in place.
      groupCount env emptied `shouldReturn` Just 0

      runM env $ do
        schemaName <- getSchema
        void
          ( Ops.refreshGroupsForQueue
              schemaName
              (HL.queueTable (type payload) m)
              2
              (Just (Ops.GroupsCursor (Just "grp-reclaim-b") Nothing))
          )
      groupCount env emptied `shouldReturn` Nothing

    it "resumes the emptied scan past the keys a pass already drained" $ \env -> do
      let live = ["grp-drain-m1", "grp-drain-m2"]
          low = "grp-drain-a"
          high = "grp-drain-z"
          pass cursor =
            runM env $ do
              schemaName <- getSchema
              Ops.passResume <$> Ops.refreshGroupsForQueue schemaName (HL.queueTable (type payload) m) 1 cursor
          emptyOut key = do
            Inserted job <- runM env (HL.insertJob (defaultGroupedJob key (mkMessage key)))
            deleteRowDirectly env (jobKey job)
      runM env $ for_ live $ \key -> void (HL.insertJob (defaultGroupedJob key (mkMessage key)))
      emptyOut low
      emptyOut high
      groupCount env low `shouldReturn` Just 0
      groupCount env high `shouldReturn` Just 0

      -- One emptied key per pass. The first drains the low one and stops there.
      afterFirst <- pass Nothing
      (afterFirst >>= Ops.groupsEmptiedFrom) `shouldBe` Just low
      groupCount env low `shouldReturn` Nothing
      groupCount env high `shouldReturn` Just 0

      -- The low key empties again. The scan resumes above it.
      emptyOut low
      void (pass afterFirst)
      groupCount env high `shouldReturn` Nothing
      groupCount env low `shouldReturn` Just 0

    it "repairs a tail group only once the cursor reaches it" $ \env -> do
      let keys = ["grp-pass-1", "grp-pass-2", "grp-pass-3", "grp-pass-4", "grp-pass-5"]
          tailKey = last keys
          pass cursor =
            runM env $ do
              schemaName <- getSchema
              Ops.passResume <$> Ops.refreshGroupsForQueue schemaName (HL.queueTable (type payload) m) 2 cursor
      runM env $ for_ keys $ \key -> void (HL.insertJob (defaultGroupedJob key (mkMessage key)))
      driftGroupCount env tailKey 99
      groupCount env tailKey `shouldReturn` Just 99

      -- Two keys per pass. The drifted fifth is out of reach until the third.
      afterFirst <- pass Nothing
      (afterFirst >>= Ops.groupsWindowFrom) `shouldBe` Just "grp-pass-2"
      groupCount env tailKey `shouldReturn` Just 99

      afterSecond <- pass afterFirst
      (afterSecond >>= Ops.groupsWindowFrom) `shouldBe` Just "grp-pass-4"
      groupCount env tailKey `shouldReturn` Just 99

      afterThird <- pass afterSecond
      (afterThird >>= Ops.groupsWindowFrom) `shouldBe` Just tailKey
      groupCount env tailKey `shouldReturn` Just 1

      -- The cycle ends on a pass that finds nothing.
      pass afterThird `shouldReturn` Nothing

    it "recreates a missing summary for a live group" $ \env -> do
      let key = "grp-missing"
      runM env $ void (HL.insertJob (defaultGroupedJob key (mkMessage key)))
      runM env $ do
        tbl <- groupsTable
        void $ execStatement ("DELETE FROM " <> tbl <> " WHERE group_key = ?") [pval CText key]
      groupCount env key `shouldReturn` Nothing

      runM env $ do
        schemaName <- getSchema
        void (Ops.refreshGroupsForQueue schemaName (HL.queueTable (type payload) m) 10 Nothing)
      groupCount env key `shouldReturn` Just 1

    it "returns a group's retried job before a more urgent new one" $ \env -> do
      let grouped name rank = setPriority rank (defaultGroupedJob "grp-retried-first" (mkMessage name))
          claimBatch = runM env (HL.claimNextVisibleJobsBatched (type payload) 3 1 60)
      void $ runM env (HL.insertJob (grouped "retried" 5))
      [held :| []] <- claimBatch
      runM env (HL.retryJobAfter 0 "boom" held) `shouldReturn` 1
      void $ runM env (HL.insertJobsBatch [grouped "normal" 1, grouped "urgent" 0])
      map (map payload . NE.toList) <$> claimBatch `shouldReturn` [map mkMessage ["retried", "urgent", "normal"]]

    it "keeps the latest live lease as a group's in-flight deadline" $ \env -> do
      let key = "grp-latest-lease"
      runM env $ for_ ["lease-a", "lease-b"] $ \name -> void (HL.insertJob (defaultGroupedJob key (mkMessage name)))
      batches <- runM env (HL.claimNextVisibleJobsBatched (type payload) 2 1 60)
      map length batches `shouldBe` [2]
      void $ runM env (HL.setVisibilityTimeout 3600 (NE.head (head batches)))
      lateDeadline <-
        runM env $ do
          tbl <- groupsTable
          execQuery
            ("SELECT in_flight_until > NOW() + interval '600 seconds' AS late FROM " <> tbl <> " WHERE group_key = ?")
            [pval CText key]
            (col "late" CBool)
      lateDeadline `shouldBe` [True]

    it "does not claim past a live lease its stale summary misses" $ \env -> do
      let key = "grp-stale-summary"
      runM env $ for_ ["stale-head", "stale-next"] $ \name ->
        void (HL.insertJob (defaultGroupedJob key (mkMessage name)))
      length <$> claimJobs env 1 `shouldReturn` 1
      runM env $ do
        tbl <- groupsTable
        void $
          execStatement
            ("UPDATE " <> tbl <> " SET in_flight_until = NULL, next_due = NOW() - interval '1 second' WHERE group_key = ?")
            [pval CText key]
      length <$> claimJobs env 1 `shouldReturn` 0

    it "claims a due group behind more live leases with stale summaries than its candidate window" $ \env -> do
      let staleKeys = map (\i -> "grp-stale-window-" <> T.pack (show i)) [1 .. 12 :: Int]
          dueKey = "grp-due-behind-stale"
      runM env $ for_ staleKeys $ \key -> void (HL.insertJob (defaultGroupedJob key (mkMessage key)))
      length <$> claimJobs env 12 `shouldReturn` 12
      Inserted due <- runM env (HL.insertJob (defaultGroupedJob dueKey (mkMessage dueKey)))
      runM env $ do
        schemaName <- getSchema
        summaries <- groupsTable
        let jobs = Schema.jobQueueTable schemaName (HL.queueTable (type payload) m)
        void $
          execStatement
            ("UPDATE " <> jobs <> " SET not_visible_until = NOW() - interval '1 minute' WHERE id = ?")
            [pval CInt8 (jobKey due)]
        void $
          execStatement
            ( "UPDATE "
                <> summaries
                <> " SET in_flight_until = NOW() - interval '1 hour', next_due = NOW() - interval '1 hour'"
                <> " WHERE group_key LIKE 'grp-stale-window-%'"
            )
            []
      map primaryKey <$> claimJobs env 1 `shouldReturn` [primaryKey due]

    it "claims past a group whose lapsed lease an open transaction is extending" $ \env -> do
      let key = "grp-extending"
      runM env $ void (HL.insertJob (defaultGroupedJob key (mkMessage "extending-head")))
      [holder] <- runM env (HL.claimNextVisibleJobs (type payload) 1 1)
      summaryHeld <- newEmptyMVar
      extended <- newEmptyMVar
      finish <- newEmptyMVar
      let handler = runM env . withDbTransaction $ do
            liftIO (takeMVar summaryHeld)
            void (HL.setVisibilityTimeoutBatch 60 [holder])
            liftIO (putMVar extended () >> takeMVar finish)
      withAsync handler $ \handling -> do
        whileInserting env key (liftIO (putMVar summaryHeld () >> takeMVar extended)) `shouldReturn` Just ()
        outrank env key (jobKey holder)
        others <- for ["past-single", "past-batched"] $ \name -> do
          Inserted other <- runM env (HL.insertJob (defaultJob (mkMessage name)))
          pure (primaryKey other)
        threadDelay 1_500_000
        single <- claimJobs env 1
        batched <- runM env (HL.claimNextVisibleJobsBatched (type payload) 2 1 60)
        putMVar finish ()
        wait handling
        map primaryKey single <> concatMap (map primaryKey . NE.toList) batched `shouldBe` others
      length <$> claimJobs env 1 `shouldReturn` 0

    it "claims behind more groups than its candidate window while one transaction extends them" $ \env -> do
      let keys = ["grp-held-" <> T.pack (show n) | n <- [10 .. 24 :: Int]]
          urgent key = setPriority (-1) (defaultGroupedJob key (mkMessage key))
      runM env $ void (HL.insertJobsBatch (map urgent keys))
      held <- runM env (HL.claimNextVisibleJobs (type payload) (length keys) 1)
      length held `shouldBe` length keys
      inserted <- newEmptyMVar
      commit <- newEmptyMVar
      extended <- newEmptyMVar
      finish <- newEmptyMVar
      let producer = runM env . withDbTransaction $ do
            void (HL.insertJobsBatch (map urgent keys))
            liftIO (putMVar inserted () >> takeMVar commit)
          handler = runM env . withDbTransaction $ do
            traverse_ (HL.setVisibilityTimeout 60) held
            liftIO (putMVar extended () >> takeMVar finish)
      withAsync producer $ \producing -> do
        takeMVar inserted
        withAsync handler $ \handling -> do
          threadDelay 300_000
          putMVar commit ()
          wait producing
          takeMVar extended
          Inserted other <- runM env (HL.insertJob (defaultGroupedJob "grp-behind" (mkMessage "behind")))
          threadDelay 1_200_000
          claimed <- claimJobs env 1
          putMVar finish ()
          wait handling
          map primaryKey claimed `shouldBe` [primaryKey other]

    it "skips a group whose leases changed after its snapshot" $ \env -> do
      schemaName <- runM env getSchema
      let pausePoint = "next_due <= NOW()"
          pauseLock = "(SELECT pg_advisory_xact_lock(hashtext('" <> schemaName <> "'), 1)::text)"
          pausing = \case
            Lit literal -> Lit (T.replace pausePoint (pausePoint <> " AND " <> pauseLock <> " IS NOT NULL") literal)
            hole -> hole
          lateCommit = do
            held <- HL.claimNextVisibleJobs (type payload) 1 0.2 :: m [JobRead payload]
            void $ execQuery ("SELECT " <> pauseLock <> " AS locked") [] (col "locked" CText)
            length held <$ liftIO (threadDelay 400_000)
          pausedClaim = do
            let table = HL.queueTable (type payload) m
                ungated = Claim.ClaimAdmission {Claim.admitConcurrent = False, Claim.admitRateLimited = False}
                claim = Claim.claimJobsBatchedSQL schemaName table ungated 1 1 60 UUID.nil
            length <$> MA.executeQuery (mkQuery (map pausing (qPieces claim)) (qParams claim) (jobRowCodec table))
      runM env $ void (HL.insertJob (defaultGroupedJob "grp-late-commit" (mkMessage "only")))
      lapsed <- runM env (HL.claimNextVisibleJobs (type payload) 1 0.2)
      length lapsed `shouldBe` 1
      threadDelay 400_000
      commitOnceWaitedOn env lateCommit pausedClaim `shouldReturn` (1, 0)
      length <$> claimJobs env 1 `shouldReturn` 1

    for_ [("ready", False), ("due", True)] $ \(kind, lapse) ->
      it ("claims behind more " <> kind <> " groups than its candidate window while one transaction writes to them") $ \env -> do
        let keys = ["grp-busy-" <> T.pack (show n) | n <- [10 .. 24 :: Int]]
            urgent key = setPriority (-1) (defaultGroupedJob key (mkMessage key))
        Inserted other <- runM env (HL.insertJob (defaultGroupedJob "grp-behind" (mkMessage "behind")))
        when lapse $ do
          held <- runM env (HL.claimNextVisibleJobs (type payload) 1 3)
          map primaryKey held `shouldBe` [primaryKey other]
        runM env $ void (HL.insertJobsBatch (map urgent keys))
        when lapse $ do
          held <- runM env (HL.claimNextVisibleJobs (type payload) (length keys) 0.2)
          length held `shouldBe` length keys
          threadDelay 3_200_000
        inserted <- newEmptyMVar
        finish <- newEmptyMVar
        let producer = runM env . withDbTransaction $ do
              void (HL.insertJobsBatch (map urgent keys))
              liftIO (putMVar inserted () >> takeMVar finish)
        withAsync producer $ \producing -> do
          takeMVar inserted
          -- The snapshot of the claim then starts after the producer's savepoint.
          void . runM env $ execQuery "SELECT pg_current_xact_id()::text AS later" [] (col "later" CText)
          claimed <- claimJobs env 1
          putMVar finish ()
          wait producing
          map primaryKey claimed `shouldBe` [primaryKey other]

    for_ [("ready", False), ("due", True)] $ \(kind, due) ->
      it ("claims behind more " <> kind <> " groups than its candidate window while one transaction holds their heads") $ \env -> do
        now <- getCurrentTime
        let keys = ["grp-head-held-" <> T.pack (show n) | n <- [10 .. 24 :: Int]]
            visibleAt offset = if due then setNotVisibleUntil (Just (addUTCTime offset now)) else id
            held key = visibleAt (-60) (setPriority (-1) (defaultGroupedJob key (mkMessage key)))
        runM env $ void (HL.insertJobsBatch (map held keys))
        Inserted other <- runM env (HL.insertJob (visibleAt (-30) (defaultGroupedJob "grp-behind-heads" (mkMessage "behind"))))
        locked <- newEmptyMVar
        finish <- newEmptyMVar
        let holder = runM env . withDbTransaction $ do
              schemaName <- getSchema
              let jobs = Schema.jobQueueTable schemaName (HL.queueTable (type payload) m)
              rows <-
                execQuery
                  ("SELECT id FROM " <> jobs <> " WHERE group_key LIKE 'grp-head-held-%' FOR UPDATE")
                  []
                  (col "id" CInt8)
              liftIO (putMVar locked (length rows) >> takeMVar finish)
        withAsync holder $ \holding -> do
          takeMVar locked `shouldReturn` length keys
          claimed <- claimJobs env 1
          putMVar finish ()
          wait holding
          map primaryKey claimed `shouldBe` [primaryKey other]

  describe "a group behind a crashed claim that cannot be retried" $ do
    let claimedAfterCrash env key tries extra crash = do
          Inserted first <- runM env (HL.insertJob (setMaxAttempts (Just tries) (defaultGroupedJob key (mkMessage "crashed"))))
          Inserted next <- runM env (HL.insertJob (defaultGroupedJob key (mkMessage "next")))
          traverse_ (runM env . HL.insertJob) extra
          held <- runM env (HL.claimNextVisibleJobs (type payload) 1 4)
          map primaryKey held `shouldBe` [primaryKey first]
          crash first
          claimJobs env 1 >>= (`shouldBe` []) . map primaryKey
          threadDelay 4_200_000
          claimed <- claimJobs env 1
          map primaryKey claimed `shouldBe` [primaryKey next]

    it "is claimed once the lease lapses out of attempts" $ \env ->
      claimedAfterCrash env "grp-stranded-spent" 1 [] (const (pure ()))

    it "is claimed once the lease of a cancelled job lapses" $ \env ->
      claimedAfterCrash env "grp-stranded-cancelled" 5 [] $ \held ->
        runM env (HL.forceCancelJob @payload (primaryKey held)) `shouldReturn` 1

    it "is claimed when its ready work arrives after the crash" $ \env -> do
      let key = "grp-stranded-late"
          insertInto = runM env . HL.insertJob . setMaxAttempts (Just 1) . defaultGroupedJob key . mkMessage
      Inserted first <- insertInto "crashed"
      held <- runM env (HL.claimNextVisibleJobs (type payload) 1 4)
      map primaryKey held `shouldBe` [primaryKey first]
      Inserted next <- insertInto "next"
      threadDelay 4_200_000
      claimed <- claimJobs env 1
      map primaryKey claimed `shouldBe` [primaryKey next]

    it "is claimed ahead of its own scheduled work" $ \env -> do
      now <- getCurrentTime
      let key = "grp-stranded-scheduled"
          later = setNotVisibleUntil (Just (addUTCTime 3600 now)) (defaultGroupedJob key (mkMessage "later"))
      claimedAfterCrash env key 1 [later] (const (pure ()))

  describe "a lapsed lease left behind by a later claim in its group" $ do
    let refused env stale =
          for_ stale $ \held -> do
            runM env (HL.setVisibilityTimeout 60 held) `shouldReturn` 0
            runM env (HL.setVisibilityTimeoutBatch 60 [held])
              >>= (`shouldBe` [JobReclaimed (primaryKey held) (claimSeq held) (claimSeq held + 1)])
            runM env (HL.ackJob held) `shouldReturn` 0
        insertInto env key = runM env . void . HL.insertJob . defaultGroupedJob key . mkMessage

    it "cannot renew or ack on its last attempt" $ \env -> do
      let key = "grp-void-exhausted"
      runM env $ void (HL.insertJob (setMaxAttempts (Just 1) (defaultGroupedJob key (mkMessage "last-attempt"))))
      stale <- runM env (HL.claimNextVisibleJobs (type payload) 1 1)
      threadDelay 1_200_000
      insertInto env key "next"
      length <$> claimJobs env 1 `shouldReturn` 1
      length stale `shouldBe` 1
      refused env stale

    it "cannot be renewed with a freshly read token" $ \env -> do
      let key = "grp-void-reread"
      runM env $ void (HL.insertJob (setMaxAttempts (Just 1) (defaultGroupedJob key (mkMessage "last-attempt"))))
      stale <- runM env (HL.claimNextVisibleJobs (type payload) 1 1)
      length stale `shouldBe` 1
      threadDelay 1_200_000
      insertInto env key "next"
      next <- claimJobs env 1
      length next `shouldBe` 1
      let renewReread =
            for stale $ \held -> do
              Just row <- runM env (HL.getJobById (primaryKey held)) :: IO (Maybe (JobRead payload))
              runM env (HL.setVisibilityTimeout 60 row)
      renewReread `shouldReturn` [0]
      traverse_ (runM env . HL.ackJob) next
      renewReread `shouldReturn` [0]

    it "cannot be renewed once cleared by hand, even with its group idle" $ \env -> do
      insertInto env "grp-void-self-cleared" "only"
      held <- claimJobs env 1
      traverse (runM env . HL.setVisibilityTimeout 0) held `shouldReturn` [1]
      traverse (runM env . HL.setVisibilityTimeout 60) held `shouldReturn` [0]
      length <$> claimJobs env 1 `shouldReturn` 1

    it "can be renewed beside a job from the same claim" $ \env -> do
      traverse_ (insertInto env "grp-void-same") ["first", "second"]
      batches <- runM env (HL.claimNextVisibleJobsBatched (type payload) 2 1 1)
      threadDelay 1_200_000
      traverse (runM env . HL.setVisibilityTimeout 60) (concatMap NE.toList batches) `shouldReturn` [1, 1]

    it "cannot renew or ack once a sibling outranks it" $ \env -> do
      let key = "grp-void-outranked"
      insertInto env key "first"
      stale <- runM env (HL.claimNextVisibleJobs (type payload) 1 1)
      insertInto env key "sibling"
      traverse_ (outrank env key . jobKey) stale
      threadDelay 1_200_000
      next <- claimJobs env 1
      length next `shouldBe` 1
      map primaryKey next `shouldNotBe` map primaryKey stale
      refused env stale

    it "cannot renew or ack the rest of a batch" $ \env -> do
      let key = "grp-void-batch"
      traverse_ (insertInto env key) ["first", "second", "third"]
      batches <- runM env (HL.claimNextVisibleJobsBatched (type payload) 3 1 1)
      let stale = concatMap NE.toList batches
      length stale `shouldBe` 3
      threadDelay 1_200_000
      taken <- map primaryKey <$> claimJobs env 1
      length taken `shouldBe` 1
      refused env (filter ((`notElem` taken) . primaryKey) stale)

    it "cannot renew or ack a lease cleared by hand" $ \env -> do
      let key = "grp-void-cleared"
      insertInto env key "first"
      stale <- claimJobs env 1
      insertInto env key "sibling"
      traverse_ (outrank env key . jobKey) stale
      traverse_ (runM env . HL.setVisibilityTimeout 0) stale
      next <- claimJobs env 1
      length next `shouldBe` 1
      map primaryKey next `shouldNotBe` map primaryKey stale
      refused env stale

    it "cannot renew or ack once suspended and resumed" $ \env -> do
      insertInto env "grp-void-suspended" "only"
      stale <- runM env (HL.claimNextVisibleJobs (type payload) 1 1)
      length stale `shouldBe` 1
      threadDelay 1_200_000
      for_ stale $ \held -> do
        runM env (HL.suspendJob @payload (primaryKey held)) `shouldReturn` 1
        runM env (HL.resumeJob @payload (primaryKey held)) `shouldReturn` 1
      refused env stale

    it "is voided once, not by every later claim" $ \env -> do
      let key = "grp-void-once"
      traverse_ (insertInto env key) ["first", "second", "third"]
      batches <- runM env (HL.claimNextVisibleJobsBatched (type payload) 3 1 1)
      threadDelay 1_200_000
      for_ [1, 2 :: Int] $ \_ -> claimJobs env 1 >>= traverse_ (runM env . HL.ackJob)
      left <- claimJobs env 1
      map claimSeq left `shouldBe` map ((+ 2) . claimSeq) (take 1 (concatMap NE.toList batches))

    it "cannot be extended once force-cancelled, with a freshly read token" $ \env -> do
      let key = "grp-void-flagged"
      insertInto env key "flagged"
      claimed <- claimJobs env 1
      length claimed `shouldBe` 1
      for_ claimed $ \held -> do
        runM env (HL.forceCancelJob @payload (primaryKey held)) `shouldReturn` 1
        Just flagged <- runM env (HL.getJobById (primaryKey held)) :: IO (Maybe (JobRead payload))
        runM env (HL.setVisibilityTimeout 0 flagged) `shouldReturn` 1
        insertInto env key "sibling"
        length <$> claimJobs env 1 `shouldReturn` 1
        runM env (HL.setVisibilityTimeout 60 flagged) `shouldReturn` 0

    it "keeps its token while no sibling is claimed" $ \env -> do
      insertInto env "grp-void-idle" "only"
      held <- runM env (HL.claimNextVisibleJobs (type payload) 1 1)
      threadDelay 1_200_000
      traverse (runM env . HL.setVisibilityTimeout 60) held `shouldReturn` [1]

  describe "setVisibilityTimeout" $ do
    it "counts from the call, not from the start of its transaction" $ \env -> do
      void $ runM env (HL.insertJob (defaultJob (mkMessage "late-extension")))
      [held] <- claimJobs env 1
      runM env (withDbTransaction (liftIO (threadDelay 2_500_000) >> HL.setVisibilityTimeout 2 held)) `shouldReturn` 1
      length <$> claimJobs env 1 `shouldReturn` 0

    it "extends visibility timeout for retry" $ \env -> do
      let job = setGroupKey (Just "visibility-extend-test") $ defaultJob (mkMessage "Test")

      void $ runM env (HL.insertJob job)
      claimed <- claimJobs env 1

      length claimed `shouldBe` 1

      -- Extend visibility timeout and verify it succeeded
      result1 <- runM env (HL.setVisibilityTimeout 120 (head claimed))
      result1 `shouldBe` 1

      -- The job is still not claimable
      claimed2 <- claimJobs env 1
      length claimed2 `shouldBe` 0

      -- Set a zeroed visibility timeout and verify it succeeded
      result2 <- runM env (HL.setVisibilityTimeout 0 (head claimed))
      result2 `shouldBe` 1

      -- The job is re-claimable now
      claimed' <- claimJobs env 1
      length claimed' `shouldBe` 1

    it "releases a row with attempts left into its group's ready count" $ \env -> do
      void $ runM env (HL.insertJob (setMaxAttempts (Just 2) $ defaultGroupedJob "release-ready" (mkMessage "retryable")))
      [claimed] <- claimJobs env 1
      groupReadyCount env "release-ready" `shouldReturn` Just 0
      void $ runM env (HL.setVisibilityTimeout 0 claimed)
      groupReadyCount env "release-ready" `shouldReturn` Just 1

    it "keeps a lapsed lease with no attempts left out of its group's next due" $ \env -> do
      void $ runM env (HL.insertJob (setMaxAttempts (Just 1) $ defaultGroupedJob "lapse-exhausted" (mkMessage "exhausted")))
      [_] <- runM env (HL.claimNextVisibleJobs (type payload) 1 60)
      groupHasNextDue env "lapse-exhausted" `shouldReturn` Just False

    it "keeps a released row with no attempts left out of its group's ready count" $ \env -> do
      void $ runM env (HL.insertJob (setMaxAttempts (Just 1) $ defaultGroupedJob "release-exhausted" (mkMessage "exhausted")))
      [claimed] <- claimJobs env 1
      void $ runM env (HL.setVisibilityTimeout 0 claimed)
      groupReadyCount env "release-exhausted" `shouldReturn` Just 0

    it "keeps an extended lease past the end of the original one" $ \env -> do
      Inserted _ <- runM env (HL.insertJob (defaultJob (mkMessage "extended-lease")))
      [claimed] <- runM env (HL.claimNextVisibleJobs (type payload) 1 0.5)
      runM env (HL.setVisibilityTimeout 120 claimed) `shouldReturn` 1
      threadDelay pastHalfSecondLeaseMicros
      claimJobs env 1 `shouldReturn` []

    it "supports fractional timeouts" $ \env -> do
      let job = defaultJob (mkMessage "fractional-timeout")
      void $ runM env (HL.insertJob job)

      -- Claim with fractional visibility timeout (0.5 seconds)
      claimed <- runM env (HL.claimNextVisibleJobs (type payload) 1 0.5)
      length claimed `shouldBe` 1

      -- Extend with fractional timeout
      result <- runM env (HL.setVisibilityTimeout 0.5 (head claimed))
      result `shouldBe` 1

      -- Wait for it to expire
      threadDelay pastHalfSecondLeaseMicros

      -- Claimable again
      reclaimed <- claimJobs env 1
      length reclaimed `shouldBe` 1

  describe "acking a finalizer while a DLQ retry restores its child" $ do
    let suspendsFor name ack = it name $ \env -> do
          parent :| [child] <- insertRollup env "retry-race-parent" ("retry-race-child" :| [])
          [claimedChild] <- claimJobs env 1
          runM env (HL.moveToDLQ "boom" claimedChild) `shouldReturn` 1
          [claimedParent] <- claimJobs env 1
          primaryKey claimedParent `shouldBe` primaryKey parent
          [dead] <- dlqAll env
          (restored, acked) <-
            commitOnceWaitedOn
              env
              (Admin.retryFromDLQ (DLQ.dlqPrimaryKey dead) :: m (Maybe (JobRead payload)))
              (ack claimedParent)
          fmap primaryKey restored `shouldBe` Just (primaryKey child)
          acked `shouldBe` (1 :: Int)
          assertSuspended env (primaryKey parent)
          [again] <- claimJobs env 1
          primaryKey again `shouldBe` primaryKey child
          runM env (HL.ackJob again) `shouldReturn` 1
          map primaryKey <$> claimJobs env 1 `shouldReturn` [primaryKey parent]
    suspendsFor "suspends it through ackJob" (fmap fromIntegral . HL.ackJob)
    suspendsFor "suspends it through ackJobsBatch" (fmap length . HL.ackJobsBatch . pure)

  describe "acking a parent twice" $ do
    let children = defaultJob (mkMessage "twice-a") :| [defaultJob (mkMessage "twice-b")]
        ackOne = fmap fromIntegral . HL.ackJob
        spawnThen ack held = withDbTransaction (HL.spawnChildren held children >> ack held)
        claimedParent env = do
          void $ runM env (HL.insertJob (defaultJob (mkMessage "twice-parent")))
          [held] <- claimJobs env 1
          pure held
        finishes env held = do
          kids <- claimJobs env 5
          map payload kids `shouldMatchList` [mkMessage "twice-a", mkMessage "twice-b"]
          for_ kids $ \kid -> runM env (HL.ackJob kid) `shouldReturn` 1
          [final] <- claimJobs env 5
          primaryKey final `shouldBe` primaryKey held
          runM env (HL.ackJob final) `shouldReturn` 1
          runM env (Admin.countJobs (type payload)) `shouldReturn` 0
        refusedBy name ack = do
          it (name <> " refuses the second while its children run") $ \env -> do
            held <- claimedParent env
            runM env (spawnThen ack held) `shouldReturn` (1 :: Int)
            runM env (ack held) `shouldReturn` 0
            assertSuspended env (primaryKey held)
            runM env (HL.setVisibilityTimeoutBatch 60 [held]) `shouldReturn` [JobSuspended (primaryKey held)]
            finishes env held
          it (name <> " refuses a second that waited on the first") $ \env -> do
            held <- claimedParent env
            commitOnceWaitedOn env (spawnThen ack held) (ack held) `shouldReturn` (1, 0)
            assertSuspended env (primaryKey held)
            finishes env held
          it (name <> " refuses the second once the children finished") $ \env -> do
            held <- claimedParent env
            runM env (spawnThen ack held) `shouldReturn` 1
            kids <- claimJobs env 5
            length <$> runM env (HL.ackJobsBatch kids) `shouldReturn` 2
            runM env (ack held) `shouldReturn` 0
            map primaryKey <$> claimJobs env 5 `shouldReturn` [primaryKey held]
    refusedBy "ackJob" ackOne
    refusedBy "ackJobsBatch" (fmap length . HL.ackJobsBatch . pure)

    it "refuses a DLQ move, retry or release under the acked claim" $ \env -> do
      held <- claimedParent env
      runM env (spawnThen ackOne held) `shouldReturn` 1
      runM env (HL.moveToDLQ "late" held) `shouldReturn` 0
      runM env (HL.retryJobAfter 0 "late" held) `shouldReturn` 0
      runM env (HL.releaseJobAfterLease held) `shouldReturn` 0
      finishes env held

    it "refuses a DLQ move that waited on the ack" $ \env -> do
      held <- claimedParent env
      commitOnceWaitedOn env (spawnThen ackOne held) (HL.moveToDLQ "late" held) `shouldReturn` (1, 0)
      dlqAll env `shouldReturn` []
      finishes env held

  describe "a refused DLQ move of a parent" $ do
    let leavesNoError name move = it (name <> " saves no child error on it") $ \env -> do
          parent :| [_child] <- insertRollup env "refused-parent" ("refused-child" :| [])
          [failing] <- claimJobs env 1
          runM env (HL.moveToDLQ "boom" failing) `shouldReturn` 1
          [stale] <- claimJobs env 1
          primaryKey stale `shouldBe` primaryKey parent
          runM env (HL.setVisibilityTimeout 0 stale) `shouldReturn` 1
          [live] <- claimJobs env 1
          runM env (HL.setVisibilityTimeout 0 live) `shouldReturn` 1
          runM env (move stale) `shouldReturn` 0
          [dead] <- dlqAll env
          Just restored <- runM env (Admin.retryFromDLQ @payload (DLQ.dlqPrimaryKey dead))
          [again] <- claimJobs env 1
          primaryKey again `shouldBe` primaryKey restored
          runM env (HL.ackJob again) `shouldReturn` 1
          [final] <- claimJobs env 1
          primaryKey final `shouldBe` primaryKey parent
          schemaName <- runM env getSchema
          seen <- runM env (Ops.readChildResultsRaw schemaName (HL.queueTable (type payload) m) (jobKey final))
          Ops.mergeRawChildResults seen `shouldBe` Map.empty
    leavesNoError "moveToDLQ" (HL.moveToDLQ "late")
    leavesNoError "moveToDLQBatch" (\job -> genericLength <$> HL.moveToDLQBatch [(job, "late")])
    leavesNoError "an exhausted sweep's move" $ \job -> do
      schemaName <- getSchema
      Ops.moveToDLQFields
        Ops.TakeLocks
        Tmpl.MoveIfExhausted
        schemaName
        (HL.queueTable (type payload) m)
        "late"
        Ops.DLQMoveTarget
          { Ops.moveJobId = jobKey job
          , Ops.moveClaimSeq = claimSeq job + 1
          , Ops.moveParentId = Nothing
          }

  describe "IgnoreWithin" $ do
    let within name = setDedupKey (Just (IgnoreWithin 3600 "within-key")) (defaultJob (mkMessage name))
        plain name = setDedupKey (Just (IgnoreDuplicate "within-key")) (defaultJob (mkMessage name))
        insertOne = fmap (length . insertedJob) . HL.insertJob . within
        insertBatch name = length . mapMaybe insertedJob <$> HL.insertJobsBatch [within name]
        insertBatch_ name = fromIntegral <$> HL.insertJobsBatch_ [within name]
        completeAll env = claimJobs env 10 >>= traverse_ (runM env . HL.ackJob)
        endWindows env = runM env $ do
          schemaName <- getSchema
          void $
            execStatement ("UPDATE " <> arbiterDedupWindowsTable schemaName <> " SET expires_at = NOW() - interval '1 second'") []
        inserts =
          [("insertJob", insertOne), ("insertJobsBatch", insertBatch), ("insertJobsBatch_", insertBatch_)]
            :: [(String, Text -> m Int)]

    for_ inserts $ \(name, insert) -> do
      it (name <> " skips a key inside its window after the job completes") $ \env -> do
        runM env (insert "first") `shouldReturn` 1
        runM env (insert "queued") `shouldReturn` 0
        completeAll env
        runM env (insert "completed") `shouldReturn` 0
        endWindows env
        runM env (insert "after") `shouldReturn` 1

      it (name <> " skips a key a concurrent transaction commits") $ \env ->
        commitOnceWaitedOn env (insert "first") (insert "second") `shouldReturn` (1, 0)

      it (name <> " inserts once a window ends, for one of two concurrent callers") $ \env -> do
        runM env (insert "first") `shouldReturn` 1
        completeAll env
        endWindows env
        commitOnceWaitedOn env (insert "second") (insert "third") `shouldReturn` (1, 0)

    it "two batches with the same keys in opposite order do not deadlock" $ \env ->
      for_ [1 .. 5 :: Int] $ \attempt -> do
        let keyed n =
              setDedupKey (Just (IgnoreWithin 3600 (T.pack (show attempt <> "-" <> show n)))) $
                defaultJob (mkMessage (T.pack (show n)))
            insertAll ns = length <$> runM env (mapMaybe insertedJob <$> HL.insertJobsBatch (map keyed ns))
        (up, down) <- concurrently (insertAll [1 .. 2000 :: Int]) (insertAll [2000, 1999 .. 1])
        up + down `shouldBe` 2000

    it "keeps the window of a job that moved to the DLQ" $ \env -> do
      runM env (insertOne "first") `shouldReturn` 1
      [held] <- claimJobs env 1
      void $ runM env (HL.moveToDLQ "boom" held)
      runM env (insertOne "second") `shouldReturn` 0

    it "a rolled back insert leaves its key free" $ \env -> do
      runM env (withDbTransaction (insertOne "first" >> liftIO (throwIO (userError "abort")))) `shouldThrow` anyIOException
      runM env (insertOne "second") `shouldReturn` 1

    it "does not start a window while a job without one has the key" $ \env -> do
      Inserted _ <- runM env (HL.insertJob (plain "plain"))
      runM env (insertOne "windowed") `shouldReturn` 0
      completeAll env
      Inserted _ <- runM env (HL.insertJob (plain "again"))
      completeAll env
      runM env (insertOne "windowed") `shouldReturn` 1

    it "skips a queued job whose window has ended" $ \env -> do
      runM env (insertOne "first") `shouldReturn` 1
      endWindows env
      runM env (insertOne "second") `shouldReturn` 0

    it "a batch keeps the first of a repeated key and the jobs without one" $ \env -> do
      let batch = [within "first", within "second", defaultJob (mkMessage "unkeyed")]
      jobs <- runM env (mapMaybe insertedJob <$> HL.insertJobsBatch batch)
      map payload jobs `shouldMatchList` [mkMessage "first", mkMessage "unkeyed"]
      completeAll env
      map payload <$> runM env (mapMaybe insertedJob <$> HL.insertJobsBatch batch) `shouldReturn` [mkMessage "unkeyed"]

    it "a refused tree starts no window" $ \env -> do
      let other = setDedupKey (Just (IgnoreWithin 3600 "within-other")) (defaultJob (mkMessage "other"))
      runM env (insertOne "first") `shouldReturn` 1
      completeAll env
      refused <- runM env (HL.insertJobTree (JT.rollup other (JT.leaf (within "leaf") :| [])))
      void refused `shouldSatisfy` either (const True) (const False)
      length . insertedJob <$> runM env (HL.insertJob other) `shouldReturn` 1

    it "reads its window back" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (within "first"))
      dedupKey inserted `shouldBe` Just (IgnoreWithin 3600 "within-key")

    for_ inserts $ \(name, insert) ->
      it (name <> " starts no window when a concurrent job without one takes the key") $ \env -> do
        commitOnceWaitedOn env (length . insertedJob <$> HL.insertJob (plain "plain")) (insert "windowed") `shouldReturn` (1, 0)
        completeAll env
        runM env (insert "after") `shouldReturn` 1

    it "a batch inserts a job without a window behind one its window refuses" $ \env -> do
      runM env (insertOne "first") `shouldReturn` 1
      completeAll env
      map payload <$> runM env (mapMaybe insertedJob <$> HL.insertJobsBatch [within "refused", plain "plain"])
        `shouldReturn` [mkMessage "plain"]

    it "a batch starts the window of a job that a later one replaces" $ \env -> do
      let replacing = setDedupKey (Just (ReplaceDuplicate "within-key")) (defaultJob (mkMessage "replacing"))
      map payload <$> runM env (mapMaybe insertedJob <$> HL.insertJobsBatch [within "replaced", replacing])
        `shouldReturn` [mkMessage "replacing"]
      completeAll env
      runM env (insertOne "second") `shouldReturn` 0

    it "a batch starts no window when its later job replaces a concurrent one" $ \env -> do
      let replacing = setDedupKey (Just (ReplaceDuplicate "within-key")) (defaultJob (mkMessage "replacing"))
      commitOnceWaitedOn
        env
        (length . insertedJob <$> HL.insertJob (plain "plain"))
        (length . mapMaybe insertedJob <$> HL.insertJobsBatch [within "refused", replacing])
        `shouldReturn` (1, 1)
      completeAll env
      runM env (insertOne "after") `shouldReturn` 1

    for_ inserts $ \(name, insert) ->
      it (name <> " leaves no job when a window opens while it waits") $ \env -> do
        let finish = Admin.listJobs (type payload) 10 0 >>= traverse_ (HL.cancelJob @payload . primaryKey)
        actOnceWaitedOn env (insertOne "first") finish (insert "second") `shouldReturn` (1, 0)
        length <$> claimJobs env 10 `shouldReturn` 0

    it "a window lasts its full length after the insert waits" $ \env -> do
      let short = setDedupKey (Just (IgnoreWithin 2 "within-key")) . defaultJob . mkMessage
          finish = do
            liftIO (threadDelay 2_200_000)
            Admin.listJobs (type payload) 10 0 >>= traverse_ (HL.cancelJob @payload . primaryKey)
      void $ actOnceWaitedOn env (HL.insertJob (plain "plain")) finish (HL.insertJob (short "waited"))
      completeAll env
      insertedJob <$> runM env (HL.insertJob (short "inside")) `shouldReturn` Nothing

    it "a window lasts its full length after the insert waits for a purge" $ \env -> do
      let short = setDedupKey (Just (IgnoreWithin 2 "within-key")) . defaultJob . mkMessage
          purge = getSchema >>= Ops.purgeDedupWindows
      void $ runM env (HL.insertJob (short "first"))
      completeAll env
      endWindows env
      (purged, inserted) <- actOnceWaitedOn env purge (liftIO (threadDelay 2_200_000)) (HL.insertJob (short "waited"))
      (purged, isJust (insertedJob inserted)) `shouldBe` (1, True)
      completeAll env
      insertedJob <$> runM env (HL.insertJob (short "inside")) `shouldReturn` Nothing

    it "a batch returns and claims its jobs in input order" $ \env -> do
      let keyed key = setDedupKey (Just (IgnoreWithin 3600 key)) (defaultJob (mkMessage key))
          names = ["c", "a", "none", "b"]
          jobs = [if name == "none" then defaultJob (mkMessage name) else keyed name | name <- names]
      map payload <$> runM env (mapMaybe insertedJob <$> HL.insertJobsBatch jobs) `shouldReturn` map mkMessage names
      map payload <$> claimJobs env 10 `shouldReturn` map mkMessage names

    it "a refused insert does not hold the key" $ \env -> do
      runM env (insertOne "first") `shouldReturn` 1
      completeAll env
      runM env (withDbTransaction (insertOne "refused" >> liftIO (timeout 2_000_000 (runM env (insertOne "second")))))
        `shouldReturn` Just 0

    it "purgeDedupWindows does not wait for an insert that renews a window" $ \env -> do
      runM env (insertOne "first") `shouldReturn` 1
      completeAll env
      endWindows env
      let purge = getSchema >>= Ops.purgeDedupWindows
      runM env (withDbTransaction (insertOne "renewed" >> liftIO (timeout 2_000_000 (runM env purge)))) `shouldReturn` Just 0
      runM env (insertOne "second") `shouldReturn` 0

    it "purgeDedupWindows deletes only ended windows" $ \env -> do
      let purge = runM env (getSchema >>= Ops.purgeDedupWindows)
      runM env (insertOne "first") `shouldReturn` 1
      purge `shouldReturn` 0
      endWindows env
      purge `shouldReturn` 1

  describe "a replace-dedup that waits on a finalizer gaining children" $ do
    let keyed name = setDedupKey (Just (ReplaceDuplicate "replace-race")) (defaultJob (mkMessage name))
        replaceOne = length . insertedJob <$> HL.insertJob (keyed "replacement")
        replaceBatch = length . mapMaybe insertedJob <$> HL.insertJobsBatch [keyed "replacement"]
        refusedBy name replace = do
          it (name <> " refuses one that spawned") $ \env -> do
            void $ runM env (HL.insertJob (keyed "original"))
            [held] <- claimJobs env 1
            let spawnAndAck = HL.spawnChildren held (defaultJob (mkMessage "spawned") :| []) >> HL.ackJob held
            commitOnceWaitedOn env spawnAndAck replace `shouldReturn` (1, 0)
            (fmap payload <$> getJob env (primaryKey held)) `shouldReturn` Just (mkMessage "original")
            assertSuspended env (primaryKey held)
          it (name <> " refuses one inserted with its tree") $ \env -> do
            let tree = JT.rollup (keyed "original") (JT.leaf (defaultJob (mkMessage "leaf")) :| [])
            (Right (parent :| _), replaced) <- commitOnceWaitedOn env (HL.insertJobTree tree) replace
            replaced `shouldBe` 0
            (fmap payload <$> getJob env (primaryKey parent)) `shouldReturn` Just (mkMessage "original")
            assertSuspended env (primaryKey parent)
    refusedBy "insertJob" replaceOne
    refusedBy "insertJobsBatch" replaceBatch

  describe "ackJobsBatch" $ do
    it "settles two batches over the same parents concurrently without deadlocking" $ \env -> do
      -- A bulk ack and a bulk DLQ move each hold one parent and want the other.
      -- Both take the union of parent locks up front.
      for_ [1 .. 8 :: Int] $ \round' -> do
        let name side = mkMessage ("lockorder-" <> T.pack (show round') <> "-" <> side)
            tree side =
              JT.rollup
                (defaultJob (name (side <> "-parent")))
                (JT.leaf (defaultJob (name (side <> "-ack"))) :| [JT.leaf (defaultJob (name (side <> "-dlq")))])
        Right _ <- runM env (HL.insertJobTree (tree "a"))
        Right _ <- runM env (HL.insertJobTree (tree "b"))
        children <- claimJobs env 4
        length children `shouldBe` 4
        let pick suffix = find ((== name suffix) . payload) children
            Just ackA = pick "a-ack"
            Just ackB = pick "b-ack"
            Just dlqA = pick "a-dlq"
            Just dlqB = pick "b-dlq"
        -- Opposite child order on each side.
        (acked, moved) <-
          concurrently
            (runM env (HL.ackJobsBatch [ackB, ackA]))
            (runM env (HL.moveToDLQBatch [(dlqA, "boom"), (dlqB, "boom")]))
        length acked `shouldBe` 2
        moved `shouldMatchList` map primaryKey [dlqA, dlqB]
        -- Both parents woke. The two settles serialized on the parent lock.
        parents <- claimJobs env 2
        length parents `shouldBe` 2
        runM env (HL.ackJobsBatch parents) >>= ((`shouldBe` 2) . length)
        runM env (Admin.listJobs (type payload) 100 0) >>= (`shouldBe` [])

    it "allows next jobs in groups to be claimed after batch ack" $ \env -> do
      let batch1 =
            [ setGroupKey (Just "batch-ack-test-1") $ defaultJob (mkMessage "First-A")
            , setGroupKey (Just "batch-ack-test-2") $ defaultJob (mkMessage "First-B")
            ]
          batch2 =
            [ setGroupKey (Just "batch-ack-test-1") $ defaultJob (mkMessage "Second-A")
            , setGroupKey (Just "batch-ack-test-2") $ defaultJob (mkMessage "Second-B")
            ]

      void $ runM env (HL.insertJobsBatch (batch1 <> batch2))

      -- Claim first jobs from each group
      claimed1 <- claimJobs env 10
      length claimed1 `shouldBe` 2

      -- Ack them in batch
      acked <- runM env (HL.ackJobsBatch claimed1)
      length acked `shouldBe` 2

      -- The second jobs are claimable now
      claimed2 <- claimJobs env 10
      length claimed2 `shouldBe` 2

  describe "setVisibilityTimeoutBatch" $ do
    it "extends visibility timeout for multiple jobs" $ \env -> do
      let jobs = [defaultJob (mkMessage $ "Job" <> T.pack (show index)) | index <- [1 .. 3 :: Int]]

      void $ runM env (HL.insertJobsBatch jobs)
      claimed <- claimJobs env 10

      length claimed `shouldBe` 3

      -- Extend visibility for all jobs in batch
      results <- runM env (HL.setVisibilityTimeoutBatch 120 claimed)
      let successes = [() | VisibilityExtended _ <- results]
      length successes `shouldBe` 3

      -- The jobs are still not claimable
      claimed2 <- claimJobs env 10
      length claimed2 `shouldBe` 0

      -- Reset visibility to zero for all
      _ <- runM env (HL.setVisibilityTimeoutBatch 0 claimed)

      -- The jobs are re-claimable now
      claimed' <- claimJobs env 10
      length claimed' `shouldBe` 3

    it "keeps a longer lease and waits on no summary another transaction holds" $ \env -> do
      let longKey = "grp-long-lease"
          heldKey = "grp-held-extend"
      runM env $ for_ [longKey, heldKey] $ \key -> void (HL.insertJob (defaultGroupedJob key (mkMessage key)))
      claimed <- claimJobs env 2
      length claimed `shouldBe` 2
      for_ (filter ((== Just longKey) . groupKey) claimed) $ \job -> runM env (HL.setVisibilityTimeout 3600 job)
      beat <- whileInserting env heldKey $ HL.setVisibilityTimeoutBatch 120 claimed
      fmap (\results -> length [() | VisibilityExtended _ <- results]) beat `shouldBe` Just 2
      leases <-
        runM env $ do
          schemaName <- getSchema
          execQuery
            ( "SELECT not_visible_until > NOW() + interval '600 seconds' AS long FROM "
                <> Schema.jobQueueTable schemaName (HL.queueTable (type payload) m)
                <> " WHERE group_key = ?"
            )
            [pval CText longKey]
            (col "long" CBool)
      leases `shouldBe` [True]

    it "clears no lease while another transaction holds its group summary" $ \env -> do
      let key = "grp-held-clear"
      runM env $ void (HL.insertJob (defaultGroupedJob key (mkMessage "held-head")))
      [claimedHead] <- claimJobs env 1
      beat <- whileInserting env key $ HL.setVisibilityTimeoutBatch 0 [claimedHead]
      beat `shouldBe` Just [VisibilityUnchanged (primaryKey claimedHead)]

    it "leaves a cleared lease cleared" $ \env -> do
      void $ runM env (HL.insertJob (defaultJob (mkMessage "cleared-lease")))
      [job] <- claimJobs env 1
      runM env (HL.setVisibilityTimeoutBatch 0 [job]) `shouldReturn` [VisibilityExtended (primaryKey job)]
      runM env (HL.setVisibilityTimeoutBatch 120 [job]) `shouldReturn` [VisibilityUnchanged (primaryKey job)]
      length <$> claimJobs env 1 `shouldReturn` 1

    it "returns JobGone for manually acked jobs (not an error)" $ \env -> do
      -- A batch handler acks some jobs before the heartbeat fires.
      let jobs = [defaultJob (mkMessage $ "Job" <> T.pack (show index)) | index <- [1 .. 5 :: Int]]

      void $ runM env (HL.insertJobsBatch jobs)
      claimed <- claimJobs env 10
      length claimed `shouldBe` 5

      -- Simulate handler manually acking 2 jobs mid-processing
      let (toAck, stillProcessing) = splitAt 2 claimed
      for_ toAck $ \job -> void $ runM env (HL.ackJob job)

      -- Now the heartbeat fires
      results <- runM env (HL.setVisibilityTimeoutBatch 120 claimed)

      -- The 2 acked jobs are JobGone
      let goneJobs = [jobId | JobGone jobId <- results]
      length goneJobs `shouldBe` 2

      -- The 3 still-processing jobs are VisibilityExtended
      let successJobs = [jobId | VisibilityExtended jobId <- results]
      length successJobs `shouldBe` 3

      -- Verify the IDs match
      sort goneJobs `shouldBe` sort (map primaryKey toAck)
      sort successJobs `shouldBe` sort (map primaryKey stillProcessing)

    it "leaves a finalizer a DLQ retry re-suspended out of the beat" $ \env -> do
      -- Window 1. A woken finalizer whose child comes back from the DLQ is
      -- re-suspended, which ends the claim.
      parent :| [child] <- insertRollup env "SuspendedFinalizer" ("SuspendedFinalizerChild" :| [])
      assertSuspended env (primaryKey parent)

      -- The child dies to the DLQ, which wakes the finalizer for its round.
      [claimedChild] <- claimJobs env 1
      primaryKey claimedChild `shouldBe` primaryKey child
      runM env (HL.moveToDLQ "boom" claimedChild) `shouldReturn` 1
      assertNotSuspended env (primaryKey parent)

      [claimedParent] <- claimJobs env 1
      primaryKey claimedParent `shouldBe` primaryKey parent
      void $ runM env (HL.setVisibilityTimeout 0 claimedParent)

      [dlqChild] <- dlqAll env
      Just _ <- runM env (Admin.retryFromDLQ @payload (DLQ.dlqPrimaryKey dlqChild))
      assertSuspended env (primaryKey parent)

      runM env (HL.setVisibilityTimeoutBatch 120 [claimedParent])
        >>= (`shouldBe` [JobSuspended (primaryKey parent)])
      runM env (HL.ackJob claimedParent) `shouldReturn` 0
      assertSuspended env (primaryKey parent)

    it "re-suspends a finalizer in retry backoff when a DLQ retry restores its child" $ \env -> do
      parent :| [_child] <- insertRollup env "BackoffFinalizer" ("BackoffFinalizerChild" :| [])
      [claimedChild] <- claimJobs env 1
      runM env (HL.moveToDLQ "boom" claimedChild) `shouldReturn` 1
      [claimedParent] <- claimJobs env 1
      primaryKey claimedParent `shouldBe` primaryKey parent
      runM env (HL.retryJobAfter 3600 "boom" claimedParent) `shouldReturn` 1

      [dlqChild] <- dlqAll env
      Just _ <- runM env (Admin.retryFromDLQ @payload (DLQ.dlqPrimaryKey dlqChild))
      assertSuspended env (primaryKey parent)

    it "runs a finalizer again when one batch ack settles it with its last child" $ \env -> do
      parent :| [_child] <- insertRollup env "SameBatchFinalizer" ("SameBatchChild" :| [])
      [failing] <- claimJobs env 1
      runM env (HL.moveToDLQ "boom" failing) `shouldReturn` 1
      [claimedParent] <- claimJobs env 1
      primaryKey claimedParent `shouldBe` primaryKey parent
      [dlqChild] <- dlqAll env
      Just _ <- runM env (Admin.retryFromDLQ @payload (DLQ.dlqPrimaryKey dlqChild))
      [claimedChild] <- claimJobs env 1
      sort <$> runM env (HL.ackJobsBatch [claimedParent, claimedChild])
        `shouldReturn` sort [primaryKey parent, primaryKey claimedChild]
      map primaryKey <$> claimJobs env 1 `shouldReturn` [primaryKey parent]

    it "refuses a flagged job to a lapsed claim carrying the same worker id" $ \env -> do
      let owner = UUID.nil
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "same-worker-flag")))
      let jobId = primaryKey inserted
      [stale] <- claimJobsAs env 1 owner
      void $ runM env (HL.setVisibilityTimeout 0 stale)
      [live] <- claimJobsAs env 1 owner
      claimSeq live `shouldBe` claimSeq stale + 1
      runM env (HL.forceCancelJob @payload jobId) `shouldReturn` 1

      runM env (HL.setVisibilityTimeoutBatch 120 [stale])
        >>= (`shouldBe` [JobReclaimed jobId (claimSeq stale) (claimSeq live + 1)])
      runM env (HL.setVisibilityTimeoutBatch 120 [live])
        >>= (`shouldBe` [JobCancelled jobId])

    it "refuses a heartbeat to a lapsed claim carrying the same worker id" $ \env -> do
      let owner = UUID.nil
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "same-worker-heartbeat")))
      let jobId = primaryKey inserted
      [stale] <- claimJobsAs env 1 owner
      void $ runM env (HL.setVisibilityTimeout 0 stale)
      [live] <- claimJobsAs env 1 owner

      runM env (HL.setVisibilityTimeoutBatch 3600 [stale])
        >>= (`shouldBe` [JobReclaimed jobId (claimSeq stale) (claimSeq live)])
      Just held <- getJob env jobId
      notVisibleUntil held `shouldBe` notVisibleUntil live

    it "reports a job force-cancelled twice as cancelled" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "double-flag")))
      let jobId = primaryKey inserted
      [held] <- claimJobsAs env 1 UUID.nil
      runM env (HL.forceCancelJob @payload jobId) `shouldReturn` 1
      runM env (HL.forceCancelJob @payload jobId) `shouldReturn` 1

      runM env (HL.setVisibilityTimeoutBatch 120 [held])
        >>= (`shouldBe` [JobCancelled jobId])

  describe "Handoff windows" $ do
    it "refuses a spawn to a lapsed claim carrying the same worker id" $ \env -> do
      let owner = UUID.nil
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "same-worker-spawn")))
      [stale] <- claimJobsAs env 1 owner
      void $ runM env (HL.setVisibilityTimeout 0 stale)
      [_live] <- claimJobsAs env 1 owner

      runM env (HL.spawnChildren stale (defaultJob (mkMessage "late-child") :| []))
        `shouldThrow` \JobGoneException {} -> True
      runM env (Admin.countJobs (type payload)) `shouldReturn` 1
      assertNotSuspended env (primaryKey inserted)

    it "refuses an ack's suspend to a lapsed claim carrying the same worker id" $ \env -> do
      let owner = UUID.nil
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "same-worker-suspend")))
      let jobId = primaryKey inserted
      [stale] <- claimJobsAs env 1 owner
      void $ runM env (HL.setVisibilityTimeout 0 stale)
      [live] <- claimJobsAs env 1 owner
      void $ runM env (HL.spawnChildren live (defaultJob (mkMessage "live-child") :| []))

      runM env (HL.ackJob stale) `shouldReturn` 0
      assertNotSuspended env jobId
      runM env (HL.ackJobsBatch [stale]) `shouldReturn` []
      assertNotSuspended env jobId

    it "refuses the retry write for a claim that was stolen" $ \env -> do
      -- Window 2.
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "window2")))
      [held] <- claimJobsAs env 1 UUID.nil
      void $ runM env (HL.setVisibilityTimeout 0 held)
      [stolen] <- claimJobsAs env 1 (UUID.fromWords 3 3 3 3)
      primaryKey stolen `shouldBe` primaryKey inserted
      claimSeq stolen `shouldNotBe` claimSeq held

      runM env (HL.retryJobAfter 60 "boom" held) `shouldReturn` 0
      runM env (HL.retryJobAfter 60 "boom" stolen) `shouldReturn` 1

    it "leaves a written retry's backoff alone when a tick lands on it" $ \env -> do
      -- Window 2, with the heartbeat as the second actor. The retry releases the
      -- row and keeps its token. The holder tells the two apart.
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "window2-backoff")))
      [held] <- claimJobsAs env 1 UUID.nil
      runM env (HL.retryJobAfter 3600 "boom" held) `shouldReturn` 1
      parked <- getJob env (primaryKey inserted)

      runM env (HL.setVisibilityTimeoutBatch 120 [held])
        >>= (`shouldBe` [VisibilityUnchanged (primaryKey inserted)])

      beaten <- getJob env (primaryKey inserted)
      (notVisibleUntil <$> beaten) `shouldBe` (notVisibleUntil <$> parked)

    it "reports a flagged job and a vanished one in the same tick" $ \env -> do
      -- Window 4.
      Inserted flagged <- runM env (HL.insertJob (defaultJob (mkMessage "window4-flagged")))
      Inserted vanished <- runM env (HL.insertJob (defaultJob (mkMessage "window4-gone")))
      claimed <- claimJobsAs env 2 UUID.nil
      length claimed `shouldBe` 2

      runM env (HL.forceCancelJob @payload (primaryKey flagged)) `shouldReturn` 1
      runM env (HL.cancelJob @payload (primaryKey vanished)) `shouldReturn` 1

      results <- runM env (HL.setVisibilityTimeoutBatch 120 claimed)
      results `shouldMatchList` [JobCancelled (primaryKey flagged), JobGone (primaryKey vanished)]

    it "sweeps a flagged job only once its lease lapses" $ \env -> do
      -- Window 5.
      let owner = UUID.nil
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "window5")))
      let jobId = primaryKey inserted
      claimed <- claimJobsAs env 1 owner
      length claimed `shouldBe` 1
      runM env (HL.forceCancelJob @payload jobId) `shouldReturn` 1

      sweepCancelled env [unJobId jobId] >>= (`shouldBe` [])

      -- The flag bumped the token. The lapse is written against the row's.
      Just flaggedRow <- getJob env jobId
      void $ runM env (HL.setVisibilityTimeout 0 flaggedRow)
      sweepCancelled env [unJobId jobId] >>= (`shouldBe` [unJobId jobId])
      assertGone env jobId

  describe "Guard pins" $ do
    let stealAfterLapse env inserted = do
          [held] <- claimJobsAs env 1 UUID.nil
          void $ runM env (HL.setVisibilityTimeout 0 held)
          [stolen] <- claimJobsAs env 1 (UUID.fromWords 5 5 5 5)
          primaryKey stolen `shouldBe` primaryKey inserted
          pure (held, stolen)
        suspendedFinalizer env name = do
          Inserted _ <- runM env (HL.insertJob (defaultJob (mkMessage name)))
          [held] <- claimJobsAs env 1 UUID.nil
          runM env . MA.withDbTransaction $ do
            void (HL.spawnChildren held (defaultJob (mkMessage (name <> "-kid")) :| []))
            void (HL.ackJob held)
          assertSuspended env (primaryKey held)
          pure held

    it "the cancelled delete leaves an unflagged sibling its holder still runs" $ \env -> do
      Inserted flagged <- runM env (HL.insertJob (defaultJob (mkMessage "pin-flagged")))
      Inserted sibling <- runM env (HL.insertJob (defaultJob (mkMessage "pin-sibling")))
      claimed <- claimJobsAs env 2 UUID.nil
      length claimed `shouldBe` 2
      runM env (HL.forceCancelJob @payload (primaryKey flagged)) `shouldReturn` 1

      deleteCancelledAs env UUID.nil claimed
        >>= (`shouldBe` [jobKey flagged])
      isJust <$> getJob env (primaryKey sibling) `shouldReturn` True

    it "a replace-dedup over a lapsed lease leaves the old holder no token to ack with" $ \env -> do
      let keyed name = setDedupKey (Just (ReplaceDuplicate "pin-replace")) (defaultJob (mkMessage name))
      Inserted _ <- runM env (HL.insertJob (keyed "pin-original"))
      [held] <- claimJobsAs env 1 UUID.nil
      void $ runM env (HL.setVisibilityTimeout 0 held)
      Replaced replaced <- runM env (HL.insertJob (keyed "pin-replacement"))
      primaryKey replaced `shouldBe` primaryKey held

      runM env (HL.ackJob held) `shouldReturn` 0
      (fmap payload <$> getJob env (primaryKey held)) `shouldReturn` Just (mkMessage "pin-replacement")

    it "does not claim a flagged job whose lease lapsed" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "pin-flag-lapsed")))
      [held] <- claimJobsAs env 1 UUID.nil
      runM env (HL.forceCancelJob @payload (primaryKey inserted)) `shouldReturn` 1
      Just flaggedRow <- getJob env (primaryKey inserted)
      void $ runM env (HL.setVisibilityTimeout 0 flaggedRow)

      claimJobs env 10 `shouldReturn` []
      primaryKey held `shouldBe` primaryKey inserted

    it "does not claim a flagged grouped head whose lease lapsed ahead of a ready sibling" $ \env -> do
      Inserted flagged <- runM env (HL.insertJob (defaultGroupedJob "pin-flag-group" (mkMessage "pin-flag-head")))
      Inserted sibling <- runM env (HL.insertJob (defaultGroupedJob "pin-flag-group" (mkMessage "pin-flag-next")))
      [held] <- claimJobsAs env 1 UUID.nil
      primaryKey held `shouldBe` primaryKey flagged
      runM env (HL.forceCancelJob @payload (primaryKey flagged)) `shouldReturn` 1
      Just flaggedRow <- getJob env (primaryKey flagged)
      void $ runM env (HL.setVisibilityTimeout 0 flaggedRow)

      claimed <- claimJobs env 10
      map primaryKey claimed `shouldNotContain` [primaryKey flagged]
      map primaryKey claimed `shouldSatisfy` all (== primaryKey sibling)

    it "does not claim a scheduled grouped job ahead of a ready sibling" $ \env -> do
      now <- getCurrentTime
      let future = truncateToMicros (addUTCTime 3600 now)
      Inserted scheduled <-
        runM env . HL.insertJob $
          setNotVisibleUntil (Just future) (setPriority 0 (defaultGroupedJob "pin-sched-group" (mkMessage "pin-sched")))
      Inserted ready <- runM env (HL.insertJob (setPriority 10 (defaultGroupedJob "pin-sched-group" (mkMessage "pin-ready"))))

      claimed <- claimJobs env 10
      map primaryKey claimed `shouldBe` [primaryKey ready]
      (notVisibleUntil =<<) <$> getJob env (primaryKey scheduled) `shouldReturn` Just future

    it "the exhausted sweep leaves a final attempt that is still running" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (setMaxAttempts (Just 1) (defaultJob (mkMessage "pin-last-attempt"))))
      [held] <- claimJobsAs env 1 UUID.nil
      attempts held `shouldBe` 1

      runM env (getSchema >>= \schemaName -> Ops.sweepExhaustedJobs schemaName [HL.queueTable (type payload) m])
        `shouldReturn` (0, [])
      isJust <$> getJob env (primaryKey inserted) `shouldReturn` True
      dlqAll env `shouldReturn` []

    it "the exhausted sweep names the jobs it cannot move and moves the rest" $ \env -> do
      let table = HL.queueTable (type payload) m
          exhausted name = setMaxAttempts (Just 1) (defaultJob (mkMessage name))
          alterDLQ change = do
            schemaName <- runM env getSchema
            withConn connStr $ \conn ->
              execute_ conn ("ALTER TABLE " <> Schema.jobQueueDLQTable schemaName table <> " " <> change)
      Inserted stuck <- runM env (HL.insertJob (exhausted "pin-sweep-stuck"))
      Inserted _moved <- runM env (HL.insertJob (exhausted "pin-sweep-moved"))
      held <- claimJobsAs env 2 UUID.nil
      for_ held $ \job -> runM env (HL.setVisibilityTimeout 0 job) `shouldReturn` 1
      alterDLQ ("ADD CONSTRAINT refuse_stuck CHECK (job_id <> " <> T.pack (show (jobKey stuck)) <> ") NOT VALID")
      (swept, failures) <-
        runM env (getSchema >>= \schemaName -> Ops.sweepExhaustedJobs schemaName [table])
          `finally` alterDLQ "DROP CONSTRAINT refuse_stuck"

      swept `shouldBe` 1
      map fst failures `shouldBe` [table]
      map (storedPayload . DLQ.jobSnapshot) <$> dlqAll env `shouldReturn` [mkMessage "pin-sweep-moved"]
      isJust <$> getJob env (primaryKey stuck) `shouldReturn` True

    it "the exhausted sweep leaves a suspended job on its last attempt" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (setMaxAttempts (Just 1) (defaultJob (mkMessage "pin-sweep-suspended"))))
      [held] <- claimJobsAs env 1 UUID.nil
      void $ runM env (HL.setVisibilityTimeout 0 held)
      runM env (HL.suspendJob @payload (primaryKey inserted)) `shouldReturn` 1

      runM env (getSchema >>= \schemaName -> Ops.sweepExhaustedJobs schemaName [HL.queueTable (type payload) m])
        `shouldReturn` (0, [])
      assertSuspended env (primaryKey inserted)
      dlqAll env `shouldReturn` []

    it "the exhausted sweep leaves a flagged job on its last attempt to the cancelled delete" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (setMaxAttempts (Just 1) (defaultJob (mkMessage "pin-sweep-flagged"))))
      [_held] <- runM env (HL.claimNextVisibleJobsAs (type payload) 1 1 UUID.nil)
      runM env (HL.forceCancelJob @payload (primaryKey inserted)) `shouldReturn` 1
      threadDelay pastLeaseMicros
      isJust <$> getJob env (primaryKey inserted) `shouldReturn` True

      runM env (getSchema >>= \schemaName -> Ops.sweepExhaustedJobs schemaName [HL.queueTable (type payload) m])
        `shouldReturn` (0, [])
      dlqAll env `shouldReturn` []

    it "a batch extend with a re-read suspended finalizer leaves it without a deadline" $ \env -> do
      held <- suspendedFinalizer env "pin-susp-reread"
      Just reread <- getJob env (primaryKey held)
      void $ runM env (HL.setVisibilityTimeoutBatch 3600 [reread])
      (notVisibleUntil =<<) <$> getJob env (primaryKey held) `shouldReturn` Nothing

    it "resume leaves a finalizer whose children are still queued suspended" $ \env -> do
      held <- suspendedFinalizer env "pin-resume-finalizer"
      runM env (HL.resumeJob @payload (primaryKey held)) `shouldReturn` 0
      assertSuspended env (primaryKey held)

    it "promote leaves a job whose delay has already passed" $ \env -> do
      past <- addUTCTime (-60) <$> getCurrentTime
      Inserted inserted <- runM env (HL.insertJob (setNotVisibleUntil (Just past) (defaultJob (mkMessage "pin-promote-due"))))
      runM env (HL.promoteJob @payload (primaryKey inserted)) `shouldReturn` 0

    it "a batch ack after a spawn suspends the job and hands back its attempt" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "pin-batch-spawn")))
      [held] <- claimJobsAs env 1 UUID.nil
      runM env . MA.withDbTransaction $ do
        void (HL.spawnChildren held (defaultJob (mkMessage "pin-batch-spawn-kid") :| []))
        void (HL.ackJobsBatch [held])
      assertSuspended env (primaryKey inserted)
      Just reread <- getJob env (primaryKey inserted)
      attempts reread `shouldBe` attempts held - 1

    it "a second batch release of the same claim hands back nothing" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "pin-double-release")))
      [held] <- claimJobsAs env 1 UUID.nil
      runM env (HL.releaseJobsBatchAfterLease [held]) `shouldReturn` [primaryKey inserted]
      runM env (HL.releaseJobsBatchAfterLease [held]) `shouldReturn` []

    it "a DLQ retry leaves a finalizer under a live lease unsuspended" $ \env -> do
      parent :| [child] <- insertRollup env "LiveLeaseFinalizer" ("LiveLeaseFinalizerChild" :| [])
      [claimedChild] <- claimJobs env 1
      primaryKey claimedChild `shouldBe` primaryKey child
      runM env (HL.moveToDLQ "boom" claimedChild) `shouldReturn` 1
      [claimedParent] <- claimJobs env 1
      primaryKey claimedParent `shouldBe` primaryKey parent

      [dlqChild] <- dlqAll env
      Just _ <- runM env (Admin.retryFromDLQ @payload (DLQ.dlqPrimaryKey dlqChild))
      assertNotSuspended env (primaryKey parent)

    it "reschedule refuses a flagged job whose lease lapsed" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "pin-reschedule-flagged")))
      [_held] <- runM env (HL.claimNextVisibleJobsAs (type payload) 1 1 UUID.nil)
      runM env (HL.forceCancelJob @payload (primaryKey inserted)) `shouldReturn` 1
      threadDelay pastLeaseMicros
      now <- getCurrentTime
      runM env (HL.rescheduleJob @payload (primaryKey inserted) now) `shouldReturn` 0

    it "reschedule refuses an exhausted job" $ \env -> do
      Inserted inserted <-
        runM env (HL.insertJob (setMaxAttempts (Just 1) (defaultJob (mkMessage "pin-reschedule-exhausted"))))
      [_held] <- runM env (HL.claimNextVisibleJobsAs (type payload) 1 1 UUID.nil)
      threadDelay pastLeaseMicros
      now <- getCurrentTime
      runM env (HL.rescheduleJob @payload (primaryKey inserted) now) `shouldReturn` 0

    it "reschedule moves a job whose lease was cleared" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "pin-reschedule-cleared")))
      [held] <- claimJobsAs env 1 UUID.nil
      runM env (HL.setVisibilityTimeout 0 held) `shouldReturn` 1
      later <- addUTCTime 3600 <$> getCurrentTime
      runM env (HL.rescheduleJob @payload (primaryKey inserted) later) `shouldReturn` 1
      runM env (HL.ackJob held) `shouldReturn` 0

    it "the cancelled sweep leaves an unflagged job whose lease lapsed" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "pin-sweep-unflagged")))
      [held] <- claimJobsAs env 1 UUID.nil
      void $ runM env (HL.setVisibilityTimeout 0 held)
      sweepCancelled env [jobKey inserted] `shouldReturn` []
      isJust <$> getJob env (primaryKey inserted) `shouldReturn` True

    it "a stale release leaves the claim that replaced it" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "pin-stale-release")))
      (held, stolen) <- stealAfterLapse env inserted

      runM env (HL.releaseJobAfterLease held) `shouldReturn` 0
      Just reread <- getJob env (primaryKey inserted)
      claimedBy reread `shouldBe` claimedBy stolen
      attempts reread `shouldBe` attempts stolen

    it "a stale extend leaves the claim that replaced it" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "pin-stale-extend")))
      (held, _) <- stealAfterLapse env inserted
      before' <- getJob env (primaryKey inserted)

      runM env (HL.setVisibilityTimeout 3600 held) `shouldReturn` 0
      (notVisibleUntil <$>) <$> getJob env (primaryKey inserted) `shouldReturn` (notVisibleUntil <$> before')

    it "an extend under the suspended finalizer's current token leaves it without a deadline" $ \env -> do
      held <- suspendedFinalizer env "pin-susp-extend"
      Just reread <- getJob env (primaryKey held)
      runM env (HL.setVisibilityTimeout 3600 reread) `shouldReturn` 0
      (notVisibleUntil =<<) <$> getJob env (primaryKey held) `shouldReturn` Nothing

    it "a retry under the suspended finalizer's current token leaves it without a deadline" $ \env -> do
      held <- suspendedFinalizer env "pin-susp-retry"
      Just reread <- getJob env (primaryKey held)
      runM env (HL.retryJobAfter 3600 "boom" reread) `shouldReturn` 0
      (notVisibleUntil =<<) <$> getJob env (primaryKey held) `shouldReturn` Nothing
      assertSuspended env (primaryKey held)

    it "a batch extend under the suspended finalizer's own token is refused" $ \env -> do
      held <- suspendedFinalizer env "pin-susp-beat"
      runM env (HL.setVisibilityTimeoutBatch 3600 [held]) `shouldReturn` [JobSuspended (primaryKey held)]
      (notVisibleUntil =<<) <$> getJob env (primaryKey held) `shouldReturn` Nothing

  describe "Tree locks" $
    it "locks an orphaned job's own subtree when its parent row is gone" $ \env -> do
      root :| [mid, leaf] <-
        insertTree env (rollupOver "orphan-root" (rollupOf "orphan-mid" ("orphan-leaf" :| []) :| []))

      lockedFromRoot env [jobKey leaf] `shouldReturn` 3
      deleteRowDirectly env (jobKey root)
      lockedFromRoot env [jobKey mid] `shouldReturn` 2

  describe "Job Deduplication" $ do
    it "IgnoreDuplicate names the job that holds the key (grouped and ungrouped)" $ \env -> do
      -- groupKey does not participate in dedup. The same key conflicts whether
      -- the jobs are grouped or ungrouped.
      let job1 =
            setDedupKey (Just (IgnoreDuplicate "unique-key-1")) $ defaultGroupedJob "dedup-ignore-test-1" (mkMessage "First")
          job2 =
            setDedupKey (Just (IgnoreDuplicate "unique-key-1")) $ defaultGroupedJob "dedup-ignore-test-2" (mkMessage "Second")

      Inserted inserted1 <- runM env (HL.insertJob job1)
      inserted2 <- runM env (HL.insertJob job2)

      inserted2 `shouldBe` Skipped (HeldByJob (primaryKey inserted1))
      payload inserted1 `shouldBe` mkMessage "First"

      -- Same conflict holds for ungrouped jobs sharing a dedup key.
      let ungrouped1 =
            setDedupKey (Just (IgnoreDuplicate "ungrouped-key")) $ defaultJob (mkMessage "Ungrouped1")
          ungrouped2 =
            setDedupKey (Just (IgnoreDuplicate "ungrouped-key")) $ defaultJob (mkMessage "Ungrouped2")

      Inserted insertedU1 <- runM env (HL.insertJob ungrouped1)
      insertedU2 <- runM env (HL.insertJob ungrouped2)
      insertedU2 `shouldBe` Skipped (HeldByJob (primaryKey insertedU1))
      payload insertedU1 `shouldBe` mkMessage "Ungrouped1"
    it "ReplaceDuplicate replaces existing job completely" $ \env -> do
      let job1 =
            setDedupKey (Just (ReplaceDuplicate "replace-key-1"))
              $ setPriority 10
              $ defaultGroupedJob "dedup-replace-test-1" (mkMessage "Original")
          job2 =
            setDedupKey (Just (ReplaceDuplicate "replace-key-1"))
              $ setPriority 5
              $ defaultGroupedJob "dedup-replace-test-2" (mkMessage "Replacement")

      Inserted inserted1 <- runM env (HL.insertJob job1)
      Replaced inserted2 <- runM env (HL.insertJob job2)

      -- Same job id.
      primaryKey inserted1 `shouldBe` primaryKey inserted2

      -- Payload and group carry the new values.
      payload inserted2 `shouldBe` mkMessage "Replacement"
      groupKey inserted2 `shouldBe` Just "dedup-replace-test-2"
      priority inserted2 `shouldBe` 5

      -- Attempts are reset
      attempts inserted2 `shouldBe` 0

    it "ReplaceDuplicate resets job state (attempts, errors)" $ \env -> do
      let job1 =
            setDedupKey (Just (ReplaceDuplicate "reset-key")) $ defaultGroupedJob "dedup-reset-test-1" (mkMessage "First")

      Inserted inserted1 <- runM env (HL.insertJob job1)

      -- Claim and fail the job to increment attempts
      claimed <- claimJobs env 1
      length claimed `shouldBe` 1
      claimed `shouldNotBe` []
      let claimedJob = head claimed
      attempts claimedJob `shouldBe` 1

      -- Update with error
      void $ runM env (HL.retryJobAfter 1 "Test error" claimedJob)

      -- Now insert replacement job
      let job2 =
            setDedupKey (Just (ReplaceDuplicate "reset-key")) $ defaultGroupedJob "dedup-reset-test-2" (mkMessage "Replacement")

      Replaced inserted2 <- runM env (HL.insertJob job2)

      -- The job is replaced with fresh state
      primaryKey inserted1 `shouldBe` primaryKey inserted2
      attempts inserted2 `shouldBe` 0
      lastError inserted2 `shouldBe` Nothing
      payload inserted2 `shouldBe` mkMessage "Replacement"

    it "ReplaceDuplicate is skipped when the existing job is actively claimed" $ \env -> do
      let job1 =
            setDedupKey (Just (ReplaceDuplicate "inflight-test-key")) $
              defaultGroupedJob "dedup-inflight-test-1" (mkMessage "Original")

      Inserted inserted1 <- runM env (HL.insertJob job1)

      -- Claim the job (attempts=1, last_error=NULL, not_visible_until > NOW).
      claimed <- claimJobs env 1
      length claimed `shouldBe` 1
      let claimedJob = head claimed
      attempts claimedJob `shouldBe` 1
      lastError claimedJob `shouldBe` Nothing

      -- A replace while in flight is skipped.
      let job2 =
            setDedupKey (Just (ReplaceDuplicate "inflight-test-key")) $
              defaultGroupedJob "dedup-inflight-test-2" (mkMessage "Replacement")

      replaced <- runM env (HL.insertJob job2)
      replaced `shouldBe` Skipped (HeldByJob (primaryKey inserted1))

      -- The original job is preserved unchanged. Make it visible and re-claim it.
      void $ runM env (HL.setVisibilityTimeout 0 claimedJob)
      reclaimed <- claimJobs env 1
      length reclaimed `shouldBe` 1
      primaryKey (head reclaimed) `shouldBe` primaryKey claimedJob
      payload (head reclaimed) `shouldBe` mkMessage "Original"

    it "ReplaceDuplicate is skipped for a force-cancel-flagged job" $ \env -> do
      let job1 =
            setDedupKey (Just (ReplaceDuplicate "flagged-test-key")) $
              defaultGroupedJob "dedup-flagged-test-1" (mkMessage "Original")
      Inserted inserted1 <- runM env (HL.insertJob job1)
      let jobId = primaryKey inserted1
      claimed <- claimJobsAs env 1 UUID.nil
      map primaryKey claimed `shouldBe` [jobId]
      runM env (HL.forceCancelJob @payload jobId) `shouldReturn` 1

      -- Lapse the lease. The refusal below is the flag's.
      Just flaggedRow <- getJob env jobId
      void $ runM env (HL.setVisibilityTimeout 0 flaggedRow)

      let job2 =
            setDedupKey (Just (ReplaceDuplicate "flagged-test-key")) $
              defaultGroupedJob "dedup-flagged-test-2" (mkMessage "Replacement")
      runM env (HL.insertJob job2) >>= (`shouldBe` Skipped (HeldByJob jobId))

      Just untouched <- getJob env jobId
      payload untouched `shouldBe` mkMessage "Original"
      claimJobs env 1 >>= (`shouldBe` [])

      deleteCancelledAs env UUID.nil claimed >>= (`shouldBe` [unJobId jobId])
      Inserted fresh <- runM env (HL.insertJob job2)
      payload fresh `shouldBe` mkMessage "Replacement"

    it "ReplaceDuplicate is skipped when a retried job is running its next attempt" $ \env -> do
      let job1 =
            setDedupKey (Just (ReplaceDuplicate "retry-live-key")) $
              defaultGroupedJob "dedup-retry-live-1" (mkMessage "Original")
      Inserted original <- runM env (HL.insertJob job1)
      claimed <- claimJobs env 1
      void $ runM env (HL.retryJobAfter 0 "Simulated failure" (head claimed))
      reclaimed <- claimJobs env 1
      length reclaimed `shouldBe` 1
      lastError (head reclaimed) `shouldBe` Just "Simulated failure"

      let job2 =
            setDedupKey (Just (ReplaceDuplicate "retry-live-key")) $
              defaultGroupedJob "dedup-retry-live-2" (mkMessage "Replacement")
      replaced <- runM env (HL.insertJob job2)
      replaced `shouldBe` Skipped (HeldByJob (primaryKey original))

    it "IgnoreDuplicate and ReplaceDuplicate with same key conflict" $ \env -> do
      let job1 =
            setDedupKey (Just (IgnoreDuplicate "cross-strategy-key")) $ defaultJob (mkMessage "IgnoreFirst")
          job2 =
            setDedupKey (Just (ReplaceDuplicate "cross-strategy-key")) $ defaultJob (mkMessage "ReplaceSecond")

      Inserted inserted1 <- runM env (HL.insertJob job1)
      Replaced inserted2 <- runM env (HL.insertJob job2)

      -- ReplaceDuplicate conflicts with the existing key and replaces it
      primaryKey inserted1 `shouldBe` primaryKey inserted2
      payload inserted2 `shouldBe` mkMessage "ReplaceSecond"

  describe "insertJobsBatch Deduplication" $ do
    it "returns one result per job, in input order" $ \env -> do
      let ignored key = setDedupKey (Just (IgnoreDuplicate key)) . defaultJob . mkMessage
          replacing key = setDedupKey (Just (ReplaceDuplicate key)) . defaultJob . mkMessage
      Inserted held <- runM env (HL.insertJob (ignored "result-held" "held"))
      Inserted idle <- runM env (HL.insertJob (replacing "result-idle" "idle"))
      results <-
        runM env . HL.insertJobsBatch $
          [ defaultJob (mkMessage "plain 1")
          , ignored "result-held" "refused"
          , ignored "result-twice" "first"
          , setPriority 5 (replacing "result-idle" "replacement")
          , ignored "result-twice" "second"
          , defaultJob (mkMessage "plain 2")
          , replacing "result-last" "loses"
          , replacing "result-last" "wins"
          ]
      case results of
        [Inserted plain1, refused, Inserted first, Replaced replaced, second, Inserted plain2, loses, Inserted wins] -> do
          map payload [plain1, first, replaced, plain2, wins]
            `shouldBe` map mkMessage ["plain 1", "first", "replacement", "plain 2", "wins"]
          primaryKey replaced `shouldBe` primaryKey idle
          priority replaced `shouldBe` 5
          [refused, second, loses]
            `shouldBe` map (Skipped . HeldByJob . primaryKey) [held, first, wins]
        _ -> expectationFailure ("unexpected results: " <> show results)

    it "gives the row to the ignore that an open window did not refuse" $ \env -> do
      let within = setDedupKey (Just (IgnoreWithin 60 "result-within")) . defaultJob . mkMessage
          ignored = setDedupKey (Just (IgnoreDuplicate "result-within")) . defaultJob . mkMessage
      Inserted opener <- runM env (HL.insertJob (within "opener"))
      runM env (HL.cancelJob @payload (primaryKey opener)) `shouldReturn` 1
      results <- runM env (HL.insertJobsBatch [within "refused", ignored "written"])
      case results of
        [Skipped (HeldByJob holder), Inserted row] -> do
          payload row `shouldBe` mkMessage "written"
          holder `shouldBe` primaryKey row
        _ -> expectationFailure ("unexpected results: " <> show results)

    it "names the open window when no job holds the key" $ \env -> do
      let within = setDedupKey (Just (IgnoreWithin 60 "result-window")) . defaultJob . mkMessage
      Inserted opener <- runM env (HL.insertJob (within "opener"))
      runM env (HL.cancelJob @payload (primaryKey opener)) `shouldReturn` 1
      started <- getCurrentTime
      single <- runM env (HL.insertJob (within "single"))
      batch <- runM env (HL.insertJobsBatch [within "batch"])
      case single : batch of
        [Skipped (HeldByWindow openUntil), Skipped (HeldByWindow again)] -> do
          openUntil `shouldSatisfy` (> started)
          again `shouldBe` openUntil
        results -> expectationFailure ("unexpected results: " <> show results)

    let keyed strategy key = setDedupKey (Just (strategy key)) (defaultJob (mkMessage key))
    for_ [("IgnoreDuplicate", IgnoreDuplicate), ("ReplaceDuplicate", ReplaceDuplicate)] $ \(strategyName, strategy) -> do
      for_
        [("insertJobsBatch", fmap length . HL.insertJobsBatch), ("insertJobsBatch_", fmap fromIntegral . HL.insertJobsBatch_)]
        $ \(name, insert) ->
          it (name <> " does not deadlock on the same " <> strategyName <> " keys in opposite order") $ \env ->
            for_ [1 .. 5 :: Int] $ \attempt -> do
              let keys = [T.pack (show attempt <> "-" <> show n) | n <- [1 .. 2000 :: Int]]
                  insertAll order = runM env (insert (map (keyed strategy) order)) :: IO Int
              void $ concurrently (insertAll keys) (insertAll (reverse keys))
              runM env (Admin.countJobs (type payload)) `shouldReturn` fromIntegral (attempt * length keys)

      it ("insertJobsBatch returns and claims " <> strategyName <> " jobs in input order") $ \env -> do
        let names = ["c", "a", "none", "b"]
            jobs = [if name == "none" then defaultJob (mkMessage name) else keyed strategy name | name <- names]
        map payload . mapMaybe insertedJob <$> runM env (HL.insertJobsBatch jobs) `shouldReturn` map mkMessage names
        map payload <$> claimJobs env 10 `shouldReturn` map mkMessage names

    for_
      [("insertJobsBatch", fmap length . HL.insertJobsBatch), ("insertJobsBatch_", fmap fromIntegral . HL.insertJobsBatch_)]
      $ \(name, insert) -> do
        it (name <> " does not lock the queued job of a key it skips") $ \env -> do
          void $ runM env (HL.insertJob (keyed IgnoreDuplicate "held"))
          [held] <- claimJobs env 1
          let skipThenAck = do
                void (insert [keyed IgnoreDuplicate "held", keyed IgnoreDuplicate "other"])
                liftIO (timeout 2_000_000 (runM env (void (HL.ackJob held))))
          runM env (withDbTransaction skipThenAck) `shouldReturn` Just ()

    it "batch insert cross-strategy conflict (IgnoreDuplicate then ReplaceDuplicate)" $ \env -> do
      -- Pre-insert with IgnoreDuplicate
      let existingJob =
            setDedupKey (Just (IgnoreDuplicate "batch-cross-key")) $ defaultJob (mkMessage "IgnoreFirst")
      Inserted original <- runM env (HL.insertJob existingJob)

      -- Batch insert with ReplaceDuplicate on the same key
      let batchJobs =
            [ setDedupKey (Just (ReplaceDuplicate "batch-cross-key")) $ defaultJob (mkMessage "ReplaceSecond")
            ]

      inserted <- runM env (mapMaybe insertedJob <$> HL.insertJobsBatch batchJobs)
      -- ReplaceDuplicate replaces the existing IgnoreDuplicate job
      length inserted `shouldBe` 1
      primaryKey (head inserted) `shouldBe` primaryKey original
      payload (head inserted) `shouldBe` mkMessage "ReplaceSecond"

    it "batch ReplaceDuplicate does not replace in-flight job" $ \env -> do
      -- Insert and claim a job, making it actively owned by a worker.
      let existingJob =
            setDedupKey (Just (ReplaceDuplicate "batch-inflight-key")) $ defaultJob (mkMessage "InFlight")
      Inserted _ <- runM env (HL.insertJob existingJob)
      claimed <- claimJobs env 1
      length claimed `shouldBe` 1
      -- Job is now in-flight: attempts=1, not_visible_until > NOW, last_error IS NULL

      -- Batch insert with ReplaceDuplicate on the same key
      let batchJobs =
            [ setDedupKey (Just (ReplaceDuplicate "batch-inflight-key")) $ defaultJob (mkMessage "Replacement")
            , defaultJob (mkMessage "Other")
            ]

      inserted <- runM env (mapMaybe insertedJob <$> HL.insertJobsBatch batchJobs)
      -- The in-flight job is kept. Only "Other" is inserted
      length inserted `shouldBe` 1
      payload (head inserted) `shouldBe` mkMessage "Other"

    it "mixed strategies within batch: ReplaceDuplicate takes precedence" $ \env -> do
      let batchJobs =
            [ setDedupKey (Just (IgnoreDuplicate "mixed-key")) $ defaultJob (mkMessage "First")
            , defaultJob (mkMessage "Middle")
            , setDedupKey (Just (ReplaceDuplicate "mixed-key")) $ defaultJob (mkMessage "Last")
            ]

      inserted <- runM env (mapMaybe insertedJob <$> HL.insertJobsBatch batchJobs)
      -- First is dropped. Middle and Last are kept.
      length inserted `shouldBe` 2
      map payload inserted `shouldMatchList` [mkMessage "Middle", mkMessage "Last"]

      let dedupJobs = filter (\job -> dedupKey job /= Nothing) inserted
      length dedupJobs `shouldBe` 1
      payload (head dedupJobs) `shouldBe` mkMessage "Last"
      dedupKey (head dedupJobs) `shouldBe` Just (ReplaceDuplicate "mixed-key")

    it "batch ReplaceDuplicate succeeds when job is in retry backoff" $ \env -> do
      -- Insert, claim, then fail the job (putting it in retry backoff)
      let existingJob =
            setDedupKey (Just (ReplaceDuplicate "batch-backoff-key")) $ defaultJob (mkMessage "WillFail")
      Inserted original <- runM env (HL.insertJob existingJob)
      claimed <- claimJobs env 1
      void $ runM env (HL.retryJobAfter 5 "Simulated failure" (head claimed))

      -- Batch insert with ReplaceDuplicate succeeds on a job in backoff
      let batchJobs =
            [ setDedupKey (Just (ReplaceDuplicate "batch-backoff-key")) $ defaultJob (mkMessage "FreshReplacement")
            ]

      inserted <- runM env (mapMaybe insertedJob <$> HL.insertJobsBatch batchJobs)
      length inserted `shouldBe` 1
      primaryKey (head inserted) `shouldBe` primaryKey original
      payload (head inserted) `shouldBe` mkMessage "FreshReplacement"
      attempts (head inserted) `shouldBe` 0
      lastError (head inserted) `shouldBe` Nothing

    it "batch ReplaceDuplicate does not replace a retried job running its next attempt" $ \env -> do
      let existingJob =
            setDedupKey (Just (ReplaceDuplicate "batch-retry-live-key")) $ defaultJob (mkMessage "Original")
      Inserted _ <- runM env (HL.insertJob existingJob)
      claimed <- claimJobs env 1
      void $ runM env (HL.retryJobAfter 0 "Simulated failure" (head claimed))
      reclaimed <- claimJobs env 1
      length reclaimed `shouldBe` 1

      let batchJobs =
            [ setDedupKey (Just (ReplaceDuplicate "batch-retry-live-key")) $ defaultJob (mkMessage "Replacement")
            , defaultJob (mkMessage "Other")
            ]
      inserted <- runM env (mapMaybe insertedJob <$> HL.insertJobsBatch batchJobs)
      map payload inserted `shouldBe` [mkMessage "Other"]

  describe "updateJobForRetry" $ do
    it "updates job with error message and visibility timeout" $ \env -> do
      let job = setGroupKey (Just "retry-update-test") $ defaultJob (mkMessage "Test")

      void $ runM env (HL.insertJob job)
      claimed <- claimJobs env 1

      length claimed `shouldBe` 1
      let claimedJob = head claimed
      attempts claimedJob `shouldBe` 1
      lastError claimedJob `shouldBe` Nothing

      -- Update for retry with error
      retryResult <- runM env (HL.retryJobAfter 5 "Something went wrong" claimedJob)
      retryResult `shouldBe` 1

      -- The job is not claimable during its backoff.
      claimed2 <- claimJobs env 1
      length claimed2 `shouldBe` 0

      -- The error message is persisted.
      Just updated <- getJob env (primaryKey claimedJob)
      lastError updated `shouldBe` Just "Something went wrong"
      attempts updated `shouldBe` 1 -- attempts unchanged by updateJobForRetry
    it "clears claimed_by on retry" $ \env -> do
      void $ runM env (HL.insertJob (defaultJob (mkMessage "retry-clears-claimed-by")))
      claimed <- runM env (HL.claimNextVisibleJobsAs (type payload) 1 60 UUID.nil)
      length claimed `shouldBe` 1
      let claimedJob = head claimed
      claimedBy claimedJob `shouldBe` Just UUID.nil

      void $ runM env (HL.retryJobAfter 5 "boom" claimedJob)

      Just updated <- getJob env (primaryKey claimedJob)
      claimedBy updated `shouldBe` Nothing
    it "does not retry a force-cancel-flagged job" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "cancel-then-retry")))
      claimed <- runM env (HL.claimNextVisibleJobsAs (type payload) 1 60 UUID.nil)
      length claimed `shouldBe` 1

      flagged <- runM env (HL.forceCancelJob @payload (primaryKey inserted))
      flagged `shouldBe` 1

      retried <- runM env (HL.retryJobAfter 5 "boom" (head claimed))
      retried `shouldBe` 0

      getJob env (primaryKey inserted) >>= (`shouldSatisfy` isJust)
  describe "Dead Letter Queue Operations" $ do
    it "moveToDLQ moves failed job to DLQ and removes from main queue" $ \env -> do
      let job = setGroupKey (Just "dlq-move-test") $ defaultJob (mkMessage "Failed")

      Inserted _inserted <- runM env (HL.insertJob job)
      claimed <- claimJobs env 1
      length claimed `shouldBe` 1
      let claimedJob = head claimed

      -- Update the job in the DB to have an error message and make it immediately visible
      void $ runM env (HL.retryJobAfter 0 "Job failed" claimedJob)

      -- Claim the job again to get the updated state (attempts=2, last_error is now set)
      updatedClaimed <- claimJobs env 1
      length updatedClaimed `shouldBe` 1
      let jobToDLQ = head updatedClaimed

      -- Move to DLQ with final error message
      rowsAffected <- runM env (HL.moveToDLQ "Final failure" jobToDLQ)
      rowsAffected `shouldBe` 1

      -- The job is out of the main queue
      allJobs <- claimJobs env 10
      length allJobs `shouldBe` 0

      -- The job is in the DLQ with the final error message
      dlqJobs <- dlqAll env
      length dlqJobs `shouldBe` 1
      let dlqJobSnapshot = DLQ.jobSnapshot (head dlqJobs)
      storedPayload dlqJobSnapshot `shouldBe` mkMessage "Failed"
      lastError dlqJobSnapshot `shouldBe` Just "Final failure"
      attempts dlqJobSnapshot `shouldBe` 2

    it "retryFromDLQ moves job back to main queue with attempts reset" $ \env -> do
      let job = setGroupKey (Just "dlq-retry-test") $ defaultJob (mkMessage "Retry")

      Inserted _inserted <- runM env (HL.insertJob job)
      claimed <- claimJobs env 1
      claimed `shouldNotBe` []
      let claimedJob = head claimed

      -- Move to DLQ
      void $ runM env (HL.moveToDLQ "Failed" claimedJob)

      -- Get DLQ job
      dlqJobs <- dlqAll env
      length dlqJobs `shouldBe` 1

      -- Retry from DLQ
      Just retried <- runM env (Admin.retryFromDLQ (DLQ.dlqPrimaryKey (head dlqJobs)))
      attempts retried `shouldBe` 0
      lastError retried `shouldBe` Nothing
      payload retried `shouldBe` mkMessage "Retry"
      isRollup retried `shouldBe` False

      -- Claimable from the main queue
      claimed2 <- claimJobs env 1
      length claimed2 `shouldBe` 1
      payload (head claimed2) `shouldBe` mkMessage "Retry"

      -- Removed from the DLQ
      dlqJobs2 <- dlqAll env
      length dlqJobs2 `shouldBe` 0

    it "retryFromDLQWithPayload re-inserts the replacement payload and its label" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (setGroupKey (Just "dlq-edit") (defaultJob (mkMessage "Original"))))
      claimed <- claimJobs env 1
      void $ runM env (HL.moveToDLQ "Failed" (head claimed))
      dlqJobs <- dlqAll env
      Just retried <- runM env (Admin.retryFromDLQWithPayload (DLQ.dlqPrimaryKey (head dlqJobs)) (mkMessage "Edited"))
      primaryKey retried `shouldBe` primaryKey inserted
      attempts retried `shouldBe` 0
      groupKey retried `shouldBe` Just "dlq-edit"
      payload retried `shouldBe` mkMessage "Edited"
      jobKind (payloadKeys retried) `shouldBe` kindOf (mkMessage "Edited" :: payload)
      fmap payload <$> getJob env (primaryKey inserted) `shouldReturn` Just (mkMessage "Edited")

    it "retryFromDLQ advances the claim token, so the pre-DLQ claim cannot ack it" $ \env -> do
      Inserted _inserted <- runM env (HL.insertJob (defaultJob (mkMessage "dlq-retry-token")))
      claimed <- claimJobs env 1
      claimSeq (head claimed) `shouldBe` 1
      void $ runM env (HL.moveToDLQ "Failed" (head claimed))

      dlqJobs <- dlqAll env
      Just retried <- runM env (Admin.retryFromDLQ @payload (DLQ.dlqPrimaryKey (head dlqJobs)))
      claimSeq retried `shouldBe` 2

      runM env (HL.ackJob (head claimed)) `shouldReturn` 0
      getJob env (primaryKey retried) >>= (`shouldSatisfy` isJust)

    it "an exhausted-sweep move refuses a job whose release restored the attempt" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob $ setMaxAttempts (Just 1) $ defaultJob (mkMessage "sweep-release"))
      claimed <- claimJobsAs env 1 UUID.nil
      map attempts claimed `shouldBe` [1]
      runM env (HL.releaseJobAfterLease (head claimed)) `shouldReturn` 1

      -- Make the job visible. Only the attempt budget can refuse the move.
      runM env (HL.promoteJob @payload (primaryKey inserted)) `shouldReturn` 1

      -- The sweep's snapshot, taken while the job was still out of attempts.
      moved <- runM env $ do
        schemaName <- getSchema
        Ops.moveToDLQFields
          Ops.TakeLocks
          Tmpl.MoveIfExhausted
          schemaName
          (HL.queueTable (type payload) m)
          "max attempts exceeded (reaper sweep)"
          Ops.DLQMoveTarget
            { Ops.moveJobId = jobKey inserted
            , Ops.moveClaimSeq = claimSeq (head claimed)
            , Ops.moveParentId = Nothing
            }
      moved `shouldBe` 0
      dlqAll env >>= (`shouldBe` [])
      getJob env (primaryKey inserted) >>= (`shouldSatisfy` isJust)

    it "retryFromDLQ returns Nothing for non-existent DLQ job" $ \env -> do
      -- Fabricate a DLQ job with a bogus ID
      let job = setGroupKey (Just "dlq-phantom") $ defaultJob (mkMessage "Phantom")
      Inserted _inserted <- runM env (HL.insertJob job)
      claimed <- claimJobs env 1
      void $ runM env (HL.moveToDLQ "err" (head claimed))
      dlqJobs <- runM env (Admin.listDLQJobs (type payload) 1 0)
      -- Delete it first, then retry the stale reference
      _ <- runM env (Admin.deleteDLQJob @payload (DLQ.dlqPrimaryKey (head dlqJobs)))
      result <- runM env (Admin.retryFromDLQ @payload (DLQ.dlqPrimaryKey (head dlqJobs)))
      result `shouldBe` Nothing

    it "deleteDLQJob returns 0 for non-existent DLQ job" $ \env -> do
      let job = setGroupKey (Just "dlq-ghost") $ defaultJob (mkMessage "Ghost")
      Inserted _inserted <- runM env (HL.insertJob job)
      claimed <- claimJobs env 1
      void $ runM env (HL.moveToDLQ "err" (head claimed))
      dlqJobs <- runM env (Admin.listDLQJobs (type payload) 1 0)
      _ <- runM env (Admin.deleteDLQJob @payload (DLQ.dlqPrimaryKey (head dlqJobs)))
      -- A second delete returns 0
      deletedAgain <- runM env (Admin.deleteDLQJob @payload (DLQ.dlqPrimaryKey (head dlqJobs)))
      deletedAgain `shouldBe` 0

    it "deleteDLQJob permanently removes job from DLQ" $ \env -> do
      let job = setGroupKey (Just "dlq-delete-test") $ defaultJob (mkMessage "Delete")

      Inserted _inserted <- runM env (HL.insertJob job)
      claimed <- claimJobs env 1
      claimed `shouldNotBe` []
      let claimedJob = head claimed

      -- Move to DLQ
      void $ runM env (HL.moveToDLQ "Delete me" claimedJob)

      -- Verify in DLQ
      dlqJobs <- dlqAll env
      length dlqJobs `shouldBe` 1

      -- Delete from DLQ
      deleted <- runM env (Admin.deleteDLQJob @payload (DLQ.dlqPrimaryKey (head dlqJobs)))
      deleted `shouldBe` 1

      -- Gone
      dlqJobs2 <- dlqAll env
      length dlqJobs2 `shouldBe` 0

    it "listDLQJobs supports pagination" $ \env -> do
      -- Insert and move 5 jobs to DLQ
      let jobs =
            [ setGroupKey (Just ("dlq-pagination-test-" <> T.pack (show index))) $
                defaultJob (mkMessage ("Job" <> T.pack (show index)))
            | index <- [1 .. 5 :: Int]
            ]

      for_ jobs $ \job -> do
        Inserted _inserted <- runM env (HL.insertJob job)
        claimed <- claimJobs env 1
        claimed `shouldNotBe` []
        let claimedJob = head claimed
        void $ runM env (HL.moveToDLQ "Failed" claimedJob)

      -- List first 2
      dlqJobs1 <- runM env (Admin.listDLQJobs (type payload) 2 0)
      length dlqJobs1 `shouldBe` 2

      -- List next 2
      dlqJobs2 <- runM env (Admin.listDLQJobs (type payload) 2 2)
      length dlqJobs2 `shouldBe` 2

      -- List last 1
      dlqJobs3 <- runM env (Admin.listDLQJobs (type payload) 2 4)
      length dlqJobs3 `shouldBe` 1

      -- All pages contain distinct jobs
      let allDlqIds = map DLQ.dlqPrimaryKey (dlqJobs1 ++ dlqJobs2 ++ dlqJobs3)
      findDuplicates allDlqIds `shouldBe` []

    it "retryFromDLQ drops dedup_key so the same key no longer dedups" $ \env -> do
      -- A DLQ'd job carrying an IgnoreDuplicate key.
      let job =
            setDedupKey (Just (IgnoreDuplicate "retry-drop-key")) $ defaultJob (mkMessage "RetryDropKey")
      Inserted _inserted <- runM env (HL.insertJob job)
      claimed <- claimJobs env 1
      void $ runM env (HL.moveToDLQ "boom" (head claimed))

      dlqJobs <- dlqAll env
      Just dlq <- pure (dlqNamed "RetryDropKey" dlqJobs)

      -- Retry restores the job with attempts reset and no dedup_key.
      Just retried <- runM env (Admin.retryFromDLQ @payload (DLQ.dlqPrimaryKey dlq))
      dedupKey retried `shouldBe` Nothing

      -- A fresh insert with the original key is not deduped.
      let again =
            setDedupKey (Just (IgnoreDuplicate "retry-drop-key")) $ defaultJob (mkMessage "RetryDropKeyAgain")
      Inserted insertedAgain <- runM env (HL.insertJob again)
      primaryKey insertedAgain `shouldNotBe` primaryKey retried
      payload insertedAgain `shouldBe` mkMessage "RetryDropKeyAgain"

  describe "Batched Claims (claimNextVisibleJobsBatched)" $ do
    let claimBatched env batchSize limit = runM env (HL.claimNextVisibleJobsBatched (type payload) batchSize limit 60)
        claimBatchedFlat env batchSize limit = concatMap NE.toList <$> claimBatched env batchSize limit

    it "respects batch size limit per group" $ \env -> do
      -- Insert 10 jobs in group batch-limit-test-1 and 10 in group batch-limit-test-2
      for_ [1 .. 10 :: Int] $ \index -> do
        void $ runM env (HL.insertJob (defaultGroupedJob "batch-limit-test-1" (mkMessage (T.pack $ "G1-" <> show index))))
        void $ runM env (HL.insertJob (defaultGroupedJob "batch-limit-test-2" (mkMessage (T.pack $ "G2-" <> show index))))

      -- Claim with batch size 3, limit 100
      batches <- claimBatched env 3 100 :: IO [NonEmpty (JobRead payload)]

      -- 2 batches of 3 jobs each, one per group
      length batches `shouldBe` 2
      for_ batches $ \batch -> NE.length batch `shouldBe` 3
      let batchGroups = map (\batch -> groupKey (NE.head batch)) batches
      batchGroups `shouldMatchList` [Just "batch-limit-test-1", Just "batch-limit-test-2"]

    it "respects overall limit across groups" $ \env -> do
      -- Insert 10 jobs each in 5 different groups
      for_ [1 .. 5 :: Int] $ \groupIndex ->
        for_ [1 .. 10 :: Int] $ \index ->
          void $
            runM
              env
              ( HL.insertJob
                  (defaultGroupedJob (T.pack $ "batch-overall-test-" <> show groupIndex) (mkMessage (T.pack $ "Job" <> show index)))
              )

      -- Claim with batch size 10, limit 3 batches. The SQL selects 3 groups, up
      -- to 10 jobs each.
      batches <- claimBatched env 10 3 :: IO [NonEmpty (JobRead payload)]

      -- Exactly 3 batches, one per group
      length batches `shouldBe` 3
      -- Every batch is grouped
      for_ batches $ \batch -> groupKey (NE.head batch) `shouldSatisfy` isJust

    it "ungrouped and grouped jobs compete fairly for batch slots" $ \env -> do
      -- Insert ungrouped first (low IDs), then grouped (high IDs)
      for_ [1 .. 3 :: Int] $ \index ->
        void $ runM env (HL.insertJob (defaultJob (mkMessage (T.pack $ "U" <> show index))))
      for_ [1 .. 2 :: Int] $ \index ->
        void $ runM env (HL.insertJob (defaultGroupedJob "fair-batch-a" (mkMessage (T.pack $ "Ga" <> show index))))
      for_ [1 .. 2 :: Int] $ \index ->
        void $ runM env (HL.insertJob (defaultGroupedJob "fair-batch-b" (mkMessage (T.pack $ "Gb" <> show index))))

      -- Claim with batchSize=2, limit=3 (3 batch slots)
      -- Slot allocation by FIFO (min_id):
      --   slot 1: ungrouped batch 1 (U1+U2, min_id=1)
      --   slot 2: ungrouped batch 2 (U3, min_id=3)
      --   slot 3: group "a" (Ga1+Ga2, min_id=4)
      -- Group "b" (min_id=6) gets no slot.
      batches <- claimBatched env 2 3 :: IO [NonEmpty (JobRead payload)]

      -- 3 batch slots: 2 ungrouped batches + 1 group batch
      length batches `shouldBe` 3
      let ungroupedBatches = filter (\batch -> groupKey (NE.head batch) == Nothing) batches
      let groupedBatches = filter (\batch -> groupKey (NE.head batch) /= Nothing) batches
      length ungroupedBatches `shouldBe` 2
      length groupedBatches `shouldBe` 1
      -- Ungrouped batches: sizes 2 and 1 (U1+U2, U3)
      sort (map NE.length ungroupedBatches) `shouldBe` [1, 2]
      -- Grouped batch: group "a" with 2 jobs
      NE.length (head groupedBatches) `shouldBe` 2
      groupKey (NE.head (head groupedBatches)) `shouldBe` Just "fair-batch-a"

    it "ranks an ungrouped batch by its head row" $ \env -> do
      -- The oldest ungrouped row carries the worst priority and is not the batch
      -- head. The batch ranks on the head's (priority, id) pair.
      void $ runM env (HL.insertJob (setPriority 5 $ defaultJob (mkMessage "SlotRankTail")))
      void $ runM env (HL.insertJob (setPriority 0 $ defaultGroupedJob "slot-head-rank" (mkMessage "SlotRankGroup")))
      void $ runM env (HL.insertJob (setPriority 0 $ defaultJob (mkMessage "SlotRankHead")))

      -- One slot. The group head has a lower id than the ungrouped head at the
      -- same priority and takes it.
      batches <- claimBatched env 2 1 :: IO [NonEmpty (JobRead payload)]
      length batches `shouldBe` 1
      groupKey (NE.head (head batches)) `shouldBe` Just "slot-head-rank"

    it "respects per-group ordering within groups" $ \env -> do
      -- Insert jobs in batch-hol-test
      void $ runM env (HL.insertJob (defaultGroupedJob "batch-hol-test" (mkMessage "First")))
      void $ runM env (HL.insertJob (defaultGroupedJob "batch-hol-test" (mkMessage "Second")))
      void $ runM env (HL.insertJob (defaultGroupedJob "batch-hol-test" (mkMessage "Third")))

      -- Claim batch of 2
      claimed1 <- claimBatchedFlat env 2 10 :: IO [JobRead payload]
      length claimed1 `shouldBe` 2
      map payload claimed1 `shouldMatchList` [mkMessage "First", mkMessage "Second"]
      map attempts claimed1 `shouldBe` [1, 1]

      -- The third job is not claimable until the first two are acked.
      claimed2 <- claimBatchedFlat env 2 10 :: IO [JobRead payload]
      length claimed2 `shouldBe` 0

      -- Ack the first two jobs
      for_ claimed1 $ \job -> void $ runM env (HL.ackJob job)

      -- The third job is claimable now
      claimed3 <- claimBatchedFlat env 2 10 :: IO [JobRead payload]
      length claimed3 `shouldBe` 1
      payload (head claimed3) `shouldBe` mkMessage "Third"

    it "respects priority within batches" $ \env -> do
      -- Insert jobs with different priorities in same group
      void $ runM env (HL.insertJob (setPriority 10 $ defaultGroupedJob "batch-priority-test" (mkMessage "Low")))
      void $ runM env (HL.insertJob (setPriority 0 $ defaultGroupedJob "batch-priority-test" (mkMessage "High")))
      void $ runM env (HL.insertJob (setPriority 5 $ defaultGroupedJob "batch-priority-test" (mkMessage "Med")))

      -- Claim batch of 3
      batches <- claimBatched env 3 10 :: IO [NonEmpty (JobRead payload)]

      -- Single batch containing all 3 priority levels
      length batches `shouldBe` 1
      let batch = NE.toList (head batches)
      length batch `shouldBe` 3
      for_ batch $ \job -> groupKey job `shouldBe` Just "batch-priority-test"
      map priority batch `shouldBe` [0, 5, 10]

    it "claims full group batch even when members are separated by ungrouped jobs" $ \env -> do
      -- Insert grouped and ungrouped interleaved. Group members have
      -- non-consecutive ids.
      void $ runM env (HL.insertJob (defaultGroupedJob "spaced-group" (mkMessage "G1")))
      for_ [1 .. 3 :: Int] $ \index ->
        void $ runM env (HL.insertJob (defaultJob (mkMessage (T.pack $ "U" <> show index))))
      void $ runM env (HL.insertJob (defaultGroupedJob "spaced-group" (mkMessage "G2")))
      for_ [4 .. 6 :: Int] $ \index ->
        void $ runM env (HL.insertJob (defaultJob (mkMessage (T.pack $ "U" <> show index))))
      void $ runM env (HL.insertJob (defaultGroupedJob "spaced-group" (mkMessage "G3")))

      -- Claim with batch size 3. All 3 group members come out together.
      batches <- claimBatched env 3 10 :: IO [NonEmpty (JobRead payload)]

      -- 1 group batch (G1+G2+G3) + 2 ungrouped batches (U1-U3, U4-U6) = 3 batches
      length batches `shouldBe` 3
      -- Verify grouped jobs form a single batch of 3
      let groupBatches = filter (\batch -> groupKey (NE.head batch) == Just "spaced-group") batches
      length groupBatches `shouldBe` 1
      NE.length (head groupBatches) `shouldBe` 3
      map payload (NE.toList (head groupBatches)) `shouldMatchList` [mkMessage "G1", mkMessage "G2", mkMessage "G3"]
      -- Ungrouped jobs form 2 batches of 3
      let ungroupedBatches = filter (\batch -> groupKey (NE.head batch) == Nothing) batches
      length ungroupedBatches `shouldBe` 2
      for_ ungroupedBatches $ \batch -> NE.length batch `shouldBe` 3

    it "batched mode claims children but not suspended finalizers" $ \env -> do
      -- Insert a rollup tree: finalizer + 2 children
      _parent :| _children <- insertRollup env "BatchExclParent" ("BatchExclChild1" :| ["BatchExclChild2"])

      -- Insert a regular (non-tree) job
      void $ runM env (HL.insertJob (defaultJob (mkMessage "BatchExclRegular")))

      -- Batched claim gets the children and the regular job. The suspended
      -- finalizer stays.
      batches <- claimBatchedFlat env 10 10 :: IO [JobRead payload]
      let claimedPayloads = map payload batches
      claimedPayloads
        `shouldMatchList` [ mkMessage "BatchExclChild1"
                          , mkMessage "BatchExclChild2"
                          , mkMessage "BatchExclRegular"
                          ]

  describe "Batch Admin Operations" $ do
    it "cancelJobsBatch deletes multiple jobs" $ \env -> do
      -- Insert 5 jobs
      insertedJobs <- for [1 .. 5 :: Int] $ \index -> do
        Inserted job <- runM env (HL.insertJob (defaultJob (mkMessage (T.pack $ "Cancel" <> show index))))
        pure job

      -- Cancel 3 of them
      let idsToCancel = map primaryKey (take 3 insertedJobs)
      deleted <- runM env (HL.cancelJobsBatch @payload idsToCancel)
      deleted `shouldBe` 3

      -- Verify only 2 remain
      remaining <- claimJobs env 10
      length remaining `shouldBe` 2

    it "cancelJobsBatch returns 0 for empty list" $ \env -> do
      deleted <- runM env (HL.cancelJobsBatch @payload [])
      deleted `shouldBe` 0

    it "cancelJobsBatch handles non-existent IDs gracefully" $ \env -> do
      -- Insert 2 jobs
      Inserted job1 <- runM env (HL.insertJob (defaultJob (mkMessage "Keep1")))
      Inserted job2 <- runM env (HL.insertJob (defaultJob (mkMessage "Keep2")))

      -- Try to cancel with mix of valid and invalid IDs
      let idsToCancel = [primaryKey job1, JobId absentJobId, primaryKey job2, JobId (absentJobId + 1)]
      deleted <- runM env (HL.cancelJobsBatch @payload idsToCancel)
      deleted `shouldBe` 2

    it "cancels two batches over the same parents concurrently without deadlocking" $ \env -> do
      for_ [1 .. 8 :: Int] $ \round' -> do
        let name side = mkMessage ("cancel-lockorder-" <> T.pack (show round') <> "-" <> side)
            tree side =
              JT.rollup
                (defaultJob (name (side <> "-parent")))
                (JT.leaf (defaultJob (name (side <> "-x"))) :| [JT.leaf (defaultJob (name (side <> "-y")))])
        Right (_ :| [childAx, childAy]) <- runM env (HL.insertJobTree (tree "a"))
        Right (_ :| [childBx, childBy]) <- runM env (HL.insertJobTree (tree "b"))
        -- Opposite parent order on each side.
        (left, right) <-
          concurrently
            (runM env (HL.cancelJobsBatch @payload [primaryKey childAx, primaryKey childBy]))
            (runM env (HL.cancelJobsBatch @payload [primaryKey childBx, primaryKey childAy]))
        left `shouldBe` 2
        right `shouldBe` 2
        parents <- claimJobs env 2
        length parents `shouldBe` 2
        runM env (HL.ackJobsBatch parents) >>= ((`shouldBe` 2) . length)
        runM env (Admin.listJobs (type payload) 100 0) >>= (`shouldBe` [])

    it "moveToDLQBatch moves multiple jobs with individual error messages" $ \env -> do
      -- Insert and claim 3 jobs
      claimedJobs <- for [1 .. 3 :: Int] $ \index -> do
        Inserted _ <-
          runM
            env
            (HL.insertJob (defaultGroupedJob ("dlq-batch-" <> T.pack (show index)) (mkMessage (T.pack $ "DLQ" <> show index))))
        jobs <- claimJobs env 1
        pure (head jobs)

      -- Move all to DLQ with different error messages
      let jobsWithErrors = zip claimedJobs ["Error 1", "Error 2", "Error 3"]
      moved <- runM env (HL.moveToDLQBatch jobsWithErrors)
      moved `shouldMatchList` map primaryKey claimedJobs

      -- Verify all are in DLQ with correct error messages
      dlqJobs <- dlqAll env
      length dlqJobs `shouldBe` 3
      let errors = map (lastError . DLQ.jobSnapshot) dlqJobs
      sort errors `shouldBe` [Just "Error 1", Just "Error 2", Just "Error 3"]

    it "moveToDLQBatch returns no id for an empty list" $ \env -> do
      moved <- runM env (HL.moveToDLQBatch @payload [])
      moved `shouldBe` []

    it "moveToDLQBatch skips jobs whose claim was replaced" $ \env -> do
      -- Insert and claim 2 jobs
      Inserted _ <- runM env (HL.insertJob (defaultGroupedJob "dlq-batch-stale-1" (mkMessage "Stale1")))
      Inserted _ <- runM env (HL.insertJob (defaultGroupedJob "dlq-batch-stale-2" (mkMessage "Stale2")))
      claimed <- claimJobs env 2
      length claimed `shouldBe` 2
      [job1, job2] <- pure claimed

      -- Simulate job1 being reclaimed by another worker
      void $ runM env (HL.setVisibilityTimeout 0 job1)
      _ <- claimJobs env 1

      -- Move both to the DLQ. job1 has a stale claim token and fails, job2 succeeds.
      let jobsWithErrors = [(job1, "Error 1"), (job2, "Error 2")]
      moved <- runM env (HL.moveToDLQBatch jobsWithErrors)
      moved `shouldBe` [primaryKey job2]

      -- Verify only job2 is in DLQ
      dlqJobs <- dlqAll env
      length dlqJobs `shouldBe` 1
      lastError (DLQ.jobSnapshot (head dlqJobs)) `shouldBe` Just "Error 2"

    it "deleteDLQJobsBatch deletes multiple DLQ jobs" $ \env -> do
      -- Insert, claim, and move 5 jobs to DLQ
      for_ [1 .. 5 :: Int] $ \index -> do
        Inserted _ <-
          runM
            env
            (HL.insertJob (defaultGroupedJob ("dlq-delete-batch-" <> T.pack (show index)) (mkMessage (T.pack $ "Del" <> show index))))
        jobs <- claimJobs env 1
        void $ runM env (HL.moveToDLQ "Failed" (head jobs))

      -- Get DLQ job IDs
      dlqJobs <- dlqAll env
      length dlqJobs `shouldBe` 5

      -- Delete 3 of them
      let idsToDelete = map DLQ.dlqPrimaryKey (take 3 dlqJobs)
      deleted <- runM env (Admin.deleteDLQJobsBatch @payload idsToDelete)
      deleted `shouldBe` 3

      -- Verify only 2 remain
      remaining <- dlqAll env
      length remaining `shouldBe` 2

    it "deleteDLQJobsBatch returns 0 for empty list" $ \env -> do
      deleted <- runM env (Admin.deleteDLQJobsBatch @payload [])
      deleted `shouldBe` 0

  describe "Admin Operations" $ do
    it "listJobs returns jobs with pagination" $ \env -> do
      -- Insert 5 jobs
      for_ [1 .. 5 :: Int] $ \index ->
        void $ runM env (HL.insertJob (defaultJob (mkMessage (T.pack $ "List" <> show index))))

      -- List first 2
      jobs1 <- runM env (Admin.listJobs (type payload) 2 0)
      length jobs1 `shouldBe` 2

      -- List next 2
      jobs2 <- runM env (Admin.listJobs (type payload) 2 2)
      length jobs2 `shouldBe` 2

      -- List last 1
      jobs3 <- runM env (Admin.listJobs (type payload) 2 4)
      length jobs3 `shouldBe` 1

      -- All are distinct
      let allIds = map primaryKey (jobs1 ++ jobs2 ++ jobs3)
      findDuplicates allIds `shouldBe` []

    it "getJobById returns the job when it exists" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "FindMe")))

      found <- getJob env (primaryKey inserted)
      found `shouldBe` Just inserted

    it "getJobById returns Nothing when job doesn't exist" $ \env -> do
      found <- getJob env (JobId absentJobId)
      found `shouldBe` Nothing

    it "getJobByDedupKey returns the job that holds the key" $ \env -> do
      Inserted held <-
        runM env (HL.insertJob (setDedupKey (Just (IgnoreDuplicate "lookup-key")) (defaultJob (mkMessage "Keyed"))))
      runM env (HL.getJobByDedupKey (type payload) "lookup-key") `shouldReturn` Just held
      runM env (HL.getJobByDedupKey (type payload) "absent-key") `shouldReturn` Nothing

    it "lists jobs in a given order, with their status" $ \env -> do
      Inserted low <- runM env (HL.insertJob (setPriority 5 (defaultJob (mkMessage "low"))))
      Inserted high <- runM env (HL.insertJob (setPriority 1 (defaultJob (mkMessage "high"))))
      Inserted middle <- runM env (HL.insertJob (setPriority 3 (defaultJob (mkMessage "middle"))))
      runM env (Admin.listJobsFilteredOrdered (type payload) [] (Just Admin.JsPriority) (Just Admin.SortAsc) 10 0)
        `shouldReturn` [high, middle, low]
      runM env (Admin.listJobsWithStatus (type payload) [] (Just Admin.JsPriority) (Just Admin.SortAsc) 10 0)
        `shouldReturn` [(job, Ready) | job <- [high, middle, low]]

    it "lists DLQ and archived jobs in a given order" $ \env -> do
      let keep = setArchiveFor (Just 3600)
      Inserted first <- runM env (HL.insertJob (keep (defaultJob (mkMessage "first"))))
      Inserted second <- runM env (HL.insertJob (keep (defaultJob (mkMessage "second"))))
      dead <- claimJobs env 2
      runM env (HL.moveToDLQBatch [(job, "boom") | job <- dead]) >>= (`shouldMatchList` map primaryKey [first, second])
      deadIds <- runM env (Admin.listDLQFilteredOrdered (type payload) [] (Just Admin.DlqJobId) (Just Admin.SortAsc) 10 0)
      map (primaryKey . DLQ.jobSnapshot) deadIds `shouldBe` map primaryKey [first, second]

      Inserted third <- runM env (HL.insertJob (keep (defaultJob (mkMessage "third"))))
      Inserted fourth <- runM env (HL.insertJob (keep (defaultJob (mkMessage "fourth"))))
      claimJobs env 2 >>= traverse_ (runM env . HL.ackJob)
      archived <-
        runM env (Admin.listArchiveFilteredOrdered (type payload) [] (Just Admin.ArchiveJobId) (Just Admin.SortAsc) 10 0)
      map (primaryKey . Archive.jobSnapshot) archived `shouldBe` map primaryKey [third, fourth]

    it "listGroups pages the open groups, largest first" $ \env -> do
      for_ ["groups-big", "groups-big", "groups-small"] $ \key ->
        void $ runM env (HL.insertJob (defaultGroupedJob key (mkMessage key)))
      groups <- runM env (Admin.listGroups (type payload) Nothing 10 0)
      map (\summary -> (Admin.gsGroupKey summary, Admin.gsJobCount summary)) groups
        `shouldBe` [("groups-big", 2), ("groups-small", 1)]
      runM env (Admin.countGroups (type payload) Nothing) `shouldReturn` 2
      runM env (Admin.countGroups (type payload) (Just "groups-small")) `shouldReturn` 1

    it "listJobsByGroup returns jobs filtered by group key" $ \env -> do
      -- Insert jobs in different groups
      for_ [1 .. 3 :: Int] $ \index ->
        void $ runM env (HL.insertJob (defaultGroupedJob "group-filter-a" (mkMessage (T.pack $ "A" <> show index))))
      for_ [1 .. 2 :: Int] $ \index ->
        void $ runM env (HL.insertJob (defaultGroupedJob "group-filter-b" (mkMessage (T.pack $ "B" <> show index))))

      -- Get only group A
      groupAJobs <- runM env (Admin.listJobsByGroup (type payload) "group-filter-a" 10 0)
      length groupAJobs `shouldBe` 3
      for_ groupAJobs $ \job -> groupKey job `shouldBe` Just "group-filter-a"

    it "promoteJob makes delayed job immediately visible" $ \env -> do
      -- Insert a job, claim it, and put it in retry backoff
      let delayedJob = defaultJob (mkMessage "Delayed")
      Inserted inserted <- runM env (HL.insertJob delayedJob)

      -- Claim and update for retry (makes it invisible for 60 seconds)
      claimed <- claimJobs env 1
      void $ runM env (HL.retryJobAfter 60 "Retry later" (head claimed))

      -- The job is not claimable
      claimed2 <- claimJobs env 1
      length claimed2 `shouldBe` 0

      -- Promote the job
      promoted <- runM env (HL.promoteJob @payload (primaryKey inserted))
      promoted `shouldBe` 1

      -- It is claimable now
      claimed3 <- claimJobs env 1
      length claimed3 `shouldBe` 1

    it "getQueueStats returns correct statistics" $ \env -> do
      -- Insert 5 jobs
      for_ [1 .. 5 :: Int] $ \index ->
        void $
          runM
            env
            (HL.insertJob (defaultGroupedJob ("stats-test-" <> T.pack (show index)) (mkMessage (T.pack $ "S" <> show index))))

      -- Check stats before claiming
      stats1 <- runM env (Admin.getQueueStats (type payload))
      Admin.totalJobs stats1 `shouldBe` 5
      Admin.readyJobs stats1 `shouldBe` 5
      Admin.inFlightJobs stats1 `shouldBe` 0

      -- Claim 2 jobs
      _ <- claimJobs env 2

      -- Check stats after claiming. Claimed jobs are in flight.
      stats2 <- runM env (Admin.getQueueStats (type payload))
      Admin.totalJobs stats2 `shouldBe` 5
      Admin.readyJobs stats2 `shouldBe` 3
      Admin.inFlightJobs stats2 `shouldBe` 2
      Admin.scheduledJobs stats2 `shouldBe` 0
      Admin.suspendedJobs stats2 `shouldBe` 0

    it "getQueueStats ages a due scheduled job from when it became visible" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "DueScheduled")))
      setOnJob env "inserted_at = NOW() - interval '1 day', not_visible_until = NOW() - interval '1 second'" (jobKey inserted)
      stats <- runM env (Admin.getQueueStats (type payload))
      Admin.readyJobs stats `shouldBe` 1
      Admin.oldestReadyAgeSeconds stats `shouldSatisfy` maybe False (< 60)

    it "getQueueStats ages a promoted job from the promote" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "Promoted")))
      setOnJob env "inserted_at = NOW() - interval '1 day', not_visible_until = NOW() + interval '1 hour'" (jobKey inserted)
      runM env (HL.promoteJob @payload (primaryKey inserted)) `shouldReturn` 1
      stats <- runM env (Admin.getQueueStats (type payload))
      Admin.readyJobs stats `shouldBe` 1
      Admin.oldestReadyAgeSeconds stats `shouldSatisfy` maybe False (< 60)

    it "getQueueStats ages a resumed job from the resume" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "Resumed")))
      runM env (HL.suspendJob @payload (primaryKey inserted)) `shouldReturn` 1
      setOnJob env "inserted_at = NOW() - interval '1 day'" (jobKey inserted)
      runM env (HL.resumeJob @payload (primaryKey inserted)) `shouldReturn` 1
      stats <- runM env (Admin.getQueueStats (type payload))
      Admin.readyJobs stats `shouldBe` 1
      Admin.oldestReadyAgeSeconds stats `shouldSatisfy` maybe False (< 60)

    it "getQueueStats counts a job out of attempts as exhausted, not ready" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "Exhausted")))
      setOnJob env "attempts = max_attempts" (jobKey inserted)
      claimed <- claimJobs env 10
      length claimed `shouldBe` 0
      stats <- runM env (Admin.getQueueStats (type payload))
      Admin.readyJobs stats `shouldBe` 0
      Admin.exhaustedJobs stats `shouldBe` 1
      Admin.oldestReadyAgeSeconds stats `shouldBe` Nothing

    it "insertJob stamps a job asked for zero attempts with one" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (setMaxAttempts (Just 0) (defaultJob (mkMessage "ZeroAttempts"))))
      maxAttempts inserted `shouldBe` Just minMaxAttempts
      stats <- runM env (Admin.getQueueStats (type payload))
      Admin.readyJobs stats `shouldBe` 1
      Admin.exhaustedJobs stats `shouldBe` 0

    for_ [("zero", "0", minMaxAttempts), ("null", "NULL", defaultMaxAttempts)] $ \(stored, value, restored) -> do
      it ("retryFromDLQ replaces a stored " <> stored <> " attempt limit") $ \env -> do
        Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "AttemptsDLQ")))
        [claimed] <- claimJobs env 1
        void $ runM env (HL.moveToDLQ "Failed" claimed)
        setOnDLQ env ("max_attempts = " <> value) (jobKey inserted)
        [dead] <- dlqAll env
        Just retried <- runM env (Admin.retryFromDLQ @payload (DLQ.dlqPrimaryKey dead))
        maxAttempts retried `shouldBe` Just restored

      it ("reEnqueueFromArchive replaces a stored " <> stored <> " attempt limit") $ \env -> do
        Inserted inserted <-
          runM env (HL.insertJob (setArchiveFor (Just dayRetention) (defaultJob (mkMessage "AttemptsArchive"))))
        [claimed] <- claimJobs env 1
        void $ runM env (HL.ackJob claimed)
        setOnArchive env ("max_attempts = " <> value) (jobKey inserted)
        Just archived <- runM env (Admin.getArchiveJobById @payload (primaryKey inserted))
        Just again <- runM env (Admin.reEnqueueFromArchive @payload (archivePrimaryKey archived))
        maxAttempts again `shouldBe` Just restored

    it "a job keeps its backoff through the DLQ and back" $ \env -> do
      let custom = withJitter NoJitter (linearBackoff 30 600)
          write = setBackoff (Just custom) (defaultJob (mkMessage "BackoffDLQ"))
      inserted <- runM env (mapMaybe insertedJob <$> HL.insertJobsBatch [write])
      map backoff inserted `shouldBe` [Just custom]
      claimed <- claimJobs env 1
      map backoff claimed `shouldBe` [Just custom]
      void $ runM env (HL.moveToDLQ "Failed" (head claimed))
      dlqJobs <- dlqAll env
      map (backoff . DLQ.jobSnapshot) dlqJobs `shouldBe` [Just custom]
      Just retried <- runM env (Admin.retryFromDLQ @payload (DLQ.dlqPrimaryKey (head dlqJobs)))
      backoff retried `shouldBe` Just custom

    it "a job keeps its backoff through the archive and back" $ \env -> do
      let custom = exponentialBackoff 30 3 120
          write = setBackoff (Just custom) (setArchiveFor (Just dayRetention) (defaultJob (mkMessage "BackoffArchive")))
      Inserted inserted <- runM env (HL.insertJob write)
      claimed <- claimJobs env 1
      void $ runM env (HL.ackJob (head claimed))
      Just archived <- runM env (Admin.getArchiveJobById @payload (primaryKey inserted))
      backoff (Archive.jobSnapshot archived) `shouldBe` Just custom
      Just again <- runM env (Admin.reEnqueueFromArchive @payload (archivePrimaryKey archived))
      backoff again `shouldBe` Just custom

    it "claims a job whose stored backoff is unknown or absent" $ \env -> do
      let stored value = runM env $ do
            inserted <-
              mapMaybe insertedJob
                <$> HL.insertJobsBatch [setBackoff (Just (constantBackoff 60)) (defaultJob (mkMessage "BackoffStored"))]
            schemaName <- getSchema
            let tbl = Schema.jobQueueTable schemaName (HL.queueTable (type payload) m)
            for_ inserted $ \job ->
              void $ execStatement ("UPDATE " <> tbl <> " SET backoff = " <> value <> " WHERE id = ?") [pval CInt8 (jobKey job)]
      stored "'{\"strategy\": \"later\"}'"
      stored "NULL"
      claimed <- claimJobs env 2
      map backoff claimed `shouldBe` [Nothing, Nothing]

    it "reEnqueueFromArchiveWithPayload enqueues the replacement and keeps the archive row" $ \env -> do
      Inserted inserted <-
        runM env (HL.insertJob (setArchiveFor (Just dayRetention) (defaultJob (mkMessage "ArchivedOriginal"))))
      claimed <- claimJobs env 1
      void $ runM env (HL.ackJob (head claimed))
      Just archived <- runM env (Admin.getArchiveJobById @payload (primaryKey inserted))
      Just again <- runM env (Admin.reEnqueueFromArchiveWithPayload (archivePrimaryKey archived) (mkMessage "ArchivedEdited"))
      payload again `shouldBe` mkMessage "ArchivedEdited"
      jobKind (payloadKeys again) `shouldBe` kindOf (mkMessage "ArchivedEdited" :: payload)
      Just kept <- runM env (Admin.getArchiveJobById @payload (primaryKey inserted))
      payload (Archive.jobSnapshot kept) `shouldBe` mkMessage "ArchivedOriginal"

    it "retryFromDLQ leaves a row its payload type rejects in the DLQ" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "BogusDLQ")))
      claimed <- claimJobs env 1
      void $ runM env (HL.moveToDLQ "Failed" (head claimed))
      dlqJobs <- dlqAll env
      let dlqId = DLQ.dlqPrimaryKey (head dlqJobs)
      setOnDLQ env "payload = '{\"bogus\": 1}'" (jobKey inserted)
      runM env (Admin.retryFromDLQ @payload dlqId) `shouldThrow` \ParsingException {} -> True
      runM env (Admin.dlqJobExists @payload dlqId) `shouldReturn` True
      stats <- runM env (Admin.getQueueStats (type payload))
      Admin.readyJobs stats `shouldBe` 0

    it "reEnqueueFromArchive enqueues nothing for a row its payload type rejects" $ \env -> do
      Inserted inserted <-
        runM env (HL.insertJob (setArchiveFor (Just dayRetention) (defaultJob (mkMessage "BogusArchive"))))
      claimed <- claimJobs env 1
      void $ runM env (HL.ackJob (head claimed))
      Just archived <- runM env (Admin.getArchiveJobById @payload (primaryKey inserted))
      setOnArchive env "payload = '{\"bogus\": 1}'" (jobKey inserted)
      runM env (Admin.reEnqueueFromArchive @payload (archivePrimaryKey archived)) `shouldThrow` \ParsingException {} -> True
      stats <- runM env (Admin.getQueueStats (type payload))
      Admin.readyJobs stats `shouldBe` 0

    it "getQueueStats counts grouped jobs behind their head as blocked" $ \env -> do
      for_ [1 .. 3 :: Int] $ \index ->
        void $ runM env (HL.insertJob (defaultGroupedJob "blocked-group" (mkMessage (T.pack ("B" <> show index)))))
      queued <- runM env (Admin.getQueueStats (type payload))
      Admin.readyJobs queued `shouldBe` 1
      Admin.blockedJobs queued `shouldBe` 2
      claimed <- claimJobs env 10
      length claimed `shouldBe` 1
      running <- runM env (Admin.getQueueStats (type payload))
      Admin.inFlightJobs running `shouldBe` 1
      Admin.readyJobs running `shouldBe` 0
      Admin.blockedJobs running `shouldBe` 2
      Admin.oldestReadyAgeSeconds running `shouldSatisfy` isJust

  describe "Count Operations" $ do
    it "countDLQJobs returns count of DLQ jobs" $ \env -> do
      -- Initially 0 in DLQ
      count0 <- runM env (Admin.countDLQJobs (type payload))
      count0 `shouldBe` 0

      -- Move 2 jobs to DLQ
      for_ [1 .. 2 :: Int] $ \index -> do
        Inserted _ <-
          runM
            env
            (HL.insertJob (defaultGroupedJob ("count-dlq-" <> T.pack (show index)) (mkMessage (T.pack $ "DLQ" <> show index))))
        jobs <- claimJobs env 1
        void $ runM env (HL.moveToDLQ "Failed" (head jobs))

      -- Now 2 in DLQ
      count2 <- runM env (Admin.countDLQJobs (type payload))
      count2 `shouldBe` 2

  describe "Job Dependencies" $ do
    it "pause/resume children leaves a delayed child alone" $ \env -> do
      future <- addUTCTime 3600 <$> getCurrentTime
      parent :| [delayed, ready] <-
        insertTree env $
          JT.rollup
            (defaultJob (mkMessage "DelayParent"))
            ( JT.leaf (setNotVisibleUntil (Just future) (defaultJob (mkMessage "DelayedChild")))
                :| [JT.leaf (defaultJob (mkMessage "ReadyChild"))]
            )
      map payload [delayed, ready] `shouldBe` [mkMessage "DelayedChild", mkMessage "ReadyChild"]

      runM env (HL.pauseChildren @payload (primaryKey parent)) `shouldReturn` 1
      assertNotSuspended env (primaryKey delayed)
      assertSuspended env (primaryKey ready)
      runM env (HL.resumeChildren @payload (primaryKey parent)) `shouldReturn` 1

    it "pause/resume children descends through naturally-suspended rollups" $ \env -> do
      -- Tree: Grandparent → Parent (rollup) → [Leaf1, Leaf2]
      -- Parent is naturally suspended. pauseChildren on the grandparent pauses
      -- the leaves and leaves Parent alone. resumeChildren on the grandparent
      -- resumes the leaves only.
      grandparent :| rest <-
        insertTree env (rollupOver "NestedGP" (rollupOf "NestedParent" ("NestedLeaf1" :| ["NestedLeaf2"]) :| []))

      let parent = head rest

      -- Pause the grandparent's subtree. The leaves are paused.
      paused <- runM env (HL.pauseChildren @payload (primaryKey grandparent))
      paused `shouldBe` 2

      -- Nothing is claimable now.
      noneClaimed <- claimJobs env 10
      length noneClaimed `shouldBe` 0

      -- Parent stays suspended.
      Just parentAfterPause <- getJob env (primaryKey parent)
      suspended parentAfterPause `shouldBe` True

      -- Resume the grandparent's subtree. The leaves resume and the Parent
      -- rollup stays suspended.
      resumed <- runM env (HL.resumeChildren @payload (primaryKey grandparent))
      resumed `shouldBe` 2

      -- Parent stays suspended.
      Just parentAfterResume <- getJob env (primaryKey parent)
      suspended parentAfterResume `shouldBe` True

      -- The leaves are claimable.
      claimedLeaves <- claimJobs env 10
      let leafPayloads = map payload claimedLeaves
      leafPayloads `shouldContain` [mkMessage "NestedLeaf1"]
      leafPayloads `shouldContain` [mkMessage "NestedLeaf2"]

    it "multi-level: partial completion doesn't wake ancestors" $ \env -> do
      -- Build: Grandparent finalizer → [Parent1 finalizer → [C1a], Parent2 finalizer → [C2a]]
      grandparent :| rest <-
        insertTree
          env
          (rollupOver "GPPartial" (rollupOf "P1Partial" ("C1aPartial" :| []) :| [rollupOf "P2Partial" ("C2aPartial" :| [])]))

      let parent1 = head rest
          parent2 = rest !! 2 -- parent2 is after parent1 and its child

      -- Only C1a and C2a are claimable
      claimed <- claimJobs env 10
      length claimed `shouldBe` 2

      -- Ack child1a → resumes parent1
      void $ runM env (HL.ackJob (head claimed))

      -- Parent1 is resumed for its completion round. The grandparent still has parent2.
      claimedP1 <- claimJobs env 1
      length claimedP1 `shouldBe` 1
      payload (head claimedP1) `shouldBe` mkMessage "P1Partial"
      void $ runM env (HL.ackJob (head claimedP1))

      -- Parent1 is gone. The grandparent still waits.
      p1Gone <- getJob env (primaryKey parent1)
      p1Gone `shouldBe` Nothing
      assertSuspended env (primaryKey grandparent)

      -- Ack child2a → resumes parent2
      void $ runM env (HL.ackJob (claimed !! 1))

      -- Claim and ack parent2 completion round
      claimedP2 <- claimJobs env 1
      length claimedP2 `shouldBe` 1
      void $ runM env (HL.ackJob (head claimedP2))

      p2Gone <- getJob env (primaryKey parent2)
      p2Gone `shouldBe` Nothing

      -- The grandparent is resumed now
      claimedGP <- claimJobs env 1
      length claimedGP `shouldBe` 1
      void $ runM env (HL.ackJob (head claimedGP))

      gpGone <- getJob env (primaryKey grandparent)
      gpGone `shouldBe` Nothing

    it "multi-level: cancel cascade deletes all descendants" $ \env -> do
      grandparent :| _rest <-
        insertTree env (rollupOver "CascadeGP" (rollupOf "CascadeMLParent" ("CascadeMLChild1" :| ["CascadeMLChild2"]) :| []))

      -- Cancel cascade from grandparent
      deleted <- runM env (HL.cancelJobCascade @payload (primaryKey grandparent))
      deleted `shouldBe` 4

      -- Nothing remains
      claimed <- claimJobs env 10
      length claimed `shouldBe` 0

    it "multi-level: DLQ at leaf wakes parent but not grandparent" $ \env -> do
      grandparent :| rest <-
        insertTree env (rollupOver "DLQGrandparent" (rollupOf "DLQMLParent" ("DLQMLChild" :| []) :| []))

      let parent = head rest

      -- Claim child, then move to DLQ
      claimedC <- claimJobs env 1
      length claimedC `shouldBe` 1
      void $ runM env (HL.moveToDLQ "Child failed" (head claimedC))

      -- The parent is resumed
      Just pResumed <- getJob env (primaryKey parent)
      suspended pResumed `shouldBe` False

      -- The grandparent stays suspended while the parent is in the main queue
      Just gpStill <- getJob env (primaryKey grandparent)
      suspended gpStill `shouldBe` True

    it "suspendJob/resumeJob on a standalone job" $ \env -> do
      -- Insert an ungrouped job
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "SuspendMe")))
      suspended inserted `shouldBe` False

      -- Suspend it
      suspendedRows <- runM env (HL.suspendJob @payload (primaryKey inserted))
      suspendedRows `shouldBe` 1

      -- Not claimable
      claimed <- claimJobs env 10
      length claimed `shouldBe` 0

      -- Verify suspended flag
      Just found <- getJob env (primaryKey inserted)
      suspended found `shouldBe` True

      -- Resume it
      resumedRows <- runM env (HL.resumeJob @payload (primaryKey inserted))
      resumedRows `shouldBe` 1

      -- Now claimable
      claimed2 <- claimJobs env 10
      length claimed2 `shouldBe` 1
      payload (head claimed2) `shouldBe` mkMessage "SuspendMe"

    it "suspendJob on in-flight job is rejected" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "InFlightSuspend")))

      -- Claim the job (makes it in-flight)
      claimed <- claimJobs env 1
      length claimed `shouldBe` 1

      -- Suspend fails with 0 rows.
      suspendedRows <- runM env (HL.suspendJob @payload (primaryKey inserted))
      suspendedRows `shouldBe` 0

    it "suspendJob suspends a job in retry backoff" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "BackoffSuspend")))
      [held] <- claimJobs env 1
      runM env (HL.retryJobAfter 3600 "boom" held) `shouldReturn` 1

      runM env (HL.suspendJob @payload (primaryKey inserted)) `shouldReturn` 1
      assertSuspended env (primaryKey inserted)

    it "suspendJob on already-suspended job returns 0" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "DoubleSuspend")))
      firstSuspend <- runM env (HL.suspendJob @payload (primaryKey inserted))
      firstSuspend `shouldBe` 1
      secondSuspend <- runM env (HL.suspendJob @payload (primaryKey inserted))
      secondSuspend `shouldBe` 0

    let suspendedOverDeadChild env = do
          root :| [parent, child] <-
            insertTree env (rollupOver "resume-race-root" (rollupOf "resume-race-parent" ("resume-race-child" :| []) :| []))
          [claimed] <- claimJobs env 1
          primaryKey claimed `shouldBe` primaryKey child
          runM env (HL.moveToDLQ "boom" claimed) `shouldReturn` 1
          runM env (HL.suspendJob @payload (primaryKey parent)) `shouldReturn` 1
          [dead] <- dlqAll env
          let restore = length <$> (Admin.retryFromDLQ (DLQ.dlqPrimaryKey dead) :: m (Maybe (JobRead payload)))
          pure (primaryKey root, primaryKey parent, restore)

    it "resumeJob waits for a DLQ retry that restores a child of the finalizer" $ \env -> do
      (_, parent, restore) <- suspendedOverDeadChild env
      commitOnceWaitedOn env restore (HL.resumeJob @payload parent) `shouldReturn` (1, 0)
      assertSuspended env parent

    it "resumeChildren waits for a DLQ retry that restores a child further down" $ \env -> do
      (root, parent, restore) <- suspendedOverDeadChild env
      commitOnceWaitedOn env restore (HL.resumeChildren @payload root) `shouldReturn` (1, 0)
      assertSuspended env parent

    it "resumeJob on non-suspended job returns 0" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "NotSuspended")))
      resumedRows <- runM env (HL.resumeJob @payload (primaryKey inserted))
      resumedRows `shouldBe` 0

    it "insertJobsBatch respects notVisibleUntil" $ \env -> do
      now <- getCurrentTime
      let futureTime = addUTCTime 3600 now
          jobs =
            [ setNotVisibleUntil (Just futureTime) $ defaultJob (mkMessage "BatchDelayed1")
            , defaultJob (mkMessage "BatchImmediate")
            ]
      inserted <- runM env (mapMaybe insertedJob <$> HL.insertJobsBatch jobs)
      length inserted `shouldBe` 2

      -- Only the immediate job is claimable
      claimed <- claimJobs env 10
      length claimed `shouldBe` 1
      payload (head claimed) `shouldBe` mkMessage "BatchImmediate"

    it "cancelJob on parent with children returns 0 (guard)" $ \env -> do
      parent :| children <- insertRollup env "CancelGuardParent" ("CancelGuardChild" :| [])

      -- cancelJob without cascade refuses to delete a parent with children
      deleted <- runM env (HL.cancelJob @payload (primaryKey parent))
      deleted `shouldBe` 0

      -- Parent and child still exist
      assertSuspended env (primaryKey parent)
      Just childJob <- getJob env (primaryKey (head children))
      payload childJob `shouldBe` mkMessage "CancelGuardChild"

  describe "a parent of two children" $ do
    let ackBatch = fmap length . HL.ackJobsBatch
        deadLetterBatch = fmap length . HL.moveToDLQBatch . map (,"boom")
        cancelBatch = fmap fromIntegral . HL.cancelJobsBatch @payload . map primaryKey
        settleOne :: [(String, JobRead payload -> m Int)]
        settleOne =
          [ ("dead-letter move", fmap fromIntegral . HL.moveToDLQ "boom")
          , ("ack", fmap fromIntegral . HL.ackJob)
          , ("batch dead-letter move", deadLetterBatch . pure)
          , ("cancel", fmap fromIntegral . HL.cancelJob @payload . primaryKey)
          , ("batch ack", ackBatch . pure)
          , ("batch cancel", cancelBatch . pure)
          ]
        settleAll :: [(String, [JobRead payload] -> m Int)]
        settleAll =
          [ ("batch ack", ackBatch)
          , ("batch dead-letter move", deadLetterBatch)
          , ("batch cancel", cancelBatch)
          ]
        claimedFamily env = do
          parent :| _ <- insertRollup env "SettledParent" ("SettledChild1" :| ["SettledChild2"])
          children <- claimJobs env 2
          length children `shouldBe` 2
          pure (primaryKey parent, children)

    -- Each way to settle a child runs once first and once last.
    for_ (zip settleOne (drop 1 settleOne <> take 1 settleOne)) $ \((firstName, settleFirst), (lastName, settleLast)) ->
      it ("wakes on the last child's " <> lastName <> ", not on the first child's " <> firstName) $ \env -> do
        (parent, children) <- claimedFamily env
        let [child1, child2] = children
        runM env (settleFirst child1) `shouldReturn` 1
        assertSuspended env parent
        runM env (settleLast child2) `shouldReturn` 1
        map primaryKey <$> claimJobs env 2 `shouldReturn` [parent]

    for_ settleAll $ \(name, settle) ->
      it ("wakes on one " <> name <> " of both children") $ \env -> do
        (parent, children) <- claimedFamily env
        runM env (settle children) `shouldReturn` 2
        map primaryKey <$> claimJobs env 2 `shouldReturn` [parent]

  describe "insertJobTree" $ do
    it "rollup: parent suspended, children not suspended, children claimable" $ \env -> do
      let parentJob = defaultJob (mkMessage "FanOutParent")
          childJobs =
            defaultJob (mkMessage "FanOutChild1")
              NE.:| [defaultJob (mkMessage "FanOutChild2")]

      Right (parent :| children) <- runM env (HL.insertJobTree (JT.rollup parentJob (JT.leaf <$> childJobs)))

      -- The parent is suspended
      suspended parent `shouldBe` True
      parentId parent `shouldBe` Nothing

      -- The children are not suspended
      length children `shouldBe` 2
      for_ children $ \child -> suspended child `shouldBe` False
      for_ children $ \child -> parentId child `shouldBe` Just (primaryKey parent)

      -- Only the children are claimable
      claimed <- claimJobs env 10
      let claimedPayloads = map payload claimed
      claimedPayloads `shouldNotContain` [mkMessage "FanOutParent"]
      claimedPayloads `shouldContain` [mkMessage "FanOutChild1"]
      claimedPayloads `shouldContain` [mkMessage "FanOutChild2"]

    it "returns mixed nested trees in pre-order, with each job's place in the tree" $ \env -> do
      let job label = defaultJob (mkMessage label)
          tree =
            JT.rollup
              (job "OrderRoot")
              (JT.leaf (job "OrderLeaf1") :| [job "OrderNested" <~~ (job "OrderGrandchild" :| []), JT.leaf (job "OrderLeaf2")])

      inserted <- insertTree env tree
      let jobs = NE.toList inserted
          [root, _leaf1, nested, _grandchild, _leaf2] = jobs
      map payload jobs
        `shouldBe` map mkMessage ["OrderRoot", "OrderLeaf1", "OrderNested", "OrderGrandchild", "OrderLeaf2"]
      map parentId jobs
        `shouldBe` [Nothing, Just (primaryKey root), Just (primaryKey root), Just (primaryKey nested), Just (primaryKey root)]
      map suspended jobs `shouldBe` [True, False, True, False, False]
      map isRollup jobs `shouldBe` [True, False, True, False, False]

    it "rollup: parent and children can share group key" $ \env -> do
      -- Children can share the parent's group key. Suspended jobs are excluded
      -- from claim queries.
      let parentJob = defaultGroupedJob "shared-group" (mkMessage "SharedGKParent")
          childJobs =
            defaultGroupedJob "shared-group" (mkMessage "SharedGKChild1")
              NE.:| [defaultGroupedJob "shared-group" (mkMessage "SharedGKChild2")]

      Right (parent :| children) <- runM env (HL.insertJobTree (JT.rollup parentJob (JT.leaf <$> childJobs)))

      -- The parent is suspended
      suspended parent `shouldBe` True
      groupKey parent `shouldBe` Just "shared-group"

      -- The children are not suspended and share the group key
      for_ children $ \child -> suspended child `shouldBe` False
      for_ children $ \child -> groupKey child `shouldBe` Just "shared-group"

      -- A suspended job does not hold the group. The children are claimable.
      claimed <- claimJobs env 1
      length claimed `shouldBe` 1
      let claimedPayload = payload (head claimed)
      -- One of the children is claimed
      claimedPayload `shouldSatisfy` (`elem` [mkMessage "SharedGKChild1", mkMessage "SharedGKChild2"])

  describe "Child Counts" $
    it "countChildrenBatch returns total and suspended counts per parent" $ \env -> do
      parent :| _children <- insertRollup env "CountParent" ("CountChild1" :| ["CountChild2"])

      counts <- runM env (Admin.countChildrenBatch @payload [primaryKey parent])
      Map.lookup (primaryKey parent) counts `shouldBe` Just (2, 0)

  describe "DLQ Child Counts" $ do
    it "countDLQChildren and countDLQChildrenBatch count the DLQ'd children of a parent" $ \env -> do
      parent :| _ <- insertRollup env "DLQCountParent" ("DLQCountChild1" :| ["DLQCountChild2"])
      Inserted standalone <- runM env (HL.insertJob (setPriority 1 (defaultJob (mkMessage "DLQCountStandalone"))))
      let single = runM env (Admin.countDLQChildren @payload (primaryKey parent))
          batch jobIds = runM env (Admin.countDLQChildrenBatch @payload jobIds)
      single `shouldReturn` 0
      claimed <- claimJobs env 2
      for_ claimed $ \job -> runM env (HL.moveToDLQ "fail" job) `shouldReturn` 1
      single `shouldReturn` 2
      batch [primaryKey parent, primaryKey standalone] `shouldReturn` Map.singleton (primaryKey parent) 2
      batch [] `shouldReturn` Map.empty

    it "dlqJobExists returns True for existing DLQ job" $ \env -> do
      Inserted _job <- runM env (HL.insertJob (defaultJob (mkMessage "DLQExistsJob")))
      claimed <- claimJobs env 1
      void $ runM env (HL.moveToDLQ "test error" (head claimed))
      dlqJobs <- runM env (Admin.listDLQJobs (type payload) 1 0)
      exists <- runM env (Admin.dlqJobExists @payload (DLQ.dlqPrimaryKey (head dlqJobs)))
      exists `shouldBe` True

    it "dlqJobExists returns False for non-existent DLQ job" $ \env -> do
      exists <- runM env (Admin.dlqJobExists @payload (DLQId absentJobId))
      exists `shouldBe` False

    it "retryFromDLQ refuses when parent no longer exists" $ \env -> do
      parent :| _children <- insertRollup env "OrphanRetryParent" ("OrphanRetryChild" :| [])

      -- Claim and DLQ the child
      claimedC <- claimJobs env 1
      void $ runM env (HL.moveToDLQ "child failed" (head claimedC))

      -- Cancel (delete) the parent
      void $ runM env (HL.cancelJobCascade @payload (primaryKey parent))

      -- Retry returns Nothing.
      dlqJobs <- runM env (Admin.listDLQJobs (type payload) 1 0)
      length dlqJobs `shouldBe` 1
      result <- runM env (Admin.retryFromDLQ @payload (DLQ.dlqPrimaryKey (head dlqJobs)))
      result `shouldBe` Nothing

      -- The DLQ job is still there
      exists <- runM env (Admin.dlqJobExists @payload (DLQ.dlqPrimaryKey (head dlqJobs)))
      exists `shouldBe` True

  describe "Dependency Bug Fixes" $ do
    it "cancelJobCascade on mid-level node wakes grandparent" $ \env -> do
      grandparent :| rest <-
        insertTree env (rollupOver "CascadeWakeGP" (rollupOf "CascadeWakeMid" ("CascadeWakeC1" :| ["CascadeWakeC2"]) :| []))

      let parent = head rest

      -- Cancel cascade from the mid-level parent
      deleted <- runM env (HL.cancelJobCascade @payload (primaryKey parent))
      deleted `shouldBe` 3 -- parent + 2 children
      assertNotSuspended env (primaryKey grandparent)

    it "retryFromDLQ then ack wakes parent (end-to-end DLQ recovery)" $ \env -> do
      parent :| _children <- insertRollup env "DLQRecoveryParent" ("DLQRecoveryChild" :| [])

      -- Claim and DLQ the child. The parent wakes.
      [child] <- claimJobs env 1
      void $ runM env (HL.moveToDLQ "child failed" child)

      -- Retry from DLQ. The child is re-inserted and the woken rollup parent is
      -- re-suspended.
      dlqJobs <- dlqAll env
      Just retried <- runM env (Admin.retryFromDLQ @payload (DLQ.dlqPrimaryKey (head dlqJobs)))
      parentId retried `shouldBe` Just (primaryKey parent)

      -- Only the retried child is claimable. The parent is suspended again.
      Just parentAfterRetry <- getJob env (primaryKey parent)
      suspended parentAfterRetry `shouldBe` True

      claimed <- claimJobs env 2
      length claimed `shouldBe` 1
      payload (head claimed) `shouldBe` mkMessage "DLQRecoveryChild"

      -- Ack the child. The parent wakes.
      void $ runM env (HL.ackJob (head claimed))
      assertNotSuspended env (primaryKey parent)

      -- Parent is now claimable for its completion round.
      claimedParent <- claimJobs env 1
      length claimedParent `shouldBe` 1
      primaryKey (head claimedParent) `shouldBe` primaryKey parent
      void $ runM env (HL.ackJob (head claimedParent))

    it "a finalizer its ack suspends after a DLQ retry is claimable for its next round" $ \env -> do
      parent :| _ <-
        insertTree env $
          JT.rollup
            (setMaxAttempts (Just 1) $ defaultJob (mkMessage "LastAttemptFinalizer"))
            (JT.leaf (defaultJob (mkMessage "LastAttemptChild")) :| [])

      [child] <- claimJobs env 1
      runM env (HL.moveToDLQ "child failed" child) `shouldReturn` 1
      [claimedParent] <- claimJobs env 1
      primaryKey claimedParent `shouldBe` primaryKey parent

      [dlqChild] <- dlqAll env
      Just _ <- runM env (Admin.retryFromDLQ @payload (DLQ.dlqPrimaryKey dlqChild))
      void $ runM env (HL.ackJob claimedParent)
      assertSuspended env (primaryKey parent)

      [retried] <- claimJobs env 1
      void $ runM env (HL.ackJob retried)
      assertNotSuspended env (primaryKey parent)

      map primaryKey <$> claimJobs env 1 `shouldReturn` [primaryKey parent]

    for_
      [ ("retry", void . HL.retryJobAfter 0 "parent failed")
      , ("release", void . HL.releaseJobAfter 0)
      , ("batch release", void . HL.releaseJobsBatchAfter 0 . pure)
      ]
      $ \(kind, giveBack) ->
        it ("a finalizer's " <> kind <> " after a DLQ retry waits for the restored child") $ \env -> do
          parent :| _ <- insertRollup env "GiveBackFinalizer" ("GiveBackChild" :| [])
          [child] <- claimJobs env 1
          runM env (HL.moveToDLQ "child failed" child) `shouldReturn` 1
          [claimedParent] <- claimJobs env 1
          [dlqChild] <- dlqAll env
          Just _ <- runM env (Admin.retryFromDLQ @payload (DLQ.dlqPrimaryKey dlqChild))

          runM env (giveBack claimedParent)
          assertSuspended env (primaryKey parent)
          [restored] <- claimJobs env 10
          primaryKey restored `shouldBe` primaryKey child
          runM env (HL.ackJob restored) `shouldReturn` 1
          map primaryKey <$> claimJobs env 10 `shouldReturn` [primaryKey parent]

    it "a finalizer's retry with no child left stays claimable" $ \env -> do
      parent :| _ <- insertRollup env "ChildlessFinalizer" ("ChildlessChild" :| [])
      [child] <- claimJobs env 1
      runM env (HL.ackJob child) `shouldReturn` 1
      [claimedParent] <- claimJobs env 1
      runM env (HL.retryJobAfter 0 "parent failed" claimedParent) `shouldReturn` 1
      map primaryKey <$> claimJobs env 1 `shouldReturn` [primaryKey parent]

    it "retryFromDLQ auto-retries parent from DLQ when retrying child" $ \env -> do
      parent :| _children <- insertRollup env "AutoRetryParent" ("AutoRetryChild1" :| ["AutoRetryChild2"])

      -- Claim child1, DLQ it
      [child1] <- claimJobs env 1
      payload child1 `shouldBe` mkMessage "AutoRetryChild1"
      void $ runM env (HL.moveToDLQ "child1 failed" child1)

      -- Claim child2 and ack it. The parent wakes.
      [child2] <- claimJobs env 1
      void $ runM env (HL.ackJob child2)

      -- Claim the woken parent and DLQ it. Both the parent and child1 are in the DLQ.
      [parentClaim] <- claimJobs env 1
      void $ runM env (HL.moveToDLQ "parent failed" parentClaim)

      dlqJobs <- dlqAll env
      length dlqJobs `shouldBe` 2

      -- Retry child1 from the DLQ. The parent is retried too.
      Just child1Dlq <- pure (dlqNamed "AutoRetryChild1" dlqJobs)
      Just retriedChild <- runM env (Admin.retryFromDLQ @payload (DLQ.dlqPrimaryKey child1Dlq))
      suspended retriedChild `shouldBe` False

      assertSuspended env (primaryKey parent)

      dlqAfter <- dlqAll env
      length dlqAfter `shouldBe` 0

      -- Claim and ack the retried child. The parent wakes.
      [retriedClaim] <- claimJobs env 1
      void $ runM env (HL.ackJob retriedClaim)

      assertNotSuspended env (primaryKey parent)

    it "retryFromDLQ auto-retries DLQ'd children when retrying rollup finalizer" $ \env -> do
      parent :| _children <- insertRollup env "SuspFinParent" ("SuspFinChild1" :| ["SuspFinChild2"])

      -- Claim both children and DLQ both. The parent wakes.
      claimed <- claimJobs env 2
      length claimed `shouldBe` 2
      for_ claimed $ \job -> void $ runM env (HL.moveToDLQ "child failed" job)

      -- Claim the woken parent and DLQ it. All three are in the DLQ.
      [parentClaim] <- claimJobs env 1
      void $ runM env (HL.moveToDLQ "parent failed" parentClaim)

      dlqJobs <- dlqAll env
      length dlqJobs `shouldBe` 3

      -- Retry the parent from the DLQ. Both children are retried and the parent comes back suspended.
      Just parentDlq <- pure (dlqNamed "SuspFinParent" dlqJobs)
      Just retriedParent <- runM env (Admin.retryFromDLQ @payload (DLQ.dlqPrimaryKey parentDlq))
      suspended retriedParent `shouldBe` True

      dlqAfter <- dlqAll env
      length dlqAfter `shouldBe` 0

      -- Claim and ack both children. The parent stays suspended until the last child is acked.
      claimedChildren <- claimJobs env 2
      length claimedChildren `shouldBe` 2
      void $ runM env (HL.ackJob (head claimedChildren))
      assertSuspended env (primaryKey parent)

      void $ runM env (HL.ackJob (claimedChildren !! 1))
      assertNotSuspended env (primaryKey parent)

    it "retryFromDLQ does not suspend finalizer without DLQ'd children" $ \env -> do
      _parent :| _children <- insertRollup env "NoSuspFinParent" ("NoSuspFinChild" :| [])

      -- Claim the child and ack it. The parent wakes.
      [child] <- claimJobs env 1
      void $ runM env (HL.ackJob child)

      -- Claim the parent and DLQ it.
      [parentClaim] <- claimJobs env 1
      void $ runM env (HL.moveToDLQ "parent failed" parentClaim)

      -- Retry the parent from the DLQ. It comes back unsuspended.
      dlqJobs <- dlqAll env
      length dlqJobs `shouldBe` 1
      Just retriedParent <- runM env (Admin.retryFromDLQ @payload (DLQ.dlqPrimaryKey (head dlqJobs)))
      suspended retriedParent `shouldBe` False

      -- The parent is claimable at once
      [reclaimed] <- claimJobs env 1
      payload reclaimed `shouldBe` mkMessage "NoSuspFinParent"

    it "promoteJob on suspended job returns 0" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "PromoteSusp")))
      runM env (HL.suspendJob @payload (primaryKey inserted)) `shouldReturn` 1
      runM env (HL.promoteJob @payload (primaryKey inserted)) `shouldReturn` 0
      assertSuspended env (primaryKey inserted)

    it "promoteJob refuses to promote in-flight job" $ \env -> do
      Inserted inserted <- runM env (HL.insertJob (defaultJob (mkMessage "PromoteInFlight")))
      length <$> claimJobs env 1 `shouldReturn` 1
      runM env (HL.promoteJob @payload (primaryKey inserted)) `shouldReturn` 0
      claimJobs env 1 `shouldReturn` []

    it "delete DLQ'd child when main-queue siblings still exist - parent stays suspended" $ \env -> do
      parent :| _children <- insertRollup env "DLQDelNoWakeParent" ("DLQDelNoWakeC1" :| ["DLQDelNoWakeC2", "DLQDelNoWakeC3"])

      [child1] <- claimJobs env 1
      void $ runM env (HL.moveToDLQ "child1 failed" child1)

      -- Delete the DLQ'd child. The parent stays suspended while child2 and
      -- child3 are in the main queue.
      dlqJobs <- dlqAll env
      deleted <- runM env (Admin.deleteDLQJob @payload (DLQ.dlqPrimaryKey (head dlqJobs)))
      deleted `shouldBe` 1

      assertSuspended env (primaryKey parent)

    it "ReplaceDuplicate is blocked for parent with children" $ \env -> do
      -- Insert a parent with a dedup key + children
      parent :| _children <-
        insertTree env $
          JT.rollup
            (setDedupKey (Just (ReplaceDuplicate "parent-dedup-key")) $ defaultJob (mkMessage "DedupParentOrig"))
            (JT.leaf (defaultJob (mkMessage "DedupParentChild")) :| [])

      -- The replace is blocked while child rows exist.
      let replacement = setDedupKey (Just (ReplaceDuplicate "parent-dedup-key")) $ defaultJob (mkMessage "DedupParentReplacement")
      result <- runM env (HL.insertJob replacement)
      result `shouldBe` Skipped (HeldByJob (primaryKey parent))

      -- The original parent still exists with its payload
      Just found <- getJob env (primaryKey parent)
      payload found `shouldBe` mkMessage "DedupParentOrig"

    it "ReplaceDuplicate blocked when child is in DLQ" $ \env -> do
      -- Insert parent + child (rollup: child starts unsuspended)
      parent :| _children <-
        insertTree env $
          JT.rollup
            (setDedupKey (Just (ReplaceDuplicate "dlq-dedup-key")) $ defaultJob (mkMessage "DedupDLQParentOrig"))
            (JT.leaf (defaultJob (mkMessage "DedupDLQChild")) :| [])

      -- Claim and DLQ the child
      [child] <- claimJobs env 1
      void $ runM env (HL.moveToDLQ "child failed" child)

      -- The replace is blocked while a DLQ child row exists.
      let replacement = setDedupKey (Just (ReplaceDuplicate "dlq-dedup-key")) $ defaultJob (mkMessage "DedupDLQParentRepl")
      result <- runM env (HL.insertJob replacement)
      result `shouldBe` Skipped (HeldByJob (primaryKey parent))

  describe "insertJobTree edge cases" $ do
    it "insertJobTree dedup conflict on root returns Left" $ \env -> do
      -- Pre-insert a job with a dedup key
      Inserted existing <-
        runM
          env
          (HL.insertJob $ setDedupKey (Just (IgnoreDuplicate "tree-dedup-root")) $ defaultJob (mkMessage "TreeDedupExisting"))

      -- Try to insert a tree whose root has the same dedup key
      let tree =
            JT.rollup
              (setDedupKey (Just (IgnoreDuplicate "tree-dedup-root")) $ defaultJob (mkMessage "TreeDedupConflict"))
              (JT.leaf (defaultJob (mkMessage "TreeDedupChild")) NE.:| [])
      result <- runM env (HL.insertJobTree tree)
      case result of
        Left conflict -> do
          payload (JT.conflictJob conflict) `shouldBe` mkMessage "TreeDedupConflict"
          JT.conflictReason conflict `shouldBe` HeldByJob (primaryKey existing)
        Right _ -> expectationFailure "Expected Left for dedup conflict on root"

      -- The conflicting tree's children are not in the DB
      allJobs <- runM env (Admin.listJobs (type payload) 100 0)
      let orphans = filter (\job -> payload job == mkMessage "TreeDedupChild") allJobs
      length orphans `shouldBe` 0

  describe "Parent State Aggregation" $ do
    it "insertResultUnsafe writes single and multiple child results to results table" $ \env -> do
      -- Insert a tree using rollup (sets isRollup = True)
      parent :| children <- insertRollup env "AggParent1" ("AggChild1" :| ["AggChild2"])
      let [child1, child2] = children

      -- Verify parent is a rollup
      isRollup parent `shouldBe` True

      -- Single child result upsert returns 1 row
      rowsInserted <-
        runM env $
          HL.insertResultUnsafe @payload (primaryKey parent) (primaryKey child1) (Aeson.String "child1-done")
      rowsInserted `shouldBe` 1

      -- A second child upserts independently into its own (parent, child) row
      void $ runM env $ HL.insertResultUnsafe @payload (primaryKey parent) (primaryKey child2) (Aeson.Number 99)

      -- Both results are readable from the results table
      results <- runM env $ HL.getResultsByParent @payload (primaryKey parent)
      Map.lookup (primaryKey child1) results `shouldBe` Just (Aeson.String "child1-done")
      Map.lookup (primaryKey child2) results `shouldBe` Just (Aeson.Number 99)

      -- isRollup stays True
      Just updatedParent <- getJob env (primaryKey parent)
      isRollup updatedParent `shouldBe` True

    describe "replacing a rollup that collected child results" $ do
      let rollupKey = "replace-rollup"
          keyed name = setDedupKey (Just (ReplaceDuplicate rollupKey)) (defaultJob (mkMessage name))
          keyedTree name child = keyed name <~~ (defaultJob (mkMessage child) :| [])
          clearsResults label replace =
            it ("clears them through " <> label) $ \env -> do
              Right (parent :| [child]) <- runM env (HL.insertJobTree (keyedTree "first" "first-child"))
              runM env (HL.insertResultUnsafe @payload (primaryKey parent) (primaryKey child) (Aeson.Number 100))
                `shouldReturn` 1
              runM env (HL.cancelJob @payload (primaryKey child)) `shouldReturn` 1

              () <- runM env replace

              Just replaced <- getJob env (primaryKey parent)
              payload replaced `shouldBe` mkMessage "second"
              runM env (HL.getResultsByParent @payload (primaryKey parent)) `shouldReturn` Map.empty

      clearsResults "insertJob" $ void (HL.insertJob (keyed "second"))
      clearsResults "insertJobsBatch" $ void (HL.insertJobsBatch [keyed "second"])
      clearsResults "insertJobsBatch_" $ void (HL.insertJobsBatch_ [keyed "second"])
      clearsResults "insertJobsBatch_ beside a dedup window" $
        void
          (HL.insertJobsBatch_ [keyed "second", setDedupKey (Just (IgnoreWithin 60 "windowed")) (defaultJob (mkMessage "other"))])
      clearsResults "insertJobTree" $ void (HL.insertJobTree (keyedTree "second" "second-child"))

    it "getDLQChildErrorsByParent maps only DLQ'd children, ignoring live siblings" $ \env -> do
      parent :| children <- insertRollup env "DLQErrMixParent" ("DLQErrMixChild1" :| ["DLQErrMixChild2"])
      let [child1, child2] = children

      -- Before any failure the map is empty.
      emptyMap <- runM env $ HL.getDLQChildErrorsByParent @payload (primaryKey parent)
      emptyMap `shouldBe` Map.empty

      -- DLQ only child1, leaving child2 live in the main queue.
      claimed <- claimJobs env 10
      Just claimed1 <- pure (claimedFor child1 claimed)
      void $ runM env $ HL.moveToDLQ "only-child1-failed" claimed1

      -- The map contains exactly the DLQ'd child.
      errors <- runM env $ HL.getDLQChildErrorsByParent @payload (primaryKey parent)
      Map.size errors `shouldBe` 1
      Map.lookup (primaryKey child1) errors `shouldBe` Just "only-child1-failed"
      Map.lookup (primaryKey child2) errors `shouldBe` Nothing
      raw <- runM env (onPayloadQueue @payload (\s t -> Ops.readChildResultsRaw s t (jobKey parent)))
      Map.keys (Ops.rawChildErrors raw) `shouldBe` [jobKey child1]

      Just claimed2 <- pure (claimedFor child2 claimed)
      void $ runM env $ HL.moveToDLQ "child2-failed" claimed2
      runM env (HL.getDLQChildErrorsByParent @payload (primaryKey parent))
        `shouldReturn` Map.fromList [(primaryKey child1, "only-child1-failed"), (primaryKey child2, "child2-failed")]

    it "double DLQ round-trip preserves snapshot" $ \env -> do
      -- Insert tree, store results, ack children, claim parent
      parent :| children <- insertRollup env "DblDLQParent" ("DblDLQChild1" :| ["DblDLQChild2"])
      let [child1, child2] = children
      void
        $ runM env
        $ HL.insertResultUnsafe @payload (primaryKey parent) (primaryKey child1) (Aeson.String "r1")
      void
        $ runM env
        $ HL.insertResultUnsafe @payload (primaryKey parent) (primaryKey child2) (Aeson.String "r2")
      claimed <- claimJobs env 10
      for_ claimed $ \job -> void $ runM env (HL.ackJob job)
      [parentJob] <- claimJobs env 1

      -- First DLQ round-trip: snapshot results, move to DLQ, retry
      resultMap <- runM env $ HL.getResultsByParent @payload (primaryKey parent)
      Map.size resultMap `shouldBe` 2
      let merged = Map.map Right resultMap :: Map.Map (JobId payload) (Either Text Aeson.Value)
      void . runM env . onPayloadQueue @payload $ \s t ->
        Ops.persistParentState s t (jobKey parent) (Ops.encodeChildResults merged)
      void $ runM env $ HL.moveToDLQ "round-1" parentJob
      dlqJobs1 <- dlqAll env
      Just dlq1 <- pure (dlqNamed "DblDLQParent" dlqJobs1)
      Just retried1 <- runM env $ Admin.retryFromDLQ @payload (DLQ.dlqPrimaryKey dlq1)

      -- The snapshot content survived the first round-trip
      isRollup retried1 `shouldBe` True
      snap1 <- runM env $ onPayloadQueue @payload (\s t -> Ops.getParentStateSnapshot s t (jobKey retried1))
      snap1 `shouldBe` Just (Ops.encodeChildResults merged)

      -- Second DLQ round-trip. The results table is empty and the worker skips
      -- persist. The parent_state column already holds the snapshot from
      -- retryFromDLQ. moveToDLQ copies the full row to the DLQ table.
      [parentJob2] <- claimJobs env 1
      resultMap2 <- runM env $ HL.getResultsByParent @payload (primaryKey parentJob2)
      Map.size resultMap2 `shouldBe` 0
      -- parent_state is already populated from retryFromDLQ
      snap2a <- runM env $ onPayloadQueue @payload (\s t -> Ops.getParentStateSnapshot s t (jobKey parentJob2))
      snap2a `shouldBe` Just (Ops.encodeChildResults merged)
      void $ runM env $ HL.moveToDLQ "round-2" parentJob2
      dlqJobs2 <- dlqAll env
      Just dlq2 <- pure (dlqNamed "DblDLQParent" dlqJobs2)
      Just retried2 <- runM env $ Admin.retryFromDLQ @payload (DLQ.dlqPrimaryKey dlq2)

      -- The snapshot content survived the second round-trip
      isRollup retried2 `shouldBe` True
      snap2b <- runM env $ onPayloadQueue @payload (\s t -> Ops.getParentStateSnapshot s t (jobKey retried2))
      snap2b `shouldBe` Just (Ops.encodeChildResults merged)

  describe "acks with a result" $ do
    let archivedResultOf env job =
          (>>= Archive.archivedResult) <$> runM env (Admin.getArchiveJobById @payload (primaryKey job))
        encoded = Just . Aeson.toJSON . mkResult
        insertFamily env =
          runM env
            $ HL.insertJobTree
            $ JT.rollup
              (defaultJob (mkMessage "ack-with-parent"))
              (JT.leaf (defaultJob (mkMessage "ack-with-a")) :| [JT.leaf (defaultJob (mkMessage "ack-with-b"))])

    it "ackJobWith stores a child's result for its parent and a root's on its archive entry" $ \env -> do
      Right (parent :| _) <- insertFamily env
      kids <- claimJobs env 10
      for_ kids $ \kid -> runM env (HL.ackJobWith kid (mkResult "kid")) `shouldReturn` 1
      stored <- runM env (HL.getResultsByParent @payload (primaryKey parent))
      stored `shouldBe` Map.fromList [(primaryKey kid, Aeson.toJSON (mkResult "kid")) | kid <- kids]
      void $ claimJobs env 1 >>= traverse (runM env . HL.ackJob)

      Inserted root <- runM env (HL.insertJob (setArchiveFor (Just 3600) (defaultJob (mkMessage "ack-with-root"))))
      [held] <- claimJobs env 1
      runM env (HL.ackJobWith held (mkResult "root")) `shouldReturn` 1
      archivedResultOf env root `shouldReturn` encoded "root"

    it "ackJobWith stores nothing for a stale claim" $ \env -> do
      Right (parent :| _) <- insertFamily env
      [stale] <- claimJobs env 1
      runM env (HL.setVisibilityTimeout 0 stale) `shouldReturn` 1
      void $ claimJobs env 10
      runM env (HL.ackJobWith stale (mkResult "stale")) `shouldReturn` 0
      runM env (HL.getResultsByParent @payload (primaryKey parent)) `shouldReturn` Map.empty

    it "ackJobsBatchWith stores the results of the jobs it acks" $ \env -> do
      Right (parent :| _) <- insertFamily env
      [first] <- claimJobs env 1
      runM env (HL.setVisibilityTimeout 0 first) `shouldReturn` 1
      held <- claimJobs env 10
      let [fresh] = filter ((/= primaryKey first) . primaryKey) held
      runM env (HL.ackJobsBatchWith [(first, mkResult "stale"), (fresh, mkResult "fresh")])
        `shouldReturn` [primaryKey fresh]
      runM env (HL.getResultsByParent @payload (primaryKey parent))
        `shouldReturn` Map.singleton (primaryKey fresh) (Aeson.toJSON (mkResult "fresh"))

    it "ackJobsBatchWith takes the last result of a job named twice" $ \env -> do
      Right (parent :| _) <- insertFamily env
      child : _ <- claimJobs env 10
      runM env (HL.ackJobsBatchWith [(child, mkResult "first"), (child, mkResult "last")])
        `shouldReturn` [primaryKey child]
      runM env (HL.getResultsByParent @payload (primaryKey parent))
        `shouldReturn` Map.singleton (primaryKey child) (Aeson.toJSON (mkResult "last"))

  describe "Results Table" $ do
    it "insertResult encodes the queue's declared result type" $ \env -> do
      parent :| [child] <- insertRollup env "TypedResultParent" ("TypedResultChild" :| [])

      rowsInserted <-
        runM env $
          HL.insertResult @payload (primaryKey parent) (primaryKey child) (mkResult "typed")
      rowsInserted `shouldBe` 1

      results <- runM env $ HL.getResultsByParent @payload (primaryKey parent)
      Map.lookup (primaryKey child) results `shouldBe` Just (Aeson.toJSON (mkResult "typed"))

    it "CASCADE cleanup: acking parent deletes results rows" $ \env -> do
      -- Insert a rollup tree with 2 children
      parent :| children <- insertRollup env "CascParent" ("CascChild1" :| ["CascChild2"])
      let [child1, child2] = children

      -- Insert results for both children
      void
        $ runM env
        $ HL.insertResultUnsafe @payload (primaryKey parent) (primaryKey child1) (Aeson.String "r1")
      void
        $ runM env
        $ HL.insertResultUnsafe @payload (primaryKey parent) (primaryKey child2) (Aeson.String "r2")

      -- Verify results exist
      results <- runM env $ HL.getResultsByParent @payload (primaryKey parent)
      Map.size results `shouldBe` 2

      -- Ack both children then the parent
      claimed <- claimJobs env 10
      for_ claimed $ \job -> void $ runM env (HL.ackJob job)
      -- The parent is claimable now
      [parentJob] <- claimJobs env 1
      primaryKey parentJob `shouldBe` primaryKey parent
      void $ runM env (HL.ackJob parentJob)

      -- The results are deleted by FK cascade
      resultsAfter <- runM env $ HL.getResultsByParent @payload (primaryKey parent)
      Map.size resultsAfter `shouldBe` 0

    it "CASCADE cleanup: cancelJobCascade deletes results rows" $ \env -> do
      parent :| children <- insertRollup env "CascCancelParent" ("CascCancelChild" :| [])
      let [child] = children

      -- Insert a result
      void $ runM env $ HL.insertResultUnsafe @payload (primaryKey parent) (primaryKey child) (Aeson.String "r")

      -- Verify result exists
      results <- runM env $ HL.getResultsByParent @payload (primaryKey parent)
      Map.size results `shouldBe` 1

      -- Cascade cancel the parent (deletes parent + children)
      void $ runM env $ HL.cancelJobCascade @payload (primaryKey parent)

      -- The results are gone
      resultsAfter <- runM env $ HL.getResultsByParent @payload (primaryKey parent)
      Map.size resultsAfter `shouldBe` 0

    it "idempotent upsert: duplicate insertResultUnsafe overwrites" $ \env -> do
      parent :| children <- insertRollup env "UpsertParent" ("UpsertChild" :| [])
      let [child] = children

      -- Insert result
      void $ runM env $ HL.insertResultUnsafe @payload (primaryKey parent) (primaryKey child) (Aeson.String "v1")

      -- Insert again with a different value. It overwrites.
      void $ runM env $ HL.insertResultUnsafe @payload (primaryKey parent) (primaryKey child) (Aeson.String "v2")

      -- Verify latest value
      results <- runM env $ HL.getResultsByParent @payload (primaryKey parent)
      Map.lookup (primaryKey child) results `shouldBe` Just (Aeson.String "v2")

    it "snapshots each child as a result or an error, and reads both back after a DLQ retry" $ \env -> do
      parent :| [done, failed] <- insertRollup env "SnapShapeParent" ("SnapShapeDone" :| ["SnapShapeFailed"])
      void $ runM env $ HL.insertResultUnsafe @payload (primaryKey parent) (primaryKey done) (Aeson.String "ok")
      claimed <- claimJobs env 10
      for_ claimed $ \job ->
        void . runM env $ if primaryKey job == primaryKey failed then HL.moveToDLQ "boom" job else HL.ackJob job
      [parentJob] <- claimJobs env 1
      void $ runM env $ HL.moveToDLQ "parent failed" parentJob
      Just dlqParent <- dlqNamed "SnapShapeParent" <$> dlqAll env
      parentState (DLQ.jobSnapshot dlqParent)
        `shouldBe` Just
          ( Aeson.object
              [ Key.fromString (show (jobKey done)) Aeson..= Aeson.object ["result" Aeson..= Aeson.String "ok"]
              , Key.fromString (show (jobKey failed)) Aeson..= Aeson.object ["error" Aeson..= Aeson.String "boom"]
              ]
          )
      Just failedDLQ <- dlqNamed "SnapShapeFailed" <$> dlqAll env
      void $ runM env $ Admin.deleteDLQJob @payload (DLQ.dlqPrimaryKey failedDLQ)
      Just retried <- runM env $ Admin.retryFromDLQ @payload (DLQ.dlqPrimaryKey dlqParent)
      raw <- runM env (onPayloadQueue @payload (\s t -> Ops.readChildResultsRaw s t (jobKey retried)))
      Map.keys (Ops.rawResults raw) `shouldBe` []
      Ops.mergeRawChildResults raw
        `shouldBe` Map.fromList [(jobKey done, Right (Aeson.String "ok")), (jobKey failed, Left "boom")]

    it "drops a restored child's old error from its parent's snapshot" $ \env -> do
      _parent :| [_kept, _failed] <- insertRollup env "SnapStaleParent" ("SnapStaleKept" :| ["SnapStaleFailed"])
      let retryNamed name = do
            Just dead <- dlqNamed name <$> dlqAll env
            Just retried <- runM env $ Admin.retryFromDLQ @payload (DLQ.dlqPrimaryKey dead)
            pure retried
          merged job =
            Ops.mergeRawChildResults
              <$> runM env (onPayloadQueue @payload (\s t -> Ops.readChildResultsRaw s t (jobKey job)))
      children <- claimJobs env 10
      for_ children $ \job -> runM env (HL.moveToDLQ "boom" job)
      [parentJob] <- claimJobs env 1
      void $ runM env $ HL.moveToDLQ "parent failed" parentJob
      Just kept <- dlqNamed "SnapStaleKept" <$> dlqAll env
      void $ runM env $ Admin.deleteDLQJob @payload (DLQ.dlqPrimaryKey kept)
      void $ retryNamed "SnapStaleFailed"
      [restored] <- claimJobs env 10
      payload restored `shouldBe` mkMessage "SnapStaleFailed"
      void $ runM env (HL.ackJob restored)
      [woken] <- claimJobs env 1
      merged woken `shouldReturn` Map.singleton (jobKey (DLQ.jobSnapshot kept)) (Left "boom")

  describe "Cascade DLQ for rollup trees" $ do
    it "moveToDLQ on rollup parent cascades children to DLQ" $ \env -> do
      -- Insert rollup tree: parent + 2 children
      parent :| children <- insertRollup env "CascDLQParent" ("CascDLQChild1" :| ["CascDLQChild2"])

      -- Parent is suspended (rollup), children are claimable
      assertSuspended env (primaryKey parent)
      length children `shouldBe` 2

      -- moveToDLQ on the parent before the children finish
      void $ runM env (HL.moveToDLQ "Admin DLQ" parent)

      -- All 3 are in the DLQ
      dlqJobs <- dlqAll env
      length dlqJobs `shouldBe` 3

      -- Parent in DLQ with original error
      let parentDLQ = filter (\candidate -> storedPayload (DLQ.jobSnapshot candidate) == mkMessage "CascDLQParent") dlqJobs
      length parentDLQ `shouldBe` 1
      lastError (DLQ.jobSnapshot (head parentDLQ)) `shouldBe` Just "Admin DLQ"

      -- Children in DLQ with cascade error
      let childDLQs = filter (\candidate -> storedPayload (DLQ.jobSnapshot candidate) /= mkMessage "CascDLQParent") dlqJobs
      length childDLQs `shouldBe` 2
      for_ childDLQs $ \candidate ->
        lastError (DLQ.jobSnapshot candidate) `shouldBe` Just "Parent moved to DLQ"

      -- The main queue is empty
      remaining <- claimJobs env 10
      length remaining `shouldBe` 0

    it "moveToDLQ cascade + retryFromDLQ recovers full tree" $ \env -> do
      -- Insert rollup tree: parent + 2 children
      parent :| _children <- insertRollup env "CascRetryParent" ("CascRetryChild1" :| ["CascRetryChild2"])

      -- moveToDLQ on parent → all 3 in DLQ
      void $ runM env (HL.moveToDLQ "Admin DLQ" parent)
      dlqJobs <- dlqAll env
      length dlqJobs `shouldBe` 3

      -- retryFromDLQ on parent → entire tree recovered
      Just parentDLQ <- pure (dlqNamed "CascRetryParent" dlqJobs)
      Just retried <- runM env $ Admin.retryFromDLQ @payload (DLQ.dlqPrimaryKey parentDLQ)
      isRollup retried `shouldBe` True
      suspended retried `shouldBe` True

      -- The DLQ is empty now
      dlqAfter <- dlqAll env
      length dlqAfter `shouldBe` 0

      -- The children are claimable
      claimed <- claimJobs env 10
      length claimed `shouldBe` 2
      map payload claimed `shouldMatchList` [mkMessage "CascRetryChild1", mkMessage "CascRetryChild2"]

      -- Ack children → parent wakes
      for_ claimed $ \job -> void $ runM env (HL.ackJob job)
      assertNotSuspended env (primaryKey retried)

      -- The parent is claimable
      [parentClaimed] <- claimJobs env 1
      payload parentClaimed `shouldBe` mkMessage "CascRetryParent"
  describe "moveToDLQBatch cascades for rollup parents" $ do
    it "moveToDLQBatch snapshots a rollup it names alongside its parent" $ \env -> do
      tree <- insertTree env (rollupOver "BatchSnapRoot" (rollupOf "BatchSnapMid" ("BatchSnapLeaf" :| []) :| []))
      let nodeNamed name = find ((== mkMessage name) . payload) (NE.toList tree)
      Just root <- pure (nodeNamed "BatchSnapRoot")
      Just mid <- pure (nodeNamed "BatchSnapMid")
      Just leaf <- pure (nodeNamed "BatchSnapLeaf")

      void
        $ runM env
        $ HL.insertResultUnsafe @payload (primaryKey mid) (primaryKey leaf) (Aeson.String "batch-snap")
      resultMap <- runM env $ HL.getResultsByParent @payload (primaryKey mid)
      Map.size resultMap `shouldBe` 1

      -- Naming both puts the child's delete in the same statement as the parent's.
      runM env (HL.moveToDLQBatch [(root, "root err"), (mid, "mid err")])
        >>= (`shouldMatchList` map primaryKey [root, mid])

      dlqJobs <- dlqAll env
      Just midDlq <- pure (find ((== mkMessage "BatchSnapMid") . storedPayload . DLQ.jobSnapshot) dlqJobs)
      let expected = Map.map Right resultMap :: Map.Map (JobId payload) (Either Text Aeson.Value)
      parentState (DLQ.jobSnapshot midDlq) `shouldBe` Just (Ops.encodeChildResults expected)

  describe "Intermediate rollup snapshots survive cascade DLQ" $ do
    it "3-level tree: mid-level rollup snapshot preserved after cascade" $ \env -> do
      -- Build 3-level tree: grandparent → mid-parent (rollup) → [child1, child2]
      grandparent :| rest <-
        insertTree env (rollupOver "SnapGrandparent" (rollupOf "SnapMidParent" ("SnapChild1" :| ["SnapChild2"]) :| []))

      let midParent = head rest

      -- Claim and ack one child. The mid-parent gets a partial result.
      claimed <- claimJobs env 2
      length claimed `shouldBe` 2
      let child1 = head claimed
      -- Insert a result for child1 under mid-parent, then ack child1
      void
        $ runM env
        $ HL.insertResultUnsafe @payload (primaryKey midParent) (primaryKey child1) (Aeson.String "child1-result")
      void $ runM env (HL.ackJob child1)

      -- Mid-parent still suspended (one child remains)
      assertSuspended env (primaryKey midParent)

      -- Cascade DLQ on the grandparent. The mid-parent's results are snapshotted first.
      void $ runM env (HL.moveToDLQ "Admin cascade" grandparent)

      -- 3 in the DLQ: grandparent, mid-parent, child2.
      dlqJobs <- dlqAll env
      length dlqJobs `shouldBe` 3

      -- Retry the whole tree from grandparent
      Just gpDLQ <- pure (dlqNamed "SnapGrandparent" dlqJobs)
      Just retriedGP <- runM env $ Admin.retryFromDLQ @payload (DLQ.dlqPrimaryKey gpDLQ)

      -- The DLQ is empty. The whole tree is retried.
      dlqAfter <- dlqAll env
      length dlqAfter `shouldBe` 0

      -- The grandparent is suspended
      assertSuspended env (primaryKey retriedGP)

      -- The mid-parent keeps its snapshot with child1's result
      snap <- runM env $ onPayloadQueue @payload (\s t -> Ops.getParentStateSnapshot s t (jobKey midParent))
      let expectedSnap =
            Ops.encodeChildResults
              (Map.singleton (primaryKey child1) (Right (Aeson.String "child1-result") :: Either Text Aeson.Value))
      snap `shouldBe` Just expectedSnap

  describe "N-level retryFromDLQ" $ do
    it "retryFromDLQ from a grandchild retries the entire 3-level tree" $ \env -> do
      -- Build 3-level tree
      grandparent :| rest <-
        insertTree env (rollupOver "3LRetryGP" (rollupOf "3LRetryMid" ("3LRetryLeaf1" :| ["3LRetryLeaf2"]) :| []))

      let midParent = head rest

      -- DLQ grandparent → cascades all 4
      void $ runM env (HL.moveToDLQ "Admin" grandparent)
      dlqJobs <- dlqAll env
      length dlqJobs `shouldBe` 4
      runM env (Admin.countJobs (type payload)) `shouldReturn` 0

      -- Retry from a leaf. The entire 3-level tree is recovered.
      Just leafDLQ <- pure (dlqNamed "3LRetryLeaf1" dlqJobs)
      Just retried <- runM env $ Admin.retryFromDLQ @payload (DLQ.dlqPrimaryKey leafDLQ)

      -- The returned job is the leaf
      payload retried `shouldBe` mkMessage "3LRetryLeaf1"

      -- The DLQ is empty
      dlqAfter <- dlqAll env
      length dlqAfter `shouldBe` 0

      -- Grandparent suspended (has mid-parent child)
      assertSuspended env (primaryKey grandparent)
      -- Mid-parent suspended (has leaf children)
      assertSuspended env (primaryKey midParent)

      -- The leaf children are claimable
      claimed <- claimJobs env 10
      length claimed `shouldBe` 2
      map payload claimed `shouldMatchList` [mkMessage "3LRetryLeaf1", mkMessage "3LRetryLeaf2"]

      -- Ack both leaves → mid-parent wakes
      for_ claimed $ \job -> void $ runM env (HL.ackJob job)
      assertNotSuspended env (primaryKey midParent)

      -- Claim and ack mid-parent → grandparent wakes
      [midClaimed] <- claimJobs env 1
      payload midClaimed `shouldBe` mkMessage "3LRetryMid"
      void $ runM env (HL.ackJob midClaimed)
      assertNotSuspended env (primaryKey grandparent)

      -- The grandparent is claimable
      [gpClaimed] <- claimJobs env 1
      payload gpClaimed `shouldBe` mkMessage "3LRetryGP"

  describe "retryFromDLQ edge cases" $ do
    it "retryFromDLQ on child whose parent is still in main queue" $ \env -> do
      -- Tree: parent + 2 children. DLQ one child while the parent is alive.
      -- retryFromDLQ retries that child alone.
      parent :| _children <- insertRollup env "LiveParent" ("LiveChild1" :| ["LiveChild2"])

      -- Claim only 1 child and DLQ it (leave the other unclaimed)
      [child1] <- claimJobs env 1
      void $ runM env (HL.moveToDLQ "child fail" child1)

      -- Parent is still in main queue (suspended, other child still exists)
      assertSuspended env (primaryKey parent)

      -- retryFromDLQ on child1. The ancestor walk stops at the live parent.
      dlqJobs <- dlqAll env
      length dlqJobs `shouldBe` 1
      Just retried <- runM env $ Admin.retryFromDLQ @payload (DLQ.dlqPrimaryKey (head dlqJobs))
      payload retried `shouldBe` payload child1

      -- DLQ empty, child1 is back in main queue
      dlqAfter <- dlqAll env
      length dlqAfter `shouldBe` 0

      -- Parent still suspended (both children in main queue again)
      assertSuspended env (primaryKey parent)

      -- Claim and ack both children. The parent wakes.
      reClaimed <- claimJobs env 2
      length reClaimed `shouldBe` 2
      for_ reClaimed $ \job -> void $ runM env (HL.ackJob job)
      assertNotSuspended env (primaryKey parent)

  describe "purgeDLQ" $ do
    let backdateDLQ env = setOnDLQ env "failed_at = NOW() - interval '2 hours'"
        purge env retention =
          runM env $ do
            traverse_ (Admin.setQueueDLQRetention (type payload) . Just) retention
            schemaName <- getSchema
            Ops.purgeDLQ schemaName [HL.queueTable (type payload) m]

    it "deletes DLQ jobs older than the retention and keeps newer ones" $ \env -> do
      Inserted old <- runM env (HL.insertJob (defaultJob (mkMessage "dlq-purge-old")))
      Inserted _new <- runM env (HL.insertJob (defaultJob (mkMessage "dlq-purge-new")))
      claimed <- claimJobs env 2
      void $ runM env (HL.moveToDLQBatch [(job, "boom") | job <- claimed])
      backdateDLQ env (jobKey old)

      purge env (Just 3600) `shouldReturn` (1, [])

      remaining <- dlqAll env
      map (storedPayload . DLQ.jobSnapshot) remaining `shouldBe` [mkMessage "dlq-purge-new"]

    it "deletes every row of an expired DLQ tree" $ \env -> do
      parent :| children <- insertRollup env "dlq-purge-parent" ("dlq-purge-child1" :| ["dlq-purge-child2"])
      void $ runM env (HL.moveToDLQ "parent failed" parent)
      traverse_ (backdateDLQ env . jobKey) (parent : children)

      purge env (Just 3600) `shouldReturn` (3, [])
      dlqAll env `shouldReturn` []

    it "keeps an expired child while its parent is in the main queue" $ \env -> do
      parent :| [child] <- insertRollup env "dlq-purge-live-parent" ("dlq-purge-failed" :| [])
      [claimed] <- claimJobs env 1
      void $ runM env (HL.moveToDLQ "boom" claimed)
      runM env (HL.suspendJob @payload (primaryKey parent)) `shouldReturn` 1
      backdateDLQ env (jobKey child)

      purge env (Just 3600) `shouldReturn` (0, [])
      map (primaryKey . DLQ.jobSnapshot) <$> dlqAll env `shouldReturn` [primaryKey child]
      assertSuspended env (primaryKey parent)

      runM env (HL.resumeJob @payload (primaryKey parent)) `shouldReturn` 1
      [round1] <- claimJobs env 1
      runM env (HL.ackJob round1) `shouldReturn` 1
      purge env (Just 3600) `shouldReturn` (1, [])

    it "keeps the DLQ of a queue without a retention" $ \env -> do
      Inserted old <- runM env (HL.insertJob (defaultJob (mkMessage "dlq-purge-kept")))
      [claimed] <- claimJobs env 1
      void $ runM env (HL.moveToDLQ "boom" claimed)
      backdateDLQ env (jobKey old)

      purge env Nothing `shouldReturn` (0, [])
      length <$> dlqAll env `shouldReturn` 1

    it "stores the retention on the queue's row" $ \env -> do
      runM env (Admin.setQueueDLQRetention (type payload) (Just 86400))
      (>>= Admin.dlqRetention) <$> runM env (Admin.getQueue (type payload)) `shouldReturn` Just 86400
      runM env (Admin.setQueueDLQRetention (type payload) Nothing)
      (>>= Admin.dlqRetention) <$> runM env (Admin.getQueue (type payload)) `shouldReturn` Nothing

    it "purges nothing under a retention past the longest age" $ \env -> do
      Inserted old <- runM env (HL.insertJob (defaultJob (mkMessage "dlq-purge-huge")))
      [claimed] <- claimJobs env 1
      void $ runM env (HL.moveToDLQ "boom" claimed)
      backdateDLQ env (jobKey old)
      for_ [1e12, 18446744073709556e3] $ \retention -> purge env (Just retention) `shouldReturn` (0, [])

    it "rejects a retention that is not positive" $ \env ->
      runM env (Admin.setQueueDLQRetention (type payload) (Just 0)) `shouldThrow` anyException

  describe "schemaQueues" $ do
    it "keeps the given and registered queues whose tables exist" $ \env -> do
      let table = HL.queueTable (type payload) m
      void $ runM env (Admin.ensureQueue (type payload))
      void $ runM env (getSchema >>= \schemaName -> Ops.ensureQueue schemaName "no_such_queue")
      runM env (getSchema >>= \schemaName -> Ops.schemaQueues schemaName []) `shouldReturn` [table]
      runM env (getSchema >>= \schemaName -> Ops.schemaQueues schemaName ["registry_only"])
        `shouldReturn` [table]
      runM env (getSchema >>= \schemaName -> Ops.schemaQueues schemaName [table]) `shouldReturn` [table]

  describe "purgeArchives" $ do
    it "deletes expired archived jobs and keeps unexpired ones" $ \env -> do
      Inserted old <- runM env (HL.insertJob (setArchiveFor (Just dayRetention) (defaultJob (mkMessage "archive-purge-old"))))
      Inserted new <- runM env (HL.insertJob (setArchiveFor (Just dayRetention) (defaultJob (mkMessage "archive-purge-new"))))
      claimed <- claimJobs env 2
      map primaryKey claimed `shouldMatchList` [primaryKey old, primaryKey new]
      for_ claimed $ \job -> void $ runM env (HL.ackJob job)
      setOnArchive env "archive_expires_at = NOW() - interval '1 hour'" (jobKey old)

      runM env (getSchema >>= \schemaName -> Ops.purgeArchives schemaName [HL.queueTable (type payload) m])
        `shouldReturn` (1, [])
      isJust <$> runM env (Admin.getArchiveJobById @payload (primaryKey old)) `shouldReturn` False
      isJust <$> runM env (Admin.getArchiveJobById @payload (primaryKey new)) `shouldReturn` True

    it "reports a failed queue with its error" $ \env -> do
      (purged, failed) <- runM env (getSchema >>= \schemaName -> Ops.purgeArchives schemaName ["no_such_queue"])
      purged `shouldBe` 0
      map fst failed `shouldBe` ["no_such_queue"]
      all (T.isInfixOf "no_such_queue_archive" . snd) failed `shouldBe` True

  describe "retryFromDLQBatch" $ do
    it "retries each DLQ row and skips unknown ids" $ \env -> do
      for_ ["dlq-batch-a", "dlq-batch-b", "dlq-batch-c"] $ \name ->
        runM env (HL.insertJob (defaultJob (mkMessage name)))
      claimed <- claimJobs env 3
      void $ runM env (HL.moveToDLQBatch [(job, "boom") | job <- claimed])
      dlqIds <- map DLQ.dlqPrimaryKey <$> dlqAll env

      runM env (Admin.retryFromDLQBatch @payload (DLQId absentJobId : dlqIds)) `shouldReturn` 3

      dlqAll env `shouldReturn` []
      length <$> claimJobs env 3 `shouldReturn` 3

    it "counts a tree once when several of its rows are named" $ \env -> do
      parent :| _ <- insertRollup env "dlq-batch-parent" ("dlq-batch-child1" :| ["dlq-batch-child2"])
      void $ runM env (HL.moveToDLQ "parent failed" parent)
      dlqIds <- map DLQ.dlqPrimaryKey <$> dlqAll env
      length dlqIds `shouldBe` 3

      runM env (Admin.retryFromDLQBatch @payload dlqIds) `shouldReturn` 1

      dlqAll env `shouldReturn` []
      assertSuspended env (primaryKey parent)

  describe "retryDLQFiltered" $ do
    it "retries only the DLQ rows the filters match" $ \env -> do
      for_ ["dlq-filter-a", "dlq-filter-b", "dlq-filter-c"] $ \name ->
        runM env (HL.insertJob (defaultJob (mkMessage name)))
      claimed <- claimJobs env 3
      let failure job
            | payload job == mkMessage "dlq-filter-c" = "bad input"
            | otherwise = "upstream timeout"
      void $ runM env (HL.moveToDLQBatch [(job, failure job) | job <- claimed])

      runM env (Admin.retryDLQFiltered (type payload) [Ops.FilterErrorText "TIMEOUT"]) `shouldReturn` 2

      remaining <- dlqAll env
      map (storedPayload . DLQ.jobSnapshot) remaining `shouldBe` [mkMessage "dlq-filter-c"]
      requeued <- map payload <$> claimJobs env 3
      length requeued `shouldBe` 2
      requeued `shouldSatisfy` all (`elem` [mkMessage "dlq-filter-a", mkMessage "dlq-filter-b"])

    it "retries the whole DLQ with no filters" $ \env -> do
      for_ ["dlq-filter-all-a", "dlq-filter-all-b"] $ \name ->
        runM env (HL.insertJob (defaultJob (mkMessage name)))
      claimed <- claimJobs env 2
      void $ runM env (HL.moveToDLQBatch [(job, "boom") | job <- claimed])

      runM env (Admin.retryDLQFiltered (type payload) []) `shouldReturn` 2
      dlqAll env `shouldReturn` []

  describe "moveToDLQBatch mixed rollup and non-rollup" $ do
    it "moveToDLQBatch cascades rollup parents but not regular jobs" $ \env -> do
      -- Insert standalone first and claim it before tree exists
      Inserted _standalone <- runM env (HL.insertJob (defaultGroupedJob "mix-standalone" (mkMessage "MixBatchStandalone")))
      [standaloneClaimed] <- claimJobs env 1
      payload standaloneClaimed `shouldBe` mkMessage "MixBatchStandalone"

      -- Now insert the rollup tree
      parent :| _ <- insertRollup env "MixBatchParent" ("MixBatchChild1" :| ["MixBatchChild2"])

      -- moveToDLQBatch with both the rollup parent and the standalone job
      moved <- runM env (HL.moveToDLQBatch [(parent, "rollup error"), (standaloneClaimed, "standalone error")])
      moved `shouldMatchList` map primaryKey [parent, standaloneClaimed]

      -- The DLQ holds the parent, 2 cascaded children, and the standalone job
      dlqJobs <- dlqAll env
      length dlqJobs `shouldBe` 4

      -- Standalone has its own error
      let standaloneDLQ = filter (\candidate -> storedPayload (DLQ.jobSnapshot candidate) == mkMessage "MixBatchStandalone") dlqJobs
      length standaloneDLQ `shouldBe` 1
      lastError (DLQ.jobSnapshot (head standaloneDLQ)) `shouldBe` Just "standalone error"

      -- Children have cascade error
      let childDLQs =
            filter
              (\candidate -> storedPayload (DLQ.jobSnapshot candidate) `elem` [mkMessage "MixBatchChild1", mkMessage "MixBatchChild2"])
              dlqJobs
      length childDLQs `shouldBe` 2
      for_ childDLQs $ \candidate ->
        lastError (DLQ.jobSnapshot candidate) `shouldBe` Just "Parent moved to DLQ"

      -- Main queue empty
      mainCount <- runM env (Admin.countJobs (type payload))
      mainCount `shouldBe` 0

  describe "4-level nesting" $ do
    it "4-level tree: full lifecycle (insert, ack bottom-up, completion cascade)" $ \env -> do
      -- L1 (root) → L2 (rollup) → L3 (rollup) → [L4a, L4b]
      level1 :| rest <-
        insertTree env $
          JT.rollup
            (defaultJob (mkMessage "L1Root"))
            (rollupOver "L2Mid" (rollupOf "L3Inner" ("L4LeafA" :| ["L4LeafB"]) :| []) :| [])

      -- 5 jobs total: L1, L2, L3, L4a, L4b
      length rest `shouldBe` 4

      let level2 = head rest
          level3 = rest !! 1

      -- All rollup ancestors suspended
      assertSuspended env (primaryKey level1)
      assertSuspended env (primaryKey level2)
      assertSuspended env (primaryKey level3)

      -- Only leaves are claimable
      leaves <- claimJobs env 10
      length leaves `shouldBe` 2
      map payload leaves `shouldMatchList` [mkMessage "L4LeafA", mkMessage "L4LeafB"]

      -- Ack both leaves → L3 wakes
      for_ leaves $ \job -> void $ runM env (HL.ackJob job)
      assertNotSuspended env (primaryKey level3)
      assertSuspended env (primaryKey level2)
      assertSuspended env (primaryKey level1)

      -- Claim and ack L3 → L2 wakes
      [l3Claimed] <- claimJobs env 1
      payload l3Claimed `shouldBe` mkMessage "L3Inner"
      void $ runM env (HL.ackJob l3Claimed)
      assertNotSuspended env (primaryKey level2)
      assertSuspended env (primaryKey level1)

      -- Claim and ack L2 → L1 wakes
      [l2Claimed] <- claimJobs env 1
      payload l2Claimed `shouldBe` mkMessage "L2Mid"
      void $ runM env (HL.ackJob l2Claimed)
      assertNotSuspended env (primaryKey level1)

      -- Claim and ack L1 → done
      [l1Claimed] <- claimJobs env 1
      payload l1Claimed `shouldBe` mkMessage "L1Root"
      void $ runM env (HL.ackJob l1Claimed)
      assertGone env (primaryKey level1)

-- | The error of a transaction that cannot commit.
refusedCommit :: InternalException -> Bool
refusedCommit (InternalException msg) = "aborted" `T.isInfixOf` msg

-- | Run an operation on the payload's queue that HighLevel does not export.
onPayloadQueue
  :: forall payload m a
   . (KnownSymbol (TableForPayload payload (RegistryOf m)), MonadArbiter m)
  => (Text -> Text -> m a)
  -> m a
onPayloadQueue operation = getSchema >>= \schemaName -> operation schemaName (HL.queueTable (type payload) m)
