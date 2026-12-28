{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE OverloadedStrings #-}

-- | Deterministic lock-order and deadlock regressions for the job engine.
module Arbiter.Test.StateMachine.LockOrder
  ( lockOrderSpec
  ) where

import Arbiter.Core.Admin qualified as Admin
import Arbiter.Core.Codec (Col (..), col, jobRowCodec, ncol)
import Arbiter.Core.Concurrency.Schema (arbiterConcurrencyTable)
import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.Id (DLQId (..), JobId (..))
import Arbiter.Core.Job.Insert (insertedJob)
import Arbiter.Core.Job.Schema (jobQueueDLQTable, jobQueueGroupsTable, jobQueueTable)
import Arbiter.Core.Job.Types (DedupKey (..), JobRead, primaryKey, setDedupKey, setNotVisibleUntil)
import Arbiter.Core.Job.Types qualified as Job
import Arbiter.Core.JobTree ((<~~))
import Arbiter.Core.JobTree qualified as JT
import Arbiter.Core.MonadArbiter (withDbTransaction)
import Arbiter.Core.MonadArbiter qualified as MA
import Arbiter.Core.Operations qualified as Ops
import Arbiter.Core.RateLimit.Schema (arbiterRateLimitsTable)
import Arbiter.Core.Sql.Claim (ClaimAdmission (..), claimJobsBatchedSQL)
import Arbiter.Core.Sql.Lifecycle (setVisibilityTimeoutBatchSQL)
import Arbiter.Core.Sql.Query (Piece (..), Query (..), mkQuery, rows)
import Arbiter.Core.Sql.Tree (jobLockKey)
import Control.Concurrent (threadDelay)
import Control.Concurrent.MVar (MVar, newEmptyMVar, putMVar, takeMVar, tryPutMVar)
import Control.Exception (finally, throwIO)
import Control.Monad (replicateM_, unless, void, when)
import Control.Monad.IO.Class (liftIO)
import Data.Foldable (for_, traverse_)
import Data.IORef (IORef, atomicModifyIORef', newIORef, readIORef)
import Data.Int (Int64)
import Data.List (genericLength, isInfixOf, sort, sortOn)
import Data.List.NonEmpty (NonEmpty (..))
import Data.Maybe (isJust, listToMaybe)
import Data.Text (Text)
import Data.Text qualified as T
import Data.Time.Clock (addUTCTime, getCurrentTime)
import Data.Time.Clock.POSIX (posixSecondsToUTCTime)
import Data.UUID.Types qualified as UUID
import Database.PostgreSQL.Simple (Only (..))
import Database.PostgreSQL.Simple qualified as PG
import Test.Hspec
import UnliftIO (tryAny)
import UnliftIO.Async (async, link, mapConcurrently_, wait, withAsync)

import Arbiter.Test.Ids (jobKey)
import Arbiter.Test.Poll (bumpRef)
import Arbiter.Test.Setup (execute_, toQuery)
import Arbiter.Test.StateMachine.Actions
import Arbiter.Test.StateMachine.Oracle (WithConn, countQuery, firstId)

-- | A pause for the statement to park on the held lock.
parkMicros :: Int
parkMicros = 300_000

-- | A pause for the claim to lock its key before the holder reaches for it.
claimReachMicros :: Int
claimReachMicros = 600_000

-- | The lock-order and deadlock regressions. The runner's registry must declare a
-- queue for 'SMPayload' at the table name.
lockOrderSpec
  :: forall sm
   . (ArbiterC sm)
  => (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> IO ()
  -> Spec
lockOrderSpec run schema table withConn reset = do
  it "concurrent cross-group operations never deadlock" $
    withinSecs 150 (deadlockGuard @sm run reset)
  it "an ack waking a parent in an earlier group does not deadlock with a multi-group insert" $
    withinSecs 30 (crossGroupWakeLockOrder @sm (void . HL.ackJob) run schema table withConn reset)
  it "a batch ack waking a parent in an earlier group does not deadlock with a multi-group insert" $
    withinSecs 30 (crossGroupWakeLockOrder @sm (void . HL.ackJobsBatch . pure) run schema table withConn reset)
  it "a transaction creating a group row does not deadlock with a multi-group insert" $
    withinSecs 30 (newGroupLockOrder @sm run withConn reset)
  it "a spawn into a later group does not deadlock with a multi-group insert" $
    withinSecs 30 (spawnGroupLockOrder @sm run withConn reset)
  it "a tree insert into groups in descending order does not deadlock with a multi-group insert" $
    withinSecs
      30
      ( crossGroupWakeLockOrder @sm
          (const (void (HL.insertJobTree (smJob (Just "zz") "sm root" <~~ (smJob (Just "aa") "sm leaf" :| [])))))
          run
          schema
          table
          withConn
          reset
      )
  it "a tree insert that replaces a job does not deadlock with the job's ack" $
    withinSecs 30 (replacingTreeLockOrder @sm run schema table withConn reset)
  it "a spawn then its ack do not deadlock with an ack under the same concurrency key" $
    withinSecs 30 (spawnCountLockOrder @sm run schema withConn reset)
  for_ newKeys $ \(kind, extras) ->
    it ("two inserts in a transaction do not deadlock with an insert of the same new " <> kind <> " key") $
      withinSecs 30 (newKeyLockOrder @sm extras run schema withConn reset)
  it "a tree insert of new keys in descending order does not deadlock with a multi-key insert"
    $ withinSecs 30
    $ treeKeyLockOrder @sm
      (keyedJob "cap-c" <~~ (keyedJob "cap-a" :| []))
      (map keyedJob ["cap-a", "cap-b", "cap-c"])
      run
      schema
      withConn
      reset
  it "a tree insert of a new bucket before a new count row does not deadlock with a multi-key insert"
    $ withinSecs 30
    $ treeKeyLockOrder @sm
      (bucketJob (smJob Nothing "sm root") <~~ (keyedJob "cap-a" :| []))
      [keyedJob "cap-a", keyedJob "cap-b", bucketJob (smJob Nothing "sm keyed")]
      run
      schema
      withConn
      reset
  it "a tree insert of a new bucket before its one group does not deadlock with an insert into the group"
    $ withinSecs 30
    $ treeKeyLockOrder @sm
      (bucketJob (smJob Nothing "sm root") <~~ (smJob (Just "zz") "sm leaf" :| []))
      [applyExtras (Extras (Just "cap-b") (Just "rk-1")) (smJob (Just "zz") "sm keyed in group")]
      run
      schema
      withConn
      reset
  it "a top-up of a key with no bucket does not deadlock with an insert of the key" $
    withinSecs 30 (topUpLockOrder @sm run schema withConn reset)
  it "a rollup respawn does not deadlock with a delete of its dead-lettered child" $
    withinSecs 30 (respawnDLQDeleteLockOrder @sm run schema table withConn reset)
  it "a DLQ retry re-suspending its parent does not deadlock with a delete of the same row" $
    withinSecs 30 (retryDLQDeleteLockOrder @sm run schema table withConn reset)
  it "a DLQ retry of a tree with no parent does not deadlock with a batch delete of its rows" $
    withinSecs 30 (retryDLQTreeDeleteLockOrder @sm run schema table withConn reset)
  it "a DLQ retry re-suspending its parent does not deadlock with a cancel waking the same parent" $
    withinSecs 30 (retryDLQCancelLockOrder @sm run schema table withConn reset)
  it "a DLQ retry restores nothing under a parent deleted while it waited" $
    withinSecs 30 (retryDeletedParent @sm run schema table withConn reset)
  it "a DLQ retry under a parent dead-lettered after its read keeps the grandparent" $
    withinSecs 30 (retryMovedParent @sm run schema table withConn reset)
  it "a cancel waking a parent in an earlier group does not deadlock with a multi-group insert" $
    withinSecs
      30
      (crossGroupWakeLockOrder @sm (void . HL.cancelJob @SMPayload . primaryKey) run schema table withConn reset)
  it "a dead-letter move waking a parent in an earlier group does not deadlock with a multi-group insert" $
    withinSecs 30 (crossGroupWakeLockOrder @sm (void . HL.moveToDLQ "sm dlq") run schema table withConn reset)
  it "a batch dead-letter move waking a parent in an earlier group does not deadlock with a multi-group insert" $
    withinSecs
      30
      (crossGroupWakeLockOrder @sm (\job -> void (HL.moveToDLQBatch [(job, "sm dlq")])) run schema table withConn reset)
  it "a cascade cancel waking a parent in an earlier group does not deadlock with a multi-group insert" $
    withinSecs
      30
      (crossGroupWakeLockOrder @sm (void . HL.cancelJobCascade @SMPayload . primaryKey) run schema table withConn reset)
  it "a batch cancel waking a parent in an earlier group does not deadlock with a multi-group insert" $
    withinSecs
      30
      (crossGroupWakeLockOrder @sm (void . HL.cancelJobsBatch @SMPayload . pure . primaryKey) run schema table withConn reset)
  it "a flagged-job delete waking a parent in an earlier group does not deadlock with a multi-group insert"
    $ withinSecs 30
    $ crossGroupWakeLockOrderAfter @sm
      (void . HL.forceCancelJob @SMPayload . primaryKey)
      ( \job -> do
          holder <- maybe (liftIO (throwIO (userError "the claimed job names no holder"))) pure (Job.claimedBy job)
          deleted <- Ops.deleteCancelledJobs schema table (Ops.HeldBy holder [job])
          liftIO (deleted `shouldBe` [jobKey job])
      )
      run
      schema
      table
      withConn
      reset
  it "a batch release locks its rows descending" $
    withinSecs 30 (descendingSettleLockOrder @sm (void . HL.releaseJobsBatchAfterLease) run schema table withConn reset)
  it "a batch ack locks its rows descending" $
    withinSecs 30 (descendingSettleLockOrder @sm (void . HL.ackJobsBatch) run schema table withConn reset)
  it "a batch dead-letter move locks its rows descending" $
    withinSecs
      30
      (descendingSettleLockOrder @sm (void . HL.moveToDLQBatch . map (,"sm dlq")) run schema table withConn reset)
  for_ [("ascending", ["cap-b", "cap-c"]), ("descending", ["cap-c", "cap-b"])] $ \(order, slots) -> do
    it ("a batch of retries with " <> order <> " keys locks its count rows ascending") $
      withinSecs 30 (settleCountLockOrder @sm slots retryEach run schema table withConn reset)
    it ("an exhausted sweep with " <> order <> " keys locks its count rows ascending") $
      withinSecs 30 (settleCountLockOrder @sm slots (const sweep) run schema table withConn reset)
    it ("a batch cancel with " <> order <> " keys locks its count rows ascending") $
      withinSecs 30 (settleCountLockOrder @sm slots cancelEach run schema table withConn reset)
  it "a batch ack that suspends a job locks its count rows ascending" $
    withinSecs 30 (suspendingAckLockOrder @sm (map keyedJob ["cap-b", "cap-c", "cap-b", "cap-c"]) run schema withConn reset)
  it "a throttle wake locks its rows descending" $
    withinSecs 30 (throttleWakeLockOrder @sm run schema table withConn reset)
  it "a finalizer's retry that waits for a DLQ retry sees the restored child" $
    withinSecs 30 (retryAfterDLQRetry @sm run schema table withConn reset)
  it "a finalizer's retry that waits for its last child's ack stays claimable" $
    withinSecs 30 (retryAfterLastAck @sm run schema table withConn reset)
  for_ givesBack $ \(kind, giveBack) ->
    it ("a " <> kind <> " after a committed spawn stays claimable beside its last child's ack") $
      withinSecs 30 (giveBackAfterSpawn @sm giveBack run reset)
  it "concurrent spawns, dead-letter moves and cascade cancels never deadlock" $
    withinSecs 150 (spawnDeadlockGuard @sm run schema table withConn reset)
  for_ [("single", 1), ("batched", 3)] $ \(mode, size) ->
    for_ claimLockCases $ \lockCase ->
      it ("a " <> mode <> " claim that waits on each of its locks does not deadlock with " <> label lockCase) $
        withinSecs 30 (claimLockOrder @sm size lockCase run schema table withConn reset)
  for_ [("ungrouped", const Nothing), ("grouped", Just . ("side-" <>) . T.pack . show)] $ \(kind, groupOf) -> do
    it ("two " <> kind <> " claims side by side are both full") $
      withinSecs 30 (claimsSideBySide @sm beforeRowLocks groupOf run schema table withConn reset)
    it ("a claim passes over " <> kind <> " jobs that another claim took before it reserved them") $
      withinSecs 30 (claimsSideBySide @sm beforeReservation groupOf run schema table withConn reset)
    it ("a claim after a write in its transaction passes over held " <> kind <> " jobs") $
      withinSecs 30 (claimAfterWrite @sm groupOf run schema table withConn reset)
  it "a claim looks at only the groups that it needs" $
    withinSecs 30 (claimReadsFewGroups @sm run schema table reset)
  for_ [("ready", id), ("due", setNotVisibleUntil (Just (posixSecondsToUTCTime 0)))] $ \(kind, prepare) ->
    it ("a claim looks at only the " <> kind <> " ungrouped jobs that it needs") $
      withinSecs 30 (claimReadsFewJobs @sm prepare run schema table withConn reset)
  it "a batch clear that waits on each of its locks does not deadlock with a holder of its job" $
    withinSecs 30 (clearLockOrder @sm run schema table withConn reset)
  it "a claim's throttle deferral does not deadlock with an ordered concurrency scan" $
    withinSecs 60 (deferralLockOrderGuard @sm run schema table withConn reset)
  it "a stale-leased job is not deferred while another claimer holds its count row" $
    withinSecs 60 (deferralClaimedByFlipGuard @sm run schema table withConn reset)
  it "a batch cancel leaves a row replaced under the same id while it waited" $
    withinSecs
      30
      (replacedRowLockOrder @sm (HL.cancelJobsBatch @SMPayload . map primaryKey) run schema table withConn reset)
  it "a batch dead-letter move leaves a row replaced under the same id while it waited" $
    withinSecs
      30
      (replacedRowLockOrder @sm (fmap genericLength . HL.moveToDLQBatch . map (,"sm dlq")) run schema table withConn reset)
  for_ [("existing", True), ("new", False)] $ \(kind, exists) ->
    it ("a tree lock holds the " <> kind <> " group a waited-on job moved to") $
      withinSecs 30 (movedGroupLockOrder @sm exists run schema table withConn reset)
  it "a dead-letter move of a child locks the parent row before the parent's group" $
    withinSecs 30 (parentRowLockOrder @sm (void . HL.moveToDLQ "sm dlq") run schema table withConn reset)
  it "a spawn under a grandchild waits on the advisory lock of its tree's root" $
    withinSecs 30 (ancestorSpawnLockOrder @sm False run schema table withConn reset)
  it "a spawn under a grandchild does not wait on a shared advisory lock of its tree's root" $
    withinSecs 30 (ancestorSpawnLockOrder @sm True run schema table withConn reset)
  where
    keyedJob slot = applyExtras (Extras (Just slot) Nothing) (smJob Nothing "sm keyed")
    bucketJob = applyExtras (Extras Nothing (Just "rk-1"))
    -- One statement for each job, under one tree lock.
    retryEach jobs = withDbTransaction $ do
      void (Ops.lockJobTrees schema table (map jobKey jobs))
      traverse_ (HL.retryJobAfter 0 "sm retry") jobs
    sweep = Ops.sweepExhaustedJobs schema [table] >>= \swept -> liftIO (swept `shouldBe` (2, []))
    cancelEach jobs = HL.cancelJobsBatch @SMPayload (map primaryKey jobs) >>= \n -> liftIO (n `shouldBe` 2)
    givesBack =
      [ ("retry", void . HL.retryJobAfter 0 "sm retry")
      , ("release", void . HL.releaseJobAfter 0)
      , ("batch release", void . HL.releaseJobsBatchAfter 0 . pure)
      ]
    newKeys = [("concurrency", Extras (Just "cap-b") Nothing), ("rate limit", Extras Nothing (Just "rk-1"))]

-- | Test for the cross-group trigger deadlock. Two actors repeatedly run
-- conflicting multi-group operations. One inserts a batch across g1 and g3.
-- The other moves a deduplication key between those groups. The @FOR UPDATE@
-- clauses lock group rows in a consistent order. Count @40P01@ errors.
deadlockGuard
  :: forall sm
   . (ArbiterC sm)
  => (forall a. sm a -> IO a)
  -> IO ()
  -> IO ()
deadlockGuard run reset = do
  reset
  deadlocks <- newIORef (0 :: Int)
  let rounds = 600 :: Int
      watch = countingDeadlocks deadlocks
      actorA = replicateM_ rounds $ watch (run (mkBatchInsert @sm [(Just "g1", 0), (Just "g3", 0)]))
      actorB =
        traverse_
          (\index -> watch (run (mkDedup @sm "dlk" True (Just (if even index then "g1" else "g3")) 0)))
          [1 .. rounds]
  mapConcurrently_ id [actorA, actorB]
  deadlockCount <- readIORef deadlocks
  deadlockCount `shouldBe` 0

lockWaitSecs :: Int
lockWaitSecs = 5

lockPollMicros :: Int
lockPollMicros = 10_000

-- | Wait until @count@ backends queue behind the backend @holder@, directly or behind another
-- waiter. Suites that share the database have lock waits of their own.
awaitBlockedBy :: WithConn -> Int -> Int64 -> IO ()
awaitBlockedBy withConn holder =
  awaitCount
    withConn
    ( "WITH RECURSIVE queued (pid) AS (SELECT "
        <> T.pack (show holder)
        <> " UNION SELECT activity.pid FROM pg_stat_activity activity"
        <> " JOIN queued ON queued.pid = ANY(pg_blocking_pids(activity.pid)))"
        <> " SELECT count(*) - 1 FROM queued"
    )

-- | The server process of the current connection.
backendPid :: (ArbiterC sm) => sm Int
backendPid =
  fmap (fromIntegral . sum) . MA.executeQuery . rows (col "pid" CInt8) $
    mkQuery [Lit "SELECT pg_backend_pid()::bigint AS pid"] [] (pure ())

-- | Wait until the count query reaches @count@.
awaitCount :: WithConn -> Text -> Int64 -> IO ()
awaitCount withConn sqlText count = withinSecs lockWaitSecs go
  where
    go = do
      reached <- countQuery withConn sqlText
      when (reached < count) (threadDelay lockPollMicros >> go)

-- | Open the gate when the action ends, so a paused worker finishes before it is cancelled.
releasing :: MVar () -> IO a -> IO a
releasing gate action = action `finally` void (tryPutMVar gate ())

-- | A settle that wakes a parent in an earlier group, against a batch insert across both
-- groups. A held middle group stops the insert between its two group locks.
crossGroupWakeLockOrder
  :: forall sm
   . (ArbiterC sm)
  => (JobRead SMPayload -> sm ())
  -> (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
crossGroupWakeLockOrder = crossGroupWakeLockOrderAfter (const (pure ()))

-- | 'crossGroupWakeLockOrder' with @prepare@ run on the claimed child before the insert.
crossGroupWakeLockOrderAfter
  :: forall sm
   . (ArbiterC sm)
  => (JobRead SMPayload -> sm ())
  -> (JobRead SMPayload -> sm ())
  -> (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
crossGroupWakeLockOrderAfter prepare settle run schema table withConn reset = do
  reset
  later <- addUTCTime 3600 <$> getCurrentTime
  let scheduled group = setNotVisibleUntil (Just later) (smJob (Just group) "sm scheduled")
  void (run (HL.insertJobTree @SMPayload (smJob (Just "aa") "sm parent" <~~ (smJob (Just "zz") "sm child" :| []))))
  void (run (HL.insertJob (scheduled "mm")))
  [child] <- run (HL.claimNextVisibleJobs (type SMPayload) 1 60)
  run (prepare child)
  held <- newEmptyMVar
  release <- newEmptyMVar
  let holder = withConn $ \conn -> do
        PG.begin conn
        void
          ( PG.query_
              conn
              (toQuery ("SELECT 1 FROM " <> jobQueueGroupsTable schema table <> " WHERE group_key = 'mm' FOR UPDATE"))
              :: IO [Only Int]
          )
        PG.query_ conn "SELECT pg_backend_pid()" >>= traverse_ (putMVar held . fromOnly)
        takeMVar release
        PG.commit conn
      inserter = tryAny (run (void (HL.insertJobsBatch_ [scheduled "aa", scheduled "mm", scheduled "zz"])))
      acker = tryAny (run (settle child))
  withAsync holder $ \holding -> do
    link holding
    holderPid <- takeMVar held
    withAsync inserter $ \insertDone -> releasing release $ do
      awaitBlockedBy withConn holderPid 1
      withAsync acker $ \ackDone -> releasing release $ do
        awaitBlockedBy withConn holderPid 2
        putMVar release ()
        outcomes <- (,) <$> wait insertDone <*> wait ackDone
        let failures = [show err | Left err <- [fst outcomes, snd outcomes]]
        failures `shouldBe` []

-- | A batch settle over two claimed rows, against a transaction that locks the higher row
-- and then the lower one, as every multi-row statement does.
descendingSettleLockOrder
  :: forall sm
   . (ArbiterC sm)
  => ([JobRead SMPayload] -> sm ())
  -> (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
descendingSettleLockOrder settle run schema table withConn reset = do
  reset
  void (run (HL.insertJobsBatch_ [smJob Nothing "sm low", smJob Nothing "sm high"]))
  claimed <- sortOn primaryKey <$> (run (HL.claimNextVisibleJobs (type SMPayload) 2 60) :: IO [JobRead SMPayload])
  [low, high] <- pure claimed
  descendingLockOrder run schema table withConn (low, high) (settle claimed)

-- | A settle of two exhausted jobs with lapsed leases and different concurrency keys,
-- against a transaction that locks the two count rows ascending.
settleCountLockOrder
  :: forall sm
   . (ArbiterC sm)
  => [Text]
  -> ([JobRead SMPayload] -> sm ())
  -> (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
settleCountLockOrder slots settle run schema table withConn reset = do
  resetSeeded reset schema withConn
  let keyed slot = applyExtras (Extras (Just slot) Nothing) (smJob Nothing "sm keyed")
      countRow slot =
        "SELECT 1 FROM " <> arbiterConcurrencyTable schema <> " WHERE concurrency_key = '" <> slot <> ":s' FOR UPDATE"
  void (run (HL.insertJobsBatch_ (map keyed slots)))
  claimed <- sortOn primaryKey <$> (run (HL.claimNextVisibleJobs (type SMPayload) 2 60) :: IO [JobRead SMPayload])
  length claimed `shouldBe` 2
  withConn $ \conn ->
    execute_ conn $
      "UPDATE "
        <> jobQueueTable schema table
        <> " SET attempts = COALESCE(max_attempts, 1000), not_visible_until = NOW() - interval '1 second'"
  besideHolder withConn (countRow "cap-b") (countRow "cap-c") (run (settle claimed))

-- | A wake of two throttled jobs, against a transaction that locks them descending.
throttleWakeLockOrder
  :: forall sm
   . (ArbiterC sm)
  => (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
throttleWakeLockOrder run schema table withConn reset = do
  resetSeeded reset schema withConn
  let keyed = applyExtras (Extras Nothing (Just "rk-1"))
  void (run (HL.insertJobsBatch_ [keyed (smJob Nothing "sm low"), keyed (smJob Nothing "sm high")]))
  withConn $ \conn ->
    execute_ conn $
      "UPDATE "
        <> jobQueueTable schema table
        <> " SET throttled_until = NOW() + interval '1 hour', not_visible_until = NOW() + interval '1 hour'"
  [low, high] <- sortOn primaryKey <$> (run (Admin.listJobs (type SMPayload) 2 0) :: IO [JobRead SMPayload])
  key <- maybe (throwIO (userError "the job has no rate-limit key")) pure (Job.jobRateLimitKey (Job.payloadKeys low))
  descendingLockOrder run schema table withConn (low, high) $
    HL.addRateLimitTokens key 1 >>= \woken -> liftIO (woken `shouldBe` 2)

-- | An action over two rows, against a transaction that locks the high one and then the low one.
descendingLockOrder
  :: (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> (JobRead SMPayload, JobRead SMPayload)
  -> sm ()
  -> IO ()
descendingLockOrder run schema table withConn (low, high) action = do
  let lockRow conn job =
        void
          ( PG.query_
              conn
              ( toQuery
                  ("SELECT 1 FROM " <> jobQueueTable schema table <> " WHERE id = " <> T.pack (show (primaryKey job)) <> " FOR UPDATE")
              )
              :: IO [Only Int]
          )
  held <- newEmptyMVar
  proceed <- newEmptyMVar
  let holder = tryAny . withConn $ \conn -> do
        PG.begin conn
        lockRow conn high
        PG.query_ conn "SELECT pg_backend_pid()" >>= traverse_ (putMVar held . fromOnly)
        takeMVar proceed
        lockRow conn low
        PG.commit conn
      settler = tryAny (run action)
  withAsync holder $ \holding -> releasing proceed $ do
    holderPid <- takeMVar held
    withAsync settler $ \settleDone -> releasing proceed $ do
      awaitBlockedBy withConn holderPid 1
      putMVar proceed ()
      outcomes <- (,) <$> wait holding <*> wait settleDone
      [show err | Left err <- [void (fst outcomes), snd outcomes]] `shouldBe` []

-- | A transaction that creates a group row and then touches a later group, against a batch
-- insert across both. The insert cannot see the uncommitted group row when it locks.
newGroupLockOrder
  :: forall sm
   . (ArbiterC sm)
  => (forall a. sm a -> IO a)
  -> WithConn
  -> IO ()
  -> IO ()
newGroupLockOrder run withConn reset = do
  reset
  later <- addUTCTime 3600 <$> getCurrentTime
  let scheduled group = setNotVisibleUntil (Just later) (smJob (Just group) "sm scheduled")
  void (run (HL.insertJob (scheduled "zz")))
  created <- newEmptyMVar
  proceed <- newEmptyMVar
  let creator = tryAny . run . withDbTransaction $ do
        void (HL.insertJob (scheduled "aa"))
        holder <- backendPid
        liftIO (putMVar created holder >> takeMVar proceed)
        void (HL.insertJob (scheduled "zz"))
      inserter = tryAny (run (void (HL.insertJobsBatch_ [scheduled "aa", scheduled "zz"])))
  withAsync creator $ \creatorDone -> do
    holderPid <- takeMVar created
    withAsync inserter $ \insertDone -> releasing proceed $ do
      awaitBlockedBy withConn holderPid 1
      putMVar proceed ()
      outcomes <- (,) <$> wait creatorDone <*> wait insertDone
      [show err | Left err <- [fst outcomes, snd outcomes]] `shouldBe` []

-- | A spawn whose children land in a later group than the parent, against a batch insert
-- across both groups. The spawn pauses between its children insert and its settle.
spawnGroupLockOrder
  :: forall sm
   . (ArbiterC sm)
  => (forall a. sm a -> IO a)
  -> WithConn
  -> IO ()
  -> IO ()
spawnGroupLockOrder run withConn reset = do
  reset
  later <- addUTCTime 3600 <$> getCurrentTime
  let scheduled group = setNotVisibleUntil (Just later) (smJob (Just group) "sm scheduled")
  void (run (HL.insertJobsBatch_ [smJob (Just "aa") "sm parent", scheduled "zz"]))
  [parent] <- run (HL.claimNextVisibleJobs (type SMPayload) 1 60)
  spawned <- newEmptyMVar
  proceed <- newEmptyMVar
  let spawner = tryAny . run . withDbTransaction $ do
        void (HL.spawnChildren parent (smChildren (Just "zz") "sm spawn child" 1))
        holder <- backendPid
        liftIO (putMVar spawned holder >> takeMVar proceed)
        void (HL.ackJob parent)
      inserter = tryAny (run (void (HL.insertJobsBatch_ [scheduled "aa", scheduled "zz"])))
  withAsync spawner $ \spawnDone -> do
    holderPid <- takeMVar spawned
    withAsync inserter $ \insertDone -> releasing proceed $ do
      awaitBlockedBy withConn holderPid 1
      putMVar proceed ()
      outcomes <- (,) <$> wait spawnDone <*> wait insertDone
      [show err | Left err <- [fst outcomes, snd outcomes]] `shouldBe` []

-- | A transaction that locks a job's row and then acks it, against a tree insert that
-- replaces the job.
replacingTreeLockOrder
  :: forall sm
   . (ArbiterC sm)
  => (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
replacingTreeLockOrder run schema table withConn reset = do
  reset
  let keyed = setDedupKey (Just (ReplaceDuplicate "sm-tree")) . smJob (Just "aa")
      lockRow job =
        void . MA.executeQuery . rows (col "id" CInt8) $
          mkQuery
            [Lit ("SELECT id FROM " <> jobQueueTable schema table <> " WHERE id = " <> T.pack (show (jobKey job)) <> " FOR UPDATE")]
            []
            (pure ())
  void (run (HL.insertJob (keyed "sm replaced")))
  [held] <- run (HL.claimNextVisibleJobs (type SMPayload) 1 60)
  besidePaused
    run
    withConn
    (lockRow held)
    (void (HL.ackJob held))
    (void (HL.insertJobTree (keyed "sm root" <~~ (smJob (Just "zz") "sm leaf" :| []))))

-- | A spawn into a group and then the parent's ack, against the ack of a job in that group.
-- Both acks release a slot of one concurrency key.
spawnCountLockOrder
  :: forall sm
   . (ArbiterC sm)
  => (forall a. sm a -> IO a)
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
spawnCountLockOrder run schema withConn reset = do
  resetSeeded reset schema withConn
  let keyed = applyExtras (Extras (Just "cap-b") Nothing)
  void (run (HL.insertJobsBatch_ [keyed (smJob (Just "aa") "sm parent"), keyed (smJob (Just "zz") "sm other")]))
  claimed <- run (HL.claimNextVisibleJobs (type SMPayload) 2 60)
  [parent, other] <- pure (sortOn Job.groupKey claimed)
  besidePaused
    run
    withConn
    (void (HL.spawnChildren parent (smChildren (Just "zz") "sm spawn child" 1)))
    (void (HL.ackJob parent))
    (void (HL.ackJob other))

-- | A transaction that inserts into a group and then inserts the first job of a gate key,
-- against an insert of that key into the group.
newKeyLockOrder
  :: forall sm
   . (ArbiterC sm)
  => Extras
  -> (forall a. sm a -> IO a)
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
newKeyLockOrder extras run schema withConn reset = do
  resetSeeded reset schema withConn
  let insert = void . HL.insertJob :: Job.JobWrite SMPayload -> sm ()
  besidePaused
    run
    withConn
    (insert (smJob (Just "zz") "sm first"))
    (insert (applyExtras extras (smJob Nothing "sm keyed")))
    (insert (applyExtras extras (smJob (Just "zz") "sm keyed in group")))

-- | A tree insert against a batch insert of the same new keys. An uncommitted count row for
-- @cap-b@ stops the batch between its keys.
treeKeyLockOrder
  :: forall sm
   . (ArbiterC sm)
  => JT.JobTree SMPayload
  -> [Job.JobWrite SMPayload]
  -> (forall a. sm a -> IO a)
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
treeKeyLockOrder tree batch run schema withConn reset = do
  resetSeeded reset schema withConn
  held <- newEmptyMVar
  release <- newEmptyMVar
  let holder = withConn $ \conn -> do
        PG.begin conn
        execute_ conn $
          "INSERT INTO "
            <> arbiterConcurrencyTable schema
            <> " (concurrency_key, concurrency_prefix) VALUES ('cap-b:s', 'cap-b')"
        PG.query_ conn "SELECT pg_backend_pid()" >>= traverse_ (putMVar held . fromOnly)
        takeMVar release
        PG.commit conn
  withAsync holder $ \holding -> do
    link holding
    holderPid <- takeMVar held
    withAsync (tryAny (run (void (HL.insertJobsBatch_ batch)))) $ \batchDone -> releasing release $ do
      awaitBlockedBy withConn holderPid 1
      withAsync (tryAny (run (void (HL.insertJobTree tree)))) $ \treeDone -> releasing release $ do
        awaitBlockedBy withConn holderPid 2
        putMVar release ()
        outcomes <- (,) <$> wait batchDone <*> wait treeDone
        [show err | Left err <- [fst outcomes, snd outcomes]] `shouldBe` []

-- | A transaction that inserts into a group and then inserts a job of a key with no bucket,
-- against a top-up of the key that wakes a throttled job in the group.
topUpLockOrder
  :: forall sm
   . (ArbiterC sm)
  => (forall a. sm a -> IO a)
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
topUpLockOrder run schema withConn reset = do
  resetSeeded reset schema withConn
  let insert = void . HL.insertJob :: Job.JobWrite SMPayload -> sm ()
      keyed = applyExtras (Extras Nothing (Just "rk-1"))
      claim = run (HL.claimNextVisibleJobs (type SMPayload) 5 60) :: IO [JobRead SMPayload]
  -- The first job takes the only token, so the claim defers the second.
  run (insert (keyed (smJob Nothing "sm admitted")))
  run (insert (keyed (smJob (Just "zz") "sm throttled")))
  [key] <- run (Admin.listJobs (type SMPayload) 1 0) >>= traverse rateLimitKeyOf
  void (run (HL.addRateLimitTokens key (-1000)))
  void (run (HL.addRateLimitTokens key 1))
  length <$> claim `shouldReturn` 1
  withConn $ \conn -> execute_ conn ("DELETE FROM " <> arbiterRateLimitsTable schema)
  besidePaused
    run
    withConn
    (insert (smJob (Just "zz") "sm first"))
    (insert (keyed (smJob Nothing "sm keyed")))
    (HL.addRateLimitTokens key 1 >>= \woken -> liftIO (woken `shouldBe` 1))
  where
    rateLimitKeyOf = maybe (throwIO (userError "the job has no rate-limit key")) pure . Job.jobRateLimitKey . Job.payloadKeys

-- | A finalizer's retry, against an open transaction that restores its child from the DLQ.
retryAfterDLQRetry
  :: forall sm
   . (ArbiterC sm)
  => (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
retryAfterDLQRetry run schema table withConn reset = do
  reset
  void (run (HL.insertJobTree @SMPayload (smJob Nothing "sm parent" <~~ (smJob Nothing "sm child" :| []))))
  [child] <- run (HL.claimNextVisibleJobs (type SMPayload) 1 60)
  void (run (HL.moveToDLQ "sm dlq" child))
  [parent] <- run (HL.claimNextVisibleJobs (type SMPayload) 1 60)
  dlqId <- lookupDlqId schema table withConn (jobKey child)
  besidePaused
    run
    withConn
    (void (Admin.retryFromDLQ (DLQId dlqId) :: sm (Maybe (JobRead SMPayload))))
    (pure ())
    (void (HL.retryJobAfter 0 "sm retry" parent))
  fmap Job.suspended <$> run (HL.getJobById @SMPayload (primaryKey parent)) `shouldReturn` Just True

-- | A finalizer's retry, against an open transaction that acks its only child.
retryAfterLastAck
  :: forall sm
   . (ArbiterC sm)
  => (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
retryAfterLastAck run schema table withConn reset = do
  reset
  void (run (HL.insertJobTree @SMPayload (smJob Nothing "sm parent" <~~ (smJob Nothing "sm child" :| []))))
  [child] <- run (HL.claimNextVisibleJobs (type SMPayload) 1 60)
  void (run (HL.moveToDLQ "sm dlq" child))
  [parent] <- run (HL.claimNextVisibleJobs (type SMPayload) 1 60)
  dlqId <- lookupDlqId schema table withConn (jobKey child)
  void (run (Admin.retryFromDLQ (DLQId dlqId) :: sm (Maybe (JobRead SMPayload))))
  [restored] <- run (HL.claimNextVisibleJobs (type SMPayload) 1 60)
  besidePaused run withConn (void (HL.ackJob restored)) (pure ()) (void (HL.retryJobAfter 0 "sm retry" parent))
  fmap Job.suspended <$> run (HL.getJobById @SMPayload (primaryKey parent)) `shouldReturn` Just False

-- | A job that spawned in a transaction of its own gives up its claim while its last child's
-- ack is open. The claim predates the spawn, so it does not show a finalizer.
giveBackAfterSpawn
  :: forall sm
   . (ArbiterC sm)
  => (JobRead SMPayload -> sm ())
  -> (forall a. sm a -> IO a)
  -> IO ()
  -> IO ()
giveBackAfterSpawn giveBack run reset = do
  reset
  void (run (HL.insertJob (smJob Nothing "sm parent")))
  [parent] <- run (HL.claimNextVisibleJobs (type SMPayload) 1 60)
  void (run (HL.spawnChildren parent (smJob Nothing "sm child" :| [])))
  [child] <- run (HL.claimNextVisibleJobs (type SMPayload) 1 60)
  acked <- newEmptyMVar
  proceed <- newEmptyMVar
  let acking = run . withDbTransaction $ do
        void (HL.ackJob child)
        liftIO (putMVar acked () >> takeMVar proceed)
  withAsync acking $ \ackingDone -> releasing proceed $ do
    takeMVar acked
    run (giveBack parent)
    putMVar proceed ()
    wait ackingDone
  fmap Job.suspended <$> run (HL.getJobById @SMPayload (primaryKey parent)) `shouldReturn` Just False

-- | A batch ack that suspends one job and deletes another, against a batch ack that deletes two
-- jobs under the same keys. A held count row stops both at the first key.
suspendingAckLockOrder
  :: forall sm
   . (ArbiterC sm)
  => [Job.JobWrite SMPayload]
  -> (forall a. sm a -> IO a)
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
suspendingAckLockOrder writes run schema withConn reset = do
  resetSeeded reset schema withConn
  void (run (HL.insertJobsBatch_ writes))
  [parent, leaf, first, second] <- sortOn primaryKey <$> run (HL.claimNextVisibleJobs (type SMPayload) 4 60)
  held <- newEmptyMVar
  release <- newEmptyMVar
  let holder = withConn $ \conn -> do
        PG.begin conn
        void
          ( PG.query_
              conn
              (toQuery ("SELECT 1 FROM " <> arbiterConcurrencyTable schema <> " ORDER BY concurrency_key LIMIT 1 FOR UPDATE"))
              :: IO [Only Int]
          )
        PG.query_ conn "SELECT pg_backend_pid()" >>= traverse_ (putMVar held . fromOnly)
        takeMVar release
        PG.commit conn
      deleting = void (HL.ackJobsBatch [first, second])
      suspending =
        withDbTransaction (HL.spawnChildren parent (smChildren Nothing "sm child" 1) *> void (HL.ackJobsBatch [parent, leaf]))
  withAsync holder $ \holding -> do
    link holding
    holderPid <- takeMVar held
    withAsync (tryAny (run deleting)) $ \deleteDone -> releasing release $ do
      awaitBlockedBy withConn holderPid 1
      withAsync (tryAny (run suspending)) $ \suspendDone -> releasing release $ do
        awaitBlockedBy withConn holderPid 2
        putMVar release ()
        outcomes <- (,) <$> wait deleteDone <*> wait suspendDone
        [show err | Left err <- [fst outcomes, snd outcomes]] `shouldBe` []

-- | Run @opening@ and @closing@ in one transaction, with @beside@ waiting on its locks between
-- them.
besidePaused
  :: forall sm
   . (ArbiterC sm)
  => (forall a. sm a -> IO a)
  -> WithConn
  -> sm ()
  -> sm ()
  -> sm ()
  -> IO ()
besidePaused run withConn opening closing beside = do
  paused <- newEmptyMVar
  proceed <- newEmptyMVar
  let pausing = tryAny . run . withDbTransaction $ do
        opening
        holder <- backendPid
        liftIO (putMVar paused holder >> takeMVar proceed)
        closing
  withAsync pausing $ \pausingDone -> releasing proceed $ do
    holder <- takeMVar paused
    withAsync (tryAny (run beside)) $ \besideDone -> releasing proceed $ do
      awaitBlockedBy withConn holder 1
      putMVar proceed ()
      outcomes <- (,) <$> wait pausingDone <*> wait besideDone
      [show err | Left err <- [fst outcomes, snd outcomes]] `shouldBe` []

-- | A rollup's next spawn round, against a delete of its dead-lettered child. A held parent
-- row stops the spawn after it takes the parent lock and before it detaches the child.
respawnDLQDeleteLockOrder
  :: forall sm
   . (ArbiterC sm)
  => (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
respawnDLQDeleteLockOrder run schema table withConn reset = do
  reset
  void (run (HL.insertJobTree @SMPayload (smJob Nothing "sm parent" <~~ smChildren Nothing "sm child" 2)))
  [failed, done] <- run (HL.claimNextVisibleJobs (type SMPayload) 2 60)
  void (run (HL.moveToDLQ "sm dlq" failed))
  void (run (HL.ackJob done))
  [parent] <- run (HL.claimNextVisibleJobs (type SMPayload) 1 60)
  dlqId <- lookupDlqId schema table withConn (jobKey failed)
  held <- newEmptyMVar
  release <- newEmptyMVar
  let holder = withConn $ \conn -> do
        PG.begin conn
        void
          ( PG.query
              conn
              (toQuery ("SELECT 1 FROM " <> jobQueueTable schema table <> " WHERE id = ? FOR UPDATE"))
              (Only (jobKey parent))
              :: IO [Only Int]
          )
        PG.query_ conn "SELECT pg_backend_pid()" >>= traverse_ (putMVar held . fromOnly)
        takeMVar release
        PG.commit conn
      spawner = tryAny (run (void (HL.spawnChildren parent (smChildren Nothing "sm respawn" 1))))
      deleter = tryAny (run (void (Admin.deleteDLQJob @SMPayload (DLQId dlqId))))
  withAsync holder $ \holding -> do
    link holding
    holderPid <- takeMVar held
    withAsync spawner $ \spawnDone -> releasing release $ do
      awaitBlockedBy withConn holderPid 1
      withAsync deleter $ \deleteDone -> releasing release $ do
        awaitBlockedBy withConn holderPid 2
        putMVar release ()
        outcomes <- (,) <$> wait spawnDone <*> wait deleteDone
        [show err | Left err <- [fst outcomes, snd outcomes]] `shouldBe` []

-- | A retry of a dead-lettered child that re-suspends its woken parent, against a delete of
-- the same DLQ row. A held parent row stops the delete at its tree lock.
retryDLQDeleteLockOrder
  :: forall sm
   . (ArbiterC sm)
  => (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
retryDLQDeleteLockOrder run schema table withConn reset = do
  reset
  void (run (HL.insertJobTree @SMPayload (smJob Nothing "sm parent" <~~ smChildren Nothing "sm child" 2)))
  [failed, done] <- run (HL.claimNextVisibleJobs (type SMPayload) 2 60)
  void (run (HL.moveToDLQ "sm dlq" failed))
  void (run (HL.ackJob done))
  dlqId <- lookupDlqId schema table withConn (jobKey failed)
  held <- newEmptyMVar
  release <- newEmptyMVar
  let holder = withConn $ \conn -> do
        PG.begin conn
        void
          ( PG.query_
              conn
              (toQuery ("SELECT 1 FROM " <> jobQueueTable schema table <> " WHERE parent_id IS NULL FOR UPDATE"))
              :: IO [Only Int]
          )
        PG.query_ conn "SELECT pg_backend_pid()" >>= traverse_ (putMVar held . fromOnly)
        takeMVar release
        PG.commit conn
      deleter = tryAny (run (void (Admin.deleteDLQJob @SMPayload (DLQId dlqId))))
      retrier = tryAny (run (void (Admin.retryFromDLQ (DLQId dlqId) :: sm (Maybe (JobRead SMPayload)))))
  withAsync holder $ \holding -> do
    link holding
    holderPid <- takeMVar held
    withAsync deleter $ \deleteDone -> releasing release $ do
      awaitBlockedBy withConn holderPid 1
      withAsync retrier $ \retryDone -> releasing release $ do
        awaitBlockedBy withConn holderPid 2
        putMVar release ()
        outcomes <- (,) <$> wait deleteDone <*> wait retryDone
        [show err | Left err <- [fst outcomes, snd outcomes]] `shouldBe` []

-- | A retry of a dead-lettered tree with no parent, against a batch delete of its rows. The
-- held row has the lowest id and the last place in the heap, so a delete in heap order
-- locks the other row first. The change of an indexed column gives that row a new index
-- entry.
retryDLQTreeDeleteLockOrder
  :: forall sm
   . (ArbiterC sm)
  => (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
retryDLQTreeDeleteLockOrder run schema table withConn reset = do
  reset
  void (run (HL.insertJobTree @SMPayload (smJob Nothing "sm parent" <~~ smChildren Nothing "sm child" 1)))
  child <- deadLetterNext
  root <- deadLetterNext
  let heldRow = " WHERE id = " <> T.pack (show child)
  withConn $ \conn -> void (execute_ conn ("UPDATE " <> dlqTable <> " SET failed_at = failed_at + interval '1 second'" <> heldRow))
  held <- newEmptyMVar
  release <- newEmptyMVar
  let holder = withConn $ \conn -> do
        PG.begin conn
        void (PG.query_ conn (toQuery ("SELECT 1 FROM " <> dlqTable <> heldRow <> " FOR UPDATE")) :: IO [Only Int])
        PG.query_ conn "SELECT pg_backend_pid()" >>= traverse_ (putMVar held . fromOnly)
        takeMVar release
        PG.commit conn
      retrier = tryAny (run (void (Admin.retryFromDLQ (DLQId root) :: sm (Maybe (JobRead SMPayload)))))
      deleter = tryAny . run . withDbTransaction $ do
        void . MA.executeQuery . rows (col "setting" CText) $
          mkQuery [Lit "SELECT set_config('enable_indexscan', 'off', true) AS setting"] [] (pure ())
        void (Admin.deleteDLQJobsBatch @SMPayload [DLQId child, DLQId root])
  withAsync holder $ \holding -> do
    link holding
    holderPid <- takeMVar held
    withAsync retrier $ \retryDone -> releasing release $ do
      awaitBlockedBy withConn holderPid 1
      withAsync deleter $ \deleteDone -> releasing release $ do
        awaitBlockedBy withConn holderPid 2
        putMVar release ()
        outcomes <- (,) <$> wait retryDone <*> wait deleteDone
        [show err | Left err <- [fst outcomes, snd outcomes]] `shouldBe` []
  countQuery withConn ("SELECT count(*) FROM " <> jobQueueTable schema table) `shouldReturn` 2
  where
    dlqTable = jobQueueDLQTable schema table
    deadLetterNext = do
      claimed <- run (HL.claimNextVisibleJobs (type SMPayload) 1 60)
      job <- maybe (fail "no job to claim") pure (listToMaybe claimed)
      void (run (HL.moveToDLQ "sm dlq" job))
      lookupDlqId schema table withConn (jobKey job)

-- | A retry of a dead-lettered child that re-suspends its parent, against a cancel of a
-- live sibling that wakes the same parent. A held count row stops the cancel after it
-- locks the parent's group.
retryDLQCancelLockOrder
  :: forall sm
   . (ArbiterC sm)
  => (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
retryDLQCancelLockOrder run schema table withConn reset = do
  resetSeeded reset schema withConn
  let sibling = applyExtras (Extras (Just "cap-a") Nothing) (smJob Nothing "sm sibling")
  void (run (HL.insertJobTree @SMPayload (smJob (Just "gp") "sm parent" <~~ (smJob Nothing "sm failed" :| [sibling]))))
  [failed, live] <-
    sortOn (isJust . smConcSlot . Job.payload)
      <$> (run (HL.claimNextVisibleJobs (type SMPayload) 2 60) :: IO [JobRead SMPayload])
  void (run (HL.moveToDLQ "sm dlq" failed))
  dlqId <- lookupDlqId schema table withConn (jobKey failed)
  held <- newEmptyMVar
  release <- newEmptyMVar
  let holder = withConn $ \conn -> do
        PG.begin conn
        lockConcurrencyKey conn (arbiterConcurrencyTable schema) "cap-a:s"
        PG.query_ conn "SELECT pg_backend_pid()" >>= traverse_ (putMVar held . fromOnly)
        takeMVar release
        PG.commit conn
      canceller = tryAny (run (void (HL.cancelJobCascade @SMPayload (primaryKey live))))
      retrier = tryAny (run (void (Admin.retryFromDLQ (DLQId dlqId) :: sm (Maybe (JobRead SMPayload)))))
  withAsync holder $ \holding -> do
    link holding
    holderPid <- takeMVar held
    withAsync canceller $ \cancelDone -> releasing release $ do
      awaitBlockedBy withConn holderPid 1
      withAsync retrier $ \retryDone -> releasing release $ do
        awaitBlockedBy withConn holderPid 2
        putMVar release ()
        outcomes <- (,) <$> wait cancelDone <*> wait retryDone
        [show err | Left err <- [fst outcomes, snd outcomes]] `shouldBe` []

-- | A retry of a dead-lettered child, against an open delete of its dead-lettered parent.
retryDeletedParent
  :: forall sm
   . (ArbiterC sm)
  => (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
retryDeletedParent run schema table withConn reset = do
  reset
  Right (parent :| [child]) <-
    run (HL.insertJobTree @SMPayload (smJob Nothing "sm parent" <~~ smChildren Nothing "sm child" 1))
  void (run (HL.moveToDLQ "sm dlq" parent))
  [parentDlq, childDlq] <- traverse (lookupDlqId schema table withConn . jobKey) [parent, child]
  besidePaused
    run
    withConn
    (void (Admin.deleteDLQJob @SMPayload (DLQId parentDlq)))
    (pure ())
    (void (Admin.retryFromDLQ (DLQId childDlq) :: sm (Maybe (JobRead SMPayload))))
  countQuery withConn ("SELECT count(*) FROM " <> jobQueueTable schema table) `shouldReturn` 0

-- | A retry of a dead-lettered grandchild whose parent moves to the DLQ after the retry read
-- it, then the ack of the grandparent while the retry is open.
retryMovedParent
  :: forall sm
   . (ArbiterC sm)
  => (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
retryMovedParent run schema table withConn reset = do
  reset
  let middle = JT.rollup (smJob Nothing "sm middle") (JT.leaf (smJob Nothing "sm leaf") :| [])
  void (run (HL.insertJobTree @SMPayload (JT.rollup (smJob Nothing "sm root") (middle :| []))))
  leafJob <- claimOne
  void (run (HL.moveToDLQ "sm dlq" leafJob))
  leafDlq <- lookupDlqId schema table withConn (jobKey leafJob)
  middleJob <- claimOne
  held <- newEmptyMVar
  release <- newEmptyMVar
  restored <- newEmptyMVar
  finish <- newEmptyMVar
  let holder = withConn $ \conn -> do
        PG.begin conn
        void (PG.query_ conn (toQuery ("SELECT " <> pauseLock schema)) :: IO [Only Text])
        PG.query_ conn "SELECT pg_backend_pid()" >>= traverse_ (putMVar held . fromOnly)
        takeMVar release
        PG.commit conn
      retrier = tryAny . run . withDbTransaction $ do
        gateReads
        void (Admin.retryFromDLQ (DLQId leafDlq) :: sm (Maybe (JobRead SMPayload)))
        pid <- backendPid
        liftIO (putMVar restored pid >> takeMVar finish)
  withGatedDLQ schema table withConn . withAsync holder $ \holding -> releasing release $ do
    link holding
    holderPid <- takeMVar held
    withAsync retrier $ \retryDone -> releasing finish . releasing release $ do
      awaitBlockedBy withConn holderPid 1
      void (run (HL.moveToDLQ "sm dlq" middleJob))
      root <- claimOne
      putMVar release ()
      retryPid <- takeMVar restored
      withAsync (tryAny (run (void (HL.ackJob root)))) $ \ackDone -> releasing finish $ do
        awaitBlockedBy withConn retryPid 1
        putMVar finish ()
        outcomes <- (,) <$> wait retryDone <*> wait ackDone
        [show err | Left err <- [fst outcomes, snd outcomes]] `shouldBe` []
        countQuery withConn ("SELECT count(*) FROM " <> jobQueueTable schema table) `shouldReturn` 3
        countQuery
          withConn
          ( "SELECT count(*) FROM "
              <> jobQueueTable schema table
              <> " WHERE suspended AND id = "
              <> T.pack (show (jobKey root))
          )
          `shouldReturn` 1
  where
    claimOne = run (HL.claimNextVisibleJobs (type SMPayload) 1 60) >>= maybe (fail "no job to claim") pure . listToMaybe
    gateReads :: sm ()
    gateReads =
      void . MA.executeQuery . rows (col "gated" CText) $
        mkQuery [Lit "SELECT set_config('arbiter_test.gated', 'on', true) AS gated"] [] (pure ())

-- | Put a view in place of the DLQ table for the action. A read of a row through it by a
-- transaction with @arbiter_test.gated@ on waits for 'pauseLock' with its snapshot taken.
withGatedDLQ :: Text -> Text -> WithConn -> IO a -> IO a
withGatedDLQ schema table withConn action = (install >> action) `finally` remove
  where
    dlq = jobQueueDLQTable schema table
    base = table <> "_dlq_base"
    gate = schema <> ".sm_dlq_gate()"
    statements sqls = withConn $ \conn -> PG.withTransaction conn (traverse_ (execute_ conn) sqls)
    install =
      statements
        [ "ALTER TABLE " <> dlq <> " RENAME TO " <> base
        , "CREATE FUNCTION "
            <> gate
            <> " RETURNS boolean LANGUAGE plpgsql VOLATILE AS $$ BEGIN"
            <> " IF current_setting('arbiter_test.gated', true) = 'on' THEN PERFORM "
            <> pauseLock schema
            <> "; END IF; RETURN TRUE; END $$"
        , "CREATE VIEW " <> dlq <> " AS SELECT * FROM " <> schema <> "." <> base <> " WHERE " <> gate
        ]
    remove =
      statements
        [ "DROP VIEW IF EXISTS " <> dlq
        , "DROP FUNCTION IF EXISTS " <> gate
        , "ALTER TABLE IF EXISTS " <> schema <> "." <> base <> " RENAME TO " <> table <> "_dlq"
        ]

-- | Guard for the tree lock order a spawn shares with a dead-letter move and a
-- cascade cancel.
spawnDeadlockGuard
  :: forall sm
   . (ArbiterC sm)
  => (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
spawnDeadlockGuard run schema table withConn reset = do
  reset
  deadlocks <- newIORef (0 :: Int)
  spawns <- newIORef (0 :: Int)
  let rounds = 200 :: Int
      watch = countingDeadlocks deadlocks
      spawnRound = do
        run (mkBatchInsert @sm [(Just "spd", 0), (Nothing, 0)])
        committed <- run (claimSpawnCount @sm (Just "spd") 2)
        atomicModifyIORef' spawns (\count -> (count + committed, ()))
      actorA = replicateM_ rounds (watch spawnRound)
      actorB =
        replicateM_ rounds
          $ watch
          $ run (claimToDLQ @sm >> onRandomRollupParent @sm schema table withConn (void . HL.cancelJobCascade @SMPayload . JobId))
  mapConcurrently_ id [actorA, actorB]
  -- A saturated run commits a few hundred spawns. Refuse a run that raced itself idle.
  readIORef spawns >>= (`shouldSatisfy` (>= rounds `div` 2))
  deadlockCount <- readIORef deadlocks
  deadlockCount `shouldBe` 0

-- | One of the two jobs of a 'ClaimLockCase'.
data ClaimedJob = Urgent | Later

-- | A row that another transaction locks beside a statement.
data LockedRow
  = JobRow ClaimedJob
  | SummaryRow Text
  | CountRow Text
  | BucketRow Text

-- | A claim beside a transaction that locks two rows in the canonical order: job rows by
-- descending id, then group summaries, count rows and buckets, each by ascending key.
data ClaimLockCase = ClaimLockCase
  { label :: String
  -- ^ The other transaction.
  , urgentJob :: (Maybe Text, Extras)
  -- ^ The group and the gate keys of the job claimed first.
  , laterJob :: (Maybe Text, Extras)
  , laterLapsed :: Bool
  -- ^ Whether the later job is a spent lease that the claim voids.
  , held :: LockedRow
  , reached :: LockedRow
  }

claimLockCases :: [ClaimLockCase]
claimLockCases =
  [ ClaimLockCase
      { label = "a grouped job's holder that takes another group"
      , urgentJob = (Just "aa", ungated)
      , laterJob = (Just "bb", ungated)
      , laterLapsed = False
      , held = JobRow Later
      , reached = SummaryRow "aa"
      }
  , ClaimLockCase
      { label = "an ungrouped job's holder that takes a group"
      , urgentJob = (Just "aa", ungated)
      , laterJob = (Nothing, ungated)
      , laterLapsed = False
      , held = JobRow Later
      , reached = SummaryRow "aa"
      }
  , ClaimLockCase
      { label = "a holder of the higher job that takes the lower one"
      , urgentJob = (Just "aa", ungated)
      , laterJob = (Just "bb", ungated)
      , laterLapsed = False
      , held = JobRow Later
      , reached = JobRow Urgent
      }
  , ClaimLockCase
      { label = "a holder of the lower group that takes the higher one"
      , urgentJob = (Just "bb", ungated)
      , laterJob = (Just "aa", ungated)
      , laterLapsed = False
      , held = SummaryRow "aa"
      , reached = SummaryRow "bb"
      }
  , ClaimLockCase
      { label = "a holder of the lower count row that takes the higher one"
      , urgentJob = (Nothing, Extras (Just "cap-c") Nothing)
      , laterJob = (Nothing, Extras (Just "cap-a") Nothing)
      , laterLapsed = False
      , held = CountRow "cap-a:s"
      , reached = CountRow "cap-c:s"
      }
  , ClaimLockCase
      { label = "a holder of a lapsed lease's count row that takes the claimed job's"
      , urgentJob = (Just "aa", Extras (Just "cap-c") Nothing)
      , laterJob = (Just "aa", Extras (Just "cap-a") Nothing)
      , laterLapsed = True
      , held = CountRow "cap-a:s"
      , reached = CountRow "cap-c:s"
      }
  , ClaimLockCase
      { label = "a holder of the lower bucket that takes the higher one"
      , urgentJob = (Nothing, Extras Nothing (Just "rk-2"))
      , laterJob = (Nothing, Extras Nothing (Just "rk-1"))
      , laterLapsed = False
      , held = BucketRow "smrl:rk-1"
      , reached = BucketRow "smrl:rk-2"
      }
  , ClaimLockCase
      { label = "a holder of a count row that takes a bucket"
      , urgentJob = (Nothing, Extras Nothing (Just "rk-1"))
      , laterJob = (Nothing, Extras (Just "cap-a") Nothing)
      , laterLapsed = False
      , held = CountRow "cap-a:s"
      , reached = BucketRow "smrl:rk-1"
      }
  ]
  where
    ungated = Extras Nothing Nothing

-- | A claim of two jobs that waits on every lock, beside the transaction of a
-- 'ClaimLockCase'.
claimLockOrder
  :: forall sm
   . (ArbiterC sm)
  => Int
  -- ^ Batch size
  -> ClaimLockCase
  -> (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
claimLockOrder size lockCase run schema table withConn reset = do
  resetSeeded reset schema withConn
  urgent <- insertAt 0 (urgentJob lockCase)
  later <- insertAt 1 (laterJob lockCase)
  let jobRow = \case
        Urgent -> urgent
        Later -> later
      rowOf = lockedRowSql schema table jobRow
  when (laterLapsed lockCase) $ withConn $ \conn ->
    execute_
      conn
      ( "UPDATE "
          <> jobQueueTable schema table
          <> " SET claimed_by = '00000000-0000-0000-0000-000000000009', attempts = 1, max_attempts = 1,"
          <> " not_visible_until = NOW() - interval '1 second' WHERE id = "
          <> T.pack (show later)
      )
  claimed <- besideHolder withConn (rowOf (held lockCase)) (rowOf (reached lockCase)) (run waitingClaim)
  sort claimed `shouldBe` urgent : [later | not (laterLapsed lockCase)]
  where
    insertAt priority (group, extras) = do
      inserted <- run (HL.insertJob (applyExtras extras (Job.setPriority priority (smJob group "sm claim order"))))
      maybe (fail "the job was not inserted") (pure . primaryKey) (insertedJob inserted)
    waitingClaim :: sm [JobId SMPayload]
    waitingClaim =
      let gates = ClaimAdmission {admitRateLimited = True, admitConcurrent = True}
          claim = claimJobsBatchedSQL schema table gates size 2 60 UUID.nil
          decode = jobRowCodec table <* col "unseeded" CBool :: MA.RowCodec (Job.StoredJob SMPayload)
       in map primaryKey <$> MA.executeQuery (rows decode (waitingOnLocks claim))

-- | The jobs that each claim of 'claimsSideBySide' and 'claimAfterWrite' asks for.
sideClaimSize :: Int
sideClaimSize = 10

-- | Takes the lock that stops the first claim of 'claimsSideBySide'. Each schema has its own.
pauseLock :: Text -> Text
pauseLock schema = "pg_advisory_xact_lock(7219, hashtext('" <> schema <> "'))::text"

-- | Stops a claim after it reserved its jobs and before it locks them.
beforeRowLocks :: Text -> Text -> Text
beforeRowLocks schema = T.replace anchor (anchor <> " AND (SELECT " <> pauseLock schema <> ") IS NOT NULL")
  where
    anchor = "AND job.group_key IS NOT DISTINCT FROM selected.expected_group"

-- | Stops a claim after it chose its jobs and before it reserves them. The pause sits in the
-- lock's argument, because PostgreSQL runs a filter without columns before the scan.
beforeReservation :: Text -> Text -> Text
beforeReservation schema = T.replace anchor (anchor <> "length((SELECT " <> pauseLock schema <> ")) + ")
  where
    anchor = "pg_try_advisory_xact_lock("

-- | Two claims over twice as many jobs as each asks for. The first stops where @pause@ puts
-- it, while the second runs and commits.
claimsSideBySide
  :: forall sm
   . (ArbiterC sm)
  => (Text -> Text -> Text)
  -- ^ Puts the pause of a schema in the claim's text
  -> (Int -> Maybe Text)
  -- ^ Group of the nth job
  -> (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
claimsSideBySide pause groupOf run schema table withConn reset = do
  reset
  void (run (HL.insertJobsBatch [smJob (groupOf n) "sm side by side" | n <- [1 .. 2 * sideClaimSize]]))
  isHeld <- newEmptyMVar
  resume <- newEmptyMVar
  let holder = withConn $ \conn -> do
        PG.begin conn
        void (PG.query_ conn (toQuery ("SELECT 1 FROM (SELECT " <> pauseLock schema <> ") paused")) :: IO [Only Int])
        PG.query_ conn "SELECT pg_backend_pid()" >>= traverse_ (putMVar isHeld . fromOnly)
        takeMVar resume
        PG.commit conn
  (first, second) <- withAsync holder $ \holding -> releasing resume $ do
    holderPid <- takeMVar isHeld
    withAsync (run pausedClaim) $ \paused -> releasing resume $ do
      awaitBlockedBy withConn holderPid 1
      second <- run (HL.claimNextVisibleJobs (type SMPayload) sideClaimSize 60)
      putMVar resume ()
      wait holding
      first <- wait paused
      pure (first, map primaryKey second)
  (length first, length second) `shouldBe` (sideClaimSize, sideClaimSize)
  filter (`elem` first) second `shouldBe` []
  where
    pausing = \case
      Lit literal -> Lit (pause schema literal)
      hole -> hole
    pausedClaim :: sm [JobId SMPayload]
    pausedClaim =
      let gates = ClaimAdmission {admitRateLimited = False, admitConcurrent = False}
          claim = claimJobsBatchedSQL schema table gates 1 sideClaimSize 60 UUID.nil
          decode = jobRowCodec table :: MA.RowCodec (Job.StoredJob SMPayload)
       in map primaryKey <$> MA.executeQuery (mkQuery (map pausing (qPieces claim)) (qParams claim) decode)

-- | A claim over many more groups than it asks for. It reads a few groups and their jobs, also
-- when the planner has no statistics.
claimReadsFewGroups
  :: forall sm
   . (ArbiterC sm)
  => (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> IO ()
  -> IO ()
claimReadsFewGroups run schema table reset = do
  reset
  void (run (HL.insertJobsBatch_ [smJob (Just (T.pack (show n))) "sm many groups" | n <- [1 .. groupCount]]))
  (claimed, jobScans, groupReads) <- run . withDbTransaction $ do
    scansBefore <- jobScanCount
    readsBefore <- groupReadCount
    jobs <- HL.claimNextVisibleJobs (type SMPayload) sideClaimSize 60 :: sm [JobRead SMPayload]
    scansAfter <- jobScanCount
    readsAfter <- groupReadCount
    pure (length jobs, scansAfter - scansBefore, readsAfter - readsBefore)
  claimed `shouldBe` sideClaimSize
  jobScans `shouldSatisfy` (< fromIntegral groupCount)
  groupReads `shouldSatisfy` (< fromIntegral groupCount)
  where
    groupCount = 10_000 :: Int
    jobScanCount = tableStatistic "idx_scan" (jobQueueTable schema table)
    groupReadCount = tableStatistic "seq_tup_read + idx_tup_fetch" (jobQueueGroupsTable schema table)

-- | A claim over many more ungrouped jobs than it asks for. It reads a few of them, also when
-- the planner's statistics are from a time when the queue was almost empty.
claimReadsFewJobs
  :: forall sm
   . (ArbiterC sm)
  => (Job.JobWrite SMPayload -> Job.JobWrite SMPayload)
  -> (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
claimReadsFewJobs prepare run schema table withConn reset = do
  reset
  fill
  withConn $ \conn -> do
    void
      (PG.execute_ conn (toQuery ("DELETE FROM " <> jobs <> " WHERE id NOT IN (SELECT id FROM " <> jobs <> " LIMIT 20)")))
    void (PG.execute_ conn (toQuery ("ANALYZE " <> jobs)))
  fill
  (claimed, jobReads) <- run . withDbTransaction $ do
    readsBefore <- readCount
    taken <- HL.claimNextVisibleJobs (type SMPayload) sideClaimSize 60 :: sm [JobRead SMPayload]
    readsAfter <- readCount
    pure (length taken, readsAfter - readsBefore)
  claimed `shouldBe` sideClaimSize
  jobReads `shouldSatisfy` (< fromIntegral jobCount)
  where
    jobCount = 10_000 :: Int
    jobs = jobQueueTable schema table
    fill = void (run (HL.insertJobsBatch_ (replicate jobCount (prepare (smJob Nothing "sm many jobs")))))
    readCount = tableStatistic "seq_tup_read + idx_tup_fetch" jobs

-- | A counter of the current transaction for one table.
tableStatistic :: (MA.MonadArbiter m) => Text -> Text -> m Int64
tableStatistic counter tbl =
  fmap sum . MA.executeQuery . rows (col "counted" CInt8) $
    mkQuery
      [Lit ("SELECT " <> counter <> " AS counted FROM pg_stat_xact_user_tables WHERE relid = '" <> tbl <> "'::regclass")]
      []
      (pure ())

-- | A claim in a transaction that already wrote, while another transaction holds the first
-- jobs. The claim fills up from the jobs behind them and takes the job that it wrote.
claimAfterWrite
  :: forall sm
   . (ArbiterC sm)
  => (Int -> Maybe Text)
  -- ^ Group of the nth job
  -> (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
claimAfterWrite groupOf run schema table withConn reset = do
  reset
  void (run (HL.insertJobsBatch [smJob (groupOf n) "sm held" | n <- [1 .. 2 * sideClaimSize]]))
  (own, claimed) <- withConn $ \conn -> do
    PG.begin conn
    held <-
      PG.query_ conn . toQuery $
        "SELECT id FROM " <> jobQueueTable schema table <> " ORDER BY id LIMIT " <> T.pack (show sideClaimSize) <> " FOR UPDATE"
        :: IO [Only Int64]
    length held `shouldBe` sideClaimSize
    outcome <- run . withDbTransaction $ do
      own <- withDbTransaction (HL.insertJob (Job.setPriority (-1) (smJob (Just "own") "sm own")))
      jobs <- HL.claimNextVisibleJobs (type SMPayload) sideClaimSize 60 :: sm [JobRead SMPayload]
      pure (primaryKey <$> insertedJob own, map primaryKey jobs)
    outcome <$ PG.rollback conn
  length claimed `shouldBe` sideClaimSize
  claimed `shouldSatisfy` \ids -> any (`elem` ids) own

-- | A batch clear that waits on every lock, beside a holder of its job row that takes the
-- job's group.
clearLockOrder
  :: forall sm
   . (ArbiterC sm)
  => (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
clearLockOrder run schema table withConn reset = do
  reset
  void (run (HL.insertJob (smJob (Just "aa") "sm clear order")))
  jobs <- run (HL.claimNextVisibleJobs (type SMPayload) 1 60)
  let rowOf = lockedRowSql schema table (const (maybe (JobId 0) primaryKey (listToMaybe jobs)))
      changed =
        col "id" CInt8
          *> col "was_heartbeated" CBool
          <* ncol "current_db_claim_seq" CInt8
          <* col "cancel_requested" CBool
          <* col "suspended" CBool
          <* ncol "claimed_by" CUuid
      clear = rows changed (waitingOnLocks (setVisibilityTimeoutBatchSQL schema table 0 jobs))
  cleared <- besideHolder withConn (rowOf (JobRow Urgent)) (rowOf (SummaryRow "aa")) (run (MA.executeQuery clear))
  cleared `shouldBe` [True]

-- | The statement with @SKIP LOCKED@ and the check for busy rows taken out. PostgreSQL can
-- wait on a row under @SKIP LOCKED@ when an update of the row commits during the lock
-- attempt, so the statement's own lock order must be safe.
waitingOnLocks :: Query () -> Query ()
waitingOnLocks query = mkQuery (map waiting (qPieces query)) (qParams query) (pure ())
  where
    waiting = \case
      Lit literal ->
        Lit
          ( T.replace
              " SKIP LOCKED"
              ""
              (T.replace "AND CASE WHEN pg_visible_in_snapshot(" "AND FALSE AND CASE WHEN pg_visible_in_snapshot(" literal)
          )
      hole -> hole

-- | Lock one row by its key.
lockedRowSql :: Text -> Text -> (ClaimedJob -> JobId SMPayload) -> LockedRow -> Text
lockedRowSql schema table idOf = \case
  JobRow which -> from (jobQueueTable schema table) ("id = " <> T.pack (show (idOf which)))
  SummaryRow key -> from (jobQueueGroupsTable schema table) ("group_key = '" <> key <> "'")
  CountRow key -> from (arbiterConcurrencyTable schema) ("concurrency_key = '" <> key <> "'")
  BucketRow key -> from (arbiterRateLimitsTable schema) ("rate_limit_key = '" <> key <> "'")
  where
    from tbl match = "SELECT 1 FROM " <> tbl <> " WHERE " <> match <> " FOR UPDATE"

-- | Run @statement@ while a transaction holds one row. Once the statement waits, the
-- transaction takes a second row. Neither side may fail.
besideHolder :: WithConn -> Text -> Text -> IO a -> IO a
besideHolder withConn heldSql reachedSql statement = do
  isHeld <- newEmptyMVar
  reach <- newEmptyMVar
  let lockRow conn sqlText = PG.query_ conn (toQuery sqlText) `shouldReturn` [Only (1 :: Int)]
      holder = withConn $ \conn -> do
        PG.begin conn
        lockRow conn heldSql
        PG.query_ conn "SELECT pg_backend_pid()" >>= traverse_ (putMVar isHeld . fromOnly)
        takeMVar reach
        lockRow conn reachedSql
        PG.commit conn
  withAsync (tryAny holder) $ \holding -> releasing reach $ do
    holderPid <- takeMVar isHeld
    withAsync (tryAny statement) $ \running -> releasing reach $ do
      awaitBlockedBy withConn holderPid 1
      putMVar reach ()
      heldOutcome <- wait holding
      outcome <- wait running
      [show err | Left err <- [heldOutcome, void outcome]] `shouldBe` []
      either throwIO pure outcome

-- | Deterministic guard for the claim-trigger lock inversion. A claim's throttle
-- deferral row references a count row the claim never locked. The update trigger
-- leaves that row unlocked.
deferralLockOrderGuard
  :: forall sm
   . (ArbiterC sm)
  => (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
deferralLockOrderGuard run schema table withConn reset = do
  resetSeeded reset schema withConn
  let ins conc rate = void (run (mkInsert @sm (applyExtras (Extras conc rate)) Nothing Nothing 0 Nothing))
      tbl = jobQueueTable schema table
      concTbl = arbiterConcurrencyTable schema
  -- The first job takes the only token, so the cap-a job is rate-denied. The claim defers it without
  -- holding cap-a:s. The cap-b:s row parks the ordered scan between cap-a:s and
  -- cap-c:s. The cap-c job is admitted and the claim holds cap-c:s.
  ins Nothing (Just "rk-1")
  ins (Just "cap-a") (Just "rk-1")
  ins (Just "cap-c") Nothing
  withConn $ \conn -> do
    execute_
      conn
      ("UPDATE " <> arbiterRateLimitsTable schema <> " SET tokens = 1, last_refill = NOW() WHERE rate_limit_key = 'smrl:rk-1'")
    execute_
      conn
      ( "INSERT INTO "
          <> concTbl
          <> " (concurrency_key, concurrency_prefix, in_flight) VALUES ('cap-b:s', 'cap-b', 0) ON CONFLICT (concurrency_key) DO NOTHING"
      )
  held <- newEmptyMVar
  release <- newEmptyMVar
  holder <- async $ withConn $ \conn -> do
    PG.begin conn
    lockConcurrencyKey conn concTbl "cap-b:s"
    putMVar held ()
    takeMVar release
    PG.commit conn
  takeMVar held
  -- The ordered scan locks cap-a:s, then parks on the held cap-b:s.
  reconciler <- async (void (run (Admin.reconcileConcurrencyCounts :: sm Int64)))
  threadDelay parkMicros
  claimer <- async (run (HL.claimNextVisibleJobsAs (type SMPayload) 10 60 smWorker :: sm [JobRead SMPayload]))
  threadDelay parkMicros
  putMVar release ()
  wait holder
  claimedJobs <- wait claimer
  wait reconciler
  length claimedJobs `shouldBe` 2
  countQuery withConn ("SELECT count(*) FROM " <> tbl <> " WHERE throttled_until IS NOT NULL") >>= (`shouldBe` 1)

-- | The claimed_by-flip variant of 'deferralLockOrderGuard'. Deferring a
-- stale-leased job flips claimed_by and the trigger locks its count row. The
-- claim skips the deferral while another claimer holds that row.
deferralClaimedByFlipGuard
  :: forall sm
   . (ArbiterC sm)
  => (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
deferralClaimedByFlipGuard run schema table withConn reset = do
  resetSeeded reset schema withConn
  let ins conc rate = void (run (mkInsert @sm (applyExtras (Extras conc rate)) Nothing Nothing 0 Nothing))
      tbl = jobQueueTable schema table
      concTbl = arbiterConcurrencyTable schema
      staleWorker = "00000000-0000-0000-0000-000000000009" :: Text
  -- The cap-a job is a stale lease with a drained bucket. A claim would rate-defer
  -- it with a claimed_by flip. The cap-c job is admissible and the claim holds
  -- cap-c:s.
  ins (Just "cap-a") (Just "rk-1")
  ins (Just "cap-c") Nothing
  withConn $ \conn -> do
    execute_
      conn
      ( "UPDATE "
          <> tbl
          <> " SET claimed_by = '"
          <> staleWorker
          <> "', attempts = 1, not_visible_until = NOW() - interval '1 second' WHERE concurrency_key = 'cap-a:s'"
      )
    execute_
      conn
      ("UPDATE " <> arbiterRateLimitsTable schema <> " SET tokens = 0, last_refill = NOW() WHERE rate_limit_key = 'smrl:rk-1'")
  held <- newEmptyMVar
  -- Hold cap-a:s like a concurrent claimer, then reach for the cap-c:s row the
  -- claim holds.
  holder <- async $ withConn $ \conn -> do
    PG.begin conn
    lockConcurrencyKey conn concTbl "cap-a:s"
    putMVar held ()
    threadDelay claimReachMicros
    lockConcurrencyKey conn concTbl "cap-c:s"
    PG.commit conn
  takeMVar held
  claimedJobs <- run (HL.claimNextVisibleJobsAs (type SMPayload) 10 60 smWorker :: sm [JobRead SMPayload])
  wait holder
  length claimedJobs `shouldBe` 1
  countQuery withConn ("SELECT count(*) FROM " <> tbl <> " WHERE throttled_until IS NOT NULL") >>= (`shouldBe` 0)
  countQuery withConn ("SELECT count(*) FROM " <> tbl <> " WHERE claimed_by = '" <> staleWorker <> "'") >>= (`shouldBe` 1)

-- | Lock one count row @FOR UPDATE@, like a claimer holding the key.
lockConcurrencyKey :: PG.Connection -> Text -> Text -> IO ()
lockConcurrencyKey conn concTbl key =
  void
    ( PG.query_
        conn
        (toQuery ("SELECT 1 FROM " <> concTbl <> " WHERE concurrency_key = '" <> key <> "' FOR UPDATE"))
        :: IO [Only Int64]
    )

-- | Run one round of a deadlock guard, counting the deadlocks.
countingDeadlocks :: IORef Int -> IO () -> IO ()
countingDeadlocks deadlocks act = do
  outcome <- tryAny act
  case outcome of
    Right () -> pure ()
    Left err
      | isDeadlock err -> bumpRef deadlocks
      | "40001" `isInfixOf` show err -> pure ()
      | otherwise -> throwIO err

-- | Apply an id-keyed op to a random rollup-finalizer parent, if any. A parent
-- is a row with a @parent_state@ snapshot.
onRandomRollupParent
  :: forall sm
   . (ArbiterC sm)
  => Text
  -> Text
  -> WithConn
  -> (Int64 -> sm ())
  -> sm ()
onRandomRollupParent schema table withConn act = do
  mId <- liftIO (firstId withConn sql)
  traverse_ act mId
  where
    sql =
      "SELECT id FROM " <> jobQueueTable schema table <> " WHERE parent_state IS NOT NULL ORDER BY random() LIMIT 1"

-- | A batch settle over two rows, against a transaction that replaces the lower row
-- under the same id while the settle waits on it. The settle counts only the other row
-- and the replacement survives.
replacedRowLockOrder
  :: forall sm
   . (ArbiterC sm)
  => ([JobRead SMPayload] -> sm Int64)
  -> (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
replacedRowLockOrder settle run schema table withConn reset = do
  reset
  void (run (HL.insertJobsBatch_ [smJob Nothing "sm low", smJob Nothing "sm high"]))
  jobs <- sortOn primaryKey <$> (run (HL.claimNextVisibleJobs (type SMPayload) 2 60) :: IO [JobRead SMPayload])
  lowJob <- maybe (throwIO (userError "no job claimed")) pure (headMay jobs)
  let low = primaryKey lowJob
  let tbl = jobQueueTable schema table
      lowId = T.pack (show low)
  held <- newEmptyMVar
  release <- newEmptyMVar
  let holder = withConn $ \conn -> do
        PG.begin conn
        void (PG.query_ conn (toQuery ("SELECT 1 FROM " <> tbl <> " WHERE id = " <> lowId <> " FOR UPDATE")) :: IO [Only Int])
        PG.query_ conn "SELECT pg_backend_pid()" >>= traverse_ (putMVar held . fromOnly)
        takeMVar release
        void (PG.execute_ conn (toQuery ("DELETE FROM " <> tbl <> " WHERE id = " <> lowId)))
        void
          ( PG.execute_
              conn
              ( toQuery
                  ( "INSERT INTO "
                      <> tbl
                      <> " (id, claim_seq, payload) VALUES ("
                      <> lowId
                      <> ", "
                      <> T.pack (show (Job.claimSeq lowJob))
                      <> ", '{\"smMessage\":\"sm replaced\",\"smConcSlot\":null,\"smRateKey\":null}')"
                  )
              )
          )
        PG.commit conn
      settler = run (settle jobs)
  withAsync holder $ \holding -> do
    link holding
    holderPid <- takeMVar held
    withAsync settler $ \settleDone -> releasing release $ do
      awaitBlockedBy withConn holderPid 1
      putMVar release ()
      settled <- wait settleDone
      survived <- countQuery withConn ("SELECT count(*) FROM " <> tbl <> " WHERE id = " <> lowId)
      (settled, survived) `shouldBe` (1, 1)
  where
    headMay = foldr (\job _ -> Just job) Nothing

-- | A tree lock that waits on a job a concurrent transaction moves to another group
-- holds the group the job moved to.
movedGroupLockOrder
  :: forall sm
   . (ArbiterC sm)
  => Bool
  -- ^ Whether the group has a row before the move
  -> (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
movedGroupLockOrder exists run schema table withConn reset = do
  reset
  moving <- run (mkInsert @sm id (Just "mg-from") Nothing 0 Nothing)
  when exists . void $ run (mkInsert @sm id (Just "mg-to") Nothing 0 Nothing)
  let tbl = jobQueueTable schema table
  held <- newEmptyMVar
  release <- newEmptyMVar
  locked <- newEmptyMVar
  done <- newEmptyMVar
  let holder = withConn $ \conn -> do
        PG.begin conn
        void (PG.execute_ conn (toQuery ("UPDATE " <> tbl <> " SET group_key = 'mg-to' WHERE id = " <> T.pack (show moving))))
        PG.query_ conn "SELECT pg_backend_pid()" >>= traverse_ (putMVar held . fromOnly)
        takeMVar release
        PG.commit conn
      locker = run . withDbTransaction $ do
        void (Ops.lockJobTrees schema table [moving])
        liftIO (putMVar locked () >> takeMVar done)
  withAsync holder $ \holding -> do
    link holding
    holderPid <- takeMVar held
    withAsync locker $ \lockDone -> releasing done . releasing release $ do
      awaitBlockedBy withConn holderPid 1
      putMVar release ()
      takeMVar locked
      grabbed <-
        withConn $ \conn ->
          tryAny
            ( PG.query_
                conn
                (toQuery ("SELECT 1 FROM " <> jobQueueGroupsTable schema table <> " WHERE group_key = 'mg-to' FOR UPDATE NOWAIT"))
                :: IO [Only Int]
            )
      putMVar done ()
      wait lockDone
      either (const (pure ())) (const (expectationFailure "the moved job's new group was not locked")) grabbed

-- | A tree move of a child, against a transaction that holds the child's parent row and
-- then takes the parent's group. The move locks the parent row before any group.
parentRowLockOrder
  :: forall sm
   . (ArbiterC sm)
  => (JobRead SMPayload -> sm ())
  -> (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
parentRowLockOrder move run schema table withConn reset = do
  reset
  Right (parent :| _) <-
    run
      ( HL.insertJobTree @SMPayload
          (JT.rollup (smJob (Just "pr-parent") "pr parent") (JT.leaf (smJob (Just "pr-child") "pr child") :| []))
      )
  [child] <- run (HL.claimNextVisibleJobs (type SMPayload) 1 60)
  held <- newEmptyMVar
  release <- newEmptyMVar
  grabbed <- newEmptyMVar
  let holder = withConn $ \conn -> do
        PG.begin conn
        void
          ( PG.query_
              conn
              ( toQuery
                  ("SELECT 1 FROM " <> jobQueueTable schema table <> " WHERE id = " <> T.pack (show (primaryKey parent)) <> " FOR UPDATE")
              )
              :: IO [Only Int]
          )
        PG.query_ conn "SELECT pg_backend_pid()" >>= traverse_ (putMVar held . fromOnly)
        takeMVar release
        outcome <-
          tryAny
            ( PG.query_
                conn
                (toQuery ("SELECT 1 FROM " <> jobQueueGroupsTable schema table <> " WHERE group_key = 'pr-parent' FOR UPDATE NOWAIT"))
                :: IO [Only Int]
            )
        PG.rollback conn
        putMVar grabbed (either (const False) (const True) outcome)
      mover = run (move child)
  withAsync holder $ \holding -> do
    link holding
    holderPid <- takeMVar held
    withAsync mover $ \moveDone -> releasing release $ do
      awaitBlockedBy withConn holderPid 1
      putMVar release ()
      took <- takeMVar grabbed
      wait moveDone
      unless took (expectationFailure "the move held the parent's group while it waited on the parent row")

-- | A spawn under a grandchild, against a transaction that holds the advisory lock of the
-- tree's root, shared when @shared@ and exclusive otherwise. The spawn waits only on
-- the exclusive lock.
ancestorSpawnLockOrder
  :: forall sm
   . (ArbiterC sm)
  => Bool
  -> (forall a. sm a -> IO a)
  -> Text
  -> Text
  -> WithConn
  -> IO ()
  -> IO ()
ancestorSpawnLockOrder shared run schema table withConn reset = do
  reset
  Right (root :| _) <-
    run
      ( HL.insertJobTree @SMPayload
          ( JT.rollup
              (smJob Nothing "as root")
              (JT.rollup (smJob Nothing "as mid") (JT.leaf (smJob Nothing "as leaf") :| []) :| [])
          )
      )
  [leaf] <- run (HL.claimNextVisibleJobs (type SMPayload) 1 60)
  held <- newEmptyMVar
  release <- newEmptyMVar
  let lockRoot =
        "SELECT 1 FROM (SELECT "
          <> (if shared then "pg_advisory_xact_lock_shared" else "pg_advisory_xact_lock")
          <> "(hashtextextended('"
          <> jobLockKey schema table
          <> "', "
          <> T.pack (show (primaryKey root))
          <> "))) advisory"
      holder = withConn $ \conn -> do
        PG.begin conn
        void (PG.query_ conn (toQuery lockRoot) :: IO [Only Int])
        PG.query_ conn "SELECT pg_backend_pid()" >>= traverse_ (putMVar held . fromOnly)
        takeMVar release
        PG.commit conn
      spawner = run (void (HL.spawnChildren leaf (smChildren Nothing "as spawn" 1)))
  withAsync holder $ \holding -> do
    link holding
    holderPid <- takeMVar held
    withAsync spawner $ \spawnDone ->
      releasing release $
        if shared
          then wait spawnDone
          else do
            awaitBlockedBy withConn holderPid 1
            putMVar release ()
            wait spawnDone
