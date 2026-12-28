{-# LANGUAGE DeriveAnyClass #-}
{-# LANGUAGE OverloadedStrings #-}

-- | Backend-parameterized integration tests for per-job concurrency limits over the shared
-- 'CLReg' registry. Each job's key comes from the 'QueuePayload' instance for 'CLPayload'.
module Arbiter.Test.ConcurrencyLimit
  ( CLPayload (..)
  , CLReg
  , concurrencyTable
  , concurrencyLimitSpec
  ) where

import Arbiter.Core.Admin qualified as Admin
import Arbiter.Core.Codec (Col (..), col, pval)
import Arbiter.Core.Concurrency.Schema (arbiterConcurrencyTable)
import Arbiter.Core.Concurrency.Spec
  ( ConcurrencyFor
  , ConcurrencyKey (..)
  , ConcurrencyPolicy (..)
  , chooseWhen
  , collectPolicies
  , concurrencyBy
  , concurrencyByCase
  , concurrencyPolicy
  , globalConcurrency
  )
import Arbiter.Core.Concurrency.Stats (ConcurrencyPolicyUpdate (..))
import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.DLQ qualified as DLQ
import Arbiter.Core.Job.Insert (InsertResult (..), insertedJob)
import Arbiter.Core.Job.Schema (jobQueueTable)
import Arbiter.Core.Job.Types
  ( DedupKey (..)
  , JobRead
  , JobWrite
  , claimSeq
  , claimedBy
  , defaultGroupedJob
  , defaultJob
  , payload
  , primaryKey
  , setDedupKey
  , setMaxAttempts
  , setPriority
  )
import Arbiter.Core.JobTree ((<~~))
import Arbiter.Core.MonadArbiter (HasRegistry, getSchema, withDbTransaction)
import Arbiter.Core.MonadArbiter qualified as MA
import Arbiter.Core.QueuePayload (QueuePayload (..))
import Arbiter.Core.QueueRegistry (JobPayloadRegistry (..), Queue)
import Arbiter.Core.QueueRegistry.Seeds (registryConcurrencyPolicies)
import Arbiter.Core.Selector (runSelector)
import Arbiter.Core.Sql.Concurrency qualified as Tmpl
import Control.Concurrent (threadDelay)
import Control.Concurrent.MVar (newEmptyMVar, putMVar, takeMVar)
import Control.Monad (void, when)
import Control.Monad.IO.Class (liftIO)
import Data.Aeson (FromJSON, ToJSON)
import Data.Foldable (for_, traverse_)
import Data.Int (Int32, Int64)
import Data.List.NonEmpty qualified as NE
import Data.Maybe (listToMaybe, mapMaybe)
import Data.Set qualified as Set
import Data.Text (Text)
import Data.Text qualified as T
import Data.UUID.Types qualified as UUID
import GHC.Generics (Generic)
import System.Timeout (timeout)
import Test.Hspec
import UnliftIO.Async (async, mapConcurrently, wait)

import Arbiter.Test.Ids (jobKey)
import Arbiter.Test.Setup (drainWith, execQuery, execStatement, seedConcurrencyPolicySQL)

-- | A payload that selects a concurrency policy by its text. @mx@, @my@ and @mz@
-- select those policies (limits 1, 2 and 3) on one key. Text starting @global:@ selects
-- @gpolicy@ (limit 2) on one key for every such payload. Other text selects @declpolicy@
-- (limit 2), keyed by the text.
newtype CLPayload = CLPayload Text
  deriving stock (Eq, Generic, Show)
  deriving anyclass (FromJSON, ToJSON)

-- | A finite tag per payload. "mx", "my", and "mz" select those policies. Text starting
-- "global:" selects "gpolicy". Any other text selects "declpolicy", keyed by the payload text.
data CLTag = CLDecl | CLMx | CLMy | CLMz | CLGlobal
  deriving stock (Bounded, Enum, Eq)

instance QueuePayload CLPayload where
  concurrencyFor = concurrencyByCase tagOf sel
    where
      tagOf (CLPayload text)
        | text == "mx" = CLMx
        | text == "my" = CLMy
        | text == "mz" = CLMz
        | "global:" `T.isPrefixOf` text = CLGlobal
        | otherwise = CLDecl
      sel CLDecl = concurrencyBy (concurrencyPolicy "declpolicy" 2) (\(CLPayload text) -> text)
      sel CLMx = concurrencyBy (concurrencyPolicy "mx" 1) (const "k")
      sel CLMy = concurrencyBy (concurrencyPolicy "my" 2) (const "k")
      sel CLMz = concurrencyBy (concurrencyPolicy "mz" 3) (const "k")
      sel CLGlobal = globalConcurrency (concurrencyPolicy "gpolicy" 2) "all"

-- | A one-queue registry over 'CLPayload'.
type CLReg schema = Registry schema '[Queue "arbiter_concurrency_test" CLPayload]

-- | A second payload declaring a different policy, with a two-payload registry.
newtype CLPayload2 = CLPayload2 Text
  deriving stock (Eq, Generic, Show)
  deriving anyclass (FromJSON, ToJSON)

instance QueuePayload CLPayload2 where
  concurrencyFor = concurrencyBy (concurrencyPolicy "declpolicy2" 5) (\(CLPayload2 text) -> text)

type CLReg2 = Registry "arbiter" '[Queue "clq1" CLPayload, Queue "clq2" CLPayload2]

-- | The most time a prune may take next to an open enqueue.
pruneTimeoutMicros :: Int
pruneTimeoutMicros = 5_000_000

-- | A pause for the reconcile to run against the open claim.
reconcileWaitMicros :: Int
reconcileWaitMicros = 200_000

-- | Table name for 'CLReg', shared across backends.
concurrencyTable :: Text
concurrencyTable = "arbiter_concurrency_test"

fullKey :: Text -> Text -> Text
fullKey policy suffix = "declpolicy:" <> policy <> ":" <> suffix

job :: Text -> Text -> JobWrite CLPayload
job policy suffix = defaultJob (CLPayload (policy <> ":" <> suffix))

groupedJob :: Text -> Text -> Text -> JobWrite CLPayload
groupedJob groupKey policy suffix = defaultGroupedJob groupKey (CLPayload (policy <> ":" <> suffix))

-- | The concurrency-limit suite, run against any backend.
-- Build the schema with 'Arbiter.Test.Setup.setupOnce' and empty it before each test with 'Arbiter.Test.Setup.cleanupData'.
concurrencyLimitSpec
  :: forall schema env m
   . (HasRegistry m (CLReg schema))
  => (forall a. env -> m a -> IO a)
  -> SpecWith env
concurrencyLimitSpec runM = do
  let wid = UUID.nil
      tshow = T.pack . show :: Int -> Text
      enqueue env jobs = void (runM env (HL.insertJobsBatch jobs) :: IO [InsertResult CLPayload])
      -- Claims are attributed.
      claimAs env = runM env (HL.claimNextVisibleJobsAs (type CLPayload) 100 60 wid) :: IO [JobRead CLPayload]
      rowOf env held = runM env (HL.getJobById (primaryKey held)) :: IO (Maybe (JobRead CLPayload))
      ackAll env jobs = runM env (traverse_ HL.ackJob jobs)
      retryAll env jobs = runM env (traverse_ (HL.retryJobAfter 60 "boom") jobs)
      releaseAll env jobs = runM env (traverse_ HL.releaseJobAfterLease jobs)
      overridePolicy env lim =
        void
          ( runM env (Admin.updateConcurrencyPolicyOverrides "declpolicy" ConcurrencyPolicyUpdate {patchLimit = Just lim})
              :: IO Int64
          )
      prune env = runM env Admin.pruneConcurrencyKeys :: IO Int64
      reconcile env = void (runM env Admin.reconcileConcurrencyCounts :: IO Int64)
      reconcileIfStale env = void (runM env Admin.reconcileConcurrencyCountsIfStale) :: IO ()
      -- Empty the UNLOGGED count table the way a Postgres crash recovery would.
      truncateCounts env =
        runM env $ do
          schema <- getSchema
          void $ execStatement ("DELETE FROM " <> arbiterConcurrencyTable schema) []
      -- Seed the declpolicy default limit and clear any override.
      seed env (lim :: Int) =
        runM env $ do
          schema <- getSchema
          traverse_
            (\statement -> void (execStatement statement []))
            (seedConcurrencyPolicySQL schema "declpolicy" (fromIntegral lim))
      corrupt env key count =
        runM env $ do
          schema <- getSchema
          void $
            execStatement
              ("UPDATE " <> arbiterConcurrencyTable schema <> " SET in_flight = " <> tshow count <> " WHERE concurrency_key = ?")
              [pval CText key]
      -- Mark a grouped job as already failed.
      markAttempted env key =
        runM env $ do
          schema <- getSchema
          void $
            execStatement
              ( "UPDATE "
                  <> jobQueueTable schema concurrencyTable
                  <> " SET attempts = 1 WHERE concurrency_key = ? AND group_key IS NOT NULL"
              )
              [pval CText key]
      deleteRow env key =
        runM env $ do
          schema <- getSchema
          void $
            execStatement
              ("DELETE FROM " <> arbiterConcurrencyTable schema <> " WHERE concurrency_key = ?")
              [pval CText key]
      inFlight env key =
        runM env $ do
          schema <- getSchema
          rows <-
            execQuery
              ("SELECT in_flight FROM " <> arbiterConcurrencyTable schema <> " WHERE concurrency_key = ?")
              [pval CText key]
              (col "in_flight" CInt4)
          pure (listToMaybe rows :: Maybe Int32)
      -- Backdate every job's visibility. Claimed jobs time out and become reclaimable.
      timeOut env secs = runM env $ do
        schema <- getSchema
        void $
          execStatement
            ( "UPDATE "
                <> jobQueueTable schema concurrencyTable
                <> " SET not_visible_until = not_visible_until - "
                <> tshow secs
                <> " * interval '1 second'"
            )
            []

  it "admits up to the policy limit and blocks the rest" $ \env -> do
    seed env 3
    enqueue env (replicate 5 (job "cap" "a"))
    first <- claimAs env
    length first `shouldBe` 3
    stats <- runM env (Admin.getQueueStats (type CLPayload))
    Admin.inFlightJobs stats `shouldBe` 3
    Admin.readyJobs stats `shouldBe` 0
    Admin.blockedJobs stats `shouldBe` 2
    again <- claimAs env
    length again `shouldBe` 0

  it "counts a visible row still stamped by its claim as ready, not blocked by its own full key" $ \env -> do
    seed env 1
    enqueue env (replicate 2 (job "cap" "a"))
    first <- claimAs env
    length first `shouldBe` 1
    timeOut env 120
    stats <- runM env (Admin.getQueueStats (type CLPayload))
    Admin.readyJobs stats `shouldBe` 1
    Admin.blockedJobs stats `shouldBe` 1

  it "a policy with no seeded row runs uncapped (fail open)" $ \env -> do
    -- Claim well above any seeded limit.
    enqueue env (replicate 20 (job "unseeded" "a"))
    claimed <- claimAs env
    length claimed `shouldBe` 20

  it "caps by a payload's declared policy (no manual key)" $ \env -> do
    seed env 2
    enqueue env (replicate 5 (job "declpolicy" "tx"))
    first <- claimAs env
    length first `shouldBe` 2
    inFlight env (fullKey "declpolicy" "tx") `shouldReturn` Just 2

  it "the registry collects the declared policy for migration seeding" $ \_ ->
    registryConcurrencyPolicies (CLReg "arbiter")
      `shouldBe` Set.fromList
        [ ConcurrencyPolicy "declpolicy" 2
        , ConcurrencyPolicy "mx" 1
        , ConcurrencyPolicy "my" 2
        , ConcurrencyPolicy "mz" 3
        , ConcurrencyPolicy "gpolicy" 2
        ]

  it "the registry unions declared policies across all payloads" $ \_ ->
    -- Two payloads, six policies.
    registryConcurrencyPolicies CLReg2
      `shouldBe` Set.fromList
        [ ConcurrencyPolicy "declpolicy" 2
        , ConcurrencyPolicy "mx" 1
        , ConcurrencyPolicy "my" 2
        , ConcurrencyPolicy "mz" 3
        , ConcurrencyPolicy "gpolicy" 2
        , ConcurrencyPolicy "declpolicy2" 5
        ]

  it "concurrencyPolicy floors a non-positive limit at 1 (the policies table requires a positive default)" $ \_ -> do
    cpLimit (concurrencyPolicy "p" 0) `shouldBe` 1
    cpLimit (concurrencyPolicy "p" (-5)) `shouldBe` 1

  it "chooseWhen collects both concurrency branches and runs the chosen one" $ \_ -> do
    let policyA = concurrencyPolicy "ca" 1
        policyB = concurrencyPolicy "cb" 2
        sel :: ConcurrencyFor Bool
        sel = chooseWhen id (concurrencyBy policyA (const "x")) (concurrencyBy policyB (const "y"))
    Set.toList (collectPolicies sel) `shouldMatchList` [policyA, policyB]
    (ckPrefix <$> runSelector True sel) `shouldBe` Just "ca"
    (ckPrefix <$> runSelector False sel) `shouldBe` Just "cb"

  it "frees a slot on ack" $ \env -> do
    seed env 3
    enqueue env (replicate 5 (job "freeack" "a"))
    claimed <- claimAs env
    length claimed `shouldBe` 3
    ackAll env (take 1 claimed)
    refilled <- claimAs env
    length refilled `shouldBe` 1

  it "frees a slot when a job goes back for retry" $ \env -> do
    seed env 3
    enqueue env (replicate 5 (job "freeretry" "a"))
    claimed <- claimAs env
    length claimed `shouldBe` 3
    retryAll env (take 2 claimed)
    refilled <- claimAs env
    length refilled `shouldBe` 2

  it "frees a slot on release" $ \env -> do
    seed env 3
    enqueue env (replicate 5 (job "freerelease" "a"))
    claimed <- claimAs env
    length claimed `shouldBe` 3
    releaseAll env (take 2 claimed)
    refilled <- claimAs env
    length refilled `shouldBe` 2

  it "reclaims a timed-out job without exceeding the limit" $ \env -> do
    seed env 3
    enqueue env (replicate 5 (job "reclaim" "a"))
    claimed <- claimAs env
    length claimed `shouldBe` 3
    timeOut env 120
    reclaimed <- claimAs env
    length reclaimed `shouldBe` 3

  it "keeps separate keys under one policy independent" $ \env -> do
    seed env 2
    enqueue env (replicate 5 (job "iso" "x") <> replicate 5 (job "iso" "y"))
    claimed <- claimAs env
    length claimed `shouldBe` 4

  it "a re-run seed refreshes a policy's declared default" $ \env -> do
    seed env 1
    seed env 3
    enqueue env (replicate 5 (job "reseed" "a"))
    claimed <- claimAs env
    length claimed `shouldBe` 3

  it "a policy override lowers the cap live" $ \env -> do
    seed env 3
    enqueue env (replicate 5 (job "ovlo" "a"))
    overridePolicy env (Just 1)
    claimed <- claimAs env
    length claimed `shouldBe` 1

  it "a policy override raises the cap live, across every key under the prefix" $ \env -> do
    seed env 2
    enqueue env (replicate 6 (job "ovhi" "x") <> replicate 6 (job "ovhi" "y"))
    overridePolicy env (Just 5)
    claimed <- claimAs env
    -- Both keys under the policy admit up to 5.
    length claimed `shouldBe` 10

  it "an override of 0 pauses the policy until cleared" $ \env -> do
    seed env 3
    enqueue env (replicate 3 (job "pause" "a"))
    overridePolicy env (Just 0)
    paused <- claimAs env
    length paused `shouldBe` 0
    overridePolicy env Nothing
    resumed <- claimAs env
    length resumed `shouldBe` 3

  it "an empty policy patch leaves the override unchanged, an explicit null clears it" $ \env -> do
    seed env 3
    enqueue env (replicate 6 (job "patch" "a"))
    overridePolicy env (Just 1)
    void
      ( runM env (Admin.updateConcurrencyPolicyOverrides "declpolicy" ConcurrencyPolicyUpdate {patchLimit = Nothing})
          :: IO Int64
      )
    claimed <- claimAs env
    length claimed `shouldBe` 1
    overridePolicy env Nothing
    more <- claimAs env
    length more `shouldBe` 2

  it "setConcurrencyLimit overrides the declared limit until clearConcurrencyLimit" $ \env -> do
    seed env 3
    enqueue env (replicate 6 (job "setlimit" "a"))
    runM env (HL.setConcurrencyLimit (concurrencyPolicy "declpolicy" 1)) `shouldReturn` 1
    lowered <- claimAs env
    length lowered `shouldBe` 1
    runM env (HL.clearConcurrencyLimit (concurrencyPolicy "declpolicy" 1)) `shouldReturn` 1
    restored <- claimAs env
    length restored `shouldBe` 2

  it "globalConcurrency caps every payload on one key" $ \env -> do
    runM env $ do
      schema <- getSchema
      traverse_ (\statement -> void (execStatement statement [])) (seedConcurrencyPolicySQL schema "gpolicy" 2)
    enqueue env (replicate 3 (job "global" "a") <> replicate 3 (job "global" "b"))
    claimed <- claimAs env
    length claimed `shouldBe` 2
    inFlight env "gpolicy:all" `shouldReturn` Just 2

  it "in_flight tracks claims and acks" $ \env -> do
    seed env 4
    enqueue env (replicate 4 (job "track" "a"))
    claimed <- claimAs env
    length claimed `shouldBe` 4
    inFlight env (fullKey "track" "a") `shouldReturn` Just 4
    ackAll env (take 3 claimed)
    inFlight env (fullKey "track" "a") `shouldReturn` Just 1

  it "deleting an unclaimed keyed job leaves in_flight alone" $ \env -> do
    seed env 1
    enqueue env [job "delkey" "a"]
    claimed <- claimAs env
    length claimed `shouldBe` 1
    waiting <- runM env (mapMaybe insertedJob <$> HL.insertJobsBatch [job "delkey" "a"]) :: IO [JobRead CLPayload]
    runM env (HL.cancelJobsBatch @CLPayload (map primaryKey waiting)) `shouldReturn` 1
    inFlight env (fullKey "delkey" "a") `shouldReturn` Just 1
    -- One statement deletes a claimed and an unclaimed row of the key.
    Right (root NE.:| _) <-
      runM env (HL.insertJobTree (job "delroot" "r" <~~ (job "delkey" "a" NE.:| [job "delkey" "a"])))
    seed env 2
    more <- claimAs env
    length more `shouldBe` 1
    inFlight env (fullKey "delkey" "a") `shouldReturn` Just 2
    void $ runM env (HL.cancelJobCascade @CLPayload (primaryKey root))
    inFlight env (fullKey "delkey" "a") `shouldReturn` Just 1

  it "a dedup replace onto a busy key keeps that key's in_flight" $ \env -> do
    seed env 2
    enqueue env [job "movebusy" "busy"]
    claimed <- claimAs env
    length claimed `shouldBe` 1
    let mover suffix = setDedupKey (Just (ReplaceDuplicate "busymove")) $ job "movebusy" suffix
    enqueue env [mover "idle"]
    enqueue env [mover "busy"]
    inFlight env (fullKey "movebusy" "busy") `shouldReturn` Just 1

  it "floors in_flight at zero when a decrement would underflow a drifted count" $ \env -> do
    -- Drift can leave a count row below its live claimed jobs. Acking one clamps
    -- the count at 0.
    seed env 3
    enqueue env [job "floor" "a"]
    claimed <- claimAs env
    length claimed `shouldBe` 1
    -- One claimed job. Force the count to read 0.
    corrupt env (fullKey "floor" "a") 0
    ackAll env claimed
    inFlight env (fullKey "floor" "a") `shouldReturn` Just 0

  it "prunes drained key rows" $ \env -> do
    seed env 3
    enqueue env (replicate 2 (job "drain" "x") <> replicate 2 (job "drain" "y"))
    claimAs env >>= ackAll env
    prune env `shouldReturn` 2
    inFlight env (fullKey "drain" "x") `shouldReturn` Nothing
    inFlight env (fullKey "drain" "y") `shouldReturn` Nothing

  it "prune skips a key held by an open enqueue transaction and the job still runs" $ \env -> do
    seed env 2
    enqueue env [job "skip" "a"]
    claimAs env >>= ackAll env
    inFlight env (fullKey "skip" "a") `shouldReturn` Just 0
    entered <- newEmptyMVar
    release <- newEmptyMVar
    enqueuer <- async $ runM env $ withDbTransaction $ do
      _ <- mapMaybe insertedJob <$> HL.insertJobsBatch [job "skip" "a"] :: m [JobRead CLPayload]
      liftIO $ putMVar entered ()
      liftIO $ takeMVar release
    takeMVar entered
    -- The open enqueue holds the key's shared advisory lock. Prune returns without it.
    pruned <- timeout pruneTimeoutMicros (prune env)
    pruned `shouldBe` Just 0
    inFlight env (fullKey "skip" "a") `shouldReturn` Just 0
    putMVar release ()
    wait enqueuer
    claimed <- claimAs env
    length claimed `shouldBe` 1
    ackAll env claimed
    prune env `shouldReturn` 1
    inFlight env (fullKey "skip" "a") `shouldReturn` Nothing

  it "prune racing a multi-statement descending-key enqueue transaction does not deadlock" $ \env -> do
    seed env 2
    enqueue env [job "dk" "a", job "dk" "b"]
    claimAs env >>= ackAll env
    entered <- newEmptyMVar
    pruneDone <- newEmptyMVar
    enqueuer <- async $ runM env $ withDbTransaction $ do
      _ <- mapMaybe insertedJob <$> HL.insertJobsBatch [job "dk" "b"] :: m [JobRead CLPayload]
      liftIO $ putMVar entered ()
      liftIO $ takeMVar pruneDone
      _ <- mapMaybe insertedJob <$> HL.insertJobsBatch [job "dk" "a"] :: m [JobRead CLPayload]
      pure ()
    takeMVar entered
    -- Prune sees both keys dead. It takes a and skips the held b.
    pruned <- timeout pruneTimeoutMicros (prune env)
    pruned `shouldBe` Just 1
    inFlight env (fullKey "dk" "a") `shouldReturn` Nothing
    putMVar pruneDone ()
    wait enqueuer
    -- The second insert reseeds the pruned key. Both jobs stay claimable.
    claimed <- claimAs env
    length claimed `shouldBe` 2

  it "preserves the concurrency cap through a DLQ round-trip" $ \env -> do
    seed env 1
    enqueue env [job "dlq" "a"]
    claimed <- claimAs env
    runM env (traverse_ (void . HL.moveToDLQ "boom") claimed)
    dlqs <- runM env (Admin.listDLQJobs (type CLPayload) 10 0)
    runM
      env
      (traverse_ (\dlqJob -> void (Admin.retryFromDLQ (DLQ.dlqPrimaryKey dlqJob) :: m (Maybe (JobRead CLPayload)))) dlqs)
    reclaimed <- claimAs env
    length reclaimed `shouldBe` 1
    inFlight env (fullKey "dlq" "a") `shouldReturn` Just 1

  it "a DLQ retry that re-suspends a lapsed rollup leaves the key free for its child" $ \env -> do
    seed env 1
    void (runM env (HL.insertJobTree (job "resus" "a" <~~ (job "resus" "a" NE.:| []))))
    children <- claimAs env
    runM env (traverse_ (void . HL.moveToDLQ "boom") children)
    parents <- claimAs env
    length parents `shouldBe` 1
    timeOut env 120
    dlqs <- runM env (Admin.listDLQJobs (type CLPayload) 10 0)
    runM
      env
      (traverse_ (\dlqJob -> void (Admin.retryFromDLQ (DLQ.dlqPrimaryKey dlqJob) :: m (Maybe (JobRead CLPayload)))) dlqs)
    reconcile env
    retried <- claimAs env
    map payload retried `shouldBe` map payload children

  it "suspending a job whose lease lapsed frees its key" $ \env -> do
    seed env 1
    enqueue env [job "susp" "a", job "susp" "a"]
    [held] <- claimAs env
    timeOut env 120
    void (runM env (HL.suspendJob @CLPayload (primaryKey held)) :: IO Int64)
    reconcile env
    others <- claimAs env
    map primaryKey others `shouldNotContain` [primaryKey held]
    length others `shouldBe` 1

  it "a claim that voids a lapsed sibling frees its key once" $ \env -> do
    seed env 5
    enqueue env [setMaxAttempts (Just 1) (groupedJob "g-void" "void" "a")]
    stale <- claimAs env
    length stale `shouldBe` 1
    timeOut env 120
    enqueue env [groupedJob "g-void" "void" "b", groupedJob "g-void" "void" "b"]
    for_ [1, 2 :: Int] $ \_ -> do
      next <- claimAs env
      length next `shouldBe` 1
      inFlight env (fullKey "void" "a") `shouldReturn` Just 0
      inFlight env (fullKey "void" "b") `shouldReturn` Just 1
      left <- traverse (rowOf env) stale
      map (fmap claimedBy) left `shouldBe` map (const (Just Nothing)) stale
      map (fmap claimSeq) left `shouldBe` map (Just . (+ 1) . claimSeq) stale
      ackAll env next

  it "a claim that voids a lapsed sibling never waits on its key" $ \env -> do
    seed env 5
    enqueue env [setMaxAttempts (Just 1) (groupedJob "g-busy" "busy" "a")]
    stale <- claimAs env
    timeOut env 120
    enqueue env [groupedJob "g-busy" "busy" "b"]
    held <- newEmptyMVar
    release <- newEmptyMVar
    holding <- async . runM env . withDbTransaction $ do
      schema <- getSchema
      void $
        execStatement
          ("UPDATE " <> arbiterConcurrencyTable schema <> " SET in_flight = in_flight WHERE concurrency_key = ?")
          [pval CText (fullKey "busy" "a")]
      liftIO (putMVar held () >> takeMVar release)
    takeMVar held
    next <- timeout 10_000_000 (claimAs env)
    putMVar release ()
    wait holding
    fmap length next `shouldBe` Just 1
    inFlight env (fullKey "busy" "a") `shouldReturn` Just 1
    -- The old holder reads the moved token back. Its extension is still refused.
    reread <- traverse (rowOf env) stale
    map (fmap claimSeq) reread `shouldBe` map (Just . (+ 1) . claimSeq) stale
    for_ reread . traverse_ $ \row -> do
      claimedBy row `shouldBe` Just wid
      runM env (HL.setVisibilityTimeout 60 row) `shouldReturn` 0
      runM env (HL.setVisibilityTimeoutBatch 60 [row]) `shouldReturn` [HL.VisibilityUnchanged (primaryKey row)]

  it "pausing the children of a parent frees the keys of lapsed leases" $ \env -> do
    seed env 1
    Right (root NE.:| _) <-
      runM env (HL.insertJobTree (job "pause" "p" <~~ (job "pausekid" "a" NE.:| [job "pausekid" "a"])))
    _ <- claimAs env
    timeOut env 120
    void (runM env (HL.pauseChildren @CLPayload (primaryKey root)) :: IO Int64)
    reconcile env
    inFlight env (fullKey "pausekid" "a") `shouldReturn` Just 0

  it "reconcile repairs a drifted in_flight count" $ \env -> do
    seed env 5
    enqueue env (replicate 3 (job "recon" "a"))
    claimed <- claimAs env
    length claimed `shouldBe` 3
    corrupt env (fullKey "recon" "a") 99
    inFlight env (fullKey "recon" "a") `shouldReturn` Just 99
    reconcile env
    inFlight env (fullKey "recon" "a") `shouldReturn` Just 3

  it "reconcile does not crash on a drained-but-unpruned key" $ \env -> do
    seed env 3
    enqueue env (replicate 2 (job "draincon" "a"))
    claimed <- claimAs env
    length claimed `shouldBe` 2
    -- Ack deletes the jobs. The count row drains and stays unpruned.
    ackAll env claimed
    -- Reconcile repairs a key with no live jobs.
    reconcile env
    inFlight env (fullKey "draincon" "a") `shouldReturn` Just 0

  it "reconcile recreates a missing count row from live jobs" $ \env -> do
    seed env 5
    enqueue env (replicate 3 (job "reconm" "a"))
    claimed <- claimAs env
    length claimed `shouldBe` 3
    deleteRow env (fullKey "reconm" "a")
    inFlight env (fullKey "reconm" "a") `shouldReturn` Nothing
    reconcile env
    inFlight env (fullKey "reconm" "a") `shouldReturn` Just 3

  it "reconcile against an in-flight claim does not overwrite the count below the truth" $ \env -> do
    -- Reconcile runs while the second job is claimed in an open transaction. It counts that job.
    seed env 5
    enqueue env [job "recrace" "a"]
    firstClaim <- claimAs env
    length firstClaim `shouldBe` 1
    enqueue env [job "recrace" "a"]
    claimed <- newEmptyMVar
    release <- newEmptyMVar
    claimer <- async $ runM env $ withDbTransaction $ do
      claimedJobs <- HL.claimNextVisibleJobsAs (type CLPayload) 100 60 wid :: m [JobRead CLPayload]
      liftIO $ putMVar claimed (length claimedJobs)
      liftIO $ takeMVar release
    takeMVar claimed `shouldReturn` 1
    reconciler <- async (reconcile env)
    threadDelay reconcileWaitMicros
    putMVar release ()
    wait claimer
    wait reconciler
    inFlight env (fullKey "recrace" "a") `shouldReturn` Just 2

  it "reconcile does not overwrite a claim on a key seeded after its lock pass" $ \env -> do
    -- The key is born between the lock pass and the recount. The recount leaves
    -- it to its triggers.
    seed env 5
    lockTaken <- newEmptyMVar
    resume <- newEmptyMVar
    reconciler <- async $ runM env $ withDbTransaction $ do
      schema <- getSchema
      held <- MA.executeQuery (Tmpl.lockConcurrencyCountsSQL schema)
      liftIO $ putMVar lockTaken ()
      liftIO $ takeMVar resume
      void $
        MA.executeQuery
          (Tmpl.reconcileConcurrencyCountsSQL schema [concurrencyTable] held)
    takeMVar lockTaken
    enqueue env [job "lateseed" "a"]
    claimed <- newEmptyMVar
    release <- newEmptyMVar
    claimer <- async $ runM env $ withDbTransaction $ do
      claimedJobs <- HL.claimNextVisibleJobsAs (type CLPayload) 100 60 wid :: m [JobRead CLPayload]
      liftIO $ putMVar claimed (length claimedJobs)
      liftIO $ takeMVar release
    takeMVar claimed `shouldReturn` 1
    putMVar resume ()
    threadDelay reconcileWaitMicros
    putMVar release ()
    wait claimer
    wait reconciler
    inFlight env (fullKey "lateseed" "a") `shouldReturn` Just 1

  it "a stale rebuild restores counts a crash truncated, so keyed jobs stay claimable" $ \env -> do
    seed env 2
    enqueue env (replicate 4 (job "stale" "a"))
    claimed <- claimAs env
    length claimed `shouldBe` 2
    -- A crash truncates the UNLOGGED count table. Keyed jobs are now unclaimable.
    truncateCounts env
    inFlight env (fullKey "stale" "a") `shouldReturn` Nothing
    blocked <- claimAs env
    length blocked `shouldBe` 0
    -- The startup stale rebuild repopulates the count from the live claimed jobs.
    reconcileIfStale env
    inFlight env (fullKey "stale" "a") `shouldReturn` Just 2

  it "a stale rebuild still fires when a post-crash enqueue re-seeds one key" $ \env -> do
    seed env 2
    enqueue env (replicate 4 (job "stale" "a"))
    claimed <- claimAs env
    length claimed `shouldBe` 2
    truncateCounts env
    -- A fresh enqueue seeds its own count row. The truncation is still detected.
    enqueue env [job "stale" "b"]
    reconcileIfStale env
    inFlight env (fullKey "stale" "a") `shouldReturn` Just 2

  it "a stale rebuild still fires when a post-crash enqueue re-seeds a held key" $ \env -> do
    seed env 2
    enqueue env (replicate 2 (job "stale" "a"))
    length <$> claimAs env `shouldReturn` 2
    truncateCounts env
    enqueue env (replicate 2 (job "stale" "a"))
    inFlight env (fullKey "stale" "a") `shouldReturn` Just 0
    reconcileIfStale env
    inFlight env (fullKey "stale" "a") `shouldReturn` Just 2
    length <$> claimAs env `shouldReturn` 0

  it "a stale rebuild is a no-op on a healthy count table (does not clobber drift it should not touch)" $ \env -> do
    seed env 5
    enqueue env (replicate 3 (job "healthy" "a"))
    claimed <- claimAs env
    length claimed `shouldBe` 3
    -- The table is non-empty. The stale check skips the full reconcile.
    corrupt env (fullKey "healthy" "a") 99
    reconcileIfStale env
    inFlight env (fullKey "healthy" "a") `shouldReturn` Just 99

  it "moves the count row when a dedup replace changes the concurrency key" $ \env -> do
    seed env 1
    let mkJob suffix = setDedupKey (Just (ReplaceDuplicate "movekey")) $ job "ck" suffix
    enqueue env [mkJob "old"]
    enqueue env [mkJob "new"]
    inFlight env (fullKey "ck" "old") `shouldReturn` Just 0
    claimed <- claimAs env
    length claimed `shouldBe` 1
    inFlight env (fullKey "ck" "new") `shouldReturn` Just 1
    void (prune env)
    inFlight env (fullKey "ck" "old") `shouldReturn` Nothing

  it "caps across groups sharing one key" $ \env -> do
    seed env 2
    enqueue env [groupedJob ("g-" <> tshow index) "shared" "c" | index <- [1 .. 5]]
    claimed <- claimAs env
    length claimed `shouldBe` 2

  it "stalls a concurrency-blocked grouped head over a free-key sibling in batched mode" $ \env -> do
    -- With the head's key at its cap, a batched claim defers the whole group.
    seed env 1
    enqueue env [job "bh" "head"]
    filled <- claimAs env
    length filled `shouldBe` 1
    enqueue env [groupedJob "bgrp" "bh" "head", groupedJob "bgrp" "bh" "sib"]
    stalled <- runM env (HL.claimNextVisibleJobsBatched (type CLPayload) 5 100 60)
    concatMap NE.toList stalled `shouldSatisfy` null

  it "concurrent claimers never exceed the limit, and the key fills to the cap" $ \env -> do
    seed env 5
    enqueue env (replicate 40 (job "race" "a"))
    results <- mapConcurrently (const (claimAs env)) [1 .. 8 :: Int]
    let total = sum (map length results)
    -- At least one claimer makes progress. None pushes the key over the cap.
    total `shouldSatisfy` (\count -> count >= 1 && count <= 5)
    -- An uncontended follow-up fills the key to the cap. The contended total is
    -- not deterministic.
    more <- claimAs env
    (total + length more) `shouldBe` 5
    inFlight env (fullKey "race" "a") `shouldReturn` Just 5

  it "concurrent claimers across many keys never exceed any cap" $ \env -> do
    -- Many distinct keys at once.
    seed env 2
    let keys = [tshow index | index <- [1 .. 12]]
    enqueue env (concat [replicate 6 (job "declpolicy" suffix) | suffix <- keys])
    _ <- mapConcurrently (const (claimAs env)) [1 .. 8 :: Int]
    overCap <- runM env $ do
      schema <- getSchema
      execQuery
        ( "SELECT concurrency_key FROM "
            <> jobQueueTable schema concurrencyTable
            <> " WHERE concurrency_key IS NOT NULL GROUP BY concurrency_key"
            <> " HAVING count(*) FILTER (WHERE claimed_by IS NOT NULL) > 2"
        )
        []
        (col "concurrency_key" CText)
    (overCap :: [Text]) `shouldBe` []
    -- An uncontended drain fills every key to the cap.
    void (drainWith (claimAs env))
    traverse_ (\suffix -> inFlight env (fullKey "declpolicy" suffix) `shouldReturn` Just 2) keys

  it "a full concurrency key does not starve admissible ungrouped jobs behind it" $ \env -> do
    -- Fill the hot key to its cap, then flood it past the bounded candidate window.
    -- The cold job on another key still claims.
    seed env 2
    enqueue env (replicate 150 (job "declpolicy" "hot"))
    filled <- claimAs env
    length filled `shouldBe` 2
    enqueue env [job "declpolicy" "cold"]
    _ <- claimAs env
    inFlight env (fullKey "declpolicy" "cold") `shouldReturn` Just 1

  it "a full concurrency key does not starve admissible grouped jobs behind it" $ \env -> do
    -- Each blocked group takes a slot in the bounded window. A flood of groups on
    -- one full key leaves room for a cold group behind them.
    seed env 2
    enqueue env [groupedJob ("hotg-" <> tshow index) "declpolicy" "ghot" | index <- [1 .. 150]]
    filled <- claimAs env
    length filled `shouldBe` 2
    enqueue env [groupedJob "coldg" "declpolicy" "gcold"]
    _ <- claimAs env
    inFlight env (fullKey "declpolicy" "gcold") `shouldReturn` Just 1

  for_ [False, True] $ \due ->
    it ("finds an admissible group beyond a capacity-one candidate window (" <> (if due then "due" else "ready") <> ")") $ \env -> do
      seed env 2
      enqueue env (replicate 2 (job "declpolicy" "window-hot"))
      filled <- claimAs env
      length filled `shouldBe` 2
      enqueue env [groupedJob ("window-" <> tshow index) "declpolicy" "window-hot" | index <- [1 .. 12]]
      enqueue env [groupedJob "window-cold" "declpolicy" "window-cold"]
      when due $ runM env $ do
        schema <- getSchema
        void $
          execStatement
            ( "UPDATE "
                <> jobQueueTable schema concurrencyTable
                <> " SET not_visible_until = NOW() - interval '1 second' WHERE group_key IS NOT NULL"
            )
            []
      claimed <- runM env (HL.claimNextVisibleJobsAs (type CLPayload) 1 60 wid)
      map payload claimed `shouldBe` [CLPayload "declpolicy:window-cold"]

  it "gates a group on the row it would claim" $ \env -> do
    -- A failed job keeps the head of its group's line. The head gate judges that
    -- row. Here the fresh low-id sibling sits on a full key.
    seed env 1
    enqueue env [job "declpolicy" "gfresh"]
    filled <- claimAs env
    length filled `shouldBe` 1
    enqueue env [groupedJob "rg" "declpolicy" "gfresh"]
    enqueue env [groupedJob "rg" "declpolicy" "gretry"]
    markAttempted env (fullKey "declpolicy" "gretry")
    _ <- claimAs env
    inFlight env (fullKey "declpolicy" "gretry") `shouldReturn` Just 1

  it "gives a key's last slot to a group's retrying job over a more urgent sibling" $ \env -> do
    seed env 2
    enqueue env [job "declpolicy" "shared"]
    filled <- claimAs env
    length filled `shouldBe` 1
    Inserted _urgent <- runM env (HL.insertJob (setPriority 0 (groupedJob "sg" "declpolicy" "shared")))
    Inserted retrying <- runM env (HL.insertJob (setPriority 2 (groupedJob "sg" "declpolicy" "shared")))
    runM env $ do
      schema <- getSchema
      void $
        execStatement
          ("UPDATE " <> jobQueueTable schema concurrencyTable <> " SET attempts = 1 WHERE id = ?")
          [pval CInt8 (jobKey retrying)]
    claimed <- runM env (HL.claimNextVisibleJobsBatched (type CLPayload) 2 100 60)
    map primaryKey (concatMap NE.toList claimed) `shouldBe` [primaryKey retrying]

  it "stalls a group behind its retrying job's full key at any batch size" $ \env -> do
    seed env 1
    enqueue env [job "declpolicy" "bhot"]
    filled <- claimAs env
    length filled `shouldBe` 1
    enqueue env [setPriority 0 (groupedJob "bg" "declpolicy" "bfree")]
    enqueue env [setPriority 2 (groupedJob "bg" "declpolicy" "bhot")]
    markAttempted env (fullKey "declpolicy" "bhot")
    for_ [1, 2, 5] $ \size -> do
      claimed <- runM env (HL.claimNextVisibleJobsBatched (type CLPayload) size 100 60)
      map payload (concatMap NE.toList claimed) `shouldBe` []
    claimAs env `shouldReturn` []

  it "gives a key's last slot to a group's batch ahead of a later ungrouped job" $ \env -> do
    seed env 2
    enqueue env [job "declpolicy" "slot"]
    filled <- claimAs env
    length filled `shouldBe` 1
    Inserted first <- runM env (HL.insertJob (setPriority 0 (groupedJob "og" "declpolicy" "ofree")))
    Inserted second <- runM env (HL.insertJob (setPriority 5 (groupedJob "og" "declpolicy" "slot")))
    Inserted _later <- runM env (HL.insertJob (setPriority 1 (job "declpolicy" "slot")))
    claimed <- runM env (HL.claimNextVisibleJobsBatched (type CLPayload) 2 100 60)
    Set.fromList (map primaryKey (concatMap NE.toList claimed))
      `shouldBe` Set.fromList [primaryKey first, primaryKey second]
