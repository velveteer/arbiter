{-# LANGUAGE DeriveAnyClass #-}
{-# LANGUAGE OverloadedStrings #-}

-- | Backend-parameterized integration tests for per-job rate limiting. Each
-- backend supplies a runner over the shared 'RLReg' registry.
module Arbiter.Test.RateLimit
  ( RLPayload (..)
  , RLReg
  , rateLimitTable
  , setupRateLimitPolicy
  , rateLimitSpec
  ) where

import Arbiter.Core.Admin qualified as Admin
import Arbiter.Core.Codec (Col (CFloat8, CText), col)
import Arbiter.Core.Exceptions (InternalException (..))
import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.DLQ qualified as DLQ
import Arbiter.Core.Job.Insert (InsertResult (..))
import Arbiter.Core.Job.Schema (jobQueueTable)
import Arbiter.Core.Job.Types
  ( DedupKey (..)
  , JobRead
  , JobStatus (..)
  , JobWrite
  , attempts
  , claimSeq
  , defaultGroupedJob
  , defaultJob
  , jobRateLimitKey
  , payload
  , payloadKeys
  , primaryKey
  , setDedupKey
  , setPriority
  )
import Arbiter.Core.MonadArbiter (HasRegistry, getSchema, withDbTransaction)
import Arbiter.Core.QueuePayload (QueuePayload (..))
import Arbiter.Core.QueueRegistry (JobPayloadRegistry (..), Queue)
import Arbiter.Core.QueueRegistry.Seeds (registryRateLimitPolicies)
import Arbiter.Core.RateLimit.Schema
  ( arbiterRateLimitPoliciesTable
  , arbiterRateLimitsTable
  , upsertRateLimitPolicyRowSQL
  )
import Arbiter.Core.RateLimit.Spec
  ( RateLimitFor
  , RateLimitKey (..)
  , RateLimitPolicy (..)
  , chooseWhen
  , collectPolicies
  , limitBy
  , limitByCase
  , noLimit
  , tokenBucket
  )
import Arbiter.Core.RateLimit.Stats
  ( RateLimitBucketView (..)
  , RateLimitPolicyUpdate (..)
  , RateLimitPolicyView (..)
  )
import Arbiter.Core.Selector (runSelector)
import Control.Concurrent (threadDelay)
import Control.Exception (finally)
import Control.Monad (foldM_, void, when)
import Data.Aeson (FromJSON, ToJSON)
import Data.ByteString (ByteString)
import Data.Foldable (find, for_, traverse_)
import Data.List.NonEmpty qualified as NE
import Data.Maybe (fromMaybe, isJust, listToMaybe)
import Data.Set qualified as Set
import Data.Text (Text)
import Data.Text qualified as T
import GHC.Generics (Generic)
import Hedgehog (Gen, assert, check, evalIO, forAll, property, withTests, (===))
import Hedgehog.Gen qualified as Gen
import Hedgehog.Range qualified as Range
import Test.Hspec
import UnliftIO (liftIO)
import UnliftIO.Async (mapConcurrently, wait, withAsync)
import UnliftIO.MVar (newEmptyMVar, putMVar, takeMVar)
import UnliftIO.Timeout (timeout)

import Arbiter.Test.Ids (storedPayload)
import Arbiter.Test.Setup (drainWith, execQuery, execStatement, execute_, withConn)

-- | A payload with its rate-limit key suffix and a per-job token cost.
data RLPayload = RLPayload
  { rlSuffix :: Text
  -- ^ Suffix of the key under the @rl@ policy.
  , rlCost :: Double
  -- ^ Tokens the job spends when claimed.
  }
  deriving stock (Eq, Generic, Show)
  deriving anyclass (FromJSON, ToJSON)

-- | A one-queue registry over 'RLPayload'.
type RLReg schema = Registry schema '[Queue "arbiter_ratelimit_test" RLPayload]

-- 3 tokens, burst 3, refilling 3 every 2 seconds (1.5 tokens/sec).
rlPolicy :: RateLimitPolicy
rlPolicy = tokenBucket "rl" 3 2

rlKey :: Text -> RateLimitKey
rlKey suffix = RateLimitKey {rlkPrefix = "rl", rlkSuffix = suffix}

instance QueuePayload RLPayload where
  rateLimitFor = limitBy rlPolicy rlSuffix
  rateLimitCost = rlCost

-- | Table name for 'RLReg', shared across backends.
rateLimitTable :: Text
rateLimitTable = "arbiter_ratelimit_test"

-- | Upsert the registry's reflected policy rows into a schema.
setupRateLimitPolicy :: ByteString -> Text -> IO ()
setupRateLimitPolicy connStr schema = withConn connStr $ \conn ->
  traverse_
    (execute_ conn . upsertRateLimitPolicyRowSQL schema)
    (Set.toList (registryRateLimitPolicies (RLReg "arbiter")))

job :: Text -> JobWrite RLPayload
job suffix = defaultJob (RLPayload suffix 1)

costJob :: Text -> Double -> JobWrite RLPayload
costJob suffix cost = defaultJob (RLPayload suffix cost)

groupedJob :: Text -> Text -> JobWrite RLPayload
groupedJob groupKey suffix = defaultGroupedJob groupKey (RLPayload suffix 1)

-- | The rate-limit suite, run against any backend.
-- Build the schema with 'Arbiter.Test.Setup.setupOnce' and empty it before each test with 'Arbiter.Test.Setup.cleanupData'.
-- Seed the policies once with 'setupRateLimitPolicy'. 'Arbiter.Test.Setup.cleanupData' keeps them.
rateLimitSpec
  :: forall schema env m
   . (HasRegistry m (RLReg schema))
  => (forall a. env -> m a -> IO a)
  -> SpecWith env
rateLimitSpec runM = do
  let enqueue env jobs = void (runM env (HL.insertJobsBatch jobs) :: IO [InsertResult RLPayload])
      claim env = runM env (HL.claimNextVisibleJobs (type RLPayload) 100 60) :: IO [JobRead RLPayload]
      tshow = T.pack . show :: Int -> Text
      -- Delete every bucket, as the reaper's prune does to a full idle bucket.
      deleteBuckets env = runM env $ do
        schema <- getSchema
        void $ execStatement ("DELETE FROM " <> arbiterRateLimitsTable schema) []
      -- Run an action while an open transaction holds the new bucket of a key.
      whileSeeding :: env -> Text -> IO a -> IO a
      whileSeeding env suffix action = do
        seeded <- newEmptyMVar
        release <- newEmptyMVar
        let holder = runM env . withDbTransaction $ do
              void (HL.insertJob (job suffix))
              liftIO (putMVar seeded () >> takeMVar release)
        withAsync holder $ \holding -> do
          takeMVar seeded
          action `finally` (putMVar release () >> wait holding)
      -- Clear the queue and keep the buckets.
      deleteJobs env = runM env $ do
        schema <- getSchema
        void $ execStatement ("DELETE FROM " <> jobQueueTable schema rateLimitTable) []
      -- Fast-forward time by backdating every bucket and job timer. The job UPDATE
      -- fires the groups trigger, which recomputes in_flight_until.
      fastForward env secs = runM env $ do
        schema <- getSchema
        let backdate = " - " <> tshow secs <> " * interval '1 second'"
        void $
          execStatement
            ( "UPDATE "
                <> arbiterRateLimitsTable schema
                <> " SET last_refill = last_refill"
                <> backdate
            )
            []
        void $
          execStatement
            ( "UPDATE "
                <> jobQueueTable schema rateLimitTable
                <> " SET not_visible_until = not_visible_until"
                <> backdate
                <> ", throttled_until = throttled_until"
                <> backdate
            )
            []
      setOverride env maxTokens refillAmount =
        void $
          runM
            env
            ( Admin.updateRateLimitPolicyOverrides
                "rl"
                RateLimitPolicyUpdate
                  { patchMaxTokens = Just (Just maxTokens)
                  , patchRefillAmount = Just (Just refillAmount)
                  , patchIntervalSeconds = Nothing
                  }
            )
      clearOverride env =
        void $
          runM
            env
            ( Admin.updateRateLimitPolicyOverrides
                "rl"
                RateLimitPolicyUpdate
                  { patchMaxTokens = Just Nothing
                  , patchRefillAmount = Just Nothing
                  , patchIntervalSeconds = Just Nothing
                  }
            )
      -- Run an action with no refill. A denied job waits at least @interval@ seconds.
      withoutRefill env interval action =
        flip finally (clearOverride env) $ do
          void $
            runM
              env
              ( Admin.updateRateLimitPolicyOverrides
                  "rl"
                  RateLimitPolicyUpdate
                    { patchMaxTokens = Nothing
                    , patchRefillAmount = Just (Just 0)
                    , patchIntervalSeconds = Just (Just interval)
                    }
              )
          action

  it "admits up to the bucket size and defers the rest" $ \env -> do
    enqueue env (replicate 10 (job "burst"))
    kept <- claim env
    length kept `shouldBe` 3

  it "charges a key only for the jobs it admits" $ \env ->
    flip finally (clearOverride env) $ do
      setOverride env 3 0
      enqueue env [costJob "drained" 3, costJob "spare" 0]
      length <$> claim env `shouldReturn` 2
      Inserted _refused <- runM env (HL.insertJob (setPriority 0 (defaultGroupedJob "cut" (RLPayload "drained" 1))))
      Inserted _cut <- runM env (HL.insertJob (setPriority 0 (defaultGroupedJob "cut" (RLPayload "spare" 3))))
      Inserted later <- runM env (HL.insertJob (setPriority 1 (costJob "spare" 1)))
      claimed <- runM env (HL.claimNextVisibleJobsBatched (type RLPayload) 2 10 60)
      map primaryKey (concatMap NE.toList claimed) `shouldBe` [primaryKey later]

  it "defers a job whose wait is past the interval range" $ \env ->
    withoutRefill env 1e14 $ do
      enqueue env (replicate 4 (job "endless"))
      length <$> claim env `shouldReturn` 3
      claim env `shouldReturn` []

  it "keeps a separate bucket per key" $ \env -> do
    enqueue env (replicate 5 (job "iso-a") <> replicate 5 (job "iso-b"))
    kept <- claim env
    length kept `shouldBe` 6

  it "skips a throttled key's fresh jobs at claim time" $ \env ->
    withoutRefill env 3600 $ do
      enqueue env (replicate 10 (job "claimskip"))
      admitted <- claim env
      length admitted `shouldBe` 3
      -- A drained key's fresh jobs are deferred at claim.
      enqueue env (replicate 3 (job "claimskip"))
      stats <- runM env (Admin.getQueueStats (type RLPayload))
      Admin.readyJobs stats `shouldBe` 0
      Admin.blockedJobs stats `shouldBe` 3
      skipped <- claim env
      length skipped `shouldBe` 0

  for_ [(grouped, due) | grouped <- [False, True], due <- [False, True]] $ \(grouped, due) ->
    it
      ( "finds "
          <> (if grouped then "a group" else "a job")
          <> " behind a drained key's "
          <> (if due then "due" else "ready")
          <> " work"
      )
      $ \env ->
        withoutRefill env 3600 $ do
          let work name suffix = if grouped then groupedJob name suffix else job suffix
          enqueue env (replicate 3 (job "drained"))
          length <$> claim env `shouldReturn` 3
          enqueue env [work ("drained-" <> tshow index) "drained" | index <- [1 .. 12]]
          enqueue env [work "behind" "behind"]
          when due $ runM env $ do
            schema <- getSchema
            void $
              execStatement
                ( "UPDATE "
                    <> jobQueueTable schema rateLimitTable
                    <> " SET not_visible_until = NOW() - interval '1 day' + id * interval '1 millisecond' WHERE claimed_by IS NULL"
                )
                []
          claimed <- runM env (HL.claimNextVisibleJobs (type RLPayload) 1 60)
          map (rlSuffix . payload) claimed `shouldBe` ["behind"]

  it "does not move a bucket's refill time back in a transaction that began before it" $ \env -> do
    enqueue env (replicate 3 (job "late"))
    length <$> claim env `shouldReturn` 3
    -- The bucket as another transaction left it after this one began.
    runM env $ do
      schema <- getSchema
      void $
        execStatement
          ("UPDATE " <> arbiterRateLimitsTable schema <> " SET tokens = 0, last_refill = NOW() + interval '1 hour'")
          []
    let refillTimes = map lastRefill <$> runM env (Admin.listRateLimitBuckets "rl" 100 0)
    stored <- refillTimes
    void $ runM env (HL.addRateLimitTokens (rlKey "late") (-1000))
    refillTimes `shouldReturn` stored

  it "holds no job lock while it waits for a bucket that an open transaction seeds" $ \env -> do
    enqueue env [groupedJob "shared" "seeding"]
    deleteBuckets env
    seeded <- newEmptyMVar
    release <- newEmptyMVar
    let holder = runM env . withDbTransaction $ do
          void (HL.insertJob (job "seeding"))
          liftIO (putMVar seeded () >> takeMVar release)
          -- This insert needs the summary of the group that the claim chose.
          void (HL.insertJob (groupedJob "shared" "seeding"))
    withAsync holder $ \holding -> do
      takeMVar seeded
      withAsync (claim env) $ \claiming -> do
        threadDelay 300_000
        putMVar release ()
        wait holding
        length <$> wait claiming `shouldReturn` 0
    length <$> claim env `shouldReturn` 2

  it "returns claimed jobs while an open transaction seeds the bucket of another job" $ \env -> do
    enqueue env [job "held"]
    deleteBuckets env
    enqueue env [job "free"]
    whileSeeding env "held" $ do
      claimed <- timeout 3_000_000 (claim env)
      map (rlSuffix . payload) <$> claimed `shouldBe` Just ["free"]

  it "keeps the caller's transaction usable when a seed fails" $ \env -> do
    enqueue env [job "held"]
    deleteBuckets env
    whileSeeding env "held" . runM env . withDbTransaction $ do
      void (execQuery "SELECT set_config('lock_timeout', '200ms', TRUE) AS setting" [] (col "setting" CText))
      claimed <- HL.claimNextVisibleJobs (type RLPayload) 100 60
      liftIO (map (rlSuffix . payload) claimed `shouldBe` [])
      void (HL.insertJob (job "after"))

  it "seeds a missing bucket in the first claim with no other jobs" $ \env -> do
    enqueue env [job "unseeded"]
    deleteBuckets env
    enqueue env [job "seeded"]
    map (rlSuffix . payload) <$> claim env `shouldReturn` ["seeded"]
    claim env >>= (`shouldSatisfy` null)
    map (rlSuffix . payload) <$> claim env `shouldReturn` ["unseeded"]

  it "claims a skipped job once its key has a token" $ \env ->
    withoutRefill env 3600 $ do
      enqueue env (replicate 3 (job "topup"))
      length <$> claim env `shouldReturn` 3
      enqueue env [job "topup", groupedJob "topup" "topup"]
      claim env >>= (`shouldSatisfy` null)
      void (runM env (HL.addRateLimitTokens (rlKey "topup") 2))
      length <$> claim env `shouldReturn` 2

  it "moves the claim token when a defer parks a lapsed claim's row" $ \env ->
    withoutRefill env 3600 $ do
      enqueue env [job "defertoken"]
      [held] <- claim env
      enqueue env (replicate 2 (job "defertoken"))
      drained <- claim env
      length drained `shouldBe` 2
      void (runM env (HL.setVisibilityTimeout 0 held))
      parked <- claim env
      parked `shouldSatisfy` null
      runM env (HL.setVisibilityTimeoutBatch 120 [held])
        >>= (`shouldBe` [HL.JobReclaimed (primaryKey held) (claimSeq held) (claimSeq held + 1)])

  it "refills over time" $ \env -> do
    withoutRefill env 2 $ do
      enqueue env (replicate 3 (job "refill"))
      first <- claim env
      length first `shouldBe` 3
      enqueue env (replicate 3 (job "refill"))
      emptied <- claim env
      length emptied `shouldBe` 0
    fastForward env 3
    refilled <- claim env
    length refilled `shouldBe` 3

  it "refills at the policy rate, partially (not all-or-nothing)" $ \env ->
    -- The override refills 0.005 tokens/sec. Backdating last_refill by 300s accrues
    -- about 1.5 tokens, which admits exactly one cost-1 job. The 0.5-token margin
    -- absorbs 100s of real time.
    flip finally (clearOverride env) $ do
      setOverride env 3 0.01
      enqueue env (replicate 3 (job "refilldet"))
      drained <- claim env
      length drained `shouldBe` 3
      deleteJobs env
      fastForward env 300
      enqueue env (replicate 3 (job "refilldet"))
      refilled <- claim env
      length refilled `shouldBe` 1

  it "caps accrued refill at the bucket max" $ \env -> do
    -- Backdating 10s accrues 15 tokens. The bucket max caps it at 3.
    enqueue env (replicate 3 (job "refillcap"))
    _ <- claim env
    fastForward env 10
    enqueue env (replicate 5 (job "refillcap"))
    capped <- claim env
    length capped `shouldBe` 3

  it "gates grouped heads across groups sharing a key" $ \env -> do
    enqueue env [groupedJob ("grp-" <> tshow index) "g-shared" | index <- [1 .. 5]]
    kept <- claim env
    length kept `shouldBe` 3

  it "stalls a throttled group behind its head" $ \env -> do
    withoutRefill env 2 $ do
      enqueue env (replicate 3 (job "g-stall"))
      _ <- claim env
      enqueue env [groupedJob "stallgrp" "g-stall", groupedJob "stallgrp" "g-stall"]
      firstClaim <- claim env
      length firstClaim `shouldBe` 0
      stalled <- claim env
      length stalled `shouldBe` 0
    fastForward env 3
    resumed <- claim env
    length resumed `shouldBe` 1

  it "stalls a mixed-key group on its head" $ \env -> do
    withoutRefill env 2 $ do
      enqueue env (replicate 3 (job "mk-head"))
      _ <- claim env
      enqueue env [groupedJob "mixed" "mk-head", groupedJob "mixed" "mk-sib"]
      firstClaim <- claim env
      length firstClaim `shouldBe` 0
      stalled <- claim env
      length stalled `shouldBe` 0
    fastForward env 3
    resumed <- claim env
    case resumed of
      [resumedJob] -> rlSuffix (payload resumedJob) `shouldBe` "mk-head"
      _ -> expectationFailure ("expected exactly the head, got " <> show (length resumed))

  it "does not spend a grouped job's attempt when throttled" $ \env -> do
    withoutRefill env 2 $ do
      -- A throttled grouped job is deferred at claim with no attempt charged. It
      -- runs on its first attempt.
      enqueue env (replicate 3 (job "gb"))
      drained <- claim env
      length drained `shouldBe` 3
      enqueue env [groupedJob "gbgrp" "gb"]
      throttled <- claim env
      length throttled `shouldBe` 0
    fastForward env 3
    resumed <- claim env
    case resumed of
      [resumedJob] -> do
        rlSuffix (payload resumedJob) `shouldBe` "gb"
        attempts resumedJob `shouldBe` 1
      _ -> expectationFailure ("expected exactly the resumed head, got " <> show (length resumed))

  it "preserves group order in batched mode across mixed keys" $ \env -> do
    enqueue env [groupedJob "bgroup" "bk-head", groupedJob "bgroup" "bk-sib"]
    batches <- runM env (HL.claimNextVisibleJobsBatched (type RLPayload) 5 100 60)
    map (rlSuffix . payload) (concatMap NE.toList batches) `shouldBe` ["bk-head", "bk-sib"]

  it "stalls a throttled grouped head over a fresh-key sibling in batched mode" $ \env -> do
    withoutRefill env 2 $ do
      -- Drain the head's key. A batched claim of a mixed-key group defers the whole
      -- batch on its throttled head.
      enqueue env (replicate 3 (job "bh-head"))
      _ <- claim env
      enqueue env [groupedJob "bgrp" "bh-head", groupedJob "bgrp" "bh-sib"]
      stalled <- runM env (HL.claimNextVisibleJobsBatched (type RLPayload) 5 100 60)
      concatMap NE.toList stalled `shouldSatisfy` null
    fastForward env 3
    resumed <- runM env (HL.claimNextVisibleJobsBatched (type RLPayload) 5 100 60)
    map (rlSuffix . payload) (concatMap NE.toList resumed) `shouldBe` ["bh-head", "bh-sib"]

  it "keeps a retried head claimable ahead of a job with no tokens" $ \env ->
    withoutRefill env 3600 $ do
      enqueue env (replicate 3 (job "tail"))
      _ <- claim env
      enqueue env [groupedJob "tailgrp" "tail-head", groupedJob "tailgrp" "tail"]
      granted <- concatMap NE.toList <$> runM env (HL.claimNextVisibleJobsBatched (type RLPayload) 5 100 60)
      map (rlSuffix . payload) granted `shouldBe` ["tail-head"]
      traverse_ (runM env . HL.retryJobAfter 0 "retry") granted
      retried <- runM env (HL.claimNextVisibleJobsBatched (type RLPayload) 5 100 60)
      map (rlSuffix . payload) (concatMap NE.toList retried) `shouldBe` ["tail-head"]

  it "releases a group when its throttled job's key gets a token" $ \env ->
    withoutRefill env 3600 $ do
      -- One token left: the batch takes the head, and the second job waits for a token. The
      -- third job's own bucket is full.
      enqueue env (replicate 2 (job "tu"))
      _ <- claim env
      enqueue env [groupedJob "tugrp" "tu", groupedJob "tugrp" "tu", groupedJob "tugrp" "tu-free"]
      granted <- concatMap NE.toList <$> runM env (HL.claimNextVisibleJobsBatched (type RLPayload) 5 100 60)
      map (rlSuffix . payload) granted `shouldBe` ["tu"]
      _ <- runM env (HL.ackJobsBatch granted)
      throttled <- runM env (HL.claimNextVisibleJobsBatched (type RLPayload) 5 100 60)
      length throttled `shouldBe` 0
      void (runM env (HL.addRateLimitTokens (rlKey "tu") 1))
      resumed <- runM env (HL.claimNextVisibleJobsBatched (type RLPayload) 5 100 60)
      map (rlSuffix . payload) (concatMap NE.toList resumed) `shouldBe` ["tu", "tu-free"]

  it "re-seeds a missing bucket before admitting" $ \env -> do
    -- A policied key whose bucket was pruned is limited again.
    enqueue env (replicate 10 (job "reseed"))
    deleteBuckets env
    first <- claim env
    length first `shouldBe` 0
    second <- claim env
    length second `shouldBe` 3

  it "keeps a throttled head stalled after a granted batch-mate is acked" $ \env ->
    withoutRefill env 3600 $ do
      -- Drain the shared key to one token. A batch grants the head and throttles
      -- its sibling. Acking the granted head keeps the group's in-flight marker.
      enqueue env (replicate 2 (job "ov"))
      _ <- claim env
      enqueue env [groupedJob "ovgrp" "ov", groupedJob "ovgrp" "ov", groupedJob "ovgrp" "ov-free"]
      batches <- runM env (HL.claimNextVisibleJobsBatched (type RLPayload) 2 100 60)
      let granted = concatMap NE.toList batches
      map (rlSuffix . payload) granted `shouldBe` ["ov"]
      _ <- runM env (HL.ackJobsBatch granted)
      -- The fresh-key sibling is never handed out ahead of the throttled head.
      overtaken <- claim env
      map (rlSuffix . payload) overtaken `shouldSatisfy` notElem "ov-free"

  it "keeps a throttled survivor stalled when a sibling is dedup-moved to another group" $ \env ->
    withoutRefill env 3600 $ do
      -- Both grouped "ov" jobs throttle on a drained key. Dedup-replacing one of them
      -- into another group recomputes the old group's in-flight marker from the
      -- throttled survivor.
      enqueue env (replicate 3 (job "ov"))
      _ <- claim env
      let mover = setDedupKey (Just (ReplaceDuplicate "mover-key")) $ groupedJob "ovgrp" "ov"
      enqueue env [groupedJob "ovgrp" "ov", mover, groupedJob "ovgrp" "ov-free"]
      batches <- runM env (HL.claimNextVisibleJobsBatched (type RLPayload) 2 100 60)
      length (concatMap NE.toList batches) `shouldBe` 0
      enqueue env [setDedupKey (Just (ReplaceDuplicate "mover-key")) $ groupedJob "othergrp" "ov"]
      overtaken <- claim env
      map (rlSuffix . payload) overtaken `shouldSatisfy` notElem "ov-free"

  it "defers the over-budget jobs with a future wake" $ \env -> do
    withoutRefill env 2 $ do
      -- Five jobs share a key with bucket size 3. The claim admits 3 and parks the
      -- rest with a future wake.
      enqueue env (replicate 5 (job "throttlecb"))
      kept <- claim env
      length kept `shouldBe` 3
      again <- claim env
      length again `shouldBe` 0
    fastForward env 3
    woken <- claim env
    length woken `shouldBe` 2

  it "reports a throttle-deferred job as throttled status" $ \env ->
    withoutRefill env 3600 $ do
      enqueue env (replicate 5 (job "statuskey"))
      _ <- claim env
      throttled <- runM env (Admin.countJobsFiltered (type RLPayload) [Admin.FilterStatus Throttled])
      throttled `shouldBe` 2

  it "names the queues that hold a policy's throttled jobs" $ \env ->
    withoutRefill env 3600 $ do
      enqueue env (replicate 5 (job "holder"))
      _ <- claim env
      policyView <- runM env (Admin.getRateLimitPolicy "rl")
      fmap throttledQueues policyView `shouldBe` Just [rateLimitTable]

  it "spends a job's full cost" $ \env -> do
    -- The bucket holds 3. Of two cost-2 jobs only the first fits.
    enqueue env [costJob "weighted" 2, costJob "weighted" 2]
    kept <- claim env
    length kept `shouldBe` 1

  it "debits the bucket on admission and parks the overflow without charging its attempt" $ \env -> do
    -- Freeze refill. The post-claim balance is exact. Admission spends tokens
    -- and denies the overflow.
    flip finally (clearOverride env) $ do
      setOverride env 3 0
      deleteBuckets env
      enqueue env (replicate 5 (job "debit"))
      kept <- claim env
      length kept `shouldBe` 3
      remaining <- listToMaybe . map tokens <$> runM env (Admin.listRateLimitBuckets "rl" 100 0)
      remaining `shouldBe` Just 0
      -- The top-up refills the frozen bucket and wakes the two parked jobs. They
      -- run on their first attempt.
      void $ runM env (HL.addRateLimitTokens (rlKey "debit") 3)
      woken <- claim env
      map attempts woken `shouldBe` [1, 1]

  it "tops up a bucket manually" $ \env -> do
    enqueue env (replicate 3 (job "topup"))
    drained <- claim env
    length drained `shouldBe` 3
    void $ runM env (HL.addRateLimitTokens (rlKey "topup") 3)
    enqueue env (replicate 3 (job "topup"))
    toppedUp <- claim env
    length toppedUp `shouldBe` 3

  it "wakes a key's deferred jobs on a top-up" $ \env -> do
    enqueue env (replicate 6 (job "topupwake"))
    admitted <- claim env
    length admitted `shouldBe` 3
    -- The top-up refills the bucket and wakes the parked jobs.
    void $ runM env (HL.addRateLimitTokens (rlKey "topupwake") 3)
    woken <- claim env
    length woken `shouldBe` 3

  it "a negative top-up empties a bucket at zero" $ \env -> do
    flip finally (clearOverride env) $ do
      setOverride env 3 0
      deleteBuckets env
      enqueue env [job "drain"]
      first <- claim env
      length first `shouldBe` 1
      void $ runM env (HL.addRateLimitTokens (rlKey "drain") (-1000))
      remaining <- listToMaybe . map tokens <$> runM env (Admin.listRateLimitBuckets "rl" 100 0)
      remaining `shouldBe` Just 0
      enqueue env (replicate 3 (job "drain"))
      drained <- claim env
      length drained `shouldBe` 0
      void $ runM env (HL.addRateLimitTokens (rlKey "drain") 3)
      refilled <- claim env
      length refilled `shouldBe` 3

  it "a negative top-up takes its tokens from an idle bucket" $ \env -> do
    enqueue env [job "idledrain"]
    length <$> claim env `shouldReturn` 1
    runM env $ do
      schema <- getSchema
      void $
        execStatement ("UPDATE " <> arbiterRateLimitsTable schema <> " SET last_refill = NOW() - interval '1 hour'") []
    void $ runM env (HL.addRateLimitTokens (rlKey "idledrain") (-3))
    enqueue env [job "idledrain"]
    length <$> claim env `shouldReturn` 0

  it "defers a fractional-cost job for only the time that its cost takes to refill" $ \env ->
    withoutRefill env 3600 $ do
      setOverride env 3 1
      enqueue env [costJob "fraction" 2.985]
      length <$> claim env `shouldReturn` 1
      enqueue env (replicate 2 (costJob "fraction" 0.01))
      length <$> claim env `shouldReturn` 1
      waits <-
        runM env $ do
          schema <- getSchema
          execQuery
            ( "SELECT EXTRACT(EPOCH FROM throttled_until - NOW())::float8 AS wait FROM "
                <> jobQueueTable schema rateLimitTable
                <> " WHERE throttled_until IS NOT NULL"
            )
            []
            (col "wait" CFloat8)
      length waits `shouldBe` 1
      waits `shouldSatisfy` all (\seconds -> seconds > 0 && seconds < 600)

  it "setRateLimit overrides the declared policy until clearRateLimit" $ \env ->
    flip finally (void (runM env (HL.clearRateLimit rlPolicy))) $ do
      runM env (HL.setRateLimit rlPolicy {policyMax = 5}) `shouldReturn` 1
      enqueue env (replicate 10 (job "setlimit"))
      raised <- claim env
      length raised `shouldBe` 5
      deleteJobs env
      runM env (HL.clearRateLimit rlPolicy) `shouldReturn` 1
      enqueue env (replicate 10 (job "clearlimit"))
      restored <- claim env
      length restored `shouldBe` 3

  it "setRateLimit refuses values that the bucket arithmetic cannot hold" $ \env ->
    flip finally (void (runM env (HL.clearRateLimit rlPolicy))) $ do
      let unusable =
            [ rlPolicy {policyMax = 0 / 0}
            , rlPolicy {policyMax = 1 / 0}
            , rlPolicy {policyRefill = 1e308}
            , rlPolicy {policyRefill = 1e-300}
            , rlPolicy {policyRefill = -1}
            , rlPolicy {policyInterval = 1e-10}
            , rlPolicy {policyInterval = 1e300}
            ]
      for_ unusable $ \policy ->
        runM env (HL.setRateLimit policy) `shouldThrow` \InternalException {} -> True
      enqueue env (replicate 10 (job "unusable"))
      admitted <- claim env
      length admitted `shouldBe` 3

  it "claims at every corner of the accepted policy range" $ \env ->
    flip finally (void (runM env (HL.clearRateLimit rlPolicy))) $
      for_ ((,,) <$> [1e-9, 1e15] <*> [1e-9, 1e15] <*> [1e-6, 1e15]) $ \(size, refill, interval) -> do
        runM env (HL.setRateLimit rlPolicy {policyMax = size, policyRefill = refill, policyInterval = interval})
          `shouldReturn` 1
        enqueue env (replicate 2 (job "corner"))
        claim env >>= (`shouldNotBe` [])
        enqueue env [job "corner"]
        void $ claim env
        runM env (Admin.getRateLimitPolicy "rl") >>= (`shouldSatisfy` isJust)
        deleteJobs env
        deleteBuckets env

  it "seeds an absent bucket at full on a top-up" $ \env -> do
    -- An absent bucket is full. A top-up of 1 leaves it full.
    void $ runM env (HL.addRateLimitTokens (rlKey "seedfull") 1)
    enqueue env (replicate 5 (job "seedfull"))
    kept <- claim env
    length kept `shouldBe` 3

  it "wakes deferred jobs on reset so a window release is immediate" $ \env -> do
    enqueue env (replicate 6 (job "windowkey"))
    admitted <- claim env
    length admitted `shouldBe` 3
    -- Reset wakes the deferred jobs.
    _ <- runM env (HL.resetRateLimitBuckets rlPolicy)
    afterReset <- claim env
    length afterReset `shouldBe` 3

  it "a top-up wakes only its own key's deferred jobs" $ \env ->
    withoutRefill env 3600 $ do
      enqueue env (replicate 5 (job "wake-a") <> replicate 5 (job "wake-b"))
      admitted <- claim env
      length admitted `shouldBe` 6
      void $ runM env (HL.addRateLimitTokens (rlKey "wake-a") 3)
      runM env (Admin.countJobsFiltered (type RLPayload) [Admin.FilterStatus Throttled]) `shouldReturn` 2

  it "a reset refills only its own policy's buckets" $ \env -> do
    flip finally (clearOverride env) $ do
      setOverride env 3 0
      deleteBuckets env
      enqueue env (replicate 3 (job "resetscope"))
      kept <- claim env
      length kept `shouldBe` 3
      _ <- runM env (HL.resetRateLimitBuckets (tokenBucket "other" 3 2))
      remaining <- listToMaybe . map tokens <$> runM env (Admin.listRateLimitBuckets "rl" 100 0)
      remaining `shouldBe` Just 0

  it "clears a stale throttle marker on claim so a wake cannot double-claim it" $ \env -> do
    enqueue env [job "claimclears"]
    -- A ready job with a stale marker. Claiming clears it.
    runM env $ do
      schema <- getSchema
      void $
        execStatement
          ( "UPDATE "
              <> jobQueueTable schema rateLimitTable
              <> " SET throttled_until = NOW() + interval '60 second'"
          )
          []
    claimed <- claim env
    length claimed `shouldBe` 1
    _ <- runM env (HL.resetRateLimitBuckets rlPolicy)
    reclaimed <- claim env
    length reclaimed `shouldBe` 0

  it "runs a too-costly job once per window" $ \env -> do
    -- Cost 5 exceeds the bucket max 3. The spend clamps to the max. The first job
    -- drains a full bucket and runs. The second is deferred. The pre-fund seeds
    -- the bucket through the top-up path.
    void $ runM env (HL.addRateLimitTokens (rlKey "cmax") 3)
    enqueue env [costJob "cmax" 5, costJob "cmax" 5]
    kept <- claim env
    length kept `shouldBe` 1

  it "preserves the rate-limit key through a DLQ retry" $ \env -> do
    enqueue env [job "dlqkey"]
    claimed <- claim env
    case claimed of
      [claimedJob] -> do
        _ <- runM env (HL.moveToDLQ "boom" claimedJob)
        dlqs <- runM env (Admin.listDLQJobs (type RLPayload) 10 0)
        case find ((== "dlqkey") . rlSuffix . storedPayload . DLQ.jobSnapshot) dlqs of
          Just dlqJob -> do
            retried <- runM env (Admin.retryFromDLQ (DLQ.dlqPrimaryKey dlqJob)) :: IO (Maybe (JobRead RLPayload))
            (jobRateLimitKey . payloadKeys <$> retried) `shouldBe` Just (Just (rlKey "dlqkey"))
          Nothing -> expectationFailure "job did not reach the DLQ"
      _ -> expectationFailure ("expected exactly one claimed job, got " <> show (length claimed))

  it "does not prune a drained bucket" $ \env ->
    withoutRefill env 3600 $ do
      -- A drained bucket is not full. Pruning leaves it in place.
      enqueue env (replicate 3 (job "pd"))
      drained <- claim env
      length drained `shouldBe` 3
      _ <- runM env (Admin.pruneRateLimitBuckets 0)
      enqueue env (replicate 3 (job "pd"))
      again <- claim env
      length again `shouldBe` 0

  it "prunes a full bucket without creating a burst" $ \env -> do
    enqueue env (replicate 3 (job "pf"))
    _ <- claim env
    fastForward env 3
    pruned <- runM env (Admin.pruneRateLimitBuckets 0)
    pruned `shouldSatisfy` (>= 1)
    enqueue env (replicate 10 (job "pf"))
    kept <- claim env
    length kept `shouldBe` 3

  it "never over-admits one key under concurrent claiming" $ \env ->
    withoutRefill env 3600 $ do
      -- Many workers claim the same key at once. Exactly the bucket size is admitted.
      enqueue env (replicate 60 (job "conc"))
      results <- mapConcurrently (const (claim env)) [1 .. 10 :: Int]
      length (concat results) `shouldBe` 3

  it "never over-admits across many keys under concurrent claiming" $ \env -> do
    -- A zero refill freezes the buckets. The per-key drain is exact.
    let suffixes = [tshow index | index <- [1 .. 12]]
    flip finally (clearOverride env) $ do
      setOverride env 3 0
      deleteBuckets env
      enqueue env (concat [replicate 8 (job suffix) | suffix <- suffixes])
      burst <- concat <$> mapConcurrently (const (claim env)) [1 .. 8 :: Int]
      rest <- drainWith (claim env)
      let admitted = burst <> rest
          perSuffix suffix = length (filter ((== suffix) . rlSuffix . payload) admitted)
      map perSuffix suffixes `shouldBe` replicate (length suffixes) 3

  it "reports policy and bucket stats through the management plane" $ \env -> do
    enqueue env (replicate 2 (job "stat"))
    _ <- claim env
    policies <- runM env Admin.listRateLimitPolicies
    case filter ((== "rl") . prefix) policies of
      [policyView] -> do
        defaultMaxTokens policyView `shouldBe` 3
        bucketCount policyView `shouldSatisfy` (>= 1)
      _ -> expectationFailure "expected exactly the rl policy"
    buckets <- runM env (Admin.listRateLimitBuckets "rl" 100 0)
    length buckets `shouldSatisfy` (>= 1)
    map rateLimitPrefix buckets `shouldSatisfy` all (== "rl")

  it "applies and clears a policy override through the management plane" $ \env -> do
    -- Override max to 0 pauses the prefix. Clearing it restores the default.
    flip finally (clearOverride env) $ do
      updated <-
        runM
          env
          ( Admin.updateRateLimitPolicyOverrides
              "rl"
              RateLimitPolicyUpdate {patchMaxTokens = Just (Just 0), patchRefillAmount = Nothing, patchIntervalSeconds = Nothing}
          )
      updated `shouldBe` 1
      enqueue env [job "paused"]
      blocked <- claim env
      length blocked `shouldBe` 0
      clearOverride env
      deleteJobs env
      enqueue env [job "resumed"]
      admitted <- claim env
      length admitted `shouldBe` 1

  it "admits a job whose prefix has no policy (fail-open)" $ \env -> do
    -- With no policy row every job runs.
    let restore = runM env $ do
          schema <- getSchema
          void $ execStatement (upsertRateLimitPolicyRowSQL schema rlPolicy) []
    flip finally restore $ do
      runM env $ do
        schema <- getSchema
        void $ execStatement ("DELETE FROM " <> arbiterRateLimitPoliciesTable schema <> " WHERE prefix_id = 'rl'") []
      enqueue env (replicate 5 (job "failopen"))
      admitted <- claim env
      length admitted `shouldBe` 5

  it "gate admission matches the reference token-bucket model over random ops" $ \env -> do
    -- A zero refill override makes token math integral. Each consume enqueues and
    -- claims one cost-job, checked against the pure model.
    let modelSuffix = "model"
        modelKey = rlKey modelSuffix
        consume cost = do
          enqueue env [costJob modelSuffix (fromIntegral cost)]
          claimed <- claim env
          deleteJobs env
          pure (not (null claimed))
        -- With zero refill the bucket view's token count is the raw stored count.
        readStored = listToMaybe . map tokens <$> runM env (Admin.listRateLimitBuckets "rl" 100 0)
        step balance operation = do
          balance' <- case operation of
            Consume cost -> do
              granted <- evalIO (consume cost)
              let (expected, next) = modelConsume balance cost
              granted === expected
              pure next
            TopUp amt -> do
              evalIO (void (runM env (HL.addRateLimitTokens modelKey (fromIntegral amt))))
              pure (modelTopUp balance amt)
            Prune -> do
              evalIO (void (runM env (Admin.pruneRateLimitBuckets 0)))
              pure balance
          -- A pruned bucket reads as absent, which equals a full bucket.
          stored <- evalIO readStored
          fromMaybe (fromIntegral modelMax) stored === fromIntegral balance'
          pure balance'
    flip finally (clearOverride env) $ do
      passed <- check $ withTests 50 $ property $ do
        ops <- forAll genOps
        evalIO (setOverride env (fromIntegral modelMax) 0 >> deleteBuckets env)
        foldM_ step modelMax ops
      passed `shouldBe` True

  it "never over- or under-admits one key under concurrent mixed-cost claims" $ \env -> do
    -- Zero refill, bucket 10. Concurrent claimers drain one key whose jobs carry random costs.
    flip finally (clearOverride env) $ do
      passed <- check $ withTests 20 $ property $ do
        costs <- forAll (Gen.list (Range.linear 2 15) (Gen.integral (Range.linear (1 :: Int) 3)))
        evalIO (setOverride env 10 0 >> deleteBuckets env >> deleteJobs env)
        evalIO (enqueue env [costJob "concmix" (fromIntegral cost) | cost <- costs])
        -- Drain to quiescence.
        let sweep = concat <$> mapConcurrently (const (claim env)) [1 .. 8 :: Int]
        claimed <- evalIO (drainWith sweep)
        let admittedCost = sum (map (rlCost . payload) claimed) :: Double
            total = fromIntegral (sum costs) :: Double
            slack = fromIntegral (maximum costs - 1) :: Double
        -- Spend never exceeds the cap.
        assert (admittedCost <= 10)
        -- The bucket fills to within one job's cost.
        assert (admittedCost >= min total 10 - slack)
      passed `shouldBe` True

  it "collects both branches of a choice selector and runs the chosen one" $ \_env -> do
    -- A per-job choice statically yields every policy it could use.
    let policyA = tokenBucket "ca" 1 1
        policyB = tokenBucket "cb" 2 2
        sel :: RateLimitFor Bool
        sel = chooseWhen id (limitBy policyA (const "x")) (limitBy policyB (const "y"))
    Set.toList (collectPolicies sel) `shouldMatchList` [policyA, policyB]
    (rlkPrefix <$> runSelector True sel) `shouldBe` Just "ca"
    (rlkPrefix <$> runSelector False sel) `shouldBe` Just "cb"

  it "limitByCase collects every branch and runs the matched one" $ \_env -> do
    let policyA = tokenBucket "la" 1 1
        policyB = tokenBucket "lb" 2 2
        sel :: RateLimitFor Ordering
        sel = limitByCase id $ \case
          LT -> limitBy policyA (const "x")
          EQ -> noLimit
          GT -> limitBy policyB (const "y")
    Set.toList (collectPolicies sel) `shouldMatchList` [policyA, policyB]
    (rlkPrefix <$> runSelector LT sel) `shouldBe` Just "la"
    runSelector EQ sel `shouldBe` Nothing
    (rlkPrefix <$> runSelector GT sel) `shouldBe` Just "lb"

-- Pure reference bucket with zero refill. Tokens are integral.

modelMax :: Int
modelMax = 10

modelConsume :: Int -> Int -> (Bool, Int)
modelConsume balance cost
  | modelMax > 0 && balance >= ecost = (True, balance - ecost)
  | otherwise = (False, balance)
  where
    ecost = max 0 (min cost modelMax)

modelTopUp :: Int -> Int -> Int
modelTopUp balance = min modelMax . (balance +)

data Op = Consume Int | TopUp Int | Prune
  deriving stock (Show)

genOps :: Gen [Op]
genOps =
  Gen.list (Range.linear 1 30) $
    Gen.choice
      [ Consume <$> Gen.integral (Range.linearFrom 1 (-3) (modelMax + 3))
      , TopUp <$> Gen.integral (Range.linear 0 (modelMax + 3))
      , pure Prune
      ]
