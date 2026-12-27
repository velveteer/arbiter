{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeFamilies #-}
{-# OPTIONS_GHC -Wno-x-partial #-}

-- | Concurrency tests for any 'MonadArbiter' backend.
module Arbiter.Test.Concurrency
  ( concurrencySpec
  , raceConditionSpec
  , isolationSpec
  , serializableByDefault
  , drainAll
  , findDuplicates
  , installHolDetector
  , holViolations
  , removeHolDetector
  ) where

import Arbiter.Core.Admin qualified as Admin
import Arbiter.Core.Codec (Col (..), col)
import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.Insert (InsertResult (..), insertedJob)
import Arbiter.Core.Job.Schema (jobQueueTable)
import Arbiter.Core.Job.Types
import Arbiter.Core.MonadArbiter (MonadArbiter, executeQuery, getSchema, withDbTransaction)
import Arbiter.Core.Sql.Query (rawRows)
import Control.Concurrent (threadDelay)
import Control.Concurrent.MVar (newEmptyMVar, putMVar, takeMVar)
import Control.Monad (replicateM, replicateM_, unless, void, when)
import Control.Monad.IO.Class (liftIO)
import Data.ByteString (ByteString)
import Data.Foldable (for_)
import Data.IORef (atomicModifyIORef', newIORef, readIORef)
import Data.Int (Int64)
import Data.List (sort)
import Data.List.NonEmpty qualified as NE
import Data.Maybe (mapMaybe)
import Data.Set qualified as Set
import Data.Text (Text)
import Data.Text qualified as T
import Data.Time (addUTCTime, getCurrentTime)
import Data.Traversable (for)
import Test.Hspec
import UnliftIO.Async (mapConcurrently, replicateConcurrently_, withAsync)

import Arbiter.Test.Ids (jobKey)
import Arbiter.Test.Poll (bumpRef)
import Arbiter.Test.StateMachine.Oracle (holViolations, installHolDetector, removeHolDetector)

-- | A pause after an empty claim, before the next claim.
drainIdleMicros :: Int
drainIdleMicros = 10_000

-- | A pause into the lease, before the extension.
beforeExtendMicros :: Int
beforeExtendMicros = 1_000_000

-- | Past the original lease.
pastOriginalLeaseMicros :: Int
pastOriginalLeaseMicros = 2_000_000

-- | Past a 0.2 s lease.
pastShortLeaseMicros :: Int
pastShortLeaseMicros = 400_000

-- | Past a 1 s lease.
pastOneSecondLeaseMicros :: Int
pastOneSecondLeaseMicros = 1_200_000

-- | How long a claimer holds a job before the ack.
holdBeforeAckMicros :: Int
holdBeforeAckMicros = 50_000

-- | A connection string whose sessions start transactions as @SERIALIZABLE@ by default.
serializableByDefault :: ByteString -> ByteString
serializableByDefault = (<> " options='-c default_transaction_isolation=serializable'")

-- | The isolation of 'withDbTransaction'. @run@ uses connections from 'serializableByDefault'.
isolationSpec :: (MonadArbiter m) => (forall a. m a -> IO a) -> Spec
isolationSpec run =
  describe "Transaction isolation" $
    it "is READ COMMITTED when the session's default is stricter" $ do
      let level setting = rawRows (col "level" CText) ("SELECT current_setting('" <> setting <> "') AS level")
      run (executeQuery (level "default_transaction_isolation")) `shouldReturn` ["serializable"]
      run (withDbTransaction (executeQuery (level "transaction_isolation"))) `shouldReturn` ["read committed"]
      run (withDbTransaction (withDbTransaction (executeQuery (level "transaction_isolation"))))
        `shouldReturn` ["read committed"]

-- | Claim and ack jobs in a loop until no more are available.
-- Backs off with 10ms delay between empty claim attempts, gives up
-- after @maxStreak@ retries of an empty claim.
claimAckLoop
  :: IO [a]
  -> Int
  -- ^ Max retries of an empty claim
  -> (a -> IO ())
  -- ^ Per-job action
  -> IO ()
claimAckLoop claim maxStreak onJob = go 0
  where
    go streak = do
      jobs <- claim
      if null jobs
        then when (streak < maxStreak) $ threadDelay drainIdleMicros >> go (streak + 1)
        else for_ jobs onJob >> go 0

-- | Claim and run jobs until a claim returns none.
drainAll :: IO [a] -> (a -> IO ()) -> IO ()
drainAll claim onJob = do
  jobs <- claim
  unless (null jobs) $ for_ jobs onJob >> drainAll claim onJob

-- | Find duplicate entries in a list. O(n log n).
findDuplicates :: (Ord a) => [a] -> [a]
findDuplicates = go Set.empty Set.empty
  where
    go _ dups [] = Set.toList dups
    go seen dups (item : rest)
      | Set.member item seen = go seen (Set.insert item dups) rest
      | otherwise = go (Set.insert item seen) dups rest

-- | Lock a job's row with the given lock suffix. Returns the ids it locked.
lockJobRow :: (MonadArbiter m) => Text -> JobRead payload -> m [Int64]
lockJobRow suffix job = do
  schema <- getSchema
  executeQuery . rawRows (col "id" CInt8) $
    "SELECT id FROM "
      <> jobQueueTable schema (queueName job)
      <> " WHERE id = "
      <> T.pack (show (primaryKey job))
      <> " FOR UPDATE"
      <> suffix

-- | Parameterized concurrency test suite. These tests need a connection pool of
-- at least 10 connections.
-- Build the schema with 'Arbiter.Test.Setup.setupOnce' and empty it before each test with 'Arbiter.Test.Setup.cleanupData'.
concurrencySpec
  :: forall payload m env
   . (HL.QueueOperation m payload)
  => (Text -> payload)
  -- ^ Constructor for a simple test message payload
  -> (forall a. env -> m a -> IO a)
  -- ^ Runner for monad actions
  -> SpecWith env
concurrencySpec mkMessage runM = do
  describe "Heartbeat Visibility Across Connections" $ do
    it "setVisibilityTimeout updates are immediately visible to concurrent workers" $ \env -> do
      -- Insert a job
      void $ runM env $ HL.insertJob (setGroupKey (Just "heartbeat-visibility-test") $ defaultJob (mkMessage "Heartbeat"))

      -- Worker A claims the job with 5 second visibility
      claimed1 <- runM env (HL.claimNextVisibleJobs (type payload) 1 5)
      length claimed1 `shouldBe` 1
      let job = head claimed1

      -- Worker A extends visibility to 60 seconds, as a heartbeat.
      rowsUpdated <- runM env (HL.setVisibilityTimeout 60 job)
      rowsUpdated `shouldBe` 1

      -- Worker B claims on a different pool connection and gets nothing.
      claimed2 <- runM env (HL.claimNextVisibleJobs (type payload) 1 5)

      length claimed2 `shouldBe` 0

    it "heartbeat prevents reclaim after original visibility timeout expires" $ \env -> do
      -- Insert a job
      void $ runM env $ HL.insertJob (setGroupKey (Just "heartbeat-timeout-test") $ defaultJob (mkMessage "Timeout"))

      -- Claim with a 2 second visibility.
      claimed1 <- runM env (HL.claimNextVisibleJobs (type payload) 1 2)
      length claimed1 `shouldBe` 1
      let job = head claimed1

      -- Wait 1 second, then extend visibility by 10 more seconds
      threadDelay beforeExtendMicros
      void $ runM env (HL.setVisibilityTimeout 10 job)

      -- Wait 2 more seconds, past the original timeout.
      threadDelay pastOriginalLeaseMicros

      -- The extended visibility blocks a claim.
      claimed2 <- runM env (HL.claimNextVisibleJobs (type payload) 1 2)
      length claimed2 `shouldBe` 0

    it "visibility timeout of 0 makes job immediately claimable" $ \env -> do
      -- Insert and claim job
      void $ runM env $ HL.insertJob (setGroupKey (Just "visibility-zero-test") $ defaultJob (mkMessage "Zero"))
      claimed1 <- runM env (HL.claimNextVisibleJobs (type payload) 1 60)
      length claimed1 `shouldBe` 1
      let job = head claimed1

      -- Set visibility to 0.
      void $ runM env (HL.setVisibilityTimeout 0 job)

      -- The job is claimable at once.
      claimed2 <- runM env (HL.claimNextVisibleJobs (type payload) 1 60)
      length claimed2 `shouldBe` 1

  describe "Concurrent Job Claims" $ do
    let claimsPastLocked env jobs = do
          let (locked, free) = splitAt 30 jobs
          held <- newEmptyMVar
          release <- newEmptyMVar
          withAsync
            ( runM env $ withDbTransaction $ do
                for_ locked (lockJobRow "")
                liftIO $ putMVar held () >> takeMVar release
            )
            $ \_ -> do
              takeMVar held
              claimed <- runM env (HL.claimNextVisibleJobs (type payload) 1 60)
              putMVar release ()
              map primaryKey claimed `shouldBe` map primaryKey free

    it "claims past many locked ready ungrouped rows at capacity one" $ \env -> do
      inserted <- runM env $ mapMaybe insertedJob <$> HL.insertJobsBatch (replicate 31 (defaultJob (mkMessage "ready")))
      claimsPastLocked env inserted

    it "claims past many locked due ungrouped rows at capacity one" $ \env -> do
      now <- getCurrentTime
      let dueJob i = setNotVisibleUntil (Just (addUTCTime (fromIntegral (i - 3600 :: Int)) now)) (defaultJob (mkMessage "due"))
      inserted <- runM env $ mapMaybe insertedJob <$> HL.insertJobsBatch (map dueJob [1 .. 31])
      claimsPastLocked env inserted

    it "leaves ungrouped rows it does not claim unlocked" $ \env -> do
      [grouped, ungrouped] <-
        runM env $
          mapMaybe insertedJob
            <$> HL.insertJobsBatch
              [ setPriority 0 (defaultGroupedJob "first" (mkMessage "grouped"))
              , setPriority 5 (defaultJob (mkMessage "ungrouped"))
              ]
      held <- newEmptyMVar
      release <- newEmptyMVar
      withAsync
        ( runM env $ withDbTransaction $ do
            claimed <- HL.claimNextVisibleJobs (type payload) 1 60
            liftIO $ putMVar held (map primaryKey claimed) >> takeMVar release
        )
        $ \_ -> do
          claimed <- takeMVar held
          lockable <- runM env $ withDbTransaction (lockJobRow " SKIP LOCKED" ungrouped)
          putMVar release ()
          claimed `shouldBe` [primaryKey grouped]
          lockable `shouldBe` [jobKey ungrouped]

    it "claims healthy work beyond exhausted group heads" $ \env -> do
      void
        $ runM env
        $ mapMaybe insertedJob
          <$> HL.insertJobsBatch
            [ setMaxAttempts (Just 1) $ defaultGroupedJob ("exhausted-" <> T.pack (show i)) (mkMessage "old") | i <- [1 .. 12 :: Int]
            ]
      exhausted <- runM env (HL.claimNextVisibleJobs (type payload) 12 60)
      for_ exhausted $ \job -> void $ runM env (HL.setVisibilityTimeout 0 job)
      Inserted healthy <- runM env $ HL.insertJob (defaultGroupedJob "healthy" (mkMessage "healthy"))
      claimed <- runM env (HL.claimNextVisibleJobs (type payload) 1 60)
      map primaryKey claimed `shouldBe` [primaryKey healthy]

    it "claims healthy work beyond exhausted due group heads" $ \env -> do
      void
        $ runM env
        $ mapMaybe insertedJob
          <$> HL.insertJobsBatch
            [ setMaxAttempts (Just 1) $ defaultGroupedJob ("exhausted-due-" <> T.pack (show i)) (mkMessage "old")
            | i <- [1 .. 12 :: Int]
            ]
      exhausted <- runM env (HL.claimNextVisibleJobs (type payload) 12 0.2)
      length exhausted `shouldBe` 12
      threadDelay pastShortLeaseMicros
      Inserted healthy <- runM env $ HL.insertJob (defaultGroupedJob "healthy-due" (mkMessage "healthy"))
      claimed <- runM env (HL.claimNextVisibleJobs (type payload) 1 60)
      map primaryKey claimed `shouldBe` [primaryKey healthy]

    it "claims healthy work beyond force-cancelled heads whose lease lapsed" $ \env -> do
      void
        $ runM env
        $ mapMaybe insertedJob
          <$> HL.insertJobsBatch
            [defaultGroupedJob ("flagged-due-" <> T.pack (show i)) (mkMessage "old") | i <- [1 .. 12 :: Int]]
      flagged <- runM env (HL.claimNextVisibleJobs (type payload) 12 1)
      length flagged `shouldBe` 12
      runM env $ withDbTransaction $ for_ flagged $ \job -> HL.forceCancelJob @payload (primaryKey job)
      threadDelay pastOneSecondLeaseMicros
      Inserted healthy <- runM env $ HL.insertJob (defaultGroupedJob "healthy-flagged" (mkMessage "healthy"))
      claimed <- runM env (HL.claimNextVisibleJobs (type payload) 1 60)
      map primaryKey claimed `shouldBe` [primaryKey healthy]
      live <- runM env (Admin.listJobs (type payload) 20 0)
      length live `shouldBe` 13

    it "concurrent workers claim disjoint ungrouped jobs" $ \env -> do
      -- Insert 6 ungrouped jobs, remembering their ids.
      inserted <- runM env $ mapMaybe insertedJob <$> HL.insertJobsBatch (replicate 6 $ defaultJob (mkMessage "Concurrent"))
      let insertedIds = Set.fromList (map primaryKey inserted)

      [claimsA, claimsB, claimsC] <-
        mapConcurrently
          (\_ -> runM env (HL.claimNextVisibleJobs (type payload) 2 60) :: IO [JobRead payload])
          [1 :: Int, 2, 3]

      let raced = map primaryKey (claimsA <> claimsB <> claimsC)
      -- No job claimed twice in the racy pass.
      findDuplicates raced `shouldBe` []
      -- Drain the jobs the race missed. A follow-up claim surfaces the unclaimed ones.
      drainedRef <- newIORef ([] :: [Int64])
      drainAll (runM env (HL.claimNextVisibleJobs (type payload) 6 60) :: IO [JobRead payload]) $ \job ->
        atomicModifyIORef' drainedRef (\acc -> (jobKey job : acc, ()))
      drained <- readIORef drainedRef
      -- Every inserted job was claimed exactly once across the racing workers and the drain.
      let allClaimed = raced <> map JobId drained
      findDuplicates allClaimed `shouldBe` []
      Set.fromList allClaimed `shouldBe` insertedIds

    it "concurrent workers respect per-group ordering for grouped jobs" $ \env -> do
      -- Each round seeds a group and races 10 claimers with 2 inserters on the
      -- same group. Per-group ordering allows at most 1 claim per round.
      let numIterations = 500
          numWorkers = 10
          seedPerRound = 5
          insertersPerRound = 2
      violationRef <- newIORef (0 :: Int)
      insertedRef <- newIORef (0 :: Int)
      processedRef <- newIORef (Set.empty :: Set.Set Int64)

      for_ [(1 :: Int) .. numIterations] $ \_ -> do
        -- Insert 5 jobs in one group
        void
          $ runM env
          $ mapMaybe insertedJob
            <$> HL.insertJobsBatch (replicate seedPerRound $ setGroupKey (Just "hol-stress") $ defaultJob (mkMessage "Grouped"))
        atomicModifyIORef' insertedRef (\count -> (count + seedPerRound + insertersPerRound, ()))

        -- Race the claimers and inserters on the same group.
        results <-
          mapConcurrently
            id
            $ map
              (\_ -> runM env (HL.claimNextVisibleJobs (type payload) 1 60) :: IO [JobRead payload])
              [(1 :: Int) .. numWorkers]
              <> replicate
                insertersPerRound
                (void (runM env $ HL.insertJob $ setGroupKey (Just "hol-stress") $ defaultJob (mkMessage "concurrent")) >> pure [])

        -- At most 1 claim per group. A round with no claim is normal when the
        -- insert trigger holds the groups row lock.
        let totalClaimed = sum (map length results)
        when (totalClaimed > 1) $
          bumpRef violationRef

        -- Ack the racy claims, then drain the rest, recording every processed id.
        let record job = atomicModifyIORef' processedRef (\acc -> (Set.insert (jobKey job) acc, ()))
        for_ (concat results) $ \job -> record job >> void (runM env (HL.ackJob job))
        drainAll (runM env (HL.claimNextVisibleJobs (type payload) 100 60) :: IO [JobRead payload]) $
          \job -> record job >> void (runM env (HL.ackJob job))

      violations <- readIORef violationRef
      violations `shouldBe` 0
      -- Every job inserted across all rounds was claimed and acked exactly once.
      inserted <- readIORef insertedRef
      processed <- readIORef processedRef
      Set.size processed `shouldBe` inserted

    it "FOR UPDATE SKIP LOCKED prevents concurrent claims of same job" $ \env -> do
      -- Insert a single job
      void $ runM env $ HL.insertJob (setGroupKey (Just "skip-locked-test") $ defaultJob (mkMessage "Single"))

      -- Three workers race to claim the same job.
      [claimsA, claimsB, claimsC] <-
        mapConcurrently
          (\_ -> runM env (HL.claimNextVisibleJobs (type payload) 2 60) :: IO [JobRead payload])
          [1 :: Int, 2, 3]

      -- Exactly one worker claims it.
      let totalClaimed = length claimsA + length claimsB + length claimsC
      totalClaimed `shouldBe` 1

-- | High-contention tests for concurrency defects. Many workers, large job
-- counts, and tight timing windows.
-- Build the schema with 'Arbiter.Test.Setup.setupOnce' and empty it before each test with 'Arbiter.Test.Setup.cleanupData'.
raceConditionSpec
  :: forall payload m env
   . (HL.QueueOperation m payload)
  => (Text -> payload)
  -- ^ Constructor for a simple test message payload
  -> (forall a. env -> m a -> IO a)
  -- ^ Runner for monad actions
  -> SpecWith env
raceConditionSpec mkMessage runM = do
  describe "Race Condition Stress Tests" $ do
    describe "High-Contention Claim Stress" $ do
      it "no duplicate claims under extreme contention (ungrouped)" $ \env -> do
        let numJobs = 500
            numWorkers = 40

        void $ runM env $ HL.insertJobsBatch (replicate numJobs $ defaultJob (mkMessage "stress"))

        claimedRef <- newIORef ([] :: [Int64])

        replicateConcurrently_ numWorkers $
          claimAckLoop (runM env (HL.claimNextVisibleJobs (type payload) 3 60) :: IO [JobRead payload]) 20 $ \job -> do
            atomicModifyIORef' claimedRef (\acc -> (jobKey job : acc, ()))
            void $ runM env (HL.ackJob job)

        allClaimed <- readIORef claimedRef
        findDuplicates allClaimed `shouldBe` []
        length allClaimed `shouldBe` numJobs

      it "no duplicate claims under extreme contention (many groups)" $ \env -> do
        let numGroups = 50
            jobsPerGroup = 10
            numWorkers = 40

        for_ [1 .. numGroups] $ \(groupIndex :: Int) -> do
          let groupName = "stress-group-" <> T.pack (show groupIndex)
          void
            $ runM env
            $ mapMaybe insertedJob
              <$> HL.insertJobsBatch
                (replicate jobsPerGroup $ setGroupKey (Just groupName) $ defaultJob (mkMessage "grouped"))

        claimedRef <- newIORef ([] :: [Int64])

        replicateConcurrently_ numWorkers $
          claimAckLoop (runM env (HL.claimNextVisibleJobs (type payload) 5 60) :: IO [JobRead payload]) 20 $ \job -> do
            atomicModifyIORef' claimedRef (\acc -> (jobKey job : acc, ()))
            void $ runM env (HL.ackJob job)

        allClaimed <- readIORef claimedRef
        let totalJobs = numGroups * jobsPerGroup
        findDuplicates allClaimed `shouldBe` []
        length allClaimed `shouldBe` totalJobs

    describe "Insert + Claim Race" $ do
      it "no lost jobs under concurrent insert/claim pressure" $ \env -> do
        let numRounds = 100
            jobsPerRound = 20
            numClaimers = 10

        insertedRef <- newIORef Set.empty
        claimedRef <- newIORef Set.empty

        -- Run multiple rounds of concurrent insert + claim
        replicateM_ numRounds $ do
          _ <-
            mapConcurrently
              id
              ( [ do
                    -- Inserter
                    jobs <- runM env $ mapMaybe insertedJob <$> HL.insertJobsBatch (replicate jobsPerRound $ defaultJob (mkMessage "race"))
                    let ids = Set.fromList $ map primaryKey jobs
                    atomicModifyIORef' insertedRef (\acc -> (Set.union acc ids, ()))
                ]
                  <> replicate
                    numClaimers
                    ( do
                        -- Claimer
                        claimed <- runM env (HL.claimNextVisibleJobs (type payload) 10 60)
                        let ids = Set.fromList $ map primaryKey claimed
                        atomicModifyIORef' claimedRef (\acc -> (Set.union acc ids, ()))
                        for_ claimed $ \job -> runM env (HL.ackJob job)
                    )
              )
          pure ()

        -- Drain remaining
        drainAll (runM env (HL.claimNextVisibleJobs (type payload) 100 60) :: IO [JobRead payload]) $ \job -> do
          atomicModifyIORef' claimedRef (\acc -> (Set.insert (primaryKey job) acc, ()))
          void $ runM env (HL.ackJob job)

        inserted <- readIORef insertedRef
        claimed <- readIORef claimedRef

        -- No job is lost.
        Set.size inserted `shouldBe` (numRounds * jobsPerRound)
        claimed `shouldBe` inserted

    describe "Visibility Timeout Races" $ do
      it "acks every job under aggressive visibility expiration" $ \env -> do
        let numJobs = 50
            numWorkers = 20
            visibilityMs = 100 -- 100ms visibility
        void $ runM env $ HL.insertJobsBatch (replicate numJobs $ defaultJob (mkMessage "timeout-race"))

        -- Track which jobs were successfully acked
        ackedRef <- newIORef Set.empty

        replicateConcurrently_ numWorkers
          $
          -- A 50 empty-streak limit keeps workers retrying while jobs are in flight.
          claimAckLoop
            (runM env (HL.claimNextVisibleJobs (type payload) 2 (fromIntegral visibilityMs / 1000)) :: IO [JobRead payload])
            50
          $ \job -> do
            threadDelay (visibilityMs * 500) -- Half the visibility time
            rows <- runM env (HL.ackJob job)
            when (rows > 0) $
              atomicModifyIORef' ackedRef (\acc -> (Set.insert (jobKey job) acc, ()))

        acked <- readIORef ackedRef
        -- Every job is acked.
        Set.size acked `shouldBe` numJobs

      it "exactly one ack succeeds per job under reclaim pressure" $ \env -> do
        let numAttempts = 50
            numWorkersPerAttempt = 5

        -- Insert a fresh job per iteration.
        successCounts <- replicateM numAttempts $ do
          void $ runM env $ HL.insertJob (defaultJob (mkMessage "single-race"))

          results <-
            mapConcurrently
              id
              $ replicate numWorkersPerAttempt
              $ do
                claimed <- runM env (HL.claimNextVisibleJobs (type payload) 1 0.1)
                case claimed of
                  [] -> pure 0
                  (job : _) -> do
                    threadDelay holdBeforeAckMicros
                    rows <- runM env (HL.ackJob job)
                    pure (fromIntegral rows :: Int)

          pure (sum results)

        -- Each iteration has exactly 1 successful ack.
        successCounts `shouldBe` replicate numAttempts 1

    describe "Batched Mode Stress" $ do
      it "no duplicate claims in batched mode under heavy contention" $ \env -> do
        let numGroups = 30
            jobsPerGroup = 20
            numWorkers = 25

        for_ [1 .. numGroups] $ \(groupIndex :: Int) -> do
          let groupName = "batch-stress-" <> T.pack (show groupIndex)
          void
            $ runM env
            $ mapMaybe insertedJob
              <$> HL.insertJobsBatch
                (replicate jobsPerGroup $ setGroupKey (Just groupName) $ defaultJob (mkMessage "batched"))

        claimedRef <- newIORef ([] :: [Int64])

        replicateConcurrently_ numWorkers
          $ claimAckLoop
            (concatMap NE.toList <$> runM env (HL.claimNextVisibleJobsBatched (type payload) 5 4 60) :: IO [JobRead payload])
            20
          $ \job -> do
            atomicModifyIORef' claimedRef (\acc -> (jobKey job : acc, ()))
            void $ runM env (HL.ackJob job)

        allClaimed <- readIORef claimedRef
        let totalJobs = numGroups * jobsPerGroup
        findDuplicates allClaimed `shouldBe` []
        length allClaimed `shouldBe` totalJobs

      it "batched claims from same group are contiguous (no interleaving)" $ \env -> do
        let numGroups = 5
            jobsPerGroup = 50
            numWorkers = 20
            numRounds = 30

        gapCount <- newIORef (0 :: Int)

        replicateM_ numRounds $ do
          for_ [1 .. numGroups] $ \(groupIndex :: Int) ->
            void
              $ runM env
              $ mapMaybe insertedJob
                <$> HL.insertJobsBatch
                  (replicate jobsPerGroup $ setGroupKey (Just ("split-" <> T.pack (show groupIndex))) $ defaultJob (mkMessage "split"))

          resultsRef <- newIORef ([] :: [(Int, [(Maybe Text, Int64)])])
          _ <-
            mapConcurrently
              ( \workerId -> do
                  claimed <-
                    concatMap NE.toList <$> runM env (HL.claimNextVisibleJobsBatched (type payload) 10 3 60) :: IO [JobRead payload]
                  atomicModifyIORef' resultsRef (\acc -> ((workerId, map (\job -> (groupKey job, jobKey job)) claimed) : acc, ()))
                  for_ claimed $ \job -> runM env (HL.ackJob job)
              )
              [1 .. numWorkers]

          -- Per-worker ids in each group are contiguous. A gap means another
          -- worker interleaved claims from the same group.
          results <- readIORef resultsRef
          let perGroup wantedGroup =
                [ sort ids
                | (_, jobs) <- results
                , let ids = [jobId | (Just groupName, jobId) <- jobs, groupName == wantedGroup]
                , not (null ids)
                ]
              allGroupKeys = Set.toList (Set.fromList [groupName | (_, jobs) <- results, (Just groupName, _) <- jobs])
              hasGaps ids = any (\(prev, next) -> next - prev /= 1) $ zip ids (drop 1 ids)
              gappedGroups =
                [ groupName
                | groupName <- allGroupKeys
                , any hasGaps (perGroup groupName)
                ]

          unless (null gappedGroups) $
            atomicModifyIORef' gapCount (\count -> (count + length gappedGroups, ()))

          -- Drain remaining
          drainAll
            (concatMap NE.toList <$> runM env (HL.claimNextVisibleJobsBatched (type payload) 100 20 60) :: IO [JobRead payload])
            $ \job -> void $ runM env (HL.ackJob job)

        readIORef gapCount >>= (`shouldBe` 0)

      it "batched and single mode don't interfere" $ \env -> do
        -- Mix of batched and single mode workers on same table
        let numGroups = 20
            jobsPerGroup = 15
            numBatchedWorkers = 10
            numSingleWorkers = 10

        for_ [1 .. numGroups] $ \(groupIndex :: Int) -> do
          let groupName = "mixed-mode-" <> T.pack (show groupIndex)
          void
            $ runM env
            $ mapMaybe insertedJob
              <$> HL.insertJobsBatch
                (replicate jobsPerGroup $ setGroupKey (Just groupName) $ defaultJob (mkMessage "mixed"))

        claimedRef <- newIORef ([] :: [Int64])

        let onJob job = do
              atomicModifyIORef' claimedRef (\acc -> (jobKey job : acc, ()))
              void $ runM env (HL.ackJob job)
            batchedWorker =
              claimAckLoop
                (concatMap NE.toList <$> runM env (HL.claimNextVisibleJobsBatched (type payload) 3 3 60) :: IO [JobRead payload])
                50
                onJob
            singleWorker =
              claimAckLoop (runM env (HL.claimNextVisibleJobs (type payload) 2 60) :: IO [JobRead payload]) 50 onJob

        _ <-
          mapConcurrently
            id
            (replicate numBatchedWorkers batchedWorker <> replicate numSingleWorkers singleWorker)

        allClaimed <- readIORef claimedRef
        let totalJobs = numGroups * jobsPerGroup
        findDuplicates allClaimed `shouldBe` []
        length allClaimed `shouldBe` totalJobs

    describe "Ack Race Conditions" $ do
      it "concurrent ack attempts on same job - exactly one succeeds" $ \env -> do
        let numIterations = 100
            numRacingWorkers = 10

        successCounts <- for [1 .. numIterations] $ \(_ :: Int) -> do
          -- Insert a job
          void $ runM env $ HL.insertJob (defaultJob (mkMessage "ack-race"))

          -- Claim it
          claimed <- runM env (HL.claimNextVisibleJobs (type payload) 1 60)
          case claimed of
            [] -> pure 0
            (job : _) -> do
              -- Many workers try to ack the same job concurrently
              results <-
                mapConcurrently
                  id
                  $ replicate numRacingWorkers
                  $ do
                    rows <- runM env (HL.ackJob job)
                    pure (fromIntegral rows :: Int)
              pure (sum results)

        -- Each iteration has exactly 1 successful ack.
        successCounts `shouldBe` replicate numIterations 1
