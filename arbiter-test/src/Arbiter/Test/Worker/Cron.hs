{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeFamilies #-}
{-# OPTIONS_GHC -Wno-incomplete-uni-patterns -Wno-x-partial #-}

-- | Cron scheduler tests, instantiated for each backend.
module Arbiter.Test.Worker.Cron (cronSpec) where

import Arbiter.Core.Admin qualified as Admin
import Arbiter.Core.Cron
  ( Cron
  , CronDeclaration (..)
  , OverlapPolicy (..)
  , Tick (..)
  , TickKind (..)
  , cronBuilder
  , cronDeclaration
  , schedule
  , setBackfill
  , setOverlap
  , setTimezone
  )
import Arbiter.Core.CronSchedule (CronScheduleUpdate (..))
import Arbiter.Core.CronSchedule qualified as CS
import Arbiter.Core.HighLevel (QueueOperation)
import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.Types (DedupKey (IgnoreDuplicate), dedupKey, defaultJob, payload, setDedupKey)
import Arbiter.Core.MonadArbiter (MonadArbiter, withDbTransaction)
import Arbiter.Core.Operations qualified as Ops
import Arbiter.Worker (WorkerState (ShuttingDown))
import Arbiter.Worker.Cron
  ( formatMinute
  , newCronLog
  , processCronCatchUp
  , processRunRequests
  , runCronScheduler
  )
import Arbiter.Worker.Logger (LogConfig (..), LogDestination (..), defaultLogConfig, silentLogConfig)
import Control.Monad (void)
import Control.Monad.IO.Class (liftIO)
import Data.Foldable (for_, traverse_)
import Data.IORef (newIORef, readIORef)
import Data.Text (Text)
import Data.Text qualified as T
import Data.Time (UTCTime, getCurrentTime)
import Data.Time.Zones.All (TZLabel (America__New_York))
import Database.PostgreSQL.Simple (Only (..))
import Database.PostgreSQL.Simple qualified as PG
import Test.Hspec (Spec, before, describe, expectationFailure, it, shouldBe, shouldNotBe, shouldReturn, shouldSatisfy)
import UnliftIO (newEmptyMVar, newTVarIO, putMVar, takeMVar)
import UnliftIO.Async (wait, withAsync)

import Arbiter.Test.Setup (mkTime, toQuery, withConn, writeCronRows)
import Arbiter.Test.StateMachine.LockOrder (awaitBlockedBy, whileHeldThen)
import Arbiter.Test.Worker.Backend (TestBackend (..), pushRef)

-- | Write the rows of schedules on a queue.
seedSchedules :: (MonadArbiter m) => Text -> Text -> [Cron payload] -> m ()
seedSchedules schema table = writeCronRows schema table . map cronDeclaration

-- | A schedule's name.
cronName :: Cron payload -> Text
cronName = declaredName . cronDeclaration

-- | 'processCronCatchUp' under a fresh gate store.
catchUpAt
  :: (QueueOperation m payload)
  => Text
  -> Text
  -> [Cron payload]
  -> UTCTime
  -> m ()
catchUpAt schema table jobs tick = do
  cronLog <- newCronLog silentLogConfig
  processCronCatchUp cronLog schema table jobs tick

-- | 'processRunRequests' under a fresh gate store.
runRequestsAt
  :: (QueueOperation m payload)
  => Text
  -> [Cron payload]
  -> UTCTime
  -> m ()
runRequestsAt schema jobs now = do
  cronLog <- newCronLog silentLogConfig
  processRunRequests cronLog schema jobs now

-- | An UPDATE on the schema's cron table by schedule name, with @?@ holes for the SET values.
cronUpdate :: Text -> Text -> PG.Query
cronUpdate schema setClause = toQuery $ "UPDATE " <> CS.cronSchedulesTable schema <> " SET " <> setClause <> " WHERE name = ?"

-- | Cron scheduler suite.
cronSpec
  :: forall payload m env
   . ( Eq payload
     , QueueOperation m payload
     , Show payload
     )
  => TestBackend payload m env
  -> Spec
cronSpec TestBackend {schema, table, connStr, mkSimple, mkEnv, runM} =
  before mkEnv $ do
    describe "processCronCatchUp schedule matching" $ do
      it "inserts a job when the schedule matches the tick time" $ \env -> do
        let cron = setOverlap AllowOverlap $ schedule "every-min" "* * * * *" (\_ -> defaultJob (mkSimple "cron-fired"))
            tick = mkTime 2025 6 15 12 0 0
        runM env $ do
          seedSchedules schema table [cron]
          catchUpAt schema table [cron] tick

        jobs <- runM env $ HL.claimNextVisibleJobs (type payload) 10 60
        length jobs `shouldBe` 1
        payload (head jobs) `shouldBe` mkSimple "cron-fired"
        dedupKey (head jobs) `shouldBe` Just (IgnoreDuplicate "arbiter_cron:every-min:2025-06-15T12:00")
        Just row <- runM env $ Ops.getCronScheduleByName schema "every-min"
        CS.lastFiredAt row `shouldBe` Just tick

      it "AllowOverlap: a tick keeps the builder's dedup key" $ \env -> do
        let sharedKey = Just (IgnoreDuplicate "sync-42")
            cron =
              setOverlap AllowOverlap $
                schedule "own-key" "* * * * *" (\_ -> setDedupKey sharedKey (defaultJob (mkSimple "from-cron")))
        runM env $ do
          seedSchedules schema table [cron]
          void $ HL.insertJob (setDedupKey sharedKey (defaultJob (mkSimple "from-app")))
          catchUpAt schema table [cron] (mkTime 2025 6 15 12 0 0)

        jobs <- runM env $ HL.claimNextVisibleJobs (type payload) 10 60
        map payload jobs `shouldBe` [mkSimple "from-app"]

      it "SkipOverlap: a tick replaces the builder's dedup key" $ \env -> do
        let cron =
              schedule
                "skip-own-key"
                "* * * * *"
                (\tick -> setDedupKey (Just (IgnoreDuplicate (formatMinute tick.time))) (defaultJob (mkSimple "skip")))
        runM env $ do
          seedSchedules schema table [cron]
          catchUpAt schema table [cron] (mkTime 2025 6 15 12 0 0)
          catchUpAt schema table [cron] (mkTime 2025 6 15 12 1 0)

        jobs <- runM env $ HL.claimNextVisibleJobs (type payload) 10 60
        map dedupKey jobs `shouldBe` [Just (IgnoreDuplicate "arbiter_cron:skip-own-key")]

      it "advances a failed schedule and continues processing other schedules" $ \env -> do
        let good = setOverlap AllowOverlap $ schedule "good-1" "* * * * *" (\_ -> defaultJob (mkSimple "ok"))
            bad =
              setOverlap AllowOverlap $ schedule "bad-1" "* * * * *" (\_ -> errorWithoutStackTrace "intentional builder failure")
            recovered = bad {cronBuilder = \_ -> defaultJob (mkSimple "recovered")}
            tick = mkTime 2025 6 15 12 0 0
        runM env $ do
          seedSchedules schema table [good, bad]
          catchUpAt schema table [good, bad] tick

        rows <- runM env $ Ops.listCronSchedules schema Nothing
        let getRow scheduleName = lookup scheduleName [(CS.name row, row) | row <- rows]
        case getRow "good-1" of
          Just row -> CS.lastCheckedAt row `shouldBe` Just tick
          Nothing -> expectationFailure "good-1 schedule missing"
        case getRow "bad-1" of
          Just row -> CS.lastCheckedAt row `shouldBe` Just tick
          Nothing -> expectationFailure "bad-1 schedule missing"

        -- The good cron's job was inserted.
        jobs <- runM env $ HL.claimNextVisibleJobs (type payload) 10 60
        map payload jobs `shouldBe` [mkSimple "ok"]

        runM env $ catchUpAt schema table [recovered] (mkTime 2025 6 15 12 1 0)
        recoveredJobs <- runM env $ HL.claimNextVisibleJobs (type payload) 10 60
        map payload recoveredJobs `shouldBe` [mkSimple "recovered"]

      for_
        [ (AllowOverlap, ["2025-06-15T12:01", "2025-06-15T12:02"], ["2025-06-15T12:03"])
        , -- The active job of the first fired tick holds back the later ones.
          (SkipOverlap, ["2025-06-15T12:01"], [])
        ]
        $ \(policy, fired, firedNext) ->
          it (show policy <> ": fires later ticks after the oldest backfill tick keeps failing") $ \env -> do
            let failedTick = mkTime 2025 6 15 12 0 0
                currentTick = mkTime 2025 6 15 12 2 0
                base =
                  setOverlap policy $ schedule "partial-backfill" "* * * * *" $ \tick ->
                    if tick.time == failedTick
                      then errorWithoutStackTrace "persistent builder failure"
                      else defaultJob (mkSimple (formatMinute tick.time))
                cron = setBackfill 600 base
            runM env $ do
              seedSchedules schema table [cron]
              void $ Ops.touchCronChecked schema [cronName cron] (mkTime 2025 6 15 11 59 0)
              catchUpAt schema table [cron] currentTick

            jobs <- runM env $ HL.claimNextVisibleJobs (type payload) 10 60
            map payload jobs `shouldBe` map mkSimple fired
            Just row <- runM env $ Ops.getCronScheduleByName schema (cronName cron)
            CS.lastCheckedAt row `shouldBe` Just currentTick

            runM env $ catchUpAt schema table [cron] (mkTime 2025 6 15 12 3 0)
            next <- runM env $ HL.claimNextVisibleJobs (type payload) 10 60
            map payload next `shouldBe` map mkSimple firedNext

      it "retries a failed newest backfill tick on the next pass" $ \env -> do
        let lastChecked = mkTime 2025 6 15 11 59 0
            failedTick = mkTime 2025 6 15 12 1 0
            nextTick = mkTime 2025 6 15 12 2 0
            base =
              setOverlap AllowOverlap $ schedule "retry-newest" "* * * * *" $ \tick ->
                if tick.time == failedTick
                  then errorWithoutStackTrace "transient builder failure"
                  else defaultJob (mkSimple (formatMinute tick.time))
            cron = setBackfill 600 base
            recovered = cron {cronBuilder = \tick -> defaultJob (mkSimple (formatMinute tick.time))}
        runM env $ do
          seedSchedules schema table [cron]
          void $ Ops.touchCronChecked schema [cronName cron] lastChecked
          catchUpAt schema table [cron] failedTick

        Just held <- runM env $ Ops.getCronScheduleByName schema (cronName cron)
        CS.lastCheckedAt held `shouldBe` Just (mkTime 2025 6 15 12 0 0)

        runM env $ catchUpAt schema table [recovered] nextTick
        jobs <- runM env $ HL.claimNextVisibleJobs (type payload) 10 60
        map payload jobs `shouldBe` map (mkSimple . formatMinute) [mkTime 2025 6 15 12 0 0, failedTick, nextTick]
        Just row <- runM env $ Ops.getCronScheduleByName schema (cronName cron)
        CS.lastCheckedAt row `shouldBe` Just nextTick

      it "retains the backfill watermark while another pool holds the leader lock" $ \env -> do
        let lastChecked = mkTime 2025 6 15 11 59 0
            currentTick = mkTime 2025 6 15 12 1 0
            base =
              setOverlap AllowOverlap $
                schedule "contended-backfill" "* * * * *" (\tick -> defaultJob (mkSimple (formatMinute tick.time)))
            cron = setBackfill 600 base
        runM env $ do
          seedSchedules schema table [cron]
          void $ Ops.touchCronChecked schema [cronName cron] lastChecked
        held <- newEmptyMVar
        release <- newEmptyMVar
        let holdLeader = runM env . withDbTransaction $ do
              got <- Ops.tryAcquireCronLeader schema table (cronName cron)
              liftIO (putMVar held got)
              liftIO (takeMVar release)
        withAsync holdLeader $ \holder -> do
          got <- takeMVar held
          got `shouldBe` True
          runM env $ catchUpAt schema table [cron] currentTick
          Just blocked <- runM env $ Ops.getCronScheduleByName schema (cronName cron)
          CS.lastCheckedAt blocked `shouldBe` Just lastChecked
          putMVar release ()
          wait holder

        runM env $ catchUpAt schema table [cron] currentTick
        jobs <- runM env $ HL.claimNextVisibleJobs (type payload) 10 60
        map payload jobs `shouldBe` map (mkSimple . formatMinute) [mkTime 2025 6 15 12 0 0, currentTick]

      it "warns when the watermark is ahead of the clock" $ \env -> do
        logged <- newIORef []
        let cron = schedule "ahead" "* * * * *" (\_ -> defaultJob (mkSimple "ahead"))
            capture _level msg _context = pushRef logged msg
            tick = mkTime 2025 6 15 12 0 0
            warnings = filter ("ahead of this clock" `T.isInfixOf`) <$> readIORef logged
        cronLog <- newCronLog defaultLogConfig {logDestination = LogCallback capture}
        runM env $ do
          seedSchedules schema table [cron]
          void $ Ops.touchCronChecked schema [cronName cron] (mkTime 2025 6 15 12 1 0)
          processCronCatchUp cronLog schema table [cron] tick
        warnings `shouldReturn` []
        runM env $ do
          void $ Ops.touchCronChecked schema [cronName cron] (mkTime 2025 6 15 13 0 0)
          processCronCatchUp cronLog schema table [cron] tick
        length <$> warnings `shouldReturn` 1

    describe "processRunRequests" $ do
      it "fires a requested schedule at a Manual tick, without advancing the gate" $ \env -> do
        let cron = setOverlap AllowOverlap $ schedule "run-nightly" "0 3 * * *" (defaultJob . mkSimple . T.pack . show)
            minute = mkTime 2025 6 15 12 30 0
        runM env $ do
          seedSchedules schema table [cron]
          _ <- Ops.requestCronRun schema "run-nightly"
          runRequestsAt schema [cron] (mkTime 2025 6 15 12 30 45)

        jobs <- runM env $ HL.claimNextVisibleJobs (type payload) 10 60
        map payload jobs `shouldBe` [mkSimple (T.pack (show Tick {kind = Manual, time = minute}))]

        Just row <- runM env $ Ops.getCronScheduleByName schema "run-nightly"
        CS.runRequestedAt row `shouldBe` Nothing
        CS.lastManualRunAt row `shouldBe` Just minute
        CS.lastFiredAt row `shouldBe` Nothing

      it "keeps the request pending when the insert fails" $ \env -> do
        -- The claim rolls back with the insert. A later pass fires it.
        let failing :: Cron payload
            failing =
              setOverlap AllowOverlap $ schedule "run-atomic" "0 3 * * *" (\_ -> errorWithoutStackTrace "intentional builder failure")
            working = setOverlap AllowOverlap $ schedule "run-atomic" "0 3 * * *" (\_ -> defaultJob (mkSimple "manual"))
            now = mkTime 2025 6 15 12 30 0
        runM env $ do
          seedSchedules schema table [failing]
          _ <- Ops.requestCronRun schema "run-atomic"
          runRequestsAt schema [failing] now

        Just pendingRow <- runM env $ Ops.getCronScheduleByName schema "run-atomic"
        CS.runRequestedAt pendingRow `shouldNotBe` Nothing

        runM env $ runRequestsAt schema [working] now
        jobs <- runM env $ HL.claimNextVisibleJobs (type payload) 10 60
        map payload jobs `shouldBe` [mkSimple "manual"]

        Just firedRow <- runM env $ Ops.getCronScheduleByName schema "run-atomic"
        CS.runRequestedAt firedRow `shouldBe` Nothing

      it "SkipOverlap: a request is skipped while a job is active and leaves last_manual_run_at alone" $ \env -> do
        let cron = schedule "run-skipmark" "0 3 * * *" (\_ -> defaultJob (mkSimple "skip"))
        runM env $ do
          seedSchedules schema table [cron]
          _ <- Ops.requestCronRun schema "run-skipmark"
          runRequestsAt schema [cron] (mkTime 2025 6 15 12 30 0)
          _ <- Ops.requestCronRun schema "run-skipmark"
          runRequestsAt schema [cron] (mkTime 2025 6 15 12 31 0)

        Just row <- runM env $ Ops.getCronScheduleByName schema "run-skipmark"
        CS.lastManualRunAt row `shouldBe` Just (mkTime 2025 6 15 12 30 0)
        jobs <- runM env $ HL.claimNextVisibleJobs (type payload) 10 60
        length jobs `shouldBe` 1

      it "expires a request no pool claimed in time" $ \env -> do
        let cron = setOverlap AllowOverlap $ schedule "run-expire" "0 3 * * *" (\_ -> defaultJob (mkSimple "expire"))
        runM env $ do
          seedSchedules schema table [cron]
          void $ Ops.requestCronRun schema "run-expire"

        withConn connStr $ \conn ->
          void $
            PG.execute
              conn
              (cronUpdate schema "run_requested_at = NOW() - interval '10 minutes'")
              (Only ("run-expire" :: Text))

        now <- getCurrentTime
        runM env $ runRequestsAt schema [cron] now
        jobs <- runM env $ Admin.listJobs (type payload) 100 0
        map payload jobs `shouldBe` []

        Just row <- runM env $ Ops.getCronScheduleByName schema "run-expire"
        CS.runRequestedAt row `shouldBe` Nothing

        outcome <- runM env $ Ops.requestCronRun schema "run-expire"
        outcome `shouldBe` Ops.RunReqStamped

      it "stamps a request that waited for a pool to claim the last one" $ \env -> do
        let cron = setOverlap AllowOverlap $ schedule "run-raced" "0 3 * * *" (\_ -> defaultJob (mkSimple "raced"))
        runM env $ do
          seedSchedules schema table [cron]
          void $ Ops.requestCronRun schema "run-raced"
        let claimRequest conn =
              void $ PG.execute conn (cronUpdate schema "run_requested_at = NULL") (Only ("run-raced" :: Text))
        outcome <- whileHeldThen (withConn connStr) claimRequest (const (pure ())) $ \holderPid release ->
          withAsync (runM env (Ops.requestCronRun schema "run-raced")) $ \request -> do
            awaitBlockedBy (withConn connStr) holderPid 1
            putMVar release ()
            wait request
        outcome `shouldBe` Ops.RunReqStamped

      it "AllowOverlap: a manual run keeps the builder's dedup key" $ \env -> do
        let sharedKey = Just (IgnoreDuplicate "sync-42")
            cron =
              setOverlap AllowOverlap $
                schedule "run-own-key" "0 3 * * *" (\_ -> setDedupKey sharedKey (defaultJob (mkSimple "from-cron")))
        runM env $ do
          seedSchedules schema table [cron]
          void $ HL.insertJob (setDedupKey sharedKey (defaultJob (mkSimple "from-app")))
          _ <- Ops.requestCronRun schema "run-own-key"
          runRequestsAt schema [cron] (mkTime 2025 6 15 12 30 0)

        jobs <- runM env $ HL.claimNextVisibleJobs (type payload) 10 60
        map payload jobs `shouldBe` [mkSimple "from-app"]

      it "AllowOverlap: a manual run does not suppress a Backfill replay" $ \env -> do
        let base =
              setOverlap AllowOverlap $ schedule "run-backfill" "0 * * * *" (\tick -> defaultJob (mkSimple (formatMinute tick.time)))
            cron = setBackfill 86400 base
        runM env $ do
          seedSchedules schema table [cron]
          void $ Ops.touchCronChecked schema ["run-backfill"] (mkTime 2025 6 15 9 0 0)
          _ <- Ops.requestCronRun schema "run-backfill"
          runRequestsAt schema [cron] (mkTime 2025 6 15 12 30 45)
          catchUpAt schema table [cron] (mkTime 2025 6 15 12 30 45)

        jobs <- runM env $ HL.claimNextVisibleJobs (type payload) 10 60
        let expected = map mkSimple ["2025-06-15T10:00", "2025-06-15T11:00", "2025-06-15T12:00", "2025-06-15T12:30"]
        length jobs `shouldBe` length expected
        map payload jobs `shouldSatisfy` all (`elem` expected)
        expected `shouldSatisfy` all (`elem` map payload jobs)

      it "SkipOverlap: a manual run's active job dedups a Backfill replay" $ \env -> do
        let base = schedule "run-skipbf" "0 * * * *" (\tick -> defaultJob (mkSimple (formatMinute tick.time)))
            cron = setBackfill 86400 base
        runM env $ do
          seedSchedules schema table [cron]
          void $ Ops.touchCronChecked schema ["run-skipbf"] (mkTime 2025 6 15 9 0 0)
          _ <- Ops.requestCronRun schema "run-skipbf"
          runRequestsAt schema [cron] (mkTime 2025 6 15 12 30 45)
          catchUpAt schema table [cron] (mkTime 2025 6 15 12 30 45)

        jobs <- runM env $ HL.claimNextVisibleJobs (type payload) 10 60
        map payload jobs `shouldBe` [mkSimple "2025-06-15T12:30"]

      it "claims a request exactly once across pools, then accepts a fresh one" $ \env -> do
        let cron = setOverlap AllowOverlap $ schedule "run-once" "0 3 * * *" (\_ -> defaultJob (mkSimple "once"))
        runM env $ do
          seedSchedules schema table [cron]
          void $ Ops.requestCronRun schema "run-once"

        won <- runM env $ Ops.claimCronRun schema "run-once"
        lost <- runM env $ Ops.claimCronRun schema "run-once"
        fmap CS.name won `shouldBe` Just "run-once"
        fmap CS.name lost `shouldBe` Nothing
        runM env (Ops.requestCronRun schema "run-once") `shouldReturn` Ops.RunReqStamped

      it "disabling a schedule drops its pending request" $ \env -> do
        let cron = setOverlap AllowOverlap $ schedule "run-off" "0 3 * * *" (\_ -> defaultJob (mkSimple "nope"))
        runM env $ do
          seedSchedules schema table [cron]
          _ <- Ops.requestCronRun schema "run-off"
          _ <-
            Ops.updateCronSchedule
              schema
              "run-off"
              CronScheduleUpdate
                { patchExpression = Nothing
                , patchOverlap = Nothing
                , patchTimezone = Nothing
                , patchEnabled = Just False
                }
          runRequestsAt schema [cron] (mkTime 2025 6 15 12 30 0)

        jobs <- runM env $ HL.claimNextVisibleJobs (type payload) 10 60
        length jobs `shouldBe` 0
        Just row <- runM env $ Ops.getCronScheduleByName schema "run-off"
        CS.runRequestedAt row `shouldBe` Nothing

    describe "runCronScheduler" $
      it "writes no schedule row" $ \env -> do
        let cron = setOverlap AllowOverlap $ schedule "scheduler-no-row" "0 3 1 1 *" (\_ -> defaultJob (mkSimple "x"))
        stateVar <- newTVarIO ShuttingDown
        runNowVar <- newTVarIO False
        runM env $ runCronScheduler silentLogConfig stateVar runNowVar schema table [cron]
        rows <- runM env $ Ops.listCronSchedules schema Nothing
        map CS.name rows `shouldBe` []

    describe "schedule rows" $ do
      it "upserts rows" $ \env -> do
        let cj1 = schedule "test-a" "0 3 * * *" (\_ -> defaultJob (mkSimple "a"))
            cj2 = setOverlap AllowOverlap $ schedule "test-b" "*/5 * * * *" (\_ -> defaultJob (mkSimple "b"))
        -- Phase 1: Insert
        runM env $ seedSchedules schema table [cj1, cj2]
        rows <- runM env $ Ops.listCronSchedules schema Nothing
        length rows `shouldBe` 2
        map CS.name rows `shouldBe` ["test-a", "test-b"]
        map CS.defaultExpression rows `shouldBe` ["0 3 * * *", "*/5 * * * *"]

        -- Phase 2: Re-upsert with a modified expression. The row is updated in place.
        let cj1' = schedule "test-a" "*/10 * * * *" (\_ -> defaultJob (mkSimple "a"))
        runM env $ seedSchedules schema table [cj1', cj2]
        rows2 <- runM env $ Ops.listCronSchedules schema Nothing
        length rows2 `shouldBe` 2
        map CS.defaultExpression rows2 `shouldBe` ["*/10 * * * *", "*/5 * * * *"]

      it "skips disabled schedules" $ \env -> do
        let cron = setOverlap AllowOverlap $ schedule "disabled-test" "* * * * *" (\_ -> defaultJob (mkSimple "should-skip"))
        runM env $ do
          seedSchedules schema table [cron]
          _ <-
            Ops.updateCronSchedule
              schema
              "disabled-test"
              CronScheduleUpdate
                { patchExpression = Nothing
                , patchOverlap = Nothing
                , patchTimezone = Nothing
                , patchEnabled = Just False
                }
          catchUpAt schema table [cron] (mkTime 2025 6 15 12 0 0)

        jobs <- runM env $ HL.claimNextVisibleJobs (type payload) 10 60
        length jobs `shouldBe` 0

      it "uses DB expression override over default" $ \env -> do
        -- Create a schedule that fires every minute
        let cron = setOverlap AllowOverlap $ schedule "override-test" "* * * * *" (\_ -> defaultJob (mkSimple "override"))
        runM env $ do
          seedSchedules schema table [cron]
          _ <-
            Ops.updateCronSchedule
              schema
              "override-test"
              CronScheduleUpdate
                { patchExpression = Just (Just "0 3 * * *")
                , patchOverlap = Nothing
                , patchTimezone = Nothing
                , patchEnabled = Nothing
                }
          -- A tick at 12:00 does not fire under the 3am override.
          catchUpAt schema table [cron] (mkTime 2025 6 15 12 0 0)

        jobs <- runM env $ HL.claimNextVisibleJobs (type payload) 10 60
        length jobs `shouldBe` 0

    describe "processCronCatchUp backfill" $ do
      it "does not re-fire ticks whose jobs were already processed" $ \env -> do
        -- After firing and processing the live tick, a second call at the
        -- same minute produces no duplicate. The dedup row is gone once the
        -- job is acked. The watermark blocks the re-fire.
        let cron = setOverlap AllowOverlap $ schedule "no-duplicate" "* * * * *" (\_ -> defaultJob (mkSimple "once"))
            tick = mkTime 2025 6 15 12 0 0
        runM env $ do
          seedSchedules schema table [cron]
          catchUpAt schema table [cron] tick

        claimed <- runM env $ HL.claimNextVisibleJobs (type payload) 100 60
        length claimed `shouldBe` 1
        runM env $ traverse_ (void . HL.ackJob) claimed

        runM env $ catchUpAt schema table [cron] tick
        afterRetry <- runM env $ Admin.listJobs (type payload) 100 0
        afterRetry `shouldBe` []

      it "DST fall-back: a fixed-time schedule fires once after its first job is acked" $ \env -> do
        -- 01:30 America/New_York on 2025-11-02 reads at 05:30Z and 06:30Z.
        let cron =
              setTimezone America__New_York . setOverlap AllowOverlap $
                schedule "fall-back" "30 1 * * *" (\_ -> defaultJob (mkSimple "once"))
            firstPass = mkTime 2025 11 2 5 30 0
            secondPass = mkTime 2025 11 2 6 30 0
        runM env $ do
          seedSchedules schema table [cron]
          catchUpAt schema table [cron] firstPass

        claimed <- runM env $ HL.claimNextVisibleJobs (type payload) 100 60
        length claimed `shouldBe` 1
        runM env $ traverse_ (void . HL.ackJob) claimed

        runM env $ catchUpAt schema table [cron] secondPass
        afterSecond <- runM env $ Admin.listJobs (type payload) 100 0
        afterSecond `shouldBe` []

      it "gate prevents double-fire when last_fired_at already covers the minute" $ \env -> do
        -- Simulates a fast pool that already fired and acked 12:00. The gate
        -- blocks a slow pool retrying the same minute.
        let cron = setOverlap AllowOverlap $ schedule "skew-race" "* * * * *" (\_ -> defaultJob (mkSimple "skew"))
            tick = mkTime 2025 6 15 12 0 0
        runM env $ seedSchedules schema table [cron]
        withConn connStr $ \conn ->
          void $
            PG.execute
              conn
              (cronUpdate schema "last_fired_at = ?")
              (tick, "skew-race" :: Text)
        runM env $ catchUpAt schema table [cron] tick
        jobs <- runM env $ Admin.listJobs (type payload) 100 0
        length jobs `shouldBe` 0

    describe "cron concurrency primitives" $ do
      it "touchCronChecked advances last_checked_at monotonically and matches by name" $ \env -> do
        let cron = setOverlap AllowOverlap $ schedule "touch-test" "* * * * *" (\_ -> defaultJob (mkSimple "x"))
            tEarly = mkTime 2025 6 15 12 0 0
            tLate = mkTime 2025 6 15 12 5 0
        runM env $ seedSchedules schema table [cron]

        nLate <- runM env $ Ops.touchCronChecked schema ["touch-test"] tLate
        nLate `shouldBe` 1
        Just rowLate <- runM env $ Ops.getCronScheduleByName schema "touch-test"
        CS.lastCheckedAt rowLate `shouldBe` Just tLate

        -- An earlier watermark does not write the row.
        nEarly <- runM env $ Ops.touchCronChecked schema ["touch-test"] tEarly
        nEarly `shouldBe` 0
        Just rowEarly <- runM env $ Ops.getCronScheduleByName schema "touch-test"
        CS.lastCheckedAt rowEarly `shouldBe` Just tLate

        -- An unknown name matches nothing.
        nMiss <- runM env $ Ops.touchCronChecked schema ["no-such-schedule"] tLate
        nMiss `shouldBe` 0

      it "tryAcquireCronLeader is mutually exclusive per (schema, queue, name) and releases on commit" $ \env -> do
        let acquire = Ops.tryAcquireCronLeader schema table
        held <- newEmptyMVar
        release <- newEmptyMVar
        -- The advisory lock is transaction-scoped. The holder's transaction stays open to hold it.
        let holdLeader = runM env . withDbTransaction $ do
              got <- acquire "leader"
              liftIO (putMVar held got)
              liftIO (takeMVar release)
        withAsync holdLeader $ \holder -> do
          got1 <- takeMVar held
          got1 `shouldBe` True

          -- The holder still has "leader". A second transaction loses on the same key.
          -- A different schedule name is independent.
          (got2, got3) <- runM env . withDbTransaction $ (,) <$> acquire "leader" <*> acquire "other"
          got2 `shouldBe` False
          got3 `shouldBe` True

          -- Once the holder commits, "leader" is free for a fresh transaction.
          putMVar release ()
          wait holder
          got4 <- runM env . withDbTransaction $ acquire "leader"
          got4 `shouldBe` True
