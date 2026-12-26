{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeFamilies #-}
{-# OPTIONS_GHC -Wno-incomplete-uni-patterns -Wno-x-partial #-}

-- | Cron scheduler tests, instantiated for each backend.
module Arbiter.Test.Worker.Cron (cronSpec) where

import Arbiter.Core.Admin qualified as Admin
import Arbiter.Core.CronSchedule (CronScheduleUpdate (..))
import Arbiter.Core.CronSchedule qualified as CS
import Arbiter.Core.HighLevel (QueueOperation)
import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.Types (DedupKey (IgnoreDuplicate), JobRead, dedupKey, defaultJob, payload, setDedupKey)
import Arbiter.Core.MonadArbiter (withDbTransaction)
import Arbiter.Core.Operations qualified as Ops
import Arbiter.Worker (WorkerState (ShuttingDown))
import Arbiter.Worker.Cron
  ( BackfillPolicy (..)
  , CronJob (..)
  , OverlapPolicy (..)
  , Tick (..)
  , TickKind (..)
  , cronJob
  , cronJobInTimezone
  , formatMinute
  , initCronSchedules
  , newCronLog
  , processCronCatchUp
  , processRunRequests
  , runCronScheduler
  )
import Arbiter.Worker.Logger (silentLogConfig)
import Control.Monad (void)
import Control.Monad.IO.Class (liftIO)
import Data.Foldable (traverse_)
import Data.Maybe (isJust)
import Data.Text (Text)
import Data.Text qualified as T
import Data.Time (UTCTime, getCurrentTime)
import Database.PostgreSQL.Simple (Only (..))
import Database.PostgreSQL.Simple qualified as PG
import Test.Hspec (Spec, before, describe, expectationFailure, it, shouldBe, shouldNotBe, shouldSatisfy)
import UnliftIO (newEmptyMVar, newTVarIO, putMVar, takeMVar)
import UnliftIO.Async (wait, withAsync)

import Arbiter.Test.Setup (mkTime, toQuery, withConn)
import Arbiter.Test.Worker.Backend (TestBackend (..))

-- | 'processCronCatchUp' under a fresh gate store.
catchUpAt
  :: (QueueOperation m payload)
  => Text
  -> Text
  -> [CronJob payload]
  -> UTCTime
  -> m ()
catchUpAt schema table jobs tick = do
  cronLog <- newCronLog silentLogConfig
  processCronCatchUp cronLog schema table jobs tick

-- | 'processRunRequests' under a fresh gate store.
runRequestsAt
  :: (QueueOperation m payload)
  => Text
  -> [CronJob payload]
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
        let Right cron =
              cronJob
                "every-min"
                "* * * * *"
                AllowOverlap
                (\_ -> defaultJob (mkSimple "cron-fired"))
            tick = mkTime 2025 6 15 12 0 0
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
          catchUpAt schema table [cron] tick

        jobs <- runM env $ HL.claimNextVisibleJobs 10 60 :: IO [JobRead payload]
        length jobs `shouldBe` 1
        payload (head jobs) `shouldBe` mkSimple "cron-fired"
        dedupKey (head jobs) `shouldBe` Just (IgnoreDuplicate "arbiter_cron:every-min:2025-06-15T12:00")

      it "does not insert a job when the schedule does not match" $ \env -> do
        -- "0 3 * * *" matches only at 03:00
        let Right cron =
              cronJob
                "nightly"
                "0 3 * * *"
                SkipOverlap
                (\_ -> defaultJob (mkSimple "should-not-fire"))
            tick = mkTime 2025 6 15 12 0 0 -- 12:00
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
          catchUpAt schema table [cron] tick

        jobs <- runM env $ HL.claimNextVisibleJobs 10 60 :: IO [JobRead payload]
        length jobs `shouldBe` 0

      it "SkipOverlap: two ticks at different times produce only 1 job" $ \env -> do
        let Right cron =
              cronJob
                "every-min"
                "* * * * *"
                SkipOverlap
                (\_ -> defaultJob (mkSimple "skip-test"))
            tick1 = mkTime 2025 6 15 12 0 0
            tick2 = mkTime 2025 6 15 12 1 0
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
          catchUpAt schema table [cron] tick1
          catchUpAt schema table [cron] tick2

        jobs <- runM env $ HL.claimNextVisibleJobs 10 60 :: IO [JobRead payload]
        -- Both ticks produce the same dedup key "arbiter_cron:every-min". One job results.
        length jobs `shouldBe` 1

      it "AllowOverlap: two ticks at different times produce 2 jobs" $ \env -> do
        let Right cron =
              cronJob
                "every-min"
                "* * * * *"
                AllowOverlap
                (\_ -> defaultJob (mkSimple "overlap-test"))
            tick1 = mkTime 2025 6 15 12 0 0
            tick2 = mkTime 2025 6 15 12 1 0
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
          catchUpAt schema table [cron] tick1
          catchUpAt schema table [cron] tick2

        jobs <- runM env $ HL.claimNextVisibleJobs 10 60 :: IO [JobRead payload]
        length jobs `shouldBe` 2

      it "AllowOverlap: a tick keeps the builder's dedup key" $ \env -> do
        let sharedKey = Just (IgnoreDuplicate "sync-42")
            Right cron =
              cronJob
                "own-key"
                "* * * * *"
                AllowOverlap
                (\_ -> setDedupKey sharedKey (defaultJob (mkSimple "from-cron")))
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
          void $ HL.insertJob (setDedupKey sharedKey (defaultJob (mkSimple "from-app")))
          catchUpAt schema table [cron] (mkTime 2025 6 15 12 0 0)

        jobs <- runM env $ HL.claimNextVisibleJobs 10 60 :: IO [JobRead payload]
        map payload jobs `shouldBe` [mkSimple "from-app"]

      it "SkipOverlap: a tick replaces the builder's dedup key" $ \env -> do
        let Right cron =
              cronJob
                "skip-own-key"
                "* * * * *"
                SkipOverlap
                (\tick -> setDedupKey (Just (IgnoreDuplicate (formatMinute tick.time))) (defaultJob (mkSimple "skip")))
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
          catchUpAt schema table [cron] (mkTime 2025 6 15 12 0 0)
          catchUpAt schema table [cron] (mkTime 2025 6 15 12 1 0)

        jobs <- runM env $ HL.claimNextVisibleJobs 10 60 :: IO [JobRead payload]
        map dedupKey jobs `shouldBe` [Just (IgnoreDuplicate "arbiter_cron:skip-own-key")]

      it "only matching schedules fire when multiple are provided" $ \env -> do
        let Right cjAlways =
              cronJob
                "always"
                "* * * * *"
                AllowOverlap
                (\_ -> defaultJob (mkSimple "always-fires"))
            Right cjNever =
              cronJob
                "nightly"
                "0 3 * * *"
                AllowOverlap
                (\_ -> defaultJob (mkSimple "should-not-fire"))
            tick = mkTime 2025 6 15 12 0 0 -- 12:00
        runM env $ do
          initCronSchedules silentLogConfig table [cjAlways, cjNever]
          catchUpAt schema table [cjAlways, cjNever] tick

        jobs <- runM env $ HL.claimNextVisibleJobs 10 60 :: IO [JobRead payload]
        length jobs `shouldBe` 1
        payload (head jobs) `shouldBe` mkSimple "always-fires"

      it "cronJobMake receives the tick time" $ \env -> do
        let Right cron =
              cronJob
                "time-check"
                "* * * * *"
                AllowOverlap
                (\cronTick -> defaultJob (mkSimple (formatMinute cronTick.time)))
            tick = mkTime 2025 6 15 14 30 0
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
          catchUpAt schema table [cron] tick

        jobs <- runM env $ HL.claimNextVisibleJobs 10 60 :: IO [JobRead payload]
        length jobs `shouldBe` 1
        payload (head jobs) `shouldBe` mkSimple "2025-06-15T14:30"

      it "advances a failed schedule and continues processing other schedules" $ \env -> do
        let Right good =
              cronJob
                "good-1"
                "* * * * *"
                AllowOverlap
                (\_ -> defaultJob (mkSimple "ok"))
            Right bad =
              cronJob
                "bad-1"
                "* * * * *"
                AllowOverlap
                (\_ -> errorWithoutStackTrace "intentional builder failure")
            recovered = bad {builder = \_ -> defaultJob (mkSimple "recovered")}
            tick = mkTime 2025 6 15 12 0 0
        runM env $ do
          initCronSchedules silentLogConfig table [good, bad]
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
        jobs <- runM env $ HL.claimNextVisibleJobs 10 60 :: IO [JobRead payload]
        map payload jobs `shouldBe` [mkSimple "ok"]

        runM env $ catchUpAt schema table [recovered] (mkTime 2025 6 15 12 1 0)
        recoveredJobs <- runM env $ HL.claimNextVisibleJobs 10 60 :: IO [JobRead payload]
        map payload recoveredJobs `shouldBe` [mkSimple "recovered"]

      it "fires later backfill and live ticks after a tick keeps failing" $ \env -> do
        let failedTick = mkTime 2025 6 15 12 0 0
            currentTick = mkTime 2025 6 15 12 2 0
            Right base =
              cronJob "partial-backfill" "* * * * *" AllowOverlap $ \tick ->
                if tick.time == failedTick
                  then errorWithoutStackTrace "persistent builder failure"
                  else defaultJob (mkSimple (formatMinute tick.time))
            cron = base {backfill = Backfill 600}
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
          void $ Ops.touchCronChecked schema [name cron] (mkTime 2025 6 15 11 59 0)
          catchUpAt schema table [cron] currentTick

        jobs <- runM env $ HL.claimNextVisibleJobs 10 60 :: IO [JobRead payload]
        map payload jobs `shouldBe` map (mkSimple . formatMinute) [mkTime 2025 6 15 12 1 0, currentTick]
        Just row <- runM env $ Ops.getCronScheduleByName schema (name cron)
        CS.lastCheckedAt row `shouldBe` Just currentTick

        runM env $ catchUpAt schema table [cron] (mkTime 2025 6 15 12 3 0)
        next <- runM env $ HL.claimNextVisibleJobs 10 60 :: IO [JobRead payload]
        map payload next `shouldBe` [mkSimple "2025-06-15T12:03"]

      it "retries a failed newest backfill tick on the next pass" $ \env -> do
        let lastChecked = mkTime 2025 6 15 11 59 0
            failedTick = mkTime 2025 6 15 12 1 0
            nextTick = mkTime 2025 6 15 12 2 0
            Right base =
              cronJob "retry-newest" "* * * * *" AllowOverlap $ \tick ->
                if tick.time == failedTick
                  then errorWithoutStackTrace "transient builder failure"
                  else defaultJob (mkSimple (formatMinute tick.time))
            cron = base {backfill = Backfill 600}
            recovered = cron {builder = \tick -> defaultJob (mkSimple (formatMinute tick.time))}
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
          void $ Ops.touchCronChecked schema [name cron] lastChecked
          catchUpAt schema table [cron] failedTick

        Just held <- runM env $ Ops.getCronScheduleByName schema (name cron)
        CS.lastCheckedAt held `shouldBe` Just (mkTime 2025 6 15 12 0 0)

        runM env $ catchUpAt schema table [recovered] nextTick
        jobs <- runM env $ HL.claimNextVisibleJobs 10 60 :: IO [JobRead payload]
        map payload jobs `shouldBe` map (mkSimple . formatMinute) [mkTime 2025 6 15 12 0 0, failedTick, nextTick]
        Just row <- runM env $ Ops.getCronScheduleByName schema (name cron)
        CS.lastCheckedAt row `shouldBe` Just nextTick

      it "fires a later SkipOverlap tick after the oldest backfill tick fails" $ \env -> do
        let failedTick = mkTime 2025 6 15 12 0 0
            currentTick = mkTime 2025 6 15 12 2 0
            Right base =
              cronJob "skip-failed" "* * * * *" SkipOverlap $ \tick ->
                if tick.time == failedTick
                  then errorWithoutStackTrace "persistent builder failure"
                  else defaultJob (mkSimple (formatMinute tick.time))
            cron = base {backfill = Backfill 600}
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
          void $ Ops.touchCronChecked schema [name cron] (mkTime 2025 6 15 11 59 0)
          catchUpAt schema table [cron] currentTick

        jobs <- runM env $ HL.claimNextVisibleJobs 10 60 :: IO [JobRead payload]
        map payload jobs `shouldBe` [mkSimple "2025-06-15T12:01"]
        Just row <- runM env $ Ops.getCronScheduleByName schema (name cron)
        CS.lastCheckedAt row `shouldBe` Just currentTick

      it "retains the backfill watermark while another pool holds the leader lock" $ \env -> do
        let lastChecked = mkTime 2025 6 15 11 59 0
            currentTick = mkTime 2025 6 15 12 1 0
            Right base = cronJob "contended-backfill" "* * * * *" AllowOverlap (\tick -> defaultJob (mkSimple (formatMinute tick.time)))
            cron = base {backfill = Backfill 600}
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
          void $ Ops.touchCronChecked schema [name cron] lastChecked
        held <- newEmptyMVar
        release <- newEmptyMVar
        let holdLeader = runM env . withDbTransaction $ do
              got <- Ops.tryAcquireCronLeader schema table (name cron)
              liftIO (putMVar held got)
              liftIO (takeMVar release)
        withAsync holdLeader $ \holder -> do
          got <- takeMVar held
          got `shouldBe` True
          runM env $ catchUpAt schema table [cron] currentTick
          Just blocked <- runM env $ Ops.getCronScheduleByName schema (name cron)
          CS.lastCheckedAt blocked `shouldBe` Just lastChecked
          putMVar release ()
          wait holder

        runM env $ catchUpAt schema table [cron] currentTick
        jobs <- runM env $ HL.claimNextVisibleJobs 10 60 :: IO [JobRead payload]
        map payload jobs `shouldBe` map (mkSimple . formatMinute) [mkTime 2025 6 15 12 0 0, currentTick]

    describe "processRunRequests" $ do
      it "fires a requested schedule the tick would not match" $ \env -> do
        let Right cron =
              cronJob
                "run-nightly"
                "0 3 * * *"
                AllowOverlap
                (\_ -> defaultJob (mkSimple "manual"))
            now = mkTime 2025 6 15 12 30 0
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
          _ <- Ops.requestCronRun schema "run-nightly"
          runRequestsAt schema [cron] now

        jobs <- runM env $ HL.claimNextVisibleJobs 10 60 :: IO [JobRead payload]
        map payload jobs `shouldBe` [mkSimple "manual"]

        Just row <- runM env $ Ops.getCronScheduleByName schema "run-nightly"
        CS.runRequestedAt row `shouldBe` Nothing

      it "keeps the request pending when the insert fails" $ \env -> do
        -- The claim rolls back with the insert. A later pass fires it.
        let failing :: CronJob payload
            Right failing =
              cronJob
                "run-atomic"
                "0 3 * * *"
                AllowOverlap
                (\_ -> errorWithoutStackTrace "intentional builder failure")
            Right working = cronJob "run-atomic" "0 3 * * *" AllowOverlap (\_ -> defaultJob (mkSimple "manual"))
            now = mkTime 2025 6 15 12 30 0
        runM env $ do
          initCronSchedules silentLogConfig table [failing]
          _ <- Ops.requestCronRun schema "run-atomic"
          runRequestsAt schema [failing] now

        Just pendingRow <- runM env $ Ops.getCronScheduleByName schema "run-atomic"
        CS.runRequestedAt pendingRow `shouldNotBe` Nothing

        runM env $ runRequestsAt schema [working] now
        jobs <- runM env $ HL.claimNextVisibleJobs 10 60 :: IO [JobRead payload]
        map payload jobs `shouldBe` [mkSimple "manual"]

        Just firedRow <- runM env $ Ops.getCronScheduleByName schema "run-atomic"
        CS.runRequestedAt firedRow `shouldBe` Nothing

      it "records the manual run at the tick without advancing the gate" $ \env -> do
        let Right cron = cronJob "run-gate" "0 3 * * *" AllowOverlap (\_ -> defaultJob (mkSimple "gate"))
            now = mkTime 2025 6 15 12 30 45
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
          _ <- Ops.requestCronRun schema "run-gate"
          runRequestsAt schema [cron] now

        Just row <- runM env $ Ops.getCronScheduleByName schema "run-gate"
        CS.lastManualRunAt row `shouldBe` Just (mkTime 2025 6 15 12 30 0)
        CS.lastFiredAt row `shouldBe` Nothing

      it "leaves last_manual_run_at alone when the run is skipped" $ \env -> do
        let Right cron = cronJob "run-skipmark" "0 3 * * *" SkipOverlap (\_ -> defaultJob (mkSimple "skip"))
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
          _ <- Ops.requestCronRun schema "run-skipmark"
          runRequestsAt schema [cron] (mkTime 2025 6 15 12 30 0)
          _ <- Ops.requestCronRun schema "run-skipmark"
          runRequestsAt schema [cron] (mkTime 2025 6 15 12 31 0)

        Just row <- runM env $ Ops.getCronScheduleByName schema "run-skipmark"
        CS.lastManualRunAt row `shouldBe` Just (mkTime 2025 6 15 12 30 0)

      it "expires a request no pool claimed in time" $ \env -> do
        let Right cron = cronJob "run-expire" "0 3 * * *" AllowOverlap (\_ -> defaultJob (mkSimple "expire"))
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
          void $ Ops.requestCronRun schema "run-expire"

        withConn connStr $ \conn ->
          void $
            PG.execute
              conn
              (cronUpdate schema "run_requested_at = NOW() - interval '10 minutes'")
              (Only ("run-expire" :: Text))

        now <- getCurrentTime
        runM env $ runRequestsAt schema [cron] now
        jobs <- runM env $ Admin.listJobs 100 0 :: IO [JobRead payload]
        map payload jobs `shouldBe` []

        Just row <- runM env $ Ops.getCronScheduleByName schema "run-expire"
        CS.runRequestedAt row `shouldBe` Nothing

        outcome <- runM env $ Ops.requestCronRun schema "run-expire"
        outcome `shouldBe` Ops.RunReqStamped

      it "AllowOverlap: a manual run keeps the builder's dedup key" $ \env -> do
        let sharedKey = Just (IgnoreDuplicate "sync-42")
            Right cron =
              cronJob
                "run-own-key"
                "0 3 * * *"
                AllowOverlap
                (\_ -> setDedupKey sharedKey (defaultJob (mkSimple "from-cron")))
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
          void $ HL.insertJob (setDedupKey sharedKey (defaultJob (mkSimple "from-app")))
          _ <- Ops.requestCronRun schema "run-own-key"
          runRequestsAt schema [cron] (mkTime 2025 6 15 12 30 0)

        jobs <- runM env $ HL.claimNextVisibleJobs 10 60 :: IO [JobRead payload]
        map payload jobs `shouldBe` [mkSimple "from-app"]

      it "AllowOverlap: a manual run does not suppress a Backfill replay" $ \env -> do
        let Right base =
              cronJob
                "run-backfill"
                "0 * * * *"
                AllowOverlap
                (\tick -> defaultJob (mkSimple (formatMinute tick.time)))
            cron = base {backfill = Backfill 86400}
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
          void $ Ops.touchCronChecked schema ["run-backfill"] (mkTime 2025 6 15 9 0 0)
          _ <- Ops.requestCronRun schema "run-backfill"
          runRequestsAt schema [cron] (mkTime 2025 6 15 12 30 45)
          catchUpAt schema table [cron] (mkTime 2025 6 15 12 30 45)

        jobs <- runM env $ HL.claimNextVisibleJobs 10 60 :: IO [JobRead payload]
        let expected = map mkSimple ["2025-06-15T10:00", "2025-06-15T11:00", "2025-06-15T12:00", "2025-06-15T12:30"]
        length jobs `shouldBe` length expected
        map payload jobs `shouldSatisfy` all (`elem` expected)
        expected `shouldSatisfy` all (`elem` map payload jobs)

      it "SkipOverlap: a manual run's active job dedups a Backfill replay" $ \env -> do
        let Right base =
              cronJob
                "run-skipbf"
                "0 * * * *"
                SkipOverlap
                (\tick -> defaultJob (mkSimple (formatMinute tick.time)))
            cron = base {backfill = Backfill 86400}
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
          void $ Ops.touchCronChecked schema ["run-skipbf"] (mkTime 2025 6 15 9 0 0)
          _ <- Ops.requestCronRun schema "run-skipbf"
          runRequestsAt schema [cron] (mkTime 2025 6 15 12 30 45)
          catchUpAt schema table [cron] (mkTime 2025 6 15 12 30 45)

        jobs <- runM env $ HL.claimNextVisibleJobs 10 60 :: IO [JobRead payload]
        map payload jobs `shouldBe` [mkSimple "2025-06-15T12:30"]

      it "does nothing without a pending request" $ \env -> do
        let Right cron = cronJob "run-none" "0 3 * * *" AllowOverlap (\_ -> defaultJob (mkSimple "nope"))
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
          runRequestsAt schema [cron] (mkTime 2025 6 15 12 30 0)

        jobs <- runM env $ HL.claimNextVisibleJobs 10 60 :: IO [JobRead payload]
        length jobs `shouldBe` 0

      it "passes the builder a minute-truncated Manual tick" $ \env -> do
        let Right cron =
              cronJob
                "run-tick"
                "0 3 * * *"
                AllowOverlap
                (\tick -> defaultJob (mkSimple (T.pack (show tick))))
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
          _ <- Ops.requestCronRun schema "run-tick"
          runRequestsAt schema [cron] (mkTime 2025 6 15 12 30 45)

        jobs <- runM env $ HL.claimNextVisibleJobs 10 60 :: IO [JobRead payload]
        map payload jobs `shouldBe` [mkSimple (T.pack (show Tick {kind = Manual, time = mkTime 2025 6 15 12 30 0}))]

      it "refuses a second request while one is still pending" $ \env -> do
        let Right cron = cronJob "run-coalesce" "0 3 * * *" AllowOverlap (\_ -> defaultJob (mkSimple "once"))
        outcomes <- runM env $ do
          initCronSchedules silentLogConfig table [cron]
          first <- Ops.requestCronRun schema "run-coalesce"
          second <- Ops.requestCronRun schema "run-coalesce"
          pure (first, second)
        outcomes `shouldBe` (Ops.RunReqStamped, Ops.RunReqPending)

      it "accepts a fresh request once the pending one is claimed" $ \env -> do
        let Right cron = cronJob "run-again" "0 3 * * *" AllowOverlap (\_ -> defaultJob (mkSimple "again"))
        outcome <- runM env $ do
          initCronSchedules silentLogConfig table [cron]
          _ <- Ops.requestCronRun schema "run-again"
          _ <- Ops.claimCronRun schema "run-again"
          Ops.requestCronRun schema "run-again"
        outcome `shouldBe` Ops.RunReqStamped

      it "claims a request exactly once across pools" $ \env -> do
        let Right cron = cronJob "run-once" "0 3 * * *" AllowOverlap (\_ -> defaultJob (mkSimple "once"))
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
          void $ Ops.requestCronRun schema "run-once"

        won <- runM env $ Ops.claimCronRun schema "run-once"
        lost <- runM env $ Ops.claimCronRun schema "run-once"
        fmap CS.name won `shouldBe` Just "run-once"
        fmap CS.name lost `shouldBe` Nothing

      it "SkipOverlap: a request is skipped while a job is already active" $ \env -> do
        let Right cron = cronJob "run-skip" "0 3 * * *" SkipOverlap (\_ -> defaultJob (mkSimple "skip"))
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
          _ <- Ops.requestCronRun schema "run-skip"
          runRequestsAt schema [cron] (mkTime 2025 6 15 12 30 0)
          _ <- Ops.requestCronRun schema "run-skip"
          runRequestsAt schema [cron] (mkTime 2025 6 15 12 31 0)

        jobs <- runM env $ HL.claimNextVisibleJobs 10 60 :: IO [JobRead payload]
        length jobs `shouldBe` 1

      it "disabling a schedule drops its pending request" $ \env -> do
        let Right cron = cronJob "run-off" "0 3 * * *" AllowOverlap (\_ -> defaultJob (mkSimple "nope"))
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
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

        jobs <- runM env $ HL.claimNextVisibleJobs 10 60 :: IO [JobRead payload]
        length jobs `shouldBe` 0
        Just row <- runM env $ Ops.getCronScheduleByName schema "run-off"
        CS.runRequestedAt row `shouldBe` Nothing

    describe "runCronScheduler" $
      it "writes no schedule row" $ \env -> do
        let Right cron = cronJob "scheduler-no-row" "0 3 1 1 *" AllowOverlap (\_ -> defaultJob (mkSimple "x"))
        stateVar <- newTVarIO ShuttingDown
        runNowVar <- newTVarIO False
        runM env $ runCronScheduler silentLogConfig stateVar runNowVar schema table [cron]
        rows <- runM env $ Ops.listCronSchedules schema Nothing
        map CS.name rows `shouldBe` []

    describe "initCronSchedules" $ do
      it "upserts rows" $ \env -> do
        let Right cj1 = cronJob "test-a" "0 3 * * *" SkipOverlap (\_ -> defaultJob (mkSimple "a"))
            Right cj2 = cronJob "test-b" "*/5 * * * *" AllowOverlap (\_ -> defaultJob (mkSimple "b"))
        -- Phase 1: Insert
        runM env $ initCronSchedules silentLogConfig table [cj1, cj2]
        rows <- runM env $ Ops.listCronSchedules schema Nothing
        length rows `shouldBe` 2
        map CS.name rows `shouldBe` ["test-a", "test-b"]
        map CS.defaultExpression rows `shouldBe` ["0 3 * * *", "*/5 * * * *"]

        -- Phase 2: Re-upsert with a modified expression. The row is updated in place.
        let Right cj1' = cronJob "test-a" "*/10 * * * *" SkipOverlap (\_ -> defaultJob (mkSimple "a"))
        runM env $ initCronSchedules silentLogConfig table [cj1', cj2]
        rows2 <- runM env $ Ops.listCronSchedules schema Nothing
        length rows2 `shouldBe` 2
        map CS.defaultExpression rows2 `shouldBe` ["*/10 * * * *", "*/5 * * * *"]

      it "skips disabled schedules" $ \env -> do
        let Right cron = cronJob "disabled-test" "* * * * *" AllowOverlap (\_ -> defaultJob (mkSimple "should-skip"))
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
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

        jobs <- runM env $ HL.claimNextVisibleJobs 10 60 :: IO [JobRead payload]
        length jobs `shouldBe` 0

      it "uses DB expression override over default" $ \env -> do
        -- Create a schedule that fires every minute
        let Right cron = cronJob "override-test" "* * * * *" AllowOverlap (\_ -> defaultJob (mkSimple "override"))
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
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

        jobs <- runM env $ HL.claimNextVisibleJobs 10 60 :: IO [JobRead payload]
        length jobs `shouldBe` 0

      it "updates last_fired_at on successful fire" $ \env -> do
        let Right cron = cronJob "fire-test" "* * * * *" AllowOverlap (\_ -> defaultJob (mkSimple "fire"))
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
          catchUpAt schema table [cron] (mkTime 2025 6 15 12 0 0)

        mRow <- runM env $ Ops.getCronScheduleByName schema "fire-test"
        case mRow of
          Nothing -> expectationFailure "Expected cron schedule row to exist"
          Just row -> CS.lastFiredAt row `shouldSatisfy` isJust

    describe "processCronCatchUp backfill" $ do
      it "fires every missed minute for schedules with Backfill policy" $ \env -> do
        -- Simulate a scheduler wake-up after a 5-minute gap. last_checked_at
        -- is 5 minutes in the past. With Backfill 600 (10 min window) the
        -- catch-up fires a job for each missed minute.
        let Right base =
              cronJob
                "catchup-backfill"
                "* * * * *"
                AllowOverlap
                (\tick -> defaultJob (mkSimple (formatMinute tick.time)))
            cron = base {backfill = Backfill 600}
        runM env $ initCronSchedules silentLogConfig table [cron]

        withConn connStr $ \conn ->
          void $
            PG.execute
              conn
              (cronUpdate schema "last_checked_at = NOW() - interval '5 minutes'")
              (Only ("catchup-backfill" :: Text))

        now <- getCurrentTime
        runM env $ catchUpAt schema table [cron] now

        jobs <- runM env $ Admin.listJobs 100 0 :: IO [JobRead payload]
        -- Expect at least 5 missed minutes plus the current one.
        length jobs `shouldSatisfy` (>= 5)

      it "does not replay missed minutes for NoBackfill schedules" $ \env -> do
        -- NoBackfill replays no stale ticks. With a stale last_checked_at, only
        -- the current minute fires.
        let Right cron =
              cronJob
                "catchup-nobackfill"
                "* * * * *"
                AllowOverlap
                (\_ -> defaultJob (mkSimple "no-replay"))
        runM env $ initCronSchedules silentLogConfig table [cron]

        withConn connStr $ \conn ->
          void $
            PG.execute
              conn
              (cronUpdate schema "last_checked_at = NOW() - interval '5 minutes'")
              (Only ("catchup-nobackfill" :: Text))

        now <- getCurrentTime
        runM env $ catchUpAt schema table [cron] now

        jobs <- runM env $ Admin.listJobs 100 0 :: IO [JobRead payload]
        length jobs `shouldBe` 1

      it "fires only the current minute when last_checked_at is null" $ \env -> do
        -- A fresh schedule with no last_checked_at replays no earlier ticks,
        -- whatever the policy.
        let Right base =
              cronJob
                "fresh"
                "* * * * *"
                AllowOverlap
                (\_ -> defaultJob (mkSimple "fresh"))
            cron = base {backfill = Backfill 3600}
        runM env $ initCronSchedules silentLogConfig table [cron]

        now <- getCurrentTime
        runM env $ catchUpAt schema table [cron] now

        jobs <- runM env $ Admin.listJobs 100 0 :: IO [JobRead payload]
        length jobs `shouldBe` 1

      it "sets last_checked_at to currentTick" $ \env -> do
        -- Under slow processing the watermark equals the 'now' passed in.
        let Right cron =
              cronJob "watermark" "* * * * *" AllowOverlap (\_ -> defaultJob (mkSimple "x"))
            currentTickPast = mkTime 2025 6 15 12 0 0
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
          catchUpAt schema table [cron] currentTickPast

        rows <- runM env $ Ops.listCronSchedules schema Nothing
        case lookup "watermark" [(CS.name row, row) | row <- rows] of
          Just row -> CS.lastCheckedAt row `shouldBe` Just currentTickPast
          Nothing -> expectationFailure "watermark schedule missing"

      it "does not advance last_checked_at backwards" $ \env -> do
        -- Concurrent pools can have skewed clocks.
        let Right cron =
              cronJob "monotonic" "* * * * *" AllowOverlap (\_ -> defaultJob (mkSimple "x"))
            later = mkTime 2025 6 15 12 5 0
            earlier = mkTime 2025 6 15 12 0 0
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
          catchUpAt schema table [cron] later
          catchUpAt schema table [cron] earlier

        rows <- runM env $ Ops.listCronSchedules schema Nothing
        case lookup "monotonic" [(CS.name row, row) | row <- rows] of
          Just row -> CS.lastCheckedAt row `shouldBe` Just later
          Nothing -> expectationFailure "monotonic schedule missing"

      it "does not re-fire ticks whose jobs were already processed" $ \env -> do
        -- After firing and processing the live tick, a second call at the
        -- same minute produces no duplicate. The dedup row is gone once the
        -- job is acked. The watermark blocks the re-fire.
        let Right cron =
              cronJob
                "no-duplicate"
                "* * * * *"
                AllowOverlap
                (\_ -> defaultJob (mkSimple "once"))
            tick = mkTime 2025 6 15 12 0 0
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
          catchUpAt schema table [cron] tick

        claimed <- runM env $ HL.claimNextVisibleJobs 100 60 :: IO [JobRead payload]
        length claimed `shouldBe` 1
        runM env $ traverse_ (void . HL.ackJob) claimed

        runM env $ catchUpAt schema table [cron] tick
        afterRetry <- runM env $ Admin.listJobs 100 0 :: IO [JobRead payload]
        afterRetry `shouldBe` []

      it "DST fall-back: a fixed-time schedule fires once after its first job is acked" $ \env -> do
        -- 01:30 America/New_York on 2025-11-02 reads at 05:30Z and 06:30Z.
        let Right cron =
              cronJobInTimezone
                "fall-back"
                "America/New_York"
                "30 1 * * *"
                AllowOverlap
                (\_ -> defaultJob (mkSimple "once"))
            firstPass = mkTime 2025 11 2 5 30 0
            secondPass = mkTime 2025 11 2 6 30 0
        runM env $ do
          initCronSchedules silentLogConfig table [cron]
          catchUpAt schema table [cron] firstPass

        claimed <- runM env $ HL.claimNextVisibleJobs 100 60 :: IO [JobRead payload]
        length claimed `shouldBe` 1
        runM env $ traverse_ (void . HL.ackJob) claimed

        runM env $ catchUpAt schema table [cron] secondPass
        afterSecond <- runM env $ Admin.listJobs 100 0 :: IO [JobRead payload]
        afterSecond `shouldBe` []

      it "gate prevents double-fire when last_fired_at already covers the minute" $ \env -> do
        -- Simulates a fast pool that already fired and acked 12:00. The gate
        -- blocks a slow pool retrying the same minute.
        let Right cron = cronJob "skew-race" "* * * * *" AllowOverlap (\_ -> defaultJob (mkSimple "skew"))
            tick = mkTime 2025 6 15 12 0 0
        runM env $ initCronSchedules silentLogConfig table [cron]
        withConn connStr $ \conn ->
          void $
            PG.execute
              conn
              (cronUpdate schema "last_fired_at = ?")
              (tick, "skew-race" :: Text)
        runM env $ catchUpAt schema table [cron] tick
        jobs <- runM env $ Admin.listJobs 100 0 :: IO [JobRead payload]
        length jobs `shouldBe` 0

      it "gate lets the next minute through after firing the previous one" $ \env -> do
        let Right cron = cronJob "skew-advance" "* * * * *" AllowOverlap (\_ -> defaultJob (mkSimple "advance"))
            tickPrev = mkTime 2025 6 15 12 0 0
            tickNext = mkTime 2025 6 15 12 1 0
        runM env $ initCronSchedules silentLogConfig table [cron]
        withConn connStr $ \conn ->
          void $
            PG.execute
              conn
              (cronUpdate schema "last_fired_at = ?")
              (tickPrev, "skew-advance" :: Text)
        runM env $ catchUpAt schema table [cron] tickNext
        jobs <- runM env $ Admin.listJobs 100 0 :: IO [JobRead payload]
        length jobs `shouldBe` 1

    describe "cron concurrency primitives" $ do
      it "touchCronChecked advances last_checked_at monotonically and matches by name" $ \env -> do
        let Right cron = cronJob "touch-test" "* * * * *" AllowOverlap (\_ -> defaultJob (mkSimple "x"))
            tEarly = mkTime 2025 6 15 12 0 0
            tLate = mkTime 2025 6 15 12 5 0
        runM env $ initCronSchedules silentLogConfig table [cron]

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

      it "tryFireCronGate fires once per minute floor" $ \env -> do
        let Right cron = cronJob "gate-test" "* * * * *" AllowOverlap (\_ -> defaultJob (mkSimple "x"))
            minuteZero = mkTime 2025 6 15 12 0 0
            minuteOne = mkTime 2025 6 15 12 1 0
        runM env $ initCronSchedules silentLogConfig table [cron]

        firstFire <- runM env $ Ops.tryFireCronGate schema "gate-test" minuteZero
        firstFire `shouldBe` True
        -- The same minute floor cannot fire twice.
        secondFire <- runM env $ Ops.tryFireCronGate schema "gate-test" minuteZero
        secondFire `shouldBe` False
        -- A later minute floor fires again.
        nextFire <- runM env $ Ops.tryFireCronGate schema "gate-test" minuteOne
        nextFire `shouldBe` True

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
