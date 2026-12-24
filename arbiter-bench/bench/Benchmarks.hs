{-# LANGUAGE DeriveAnyClass #-}
{-# LANGUAGE DerivingVia #-}
{-# LANGUAGE OverloadedStrings #-}

module Main (main) where

import Arbiter.Core.Admin qualified as Admin
import Arbiter.Core.Concurrency.Spec (HasConcurrency (..), concurrencyBy, concurrencyPolicy)
import Arbiter.Core.Cron (HasCron)
import Arbiter.Core.Defaults (Defaults (..))
import Arbiter.Core.Exceptions (throwRetryable)
import Arbiter.Core.HighLevel (QueueOperation)
import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.Kind (HasKind)
import Arbiter.Core.Job.Types
  ( JobRead
  , JobWrite
  , attempts
  , defaultGroupedJob
  , defaultJob
  , payload
  , setNotVisibleUntil
  )
import Arbiter.Core.MonadArbiter (HasRegistry, ResultOf)
import Arbiter.Core.PoolConfig (PoolConfig (..), defaultPoolConfig)
import Arbiter.Core.QueueRegistry (Queue)
import Arbiter.Core.RateLimit.Spec (HasRateLimit (..), limitBy, tokenBucket)
import Arbiter.Hasql (HasqlDb, createHasqlEnvWithConfig, runHasqlDb)
import Arbiter.Migrations (MigrationResult (..), defaultMigrationConfig, runMigrationsForRegistry)
import Arbiter.Orville (OrvilleDb, runOrvilleDb, toOrvilleConnectionOptions, toOrvilleEnv)
import Arbiter.Otel qualified as Otel
import Arbiter.Simple (SimpleDb, SimpleEnv, createSimpleEnv, createSimpleEnvWithConfig, runSimpleDb)
import Arbiter.Worker
  ( BatchCallbacks (..)
  , EncodeJobResult
  , WorkerConfig (..)
  , batchedWorkerConfig
  , silentLogConfig
  , transactionalWorkerConfig
  )
import Arbiter.Worker.Pool (runWorkerPool)
import Control.Concurrent (threadDelay)
import Control.Concurrent.Async (mapConcurrently_, race, race_, replicateConcurrently_)
import Control.Concurrent.MVar (modifyMVar, newMVar)
import Control.Exception (bracket, finally)
import Control.Monad (forever, replicateM, void, when)
import Control.Monad.IO.Class (MonadIO, liftIO)
import Control.Monad.Trans.Reader (ReaderT, runReaderT)
import Data.Aeson (FromJSON, ToJSON)
import Data.ByteString (ByteString)
import Data.ByteString.Char8 qualified as BS8
import Data.Foldable (toList, traverse_)
import Data.IORef (IORef, atomicModifyIORef', newIORef, readIORef)
import Data.Int (Int32, Int64)
import Data.List (find, partition)
import Data.List.NonEmpty (NonEmpty (..))
import Data.List.NonEmpty qualified as NE
import Data.Proxy (Proxy (..))
import Data.String (fromString)
import Data.Tagged (Tagged (..))
import Data.Text (Text)
import Data.Text qualified as T
import Data.Time (NominalDiffTime, UTCTime, addUTCTime, diffUTCTime, getCurrentTime)
import Database.PostgreSQL.Simple (Connection, In (..), Only (..), Query, close, connectPostgreSQL, execute)
import Database.PostgreSQL.Simple qualified as PG
import GHC.Generics (Generic)
import Hasql.Connection qualified as Hasql
import Numeric (showFFloat)
import OpenTelemetry.Exporter.Span (ExportResult (..), SpanExporter (..))
import OpenTelemetry.Metric (createMeterProvider, defaultSdkMeterProviderOptions)
import OpenTelemetry.Metric.Core (setGlobalMeterProvider)
import OpenTelemetry.Processor.Batch.Span (batchProcessor, batchTimeoutConfig)
import OpenTelemetry.Resource (materializeResources, mkResource)
import OpenTelemetry.Trace.Core
  ( FlushResult (..)
  , ShutdownResult (..)
  , TracerProvider
  , createTracerProvider
  , emptyTracerProviderOptions
  , getGlobalTracerProvider
  , setGlobalTracerProvider
  )
import Orville.PostgreSQL qualified as O
import System.Environment (lookupEnv)
import System.Exit (die)
import Test.Tasty (localOption, mkTimeout)
import Test.Tasty.Bench
import Test.Tasty.Providers (IsTest (..), singleTest, testPassed)

import BenchHasql (hasqlTransports)

benchSchema :: Text
benchSchema = "arbiter"

-- | Reads @ARBITER_TEST_CONN_STRING@ when set. Otherwise it is 'defaultBenchConnStr'.
getBenchConnStr :: IO ByteString
getBenchConnStr = maybe defaultBenchConnStr BS8.pack <$> lookupEnv "ARBITER_TEST_CONN_STRING"

defaultBenchConnStr :: ByteString
defaultBenchConnStr = "host=localhost port=5432 user=postgres password=master dbname=postgres options='-c track_functions=all'"

trialCount :: Int
trialCount = 10

trialDurationUs :: Int
trialDurationUs = 10_000_000

-- | Per-test timeout. Each test runs trialCount trials plus per-trial preloads.
benchTimeout :: Integer
benchTimeout = fromIntegral trialCount * fromIntegral trialDurationUs * benchTimeoutMargin

-- | How many trial durations a test may take, preloads included.
benchTimeoutMargin :: Integer
benchTimeoutMargin = 40

steadyStateWarmupUs :: Int
steadyStateWarmupUs = 2_000_000

-- | Concurrent producer threads in a steady-state trial.
steadyProducers :: Int
steadyProducers = 10

-- | Jobs per producer insert.
steadyProducerBatch :: Int
steadyProducerBatch = 100

-- | The jobs that producers keep waiting in a steady-state trial. They insert only below this
-- number, so they neither limit the workers nor flood the database.
steadyBacklog :: Int
steadyBacklog = 50_000

-- | How long a producer waits before it looks at a full backlog again.
steadyBacklogPollUs :: Int
steadyBacklogPollUs = 1_000

data BenchPayload
  = BenchMessage Int
  | BenchBatch Int
  | -- | Fails on its first attempt, then succeeds. Populates the backoff backlog.
    BenchFlaky Int
  deriving stock (Eq, Generic, Show)
  deriving anyclass (FromJSON, ToJSON)
  deriving (HasConcurrency, HasCron, HasKind, HasRateLimit) via (Defaults BenchPayload)

-- | Gated payloads for the overhead benches. The huge limits keep the gates open.
newtype BenchRl = BenchRl Int
  deriving stock (Eq, Generic, Show)
  deriving anyclass (FromJSON, ToJSON)
  deriving (HasConcurrency, HasCron, HasKind) via (Defaults BenchRl)

newtype BenchCc = BenchCc Int
  deriving stock (Eq, Generic, Show)
  deriving anyclass (FromJSON, ToJSON)
  deriving (HasCron, HasKind, HasRateLimit) via (Defaults BenchCc)

newtype BenchBoth = BenchBoth Int
  deriving stock (Eq, Generic, Show)
  deriving anyclass (FromJSON, ToJSON)
  deriving (HasCron, HasKind) via (Defaults BenchBoth)

-- | Gate-key cardinality knob. Sweep to vary the per-key sharing ratio.
gateKeyCount :: Int
gateKeyCount = 256

gateKey :: Int -> Text
gateKey index = T.pack (show (index `mod` gateKeyCount))

-- | A 'BenchBoth' concurrency key decorrelated from 'gateKey'.
gateKey2 :: Int -> Text
gateKey2 index = T.pack (show (index `mod` max 1 (gateKeyCount - 1)))

-- | A bucket size the bench never drains, so the gate is measured and never blocks.
openGateTokens :: Double
openGateTokens = 1.0e9

openGateRefillPeriod :: NominalDiffTime
openGateRefillPeriod = 1

-- | An in-flight limit the bench never reaches.
openGateLimit :: Int32
openGateLimit = 1000000

instance HasRateLimit BenchRl where
  rateLimitFor = limitBy (tokenBucket "blr" openGateTokens openGateRefillPeriod) (\(BenchRl index) -> gateKey index)

instance HasConcurrency BenchCc where
  concurrencyFor = concurrencyBy (concurrencyPolicy "blc" openGateLimit) (\(BenchCc index) -> gateKey index)

instance HasRateLimit BenchBoth where
  rateLimitFor = limitBy (tokenBucket "bbr" openGateTokens openGateRefillPeriod) (\(BenchBoth index) -> gateKey index)

instance HasConcurrency BenchBoth where
  concurrencyFor = concurrencyBy (concurrencyPolicy "bbc" openGateLimit) (\(BenchBoth index) -> gateKey2 index)

type BenchRegistry =
  '[ Queue "bench_queue" BenchPayload
   , Queue "bench_rl_queue" BenchRl
   , Queue "bench_cc_queue" BenchCc
   , Queue "bench_both_queue" BenchBoth
   ]

data QueueFlavor
  = Ungrouped
  | Grouped Int
  | -- | Grouped with 80 percent of jobs assigned to a small hot set.
    GroupedSkewed Int Int
  | -- | Grouped. A fraction of jobs is scheduled into the near future. A fraction
    -- fails once into backoff. Exercises the next_due and in_flight_until claim
    -- sources alongside the ready window.
    GroupedBacklog Int
  | -- | Grouped. Half the backlog is parked far into the future. The rest is ready.
    -- Measures whether a standing scheduled backlog slows the claim for the ready
    -- work in those groups.
    GroupedDormant Int
  | -- | Ungrouped 'GroupedDormant'. Half the backlog is parked 30 days out. Half is
    -- ready. Exercises the ungrouped ready/due index split.
    UngroupedDormant
  deriving stock (Eq)

-- | Deterministic 80/20 group distribution. Eight jobs in each ten go to the
-- hot set. The rest span all other groups. The group comes from a separate
-- counter.
skewedGroupKey :: Int -> Int -> Int -> Text
skewedGroupKey numGroups hotGroups index =
  T.pack $ "g" <> show groupNumber
  where
    total = max 1 numGroups
    hot = max 1 (min hotGroups total)
    cold = max 1 (total - hot)
    spread = index `div` 10
    groupNumber
      | index `mod` 10 < 8 = (spread `mod` hot) + 1
      | hot == total = (spread `mod` hot) + 1
      | otherwise = hot + (spread `mod` cold) + 1

data BenchMode
  = BenchSingleJobMode
  | BenchBatchedJobsMode Int

-- | Whether a trial's pools carry OpenTelemetry, measuring what instrumenting costs.
data Instrumentation = Plain | Instrumented
  deriving stock (Eq)

-- | The SDK the instrumented trials record into. Real span and metric machinery that
-- exports nowhere.
benchTelemetry :: IO (TracerProvider, Otel.Telemetry)
benchTelemetry = do
  processor <- batchProcessor batchTimeoutConfig discardSpans
  tracerProvider <- createTracerProvider [processor] emptyTracerProviderOptions
  (meterProvider, _env) <- createMeterProvider (materializeResources (mkResource [])) defaultSdkMeterProviderOptions
  setGlobalMeterProvider meterProvider
  -- The handle holds nothing bracketed and outlives the call.
  tel <- Otel.withExternalTelemetry Otel.defaultExternalProviders {Otel.externalMeterProvider = Just meterProvider} pure
  pure (tracerProvider, tel)
  where
    discardSpans =
      SpanExporter
        { spanExporterExport = const (pure Success)
        , spanExporterShutdown = pure ShutdownSuccess
        , spanExporterForceFlush = pure FlushSuccess
        }

-- | Run @use@ over a trial's pools under the global tracer provider that trial
-- measures, restoring the previous provider afterwards.
withInstrumentedPools
  :: (QueueOperation m BenchPayload)
  => IO (TracerProvider, Otel.Telemetry)
  -> Instrumentation
  -> [WorkerConfig m BenchPayload]
  -> ([WorkerConfig m BenchPayload] -> IO a)
  -> IO a
withInstrumentedPools telemetry otel configs use = do
  previous <- getGlobalTracerProvider
  instrumented `finally` setGlobalTracerProvider previous
  where
    instrumented = case otel of
      Plain -> do
        setGlobalTracerProvider =<< createTracerProvider [] emptyTracerProviderOptions
        use configs
      Instrumented -> do
        (tracerProvider, tel) <- telemetry
        setGlobalTracerProvider tracerProvider
        use (map (Otel.instrumentConfig tel) configs)

-- | The group an index lands in, spread evenly over @numGroups@ groups.
modGroupKey :: Int -> Int -> Text
modGroupKey numGroups index = T.pack $ "g" <> show ((index `mod` numGroups) + 1)

-- | One job in a 'GroupedBacklog' queue, selected by index. A fifth are flaky and
-- fail once into backoff. A fifth are scheduled into the near future. The rest are
-- ready now.
backlogJob :: UTCTime -> Int -> Int -> JobWrite BenchPayload
backlogJob now numGroups index =
  let groupKey = modGroupKey numGroups index
   in case index `mod` 5 of
        0 -> defaultGroupedJob groupKey (BenchFlaky index)
        1 -> setNotVisibleUntil (Just (addUTCTime (scheduledDelay index) now)) $ defaultGroupedJob groupKey (BenchBatch index)
        _ -> defaultGroupedJob groupKey (BenchBatch index)

-- | Spread scheduled jobs across the first few seconds of the trial.
scheduledDelay :: Int -> NominalDiffTime
scheduledDelay index = realToFrac (0.5 + fromIntegral (index `mod` 7) * 0.4 :: Double)

-- | One job in a 'GroupedDormant' queue. Each group alternates ready jobs with
-- jobs parked 30 days out.
dormantJob :: UTCTime -> Int -> Int -> JobWrite BenchPayload
dormantJob now numGroups index =
  let groupKey = modGroupKey numGroups index
   in if odd (index `div` numGroups)
        then setNotVisibleUntil (Just (addUTCTime (30 * 86400) now)) $ defaultGroupedJob groupKey (BenchBatch index)
        else defaultGroupedJob groupKey (BenchBatch index)

-- | Ungrouped 'dormantJob'. Alternates ready jobs with jobs parked 30 days out.
dormantUngroupedJob :: UTCTime -> Int -> JobWrite BenchPayload
dormantUngroupedJob now index =
  if odd index
    then setNotVisibleUntil (Just (addUTCTime (30 * 86400) now)) $ defaultJob (BenchBatch index)
    else defaultJob (BenchBatch index)

-- | The job at @index@ in a queue of the flavor.
flavorJob :: QueueFlavor -> UTCTime -> Int -> JobWrite BenchPayload
flavorJob flavor now index = case flavor of
  Ungrouped -> defaultJob (BenchBatch index)
  Grouped numGroups -> defaultGroupedJob (modGroupKey numGroups index) (BenchBatch index)
  GroupedSkewed numGroups hotGroups -> defaultGroupedJob (skewedGroupKey numGroups hotGroups index) (BenchBatch index)
  GroupedBacklog numGroups -> backlogJob now numGroups index
  GroupedDormant numGroups -> dormantJob now numGroups index
  UngroupedDormant -> dormantUngroupedJob now index

-- | A flaky job on its first attempt. The dispatcher increments attempts at
-- claim. The retry lands on attempts >= 2 and succeeds.
isFlakyFirst :: JobRead BenchPayload -> Bool
isFlakyFirst job = case payload job of
  BenchFlaky _ -> attempts job <= 1
  _ -> False

-- | Single-job handler body. Fails flaky-first jobs into backoff and acks the rest.
flakyGate :: (MonadIO m) => m () -> JobRead BenchPayload -> m ()
flakyGate onAck job
  | isFlakyFirst job = throwRetryable "bench-induced backoff"
  | otherwise = onAck

-- | Batched handler body. Retries the flaky-first jobs, acks the rest, and returns
-- the acked count.
flakyBatch
  :: (Monad m) => BatchCallbacks m BenchPayload () -> NonEmpty (JobRead BenchPayload) -> m Int
flakyBatch callbacks jobs = do
  let (toFail, toAck) = partition isFlakyFirst (toList jobs)
  traverse_ (\job -> retry callbacks job "bench-induced backoff") toFail
  ackAll callbacks toAck
  pure (length toAck)

data BenchStats = BenchStats
  { statsMean :: !Double
  , statsStdev :: !Double
  , statsSamples :: !Int
  }

newtype ThroughputBench = ThroughputBench (IO String)

instance IsTest ThroughputBench where
  testOptions = Tagged []
  run _opts (ThroughputBench action) _progress = testPassed <$> action

computeStats :: [Double] -> BenchStats
computeStats samples = BenchStats {statsMean = mean, statsStdev = stdev, statsSamples = count}
  where
    count = length samples
    mean = sum samples / fromIntegral count
    stdev
      | count > 1 = sqrt (sum [(sample - mean) * (sample - mean) | sample <- samples] / fromIntegral (count - 1))
      | otherwise = 0

formatStats :: String -> BenchStats -> String
formatStats unit stats =
  show (round (statsMean stats) :: Int)
    <> " +/- "
    <> show (round (statsStdev stats) :: Int)
    <> " "
    <> unit
    <> " ("
    <> showFFloat (Just 1) (if statsMean stats > 0 then statsStdev stats / statsMean stats * 100 else 0) ""
    <> "%, n="
    <> show (statsSamples stats)
    <> ")"

data TriggerStats = TriggerStats
  { tsFuncName :: Text
  , tsCalls :: Int64
  , tsTotalTimeMs :: Double
  , tsMeanTimeMs :: Double
  }

-- | A predicate over trigger function names, given the name column.
type TriggerPredicate = Query -> Query

-- | The group-maintenance triggers.
groupTriggers :: TriggerPredicate
groupTriggers column = column <> " LIKE 'maintain_bench_queue_groups%'"

-- | The concurrency and rate-limit triggers.
gateTriggers :: TriggerPredicate
gateTriggers column = column <> " LIKE 'maintain_bench_%concurrency%' OR " <> column <> " LIKE 'ensure_bench_%rate_limit%'"

resetTriggerStatsWhere :: TriggerPredicate -> Connection -> IO ()
resetTriggerStatsWhere predicate conn =
  void
    $ PG.execute_ conn
    $ "DO $$ BEGIN PERFORM pg_stat_reset_single_function_counters(oid) FROM pg_proc WHERE "
      <> predicate "proname"
      <> "; END $$"

readTriggerStatsWhere :: TriggerPredicate -> Connection -> IO [TriggerStats]
readTriggerStatsWhere predicate conn =
  map (\(name, calls, total) -> TriggerStats name calls total (if calls > 0 then total / fromIntegral calls else 0))
    <$> PG.query_
      conn
      ( "SELECT funcname::text, calls, total_time FROM pg_stat_user_functions WHERE "
          <> predicate "funcname"
          <> " ORDER BY funcname"
      )

formatTriggerStats :: [TriggerStats] -> String
formatTriggerStats [] = "  (no trigger stats)"
formatTriggerStats stats =
  unlines $
    map
      ( \stat ->
          "  "
            <> T.unpack (tsFuncName stat)
            <> ": "
            <> show (tsCalls stat)
            <> " calls, "
            <> showFFloat (Just 1) (tsTotalTimeMs stat) ""
            <> "ms total, "
            <> showFFloat (Just 3) (tsMeanTimeMs stat) ""
            <> "ms/call"
      )
      stats

-- | Run @trials@ setup-then-measure rounds and format the results.
multiTrialWith :: ([r] -> String) -> Int -> IO () -> IO r -> IO String
multiTrialWith format trials setup measure = format <$> replicateM trials (setup >> measure)

-- ---------------------------------------------------------------------------
-- Write-amplification / autovacuum sampling
-- ---------------------------------------------------------------------------

-- | Per-table readings from pg_stat_user_tables. The dead-tuple gauge is instantaneous. The rest are cumulative.
data TableSnap = TableSnap
  { tnUpd :: Int64
  , tnHot :: Int64
  , tnDead :: Int64
  , tnAutovac :: Int64
  }

-- | WAL position (bytes from 0\/0) plus per-table churn counters at one instant.
data DbSnapshot = DbSnapshot
  { dsWal :: Int64
  , dsQueue :: TableSnap
  , dsGroups :: TableSnap
  }

-- | HOT-update percentage of total updates between two snapshots of a table.
hotPct :: TableSnap -> TableSnap -> Double
hotPct before after =
  let updates = fromIntegral (tnUpd after - tnUpd before) :: Double
      hotUpdates = fromIntegral (tnHot after - tnHot before) :: Double
   in if updates > 0 then hotUpdates / updates * 100 else 0

-- | Dead tuples per 1000 jobs.
deadPerK :: TableSnap -> Double -> Double
deadPerK snap jobs = fromIntegral (tnDead snap) / jobs * 1000

-- | A table's snapshot row by relname from a pg_stat_user_tables result.
snapRow :: [(Text, Int64, Int64, Int64, Int64)] -> Text -> TableSnap
snapRow rows name =
  case find (\(relName, _, _, _, _) -> relName == name) rows of
    Just (_, updates, hotUpdates, dead, autovac) -> TableSnap updates hotUpdates dead autovac
    Nothing -> TableSnap 0 0 0 0

-- | WAL position plus a per-table snapshot lookup over the named tables.
captureTableSnaps :: Connection -> [Text] -> IO (Int64, Text -> TableSnap)
captureTableSnaps conn names = do
  [Only wal] <- PG.query_ conn "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint"
  rows <-
    PG.query
      conn
      "SELECT relname::text, n_tup_upd, n_tup_hot_upd, n_dead_tup, autovacuum_count \
      \FROM pg_stat_user_tables \
      \WHERE schemaname = ? AND relname IN ?"
      (benchSchema, In names)
  pure (wal, snapRow rows)

captureDbSnapshot :: Connection -> IO DbSnapshot
captureDbSnapshot conn = do
  (wal, snapFor) <- captureTableSnaps conn ["bench_queue", "bench_queue_groups"]
  pure $ DbSnapshot wal (snapFor "bench_queue") (snapFor "bench_queue_groups")

-- | One trial's throughput plus write-amplification\/autovacuum metrics, all
-- measured over the post-warmup window.
data SteadyResult = SteadyResult
  { srThroughput :: Double
  , srGroupTriggerUsPerJob :: Double
  , srWalPerJob :: Double
  , srQueueHotPct :: Double
  , srQueueUpdPerJob :: Double
  , srQueueDead :: Int64
  , srQueueDeadPerK :: Double
  , srQueueAutovac :: Int64
  , srGroupsHotPct :: Double
  , srGroupsDead :: Int64
  , srGroupsDeadPerK :: Double
  , srGroupsAutovac :: Int64
  , srTriggers :: [TriggerStats]
  }

mkSteadyResult :: Double -> Int -> DbSnapshot -> DbSnapshot -> [TriggerStats] -> SteadyResult
mkSteadyResult throughput processed before after triggers =
  SteadyResult
    { srThroughput = throughput
    , srGroupTriggerUsPerJob = sum (map tsTotalTimeMs triggers) * 1000 / jobs
    , srWalPerJob = fromIntegral (dsWal after - dsWal before) / jobs
    , srQueueHotPct = hotPct (dsQueue before) (dsQueue after)
    , srQueueUpdPerJob = fromIntegral (tnUpd (dsQueue after) - tnUpd (dsQueue before)) / jobs
    , srQueueDead = tnDead (dsQueue after)
    , srQueueDeadPerK = deadPerK (dsQueue after) jobs
    , srQueueAutovac = tnAutovac (dsQueue after) - tnAutovac (dsQueue before)
    , srGroupsHotPct = hotPct (dsGroups before) (dsGroups after)
    , srGroupsDead = tnDead (dsGroups after)
    , srGroupsDeadPerK = deadPerK (dsGroups after) jobs
    , srGroupsAutovac = tnAutovac (dsGroups after) - tnAutovac (dsGroups before)
    , srTriggers = triggers
    }
  where
    jobs = fromIntegral (max 1 processed) :: Double

formatSteady :: [SteadyResult] -> String
formatSteady [] = "(no samples)"
formatSteady results =
  formatStats "jobs/sec" (computeStats (map srThroughput results))
    <> "\n  group triggers: "
    <> showFFloat (Just 2) (meanOf srGroupTriggerUsPerJob) ""
    <> " us/job"
    <> "\n  write-amp: "
    <> showFFloat (Just 0) (meanOf srWalPerJob) ""
    <> " B WAL/job | queue HOT "
    <> showFFloat (Just 0) (meanOf srQueueHotPct) ""
    <> "% ("
    <> showFFloat (Just 2) (meanOf srQueueUpdPerJob) ""
    <> " upd/job) | groups HOT "
    <> showFFloat (Just 0) (meanOf srGroupsHotPct) ""
    <> "%"
    <> "\n  autovacuum: queue "
    <> showFFloat (Just 0) (meanOf (fromIntegral . srQueueDead)) ""
    <> " dead ("
    <> showFFloat (Just 0) (meanOf srQueueDeadPerK) ""
    <> "/1k jobs), "
    <> showFFloat (Just 1) (meanOf (fromIntegral . srQueueAutovac)) ""
    <> " autovac/trial | groups "
    <> showFFloat (Just 0) (meanOf (fromIntegral . srGroupsDead)) ""
    <> " dead ("
    <> showFFloat (Just 0) (meanOf srGroupsDeadPerK) ""
    <> "/1k jobs), "
    <> showFFloat (Just 1) (meanOf (fromIntegral . srGroupsAutovac)) ""
    <> " autovac/trial\n"
    <> formatTriggerStats (srTriggers (last results))
  where
    meanOf :: (SteadyResult -> Double) -> Double
    meanOf field = sum (map field results) / fromIntegral (length results)

-- | Bracket an action returning (throughput, jobs processed) with trigger-stat
-- reset and WAL/churn snapshots, yielding a 'SteadyResult'. For trials whose
-- whole duration is the measurement window, such as the worker benches.
captureWindow :: Connection -> IO (Double, Int) -> IO SteadyResult
captureWindow statsConn body = do
  resetTriggerStatsWhere groupTriggers statsConn
  snap0 <- captureDbSnapshot statsConn
  (throughput, processed) <- body
  snap1 <- captureDbSnapshot statsConn
  trg <- readTriggerStatsWhere groupTriggers statsConn
  pure (mkSteadyResult throughput processed snap0 snap1 trg)

type RunM m = forall a. m a -> IO a

type SimpleM = SimpleDb BenchRegistry IO
type HasqlM = HasqlDb BenchRegistry IO

type OrvilleM = OrvilleDb BenchRegistry (ReaderT O.OrvilleState IO)

-- | @numPools@ copies of a backend's config, tuned for benching.
benchConfigs
  :: RunM m
  -> Int
  -> m (WorkerConfig m BenchPayload)
  -> IO [WorkerConfig m BenchPayload]
benchConfigs runM numPools mkConfig = replicateM numPools (benchTune <$> runM mkConfig)

-- | The poll interval and logging every benched pool runs with.
benchTune :: WorkerConfig m payload -> WorkerConfig m payload
benchTune config = config {pollInterval = 0.1, logConfig = silentLogConfig}

-- | A worker trial for one backend. @mkSingle@ builds that backend's single-job config.
workerTrial
  :: (HasRegistry m BenchRegistry)
  => RunM m
  -> Connection
  -> (Int -> m (WorkerConfig m BenchPayload))
  -> Int
  -> Int
  -> Int
  -> Int
  -> BenchMode
  -> IO SteadyResult
workerTrial runM statsConn mkSingle totalJobs durationUs numPools workersPerPool modeConfig = do
  configs <- benchConfigs runM numPools $ case modeConfig of
    BenchSingleJobMode -> mkSingle workersPerPool
    BenchBatchedJobsMode batchSize ->
      batchedWorkerConfig workersPerPool batchSize (\jobs callbacks -> void $ flakyBatch callbacks jobs)
  runWorkerTrial runM statsConn configs totalJobs durationUs

simpleWorkerTrial :: RunM SimpleM -> Connection -> Int -> Int -> Int -> Int -> BenchMode -> IO SteadyResult
simpleWorkerTrial runM statsConn =
  workerTrial runM statsConn $ \workersPerPool ->
    transactionalWorkerConfig workersPerPool (\(_conn :: Connection) job -> flakyGate (pure ()) job)

hasqlWorkerTrial :: RunM HasqlM -> Connection -> Int -> Int -> Int -> Int -> BenchMode -> IO SteadyResult
hasqlWorkerTrial runM statsConn =
  workerTrial runM statsConn $ \workersPerPool ->
    transactionalWorkerConfig workersPerPool (\(_conn :: Hasql.Connection) job -> flakyGate (pure ()) job)

orvilleWorkerTrial :: RunM OrvilleM -> Connection -> Int -> Int -> Int -> Int -> BenchMode -> IO SteadyResult
orvilleWorkerTrial runM statsConn =
  workerTrial runM statsConn $ \workersPerPool ->
    transactionalWorkerConfig workersPerPool (\job -> flakyGate (pure ()) job)

runWorkerTrial
  :: (HasRegistry m BenchRegistry)
  => RunM m -> Connection -> [WorkerConfig m BenchPayload] -> Int -> Int -> IO SteadyResult
runWorkerTrial runM statsConn configs totalJobs durationUs =
  captureWindow statsConn $ do
    start <- getCurrentTime
    race_
      (mapConcurrently_ (\config -> runM $ runWorkerPool config) configs)
      (threadDelay durationUs)
    end <- getCurrentTime
    remaining <- runM (Admin.countJobs @BenchPayload)
    let processed = totalJobs - fromIntegral remaining :: Int
        elapsed = realToFrac (diffUTCTime end start) :: Double
    pure (fromIntegral processed / elapsed, processed)

-- | Shared measurement window: fill the backlog, run workers and producers, warm up, then
-- measure one snapshot-bounded interval and report throughput. @insertBatch@ inserts
-- 'steadyProducerBatch' jobs after an index.
runMeasuredWindow
  :: (Connection -> IO snap)
  -> TriggerPredicate
  -> [Text]
  -> Connection
  -> IORef Int
  -> (Int -> IO ())
  -> [IO ()]
  -> Int
  -> IO (Double, Int, snap, snap, [TriggerStats])
runMeasuredWindow captureSnap triggers analyzeTables statsConn processedCounter insertBatch workers durationUs = do
  insertedCounter <- newIORef (0 :: Int)
  let waiting = (-) <$> readIORef insertedCounter <*> readIORef processedCounter
      topUp = do
        depth <- waiting
        when (depth < steadyBacklog) $ do
          insertBatch =<< atomicModifyIORef' insertedCounter (\count -> (count + steadyProducerBatch, count))
          topUp
      producer = forever (topUp >> threadDelay steadyBacklogPollUs)
  replicateConcurrently_ steadyProducers topUp
  race (mapConcurrently_ id (workers <> replicate steadyProducers producer)) (window waiting)
    >>= either (const (die "bench threads exited before the window closed")) pure
  where
    window waiting = do
      threadDelay steadyStateWarmupUs
      -- Window start. Reset trigger stats and ANALYZE the tables. The WAL/churn
      -- snapshot follows the ANALYZE.
      resetTriggerStatsWhere triggers statsConn
      traverse_ (\table -> execute_ statsConn ("ANALYZE " <> benchSchema <> "." <> table)) analyzeTables
      snap0 <- captureSnap statsConn
      processedBefore <- readIORef processedCounter
      start <- getCurrentTime
      threadDelay durationUs
      end <- getCurrentTime
      processedAfter <- readIORef processedCounter
      depth <- waiting
      snap1 <- captureSnap statsConn
      trg <- readTriggerStatsWhere triggers statsConn
      when (depth < steadyBacklog `div` 2)
        $ putStrLn
        $ "WARNING: the producers fell behind, with " <> show depth <> " jobs waiting"
      let elapsed = realToFrac (diffUTCTime end start) :: Double
          processed = processedAfter - processedBefore
      pure (fromIntegral processed / elapsed, processed, snap0, snap1, trg)

-- | Steady-state trial. Producers insert continuously while workers consume.
-- Workers increment a counter per job.
runSteadyStateTrial
  :: (HasRegistry m BenchRegistry)
  => RunM m
  -- ^ Runner for workers
  -> RunM SimpleM
  -- ^ Runner for producers (separate pool)
  -> Connection
  -- ^ Stats connection for WAL/churn snapshots, used on the timer thread
  -> [WorkerConfig m BenchPayload]
  -> IORef Int
  -- ^ Counter that handlers increment per job processed
  -> QueueFlavor
  -> Int
  -- ^ Trial duration (microseconds)
  -> IO SteadyResult
runSteadyStateTrial runM producerRunM statsConn configs processedCounter flavor durationUs = do
  let insertBatch offset = do
        now <- getCurrentTime
        producerRunM $ void $ HL.insertJobsBatch_ (map (flavorJob flavor now . (offset +)) [1 .. steadyProducerBatch])
  (throughput, processed, snap0, snap1, trg) <-
    runMeasuredWindow
      captureDbSnapshot
      groupTriggers
      ["bench_queue", "bench_queue_groups"]
      statsConn
      processedCounter
      insertBatch
      (map (runM . runWorkerPool) configs)
      durationUs
  pure (mkSteadyResult throughput processed snap0 snap1 trg)

-- | A steady-state trial for one backend. @mkSingle@ builds that backend's single-job
-- config, counting each job it processes.
steadyStateTrial
  :: (HasRegistry m BenchRegistry, QueueOperation m BenchPayload)
  => IO (TracerProvider, Otel.Telemetry)
  -> RunM m
  -> RunM SimpleM
  -> Connection
  -> (Int -> IORef Int -> m (WorkerConfig m BenchPayload))
  -> Int
  -- ^ Trial duration (microseconds)
  -> Int
  -- ^ Pools
  -> Int
  -- ^ Workers per pool
  -> BenchMode
  -> QueueFlavor
  -> Instrumentation
  -> IO SteadyResult
steadyStateTrial telemetry runM producerRunM statsConn mkSingle durationUs numPools workersPerPool modeConfig flavor otel = do
  processedCounter <- newIORef (0 :: Int)
  configs <- benchConfigs runM numPools $ case modeConfig of
    BenchSingleJobMode -> mkSingle workersPerPool processedCounter
    BenchBatchedJobsMode batchSize -> batchedWorkerConfig workersPerPool batchSize $ \jobs callbacks -> do
      acked <- flakyBatch callbacks jobs
      countProcessedN processedCounter acked
  withInstrumentedPools telemetry otel configs $ \instrumented ->
    runSteadyStateTrial
      runM
      producerRunM
      statsConn
      instrumented
      processedCounter
      flavor
      durationUs

-- | Count one processed job against a steady-state trial's counter.
countProcessed :: (MonadIO n) => IORef Int -> n ()
countProcessed = flip countProcessedN 1

-- | 'countProcessed' over a batch.
countProcessedN :: (MonadIO n) => IORef Int -> Int -> n ()
countProcessedN counter delta = liftIO $ atomicModifyIORef' counter (\count -> (count + delta, ()))

-- Setup

-- | Run an action on a fresh connection that is closed afterwards.
withBenchConn :: (Connection -> IO a) -> IO a
withBenchConn action = do
  connStr <- getBenchConnStr
  bracket (connectPostgreSQL connStr) close action

execute_ :: Connection -> Text -> IO ()
execute_ conn sql = void $ execute conn (fromString (T.unpack sql) :: Query) ()

setupSchema :: IO ()
setupSchema = withBenchConn $ \conn -> do
  execute_ conn $ "DROP SCHEMA IF EXISTS " <> benchSchema <> " CASCADE"
  connStr <- getBenchConnStr
  res <- runMigrationsForRegistry (Proxy @BenchRegistry) connStr benchSchema defaultMigrationConfig
  case res of
    MigrationSuccess -> pure ()
    MigrationError err -> die $ "Migration failed: " <> err

cleanupData :: Connection -> IO ()
cleanupData conn = do
  execute_ conn "SET client_min_messages = WARNING"
  execute_
    conn
    ("TRUNCATE " <> benchSchema <> ".bench_queue, " <> benchSchema <> ".bench_queue_groups CASCADE")

-- | Truncate on a fresh connection that is closed afterwards.
cleanupFresh :: IO ()
cleanupFresh = withBenchConn cleanupData

-- | Settle the database before a measurement group. Clears the dead-tuple debt
-- earlier suites left behind and flushes checkpoint work.
quietBenchDb :: IO ()
quietBenchDb = withBenchConn $ \conn -> do
  execute_ conn "SET client_min_messages = WARNING"
  tables <- PG.query conn "SELECT tablename FROM pg_tables WHERE schemaname = ?" (Only benchSchema)
  traverse_ (\(Only table) -> execute_ conn ("VACUUM ANALYZE " <> benchSchema <> "." <> table)) (tables :: [Only Text])
  execute_ conn "CHECKPOINT"

-- | Defer an action to the first time the returned trigger runs, then reuse its result.
once :: IO a -> IO (IO a)
once action = do
  memo <- newMVar Nothing
  pure $ modifyMVar memo $ \built -> do
    result <- maybe action pure built
    pure (Just result, result)

-- | Truncate a gated queue's tables and the shared bucket/count tables.
cleanupGatedFresh :: Text -> IO ()
cleanupGatedFresh table = withBenchConn $ \conn -> do
  execute_ conn "SET client_min_messages = WARNING"
  execute_ conn $
    "TRUNCATE "
      <> benchSchema
      <> "."
      <> table
      <> ", "
      <> benchSchema
      <> "."
      <> table
      <> "_groups, "
      <> benchSchema
      <> ".arbiter_rate_limits, "
      <> benchSchema
      <> ".arbiter_concurrency CASCADE"

-- | WAL plus churn on the shared count and bucket tables over one window.
data GatedResult = GatedResult
  { grThroughput :: Double
  , grWalPerJob :: Double
  , grCcHotPct :: Double
  , grCcUpdPerJob :: Double
  , grRlHotPct :: Double
  , grRlUpdPerJob :: Double
  , grTriggers :: [TriggerStats]
  }

data GatedSnap = GatedSnap Int64 TableSnap TableSnap

captureGatedSnap :: Connection -> IO GatedSnap
captureGatedSnap conn = do
  (wal, snapFor) <- captureTableSnaps conn ["arbiter_concurrency", "arbiter_rate_limits"]
  pure $ GatedSnap wal (snapFor "arbiter_concurrency") (snapFor "arbiter_rate_limits")

mkGatedResult :: Double -> Int -> GatedSnap -> GatedSnap -> [TriggerStats] -> GatedResult
mkGatedResult throughput processed (GatedSnap walBefore concBefore rateBefore) (GatedSnap walAfter concAfter rateAfter) triggers =
  GatedResult
    { grThroughput = throughput
    , grWalPerJob = fromIntegral (walAfter - walBefore) / jobs
    , grCcHotPct = hotPct concBefore concAfter
    , grCcUpdPerJob = fromIntegral (tnUpd concAfter - tnUpd concBefore) / jobs
    , grRlHotPct = hotPct rateBefore rateAfter
    , grRlUpdPerJob = fromIntegral (tnUpd rateAfter - tnUpd rateBefore) / jobs
    , grTriggers = triggers
    }
  where
    jobs = fromIntegral (max 1 processed) :: Double

formatGated :: [GatedResult] -> String
formatGated [] = "(no samples)"
formatGated results =
  formatStats "jobs/sec" (computeStats (map grThroughput results))
    <> "\n  "
    <> showFFloat (Just 0) (meanOf grWalPerJob) ""
    <> " B WAL/job | count HOT "
    <> showFFloat (Just 0) (meanOf grCcHotPct) ""
    <> "% ("
    <> showFFloat (Just 2) (meanOf grCcUpdPerJob) ""
    <> " upd/job) | bucket HOT "
    <> showFFloat (Just 0) (meanOf grRlHotPct) ""
    <> "% ("
    <> showFFloat (Just 2) (meanOf grRlUpdPerJob) ""
    <> " upd/job)\n"
    <> formatTriggerStats (grTriggers (last results))
  where
    meanOf :: (GatedResult -> Double) -> Double
    meanOf field = sum (map field results) / fromIntegral (length results)

-- | One steady-state window over a gated queue: 10 producers insert, each 10-worker pool acks.
runGatedSteadyTrial
  :: ( EncodeJobResult (ResultOf m payload)
     , HasCron payload
     , QueueOperation SimpleM payload
     , QueueOperation m payload
     )
  => RunM m
  -> RunM SimpleM
  -> Connection
  -> [WorkerConfig m payload]
  -> IORef Int
  -> Text
  -> (Int -> JobWrite payload)
  -> Int
  -> IO GatedResult
runGatedSteadyTrial runM producerRunM statsConn cfgs processedCounter table mkJob durationUs = do
  let insertBatch offset =
        producerRunM $ void $ HL.insertJobsBatch_ [mkJob (offset + index) | index <- [1 .. steadyProducerBatch]]
  (throughput, processed, snap0, snap1, trg) <-
    runMeasuredWindow
      captureGatedSnap
      gateTriggers
      [table, table <> "_groups"]
      statsConn
      processedCounter
      insertBatch
      (map (runM . runWorkerPool) cfgs)
      durationUs
  pure (mkGatedResult throughput processed snap0 snap1 trg)

-- | What a payload must satisfy to drive the gated benches.
type GatedPayload payload =
  ( HasCron payload
  , QueueOperation HasqlM payload
  , QueueOperation SimpleM payload
  , ResultOf HasqlM payload ~ ()
  )

hasqlGatedSteadyTrial
  :: forall payload
   . (GatedPayload payload)
  => RunM HasqlM
  -> RunM SimpleM
  -> Connection
  -> BenchMode
  -> Int
  -> Text
  -> (Int -> JobWrite payload)
  -> Int
  -> IO GatedResult
hasqlGatedSteadyTrial runM producerRunM statsConn mode pools table mkJob durationUs = do
  processedCounter <- newIORef (0 :: Int)
  cfgs <- replicateM pools $ runM $ case mode of
    BenchSingleJobMode ->
      transactionalWorkerConfig gatedWorkers $ \(_conn :: Hasql.Connection) (_job :: JobRead payload) ->
        countProcessed processedCounter
    BenchBatchedJobsMode batchSize ->
      batchedWorkerConfig gatedWorkers batchSize $ \(jobs :: NonEmpty (JobRead payload)) callbacks -> do
        ackAll callbacks (toList jobs)
        countProcessedN processedCounter (length jobs)
  runGatedSteadyTrial runM producerRunM statsConn (map benchTune cfgs) processedCounter table mkJob durationUs

-- | Pools per gated trial. One dispatcher claims for each pool.
gatedPools :: Int
gatedPools = 1

-- | Handler threads per gated pool.
gatedWorkers :: Int
gatedWorkers = 10

-- | Pools for the wide single-mode cell, so several dispatchers claim at once.
gatedPoolsWide :: Int
gatedPoolsWide = 4

-- | No gate / rate limit / concurrency / both, each ungrouped and grouped, in single
-- mode on one pool, single mode on several pools, and batched mode.
gatingBenches
  :: IO ()
  -> ( forall payload
        . (GatedPayload payload)
       => BenchMode -> Int -> Text -> (Int -> JobWrite payload) -> Int -> IO GatedResult
     )
  -> [Benchmark]
gatingBenches settle trial =
  [ bgroup "ungrouped" (profiles (\ctor index -> defaultJob (ctor index)))
  , bgroup
      "grouped (5000 groups)"
      (profiles (\ctor index -> defaultGroupedJob (T.pack ("g" <> show ((index `mod` 5000) + 1))) (ctor index)))
  ]
  where
    profiles :: (forall payload. (Int -> payload) -> Int -> JobWrite payload) -> [Benchmark]
    profiles wrap =
      [ profile "no gate (baseline)" "bench_queue" (wrap BenchMessage)
      , profile "rate limit" "bench_rl_queue" (wrap BenchRl)
      , profile "concurrency" "bench_cc_queue" (wrap BenchCc)
      , profile "both" "bench_both_queue" (wrap BenchBoth)
      ]
    profile
      :: (GatedPayload payload)
      => String -> Text -> (Int -> JobWrite payload) -> Benchmark
    profile name table mkJob =
      bgroup
        name
        [ mode "single" BenchSingleJobMode gatedPools
        , mode ("single (" <> show gatedPoolsWide <> " pools)") BenchSingleJobMode gatedPoolsWide
        , mode "batched (size 10)" (BenchBatchedJobsMode 10) gatedPools
        ]
      where
        mode label benchMode pools =
          singleTest label
            $ ThroughputBench
            $ multiTrialWith
              formatGated
              trialCount
              (settle >> cleanupGatedFresh table)
              (trial benchMode pools table mkJob trialDurationUs)

setupQueue :: SimpleEnv BenchRegistry -> Int -> QueueFlavor -> IO ()
setupQueue simpleEnv totalJobs flavor = withBenchConn $ \conn -> do
  cleanupData conn
  now <- getCurrentTime

  let chunkSize = 50000
      mkJobs offset = map (flavorJob flavor now) [offset + 1 .. min (offset + chunkSize) totalJobs]
      go offset
        | offset >= totalJobs = pure ()
        | otherwise = do
            runSimpleDb simpleEnv $ void $ HL.insertJobsBatch_ (mkJobs offset)
            go (offset + chunkSize)
  -- Disable triggers for the bulk load, then rebuild the summary in one pass. The rebuild
  -- plans from the loaded table's statistics, not the last trial's.
  execute_ conn ("ALTER TABLE " <> benchSchema <> ".bench_queue DISABLE TRIGGER USER")
  go 0
  execute_ conn ("ALTER TABLE " <> benchSchema <> ".bench_queue ENABLE TRIGGER USER")
  execute_ conn ("ANALYZE " <> benchSchema <> ".bench_queue")
  runSimpleDb simpleEnv $ void Admin.refreshAllGroupsFully

  execute_ conn ("ANALYZE " <> benchSchema <> ".bench_queue")
  execute_ conn ("ANALYZE " <> benchSchema <> ".bench_queue_groups")

-- Benchmark suites

main :: IO ()
main = do
  putStrLn "Setting up benchmark database schema..."
  setupSchema
  putStrLn "Schema ready. Creating environments..."
  benchConnStr <- getBenchConnStr

  let benchPoolConfig = defaultPoolConfig {poolSize = 25, poolIdleTimeout = 60, poolStripes = Just 4}
  simpleEnv <- createSimpleEnvWithConfig (Proxy @BenchRegistry) benchConnStr benchSchema benchPoolConfig

  hasqlEnvs <-
    traverse
      ( \(label, connect) -> (label,) <$> createHasqlEnvWithConfig (Proxy @BenchRegistry) (connect benchConnStr) benchSchema benchPoolConfig
      )
      hasqlTransports

  let orvilleOptions = toOrvilleConnectionOptions benchConnStr benchPoolConfig
  orvillePool <- O.createConnectionPool orvilleOptions
  let orvilleState = O.newOrvilleState O.defaultErrorDetailLevel orvillePool

  statsConn <- connectPostgreSQL benchConnStr
  -- Suppress "index does not exist, skipping" NOTICEs.
  execute_ statsConn "SET client_min_messages = WARNING"
  -- Keep autovacuum off the shared gated tables.
  traverse_
    (\table -> execute_ statsConn ("ALTER TABLE " <> benchSchema <> "." <> table <> " SET (autovacuum_enabled = false)"))
    ["arbiter_concurrency", "arbiter_rate_limits" :: Text]
  [Only trackSetting] <- PG.query_ statsConn "SHOW track_functions"
  when (trackSetting /= ("all" :: Text))
    $ putStrLn
    $ "WARNING: track_functions = " <> T.unpack trackSetting <> " (set to 'all' in postgresql.conf for trigger stats)"

  putStrLn $
    "Running benchmarks ("
      <> show trialCount
      <> " trials x "
      <> show (trialDurationUs `div` 1_000_000)
      <> "s per trial)..."

  producerEnv <- createSimpleEnv (Proxy @BenchRegistry) benchConnStr benchSchema
  settleGated <- once quietBenchDb
  telemetry <- once benchTelemetry

  let simpleRun :: RunM SimpleM
      simpleRun = runSimpleDb simpleEnv

      producerRun :: RunM SimpleM
      producerRun = runSimpleDb producerEnv

      hasqlRun :: RunM HasqlM
      hasqlRun = runHasqlDb (snd (NE.head hasqlEnvs))
      hasqlGroups (label, env') =
        let run' :: RunM HasqlM
            run' = runHasqlDb env'
         in [ bgroup ("Worker Throughput (" <> label <> ")") $
                mkWorkerBenches simpleEnv (hasqlWorkerTrial run' statsConn)
            , bgroup ("Steady-State Throughput (" <> label <> ")") $
                steadyStateBenches $
                  steadyStateTrial telemetry run' producerRun statsConn $ \workers counter ->
                    transactionalWorkerConfig workers $ \(_conn :: Hasql.Connection) job ->
                      flakyGate (countProcessed counter) job
            , bgroup ("Gating Overhead (" <> label <> ")") $
                gatingBenches settleGated (hasqlGatedSteadyTrial run' producerRun statsConn)
            ]

      orvilleRun :: RunM OrvilleM
      orvilleRun action = runReaderT (runOrvilleDb (toOrvilleEnv benchSchema) action) orvilleState

  defaultMain
    $ map
      (localOption (mkTimeout benchTimeout))
    $ [ bgroup "Worker Throughput (simple)" $
          mkWorkerBenches simpleEnv (simpleWorkerTrial simpleRun statsConn)
      , bgroup "Group Cardinality and Skew (hasql)" $
          groupShapeBenches statsConn simpleEnv hasqlRun
      , bgroup "Worker Throughput (orville)" $
          mkWorkerBenches simpleEnv (orvilleWorkerTrial orvilleRun statsConn)
      , bgroup "Steady-State Throughput (simple)" $
          steadyStateBenches $
            steadyStateTrial telemetry simpleRun producerRun statsConn $ \workers counter ->
              transactionalWorkerConfig workers $ \(_conn :: Connection) job ->
                flakyGate (countProcessed counter) job
      , bgroup "Steady-State Throughput (orville)" $
          steadyStateBenches $
            steadyStateTrial telemetry orvilleRun producerRun statsConn $ \workers counter ->
              transactionalWorkerConfig workers $ \job -> flakyGate (countProcessed counter) job
      ]
      <> concatMap hasqlGroups (NE.toList hasqlEnvs)

-- | Measure the group-maintenance cost as group size and key skew increase.
-- A smaller trial set keeps this diagnostic suite practical.
groupShapeBenches :: Connection -> SimpleEnv BenchRegistry -> RunM HasqlM -> [Benchmark]
groupShapeBenches statsConn simpleEnv runM = map profile shapes
  where
    totalJobs = 1000000
    shapeTrials = 3
    shapeDurationUs = 5_000_000
    trial = hasqlWorkerTrial runM statsConn
    cardinality jobsPerGroup =
      ( show jobsPerGroup <> " jobs/group"
      , Grouped (max 1 (totalJobs `div` jobsPerGroup))
      )
    shapes =
      map cardinality [1, 10, 100, 1000, 10000]
        <> [("80/20 skew, 1000 groups, 10 hot", GroupedSkewed 1000 10)]
    profile (label, flavor) =
      bgroup
        label
        [ measured "single job mode" BenchSingleJobMode
        , measured "batched mode (size 10)" (BenchBatchedJobsMode 10)
        ]
      where
        measured name mode =
          singleTest name
            $ ThroughputBench
            $ multiTrialWith
              formatSteady
              shapeTrials
              (setupQueue simpleEnv totalJobs flavor)
              (trial totalJobs shapeDurationUs 4 10 mode)

mkWorkerBenches
  :: SimpleEnv BenchRegistry
  -> (Int -> Int -> Int -> Int -> BenchMode -> IO SteadyResult)
  -> [Benchmark]
mkWorkerBenches simpleEnv trial =
  [ bgroup (poolLabel pools <> " x " <> show workers <> " workers") $
      mkWorkerFlavorBenches simpleEnv trial pools workers defaultFlavors
  | (pools, workers) <-
      [(4, 10)]
  ]
  where
    poolLabel :: Int -> String
    poolLabel 1 = "1 pool"
    poolLabel count = show count <> " pools"
    defaultFlavors :: [(String, QueueFlavor)]
    defaultFlavors =
      [ ("ungrouped", Ungrouped)
      , ("ungrouped (dormant)", UngroupedDormant)
      , ("50000 groups", Grouped 50000)
      , ("50000 groups (scheduled + backoff)", GroupedBacklog 50000)
      , ("50000 groups (dormant)", GroupedDormant 50000)
      ]

mkWorkerFlavorBenches
  :: SimpleEnv BenchRegistry
  -> (Int -> Int -> Int -> Int -> BenchMode -> IO SteadyResult)
  -> Int
  -> Int
  -> [(String, QueueFlavor)]
  -> [Benchmark]
mkWorkerFlavorBenches simpleEnv trial pools workers flavors =
  flip map flavors $ \(label, flavor) ->
    let numJobs = preloadedJobs flavor
        mkBench name mode =
          singleTest name
            $ ThroughputBench
            $ multiTrialWith
              formatSteady
              trialCount
              (setupQueue simpleEnv numJobs flavor)
              (trial numJobs trialDurationUs pools workers mode)
     in bgroup
          label
          [ mkBench "single job mode" BenchSingleJobMode
          , mkBench "batched mode (size 10)" (BenchBatchedJobsMode 10)
          ]

-- | The size of a pre-loaded queue, with 1M jobs that are not parked for 30 days.
preloadedJobs :: QueueFlavor -> Int
preloadedJobs flavor = case flavor of
  GroupedDormant _ -> 2_000_000
  UngroupedDormant -> 2_000_000
  _ -> 1_000_000

steadyStateBenches
  :: (Int -> Int -> Int -> BenchMode -> QueueFlavor -> Instrumentation -> IO SteadyResult)
  -> [Benchmark]
steadyStateBenches trial =
  [ bgroup "4 pools x 10 workers" $
      flip map steadyStateFlavors $ \(label, flavor) ->
        let mkBench name mode otel =
              singleTest name
                $ ThroughputBench
                $ multiTrialWith
                  formatSteady
                  trialCount
                  cleanupFresh
                  (trial trialDurationUs 4 10 mode flavor otel)
         in bgroup label $
              [ mkBench "single job mode" BenchSingleJobMode Plain
              , mkBench "batched mode (size 10)" (BenchBatchedJobsMode 10) Plain
              ]
                -- One flavor carries the OTel comparison. The cost is per job.
                <> [mkBench "single job mode (instrumented)" BenchSingleJobMode Instrumented | flavor == Ungrouped]
  ]
  where
    steadyStateFlavors :: [(String, QueueFlavor)]
    steadyStateFlavors =
      [ ("ungrouped", Ungrouped)
      , ("5000 groups", Grouped 5000)
      , ("5000 groups (scheduled + backoff)", GroupedBacklog 5000)
      ]
