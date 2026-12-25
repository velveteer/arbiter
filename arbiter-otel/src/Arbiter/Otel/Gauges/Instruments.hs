{-# LANGUAGE OverloadedStrings #-}

-- | OpenTelemetry instruments backed by the gauge snapshot cache.
module Arbiter.Otel.Gauges.Instruments (registerInstruments) where

import Arbiter.Core.Concurrency.Stats qualified as Conc (ConcurrencyPolicyView (..))
import Arbiter.Core.Health qualified as Health
import Arbiter.Core.Operations
  ( QueueOverview (..)
  , QueueStats (..)
  , queueStatusCounts
  )
import Arbiter.Core.RateLimit.Stats qualified as RL (RateLimitPolicyView (..))
import Control.Concurrent.STM (readTVarIO)
import Control.Monad (void)
import Data.Foldable (toList, traverse_)
import Data.Map.Strict qualified as Map
import Data.Maybe (fromMaybe)
import GHC.Clock (getMonotonicTime)
import OpenTelemetry.Metric.Core
  ( Meter
  , defaultAdvisoryParameters
  , meterCreateObservableGaugeDouble
  , observe
  )

import Arbiter.Otel.Gauges.Cache
  ( Cached (..)
  , GaugeCache (..)
  , Snapshot (..)
  , lastScan
  , live
  )
import Arbiter.Otel.MetricNames qualified as Name
import Arbiter.Otel.Metrics (attrs, concurrencyKind, rateLimitKind)

-- | Register instruments that read the last shared snapshot.
registerInstruments :: Meter -> GaugeCache -> IO ()
registerInstruments meter cache = do
  let withCached emit = [\res -> readTVarIO (export cache) >>= traverse_ (emit res) . live]
      callback emit = withCached (\res -> emit res . reading)
      -- Every replica exports the winner's reading. Aggregate with max.
      shared desc = desc <> " (shared reading, do not sum across replicas)"
      regGauge name unit desc cbs =
        void $
          meterCreateObservableGaugeDouble
            meter
            (Name.metricName name)
            (Just unit)
            (Just desc)
            defaultAdvisoryParameters
            cbs
      reg name unit desc emit = regGauge name unit (shared desc) (callback emit)

  reg Name.QueueDepth "{job}" "Jobs in a queue by status" $
    observed $
      over queues $ \overview ->
        [ ([(Name.queueKey, overviewQueue overview), (Name.jobStatusKey, status)], fromIntegral count)
        | (status, count) <- queueStatusCounts (overviewStats overview)
        ]
  reg Name.QueueDepthByKind "{job}" "Jobs in a queue by payload variant" $
    observed $
      over queues $ \overview ->
        [ ([(Name.queueKey, overviewQueue overview), (Name.jobKindKey, kind)], fromIntegral count)
        | (kind, count) <- Map.toList (kindCounts (overviewStats overview))
        ]
  reg Name.QueueDlqDepth "{job}" "Jobs in a queue's dead-letter table" $
    perQueue (Just . fromIntegral . dlqJobs)
  reg Name.QueuePaused "{queue}" "1 when the queue is paused, 0 when not" $
    observed $
      over queues $
        \overview -> [([(Name.queueKey, overviewQueue overview)], if overviewQueuePaused overview then 1 else 0)]
  reg Name.QueueOldestReadyAge "s" "Time the oldest ready or blocked job has waited, 0 when none is waiting" $
    perQueue oldestReadyAgeSeconds
  reg Name.QueueOldestInFlightAge "s" "Time the longest-running job has been leased, 0 when none is in flight" $
    perQueue oldestInFlightAgeSeconds
  -- Active and paused partition the live workers. A queue's fleet is their sum.
  reg Name.Workers "{worker}" "Live workers by state" $
    observed $
      over queues $ \overview ->
        let paused = overviewWorkersPaused overview
            stateOf state = [(Name.queueKey, overviewQueue overview), (Name.workerStateKey, state)]
         in [ (stateOf "active", fromIntegral (max 0 (overviewWorkersLive overview - paused)))
            , (stateOf "paused", fromIntegral paused)
            ]

  -- Keyed by policy prefix.
  reg Name.AdmissionKeys "{key}" "Live admission keys, by policy" $
    bothKinds (fromIntegral . Conc.keyCount) (fromIntegral . RL.bucketCount)
  reg Name.AdmissionLimit "{admission}" "Effective cap per key, in concurrency slots or rate-limit tokens" $
    bothKinds (fromIntegral . effectiveLimit) effectiveMaxTokens
  reg Name.AdmissionInFlight "{job}" "Jobs holding a concurrency slot, by policy" $
    perConcurrency (fromIntegral . Conc.totalInFlight)
  reg Name.AdmissionBusiestKey "{job}" "In-flight count of the fullest key, by policy" $
    perConcurrency (fromIntegral . fromMaybe 0 . Conc.maxInFlight)
  reg Name.AdmissionTokens "{token}" "Rate-limit tokens left across a policy's buckets" $
    observed $
      over rateLimits $ \policy ->
        [ ([(Name.policyKey, RL.prefix policy), (Name.statisticKey, stat)], tokens)
        | (stat, Just tokens) <- [("min", RL.minTokens policy), ("avg", RL.avgTokens policy)]
        ]

  reg Name.PgTableDeadTuples "{tuple}" "Dead tuples pending vacuum" $ perTable (fromIntegral . Health.deadTup)
  reg Name.PgTableLiveTuples "{tuple}" "Estimated live tuples" $ perTable (fromIntegral . Health.liveTup)
  reg Name.PgTableVacuumAge "s" "Seconds since the last vacuum or autovacuum, absent until one runs" $
    perTableMaybe Health.vacuumAgeSeconds
  reg Name.PgTableSize "By" "Total relation size" $ perTable (fromIntegral . Health.totalBytes)
  reg Name.PgTableXidAge "{transaction}" "Transaction-id age of the table" $
    perTableMaybe (fmap fromIntegral . Health.xidAge)

  -- Absent until the first scan.
  regGauge
    Name.DbReachable
    "{database}"
    "1 when the last gauge scan reached the database, 0 when it failed. An abandoned slow scan leaves it as it was"
    [ \res ->
        readTVarIO (databaseReachable cache) >>= traverse_ (\reachable -> observe res (if reachable then 1 else 0) (attrs []))
    ]

  -- How far behind the exported readings have fallen. Before the first scan it counts
  -- from registration. After a stopped loop the SDK keeps exporting the other gauges'
  -- last observations. This gauge tells those apart from a fresh one.
  regGauge
    Name.GaugesAge
    "s"
    "Seconds since the exported readings were scanned"
    [ \res -> do
        now <- getMonotonicTime
        scanned <- lastScan <$> readTVarIO (export cache)
        observe res (now - fromMaybe (registeredAt cache) scanned) (attrs [])
    ]
  where
    effectiveLimit policy = fromMaybe (Conc.defaultLimit policy) (Conc.overrideLimit policy)
    effectiveMaxTokens policy = fromMaybe (RL.defaultMaxTokens policy) (RL.overrideMaxTokens policy)
    -- Every series is a list of rows picked out of the snapshot, each row labelled
    -- and valued.
    over pick label snap = concatMap label (pick snap)
    observed rows res = traverse_ (\(kvs, value) -> observe res value (attrs kvs)) . rows
    perConcurrency field =
      observed (over concurrency (\policy -> [([(Name.policyKey, Conc.prefix policy)], field policy)]))
    bothKinds concField rateField = observed $ \snap ->
      [(policyAttrs concurrencyKind (Conc.prefix policy), concField policy) | policy <- concurrency snap]
        <> [(policyAttrs rateLimitKind (RL.prefix policy), rateField policy) | policy <- rateLimits snap]
    policyAttrs kind prefix = [(Name.policyKindKey, kind), (Name.policyKey, prefix)]
    perTable field = perTableMaybe (Just . field)
    perTableMaybe field =
      observed . over tables $ \tableHealth ->
        [([(Name.tableKey, Health.table tableHealth)], value) | value <- toList (field tableHealth)]
    perQueue field =
      observed . over queues $ \overview ->
        [([(Name.queueKey, overviewQueue overview)], fromMaybe 0 (field (overviewStats overview)))]
