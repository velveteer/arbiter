{-# LANGUAGE OverloadedStrings #-}

-- | The names of the instruments arbiter registers.
module Arbiter.Otel.MetricNames
  ( MetricName (..)
  , metricName
  , arbiterMetricNames

    -- * Attribute keys
  , queueKey
  , jobKindKey
  , outcomeKey
  , jobStatusKey
  , workerStateKey
  , policyKindKey
  , policyKey
  , statisticKey
  , operationKey
  , tableKey
  ) where

import Data.Text (Text)

-- | Every instrument the library registers. A job's @arbiter.job.kind@ attribute is
-- absent when its label is not declared.
data MetricName
  = -- Worker lifecycle

    -- | Counter, no unit. Attributes: @messaging.destination.name@, @arbiter.job.kind@.
    JobsClaimed
  | -- | Counter, no unit. Attributes: @messaging.destination.name@, @arbiter.job.outcome@ (success, dlq, cancelled, unavailable), @arbiter.job.kind@.
    -- One per claim that ends in neither a retry nor a release. A spawning job and its
    -- finalizer count once each.
    JobsProcessed
  | -- | Counter, no unit. Attributes: @messaging.destination.name@, @arbiter.job.kind@.
    JobsRetried
  | -- | Counter, no unit. Attributes: @messaging.destination.name@, @arbiter.policy.kind@, @arbiter.policy.prefix@.
    AdmissionAdmitted
  | -- | Counter, no unit. Attributes: @arbiter.maintenance.operation@.
    MaintenanceRows
  | -- | Histogram, @s@. Attributes: @messaging.destination.name@, @arbiter.job.outcome@ (success, failure), @arbiter.job.kind@.
    HandlerDuration
  | -- Queue depth

    -- | Gauge, @{job}@. Attributes: @messaging.destination.name@, @arbiter.job.status@ (ready, blocked, in_flight, scheduled, backoff, throttled, suspended, cancelled, exhausted).
    QueueDepth
  | -- | Gauge, @{job}@. Attributes: @messaging.destination.name@, @arbiter.job.kind@.
    QueueDepthByKind
  | -- | Gauge, @{job}@. Attributes: @messaging.destination.name@.
    QueueDlqDepth
  | -- | Gauge, @{queue}@, 1 when the queue is paused and 0 when not. Attributes: @messaging.destination.name@.
    QueuePaused
  | -- | Gauge, @s@. Attributes: @messaging.destination.name@.
    QueueOldestReadyAge
  | -- | Gauge, @s@. Attributes: @messaging.destination.name@.
    QueueOldestInFlightAge
  | -- | Gauge, @{worker}@. Attributes: @messaging.destination.name@, @arbiter.worker.state@ (active, paused).
    Workers
  | -- Admission

    -- | Gauge, @{key}@. Attributes: @arbiter.policy.kind@, @arbiter.policy.prefix@.
    AdmissionKeys
  | -- | Gauge, @{admission}@, in concurrency slots or rate-limit tokens. Attributes: @arbiter.policy.kind@, @arbiter.policy.prefix@.
    AdmissionLimit
  | -- | Gauge, @{job}@. Attributes: @arbiter.policy.prefix@.
    AdmissionInFlight
  | -- | Gauge, @{job}@. Attributes: @arbiter.policy.prefix@.
    AdmissionBusiestKey
  | -- | Gauge, @{token}@. Attributes: @arbiter.policy.prefix@, @arbiter.statistic@ (min, avg).
    AdmissionTokens
  | -- Postgres health

    -- | Gauge, @{tuple}@. Attributes: @db.collection.name@.
    PgTableDeadTuples
  | -- | Gauge, @{tuple}@. Attributes: @db.collection.name@.
    PgTableLiveTuples
  | -- | Gauge, @s@. Attributes: @db.collection.name@.
    PgTableVacuumAge
  | -- | Gauge, @By@. Attributes: @db.collection.name@.
    PgTableSize
  | -- | Gauge, @{transaction}@. Attributes: @db.collection.name@.
    PgTableXidAge
  | -- | Gauge, @{database}@, 1 when reachable and 0 when not. No attributes.
    DbReachable
  | -- | Gauge, @s@. No attributes.
    GaugesAge
  deriving stock (Bounded, Enum, Eq, Show)

-- | The exported name of a metric.
metricName :: MetricName -> Text
metricName = \case
  JobsClaimed -> "arbiter.jobs.claimed"
  JobsProcessed -> "arbiter.jobs.processed"
  JobsRetried -> "arbiter.jobs.retried"
  AdmissionAdmitted -> "arbiter.admission.admitted"
  MaintenanceRows -> "arbiter.maintenance.rows"
  HandlerDuration -> "arbiter.jobs.handler.duration"
  QueueDepth -> "arbiter.queue.depth"
  QueueDepthByKind -> "arbiter.queue.depth_by_kind"
  QueueDlqDepth -> "arbiter.queue.dlq_depth"
  QueuePaused -> "arbiter.queue.paused"
  QueueOldestReadyAge -> "arbiter.queue.oldest_ready_age"
  QueueOldestInFlightAge -> "arbiter.queue.oldest_in_flight_age"
  Workers -> "arbiter.workers"
  AdmissionKeys -> "arbiter.admission.keys"
  AdmissionLimit -> "arbiter.admission.limit"
  AdmissionInFlight -> "arbiter.admission.in_flight"
  AdmissionBusiestKey -> "arbiter.admission.busiest_key"
  AdmissionTokens -> "arbiter.admission.tokens"
  PgTableDeadTuples -> "arbiter.pg.table.dead_tuples"
  PgTableLiveTuples -> "arbiter.pg.table.live_tuples"
  PgTableVacuumAge -> "arbiter.pg.table.vacuum_age"
  PgTableSize -> "arbiter.pg.table.size"
  PgTableXidAge -> "arbiter.pg.table.xid_age"
  DbReachable -> "arbiter.pg.database.reachable"
  GaugesAge -> "arbiter.gauges.age"

-- | Every metric name arbiter exports.
arbiterMetricNames :: [Text]
arbiterMetricNames = map metricName [minBound .. maxBound]

-- | The queue, as the messaging semantic conventions name it.
queueKey :: Text
queueKey = "messaging.destination.name"

-- | The job's payload kind label.
jobKindKey :: Text
jobKindKey = "arbiter.job.kind"

-- | How a job's attempt ended.
outcomeKey :: Text
outcomeKey = "arbiter.job.outcome"

-- | A job status.
jobStatusKey :: Text
jobStatusKey = "arbiter.job.status"

-- | A worker's state.
workerStateKey :: Text
workerStateKey = "arbiter.worker.state"

-- | An admission policy's kind: @rate_limit@ or @concurrency@.
policyKindKey :: Text
policyKindKey = "arbiter.policy.kind"

-- | An admission policy's key prefix.
policyKey :: Text
policyKey = "arbiter.policy.prefix"

-- | Which statistic a gauge reports.
statisticKey :: Text
statisticKey = "arbiter.statistic"

-- | A maintenance operation.
operationKey :: Text
operationKey = "arbiter.maintenance.operation"

-- | A table, as the database semantic conventions name it.
tableKey :: Text
tableKey = "db.collection.name"
