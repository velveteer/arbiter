{-# LANGUAGE OverloadedStrings #-}

-- | Queue statistics and group summaries.
module Arbiter.Core.Operations.Stats
  ( QueueStats (..)
  , queueStatusCounts
  , statsRowCodec
  , getQueueStats
  , QueueOverview (..)
  , getAllQueueStats
  , GroupSummary (..)
  , listGroups
  , countGroups
  ) where

import Data.Aeson (FromJSON (..), ToJSON (..), Value, object, withObject, (.:), (.:?), (.=))
import Data.Int (Int64)
import Data.Map.Strict (Map)
import Data.Text (Text)
import Data.Time (UTCTime)
import GHC.Generics (Generic)

import Arbiter.Core.Codec (Col (..), RowCodec, col, ncol)
import Arbiter.Core.Exceptions (orThrowParsing)
import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.Job.Types (JobStatus (..), jobStatusFromText, jobStatusToText)
import Arbiter.Core.Json (decodeOrEmpty)
import Arbiter.Core.MonadArbiter (MonadArbiter)
import Arbiter.Core.MonadArbiter qualified as MA
import Arbiter.Core.Operations.Rows (queryOne)
import Arbiter.Core.Sql.Query qualified as Q
import Arbiter.Core.Sql.Stats qualified as Tmpl

-- | Per-status breakdown of a queue. The per-status counts partition the queue
-- and sum to 'totalJobs'.
data QueueStats = QueueStats
  { totalJobs :: Int64
  -- ^ Total number of jobs in the queue.
  , readyJobs :: Int64
  -- ^ Jobs claimable right now (visible, unleased and not blocked).
  , inFlightJobs :: Int64
  -- ^ Jobs currently leased by a worker.
  , scheduledJobs :: Int64
  -- ^ Jobs with no attempt used, delayed until a future @not_visible_until@.
  , backoffJobs :: Int64
  -- ^ Unclaimed jobs with an attempt spent, waiting out a delay.
  , throttledJobs :: Int64
  -- ^ Jobs parked by a rate limit until tokens refill.
  , suspendedJobs :: Int64
  -- ^ Suspended jobs (for example rollup finalizers awaiting their children).
  , cancelledJobs :: Int64
  -- ^ Force-cancelled jobs flagged for teardown and awaiting the reaper.
  , exhaustedJobs :: Int64
  -- ^ Visible jobs out of attempts, awaiting the reaper's DLQ sweep.
  , blockedJobs :: Int64
  -- ^ Visible jobs a single claim would skip: behind a group's head, or behind a full concurrency or rate-limit key.
  , oldestReadyAgeSeconds :: Maybe Double
  -- ^ Seconds since the oldest ready or blocked job became visible (Nothing when none wait).
  , oldestInFlightAgeSeconds :: Maybe Double
  -- ^ Seconds since the oldest in-flight job was claimed (Nothing when none are
  -- leased). Measures work still running.
  , dlqJobs :: Int64
  -- ^ Entries in the companion DLQ table. Outside the status partition and 'totalJobs'.
  , kindCounts :: Map Text Int64
  -- ^ Depth by declared payload variant. Rows with no declared label are left out.
  , dlqKindCounts :: Map Text Int64
  -- ^ DLQ entries by declared payload variant. Rows with no declared label are left out.
  -- Empty in the stats for all queues.
  }
  deriving stock (Eq, Generic, Show)

instance ToJSON QueueStats where
  toJSON stats =
    object
      [ "totalJobs" .= totalJobs stats
      , "readyJobs" .= readyJobs stats
      , "inFlightJobs" .= inFlightJobs stats
      , "scheduledJobs" .= scheduledJobs stats
      , "backoffJobs" .= backoffJobs stats
      , "throttledJobs" .= throttledJobs stats
      , "suspendedJobs" .= suspendedJobs stats
      , "cancelledJobs" .= cancelledJobs stats
      , "exhaustedJobs" .= exhaustedJobs stats
      , "blockedJobs" .= blockedJobs stats
      , "oldestReadyAgeSeconds" .= oldestReadyAgeSeconds stats
      , "oldestInFlightAgeSeconds" .= oldestInFlightAgeSeconds stats
      , "dlqJobs" .= dlqJobs stats
      , "kindCounts" .= kindCounts stats
      , "dlqKindCounts" .= dlqKindCounts stats
      ]

instance FromJSON QueueStats where
  parseJSON = withObject "QueueStats" $ \obj ->
    QueueStats
      <$> obj .: "totalJobs"
      <*> obj .: "readyJobs"
      <*> obj .: "inFlightJobs"
      <*> obj .: "scheduledJobs"
      <*> obj .: "backoffJobs"
      <*> obj .: "throttledJobs"
      <*> obj .: "suspendedJobs"
      <*> obj .: "cancelledJobs"
      <*> obj .: "exhaustedJobs"
      <*> obj .: "blockedJobs"
      <*> obj .:? "oldestReadyAgeSeconds"
      <*> obj .:? "oldestInFlightAgeSeconds"
      <*> obj .: "dlqJobs"
      <*> obj .: "kindCounts"
      <*> obj .: "dlqKindCounts"

-- | The per-status depths a 'QueueStats' carries, labelled by wire name. Blocked is
-- a stats partition only. A row's own status reads ready.
queueStatusCounts :: QueueStats -> [(Text, Int64)]
queueStatusCounts stats =
  [ (jobStatusToText Ready, readyJobs stats)
  , (blockedStatusLabel, blockedJobs stats)
  , (jobStatusToText InFlight, inFlightJobs stats)
  , (jobStatusToText Scheduled, scheduledJobs stats)
  , (jobStatusToText Backoff, backoffJobs stats)
  , (jobStatusToText Throttled, throttledJobs stats)
  , (jobStatusToText Suspended, suspendedJobs stats)
  , (jobStatusToText Cancelled, cancelledJobs stats)
  , (jobStatusToText Exhausted, exhaustedJobs stats)
  ]

-- | The status label of the blocked partition.
blockedStatusLabel :: Text
blockedStatusLabel = "blocked"

-- | Decoder for the row 'Arbiter.Core.Sql.Stats.getQueueStatsSQL' returns.
statsRowCodec :: RowCodec QueueStats
statsRowCodec =
  QueueStats
    <$> col "total_jobs" CInt8
    <*> col "ready_jobs" CInt8
    <*> col "in_flight_jobs" CInt8
    <*> col "scheduled_jobs" CInt8
    <*> col "backoff_jobs" CInt8
    <*> col "throttled_jobs" CInt8
    <*> col "suspended_jobs" CInt8
    <*> col "cancelled_jobs" CInt8
    <*> col "exhausted_jobs" CInt8
    <*> col "blocked_jobs" CInt8
    <*> ncol "oldest_ready_age_seconds" CFloat8
    <*> ncol "oldest_in_flight_age_seconds" CFloat8
    <*> col "dlq_jobs" CInt8
    <*> (decodeKindCounts <$> ncol "kind_counts" CJsonb)
    <*> (decodeKindCounts <$> ncol "dlq_kind_counts" CJsonb)

-- | The @jsonb_object_agg@ rollup as a map.
decodeKindCounts :: Maybe Value -> Map Text Int64
decodeKindCounts = foldMap decodeOrEmpty

-- | A queue's per-status counts and backlog ages.
getQueueStats
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> [Text]
  -- ^ The labels the payload declares. 'kindCounts' covers these labels.
  -> m QueueStats
getQueueStats schemaName tableName kinds =
  queryOne "getQueueStats" (Q.rows statsRowCodec (Tmpl.getQueueStatsSQL schemaName tableName kinds))

-- | A landing-overview row: a queue's stats, pause flag and worker counts.
data QueueOverview = QueueOverview
  { overviewQueue :: Text
  -- ^ Queue name.
  , overviewStats :: QueueStats
  -- ^ The queue's per-status counts.
  , overviewQueuePaused :: Bool
  -- ^ The queue's pause flag.
  , overviewWorkersLive :: Int64
  -- ^ Workers with a fresh heartbeat that are not draining.
  , overviewWorkersPaused :: Int64
  -- ^ Live workers whose pause flag is set.
  }
  deriving stock (Eq, Generic, Show)

instance ToJSON QueueOverview where
  toJSON overview =
    object
      [ "queueName" .= overviewQueue overview
      , "stats" .= overviewStats overview
      , "paused" .= overviewQueuePaused overview
      , "workersLive" .= overviewWorkersLive overview
      , "workersPaused" .= overviewWorkersPaused overview
      ]

instance FromJSON QueueOverview where
  parseJSON = withObject "QueueOverview" $ \obj ->
    QueueOverview
      <$> obj .: "queueName"
      <*> obj .: "stats"
      <*> obj .: "paused"
      <*> obj .: "workersLive"
      <*> obj .: "workersPaused"

allStatsRowCodec :: RowCodec QueueOverview
allStatsRowCodec =
  QueueOverview
    <$> col "queue" CText
    <*> statsRowCodec
    <*> col "queue_paused" CBool
    <*> col "workers_live" CInt8
    <*> col "workers_paused" CInt8

-- | Every queue's stats plus pause state in one query, for the landing overview.
getAllQueueStats
  :: (MonadArbiter m)
  => SchemaName
  -> [(TableName, [Text])]
  -- ^ Each queue with the labels its payload declares.
  -> m [QueueOverview]
getAllQueueStats _ [] = pure []
getAllQueueStats schemaName queueKinds =
  MA.executeQuery (Q.rows allStatsRowCodec (Tmpl.allQueueStatsSQL schemaName queueKinds))

-- | One open group, read from the queue's groups summary.
data GroupSummary = GroupSummary
  { gsGroupKey :: Text
  -- ^ The group key.
  , gsJobCount :: Int64
  -- ^ Jobs in the group.
  , gsReadyCount :: Int64
  -- ^ Jobs with no visibility time set that are not suspended, cancelled or out of attempts.
  , gsNextDue :: Maybe UTCTime
  -- ^ The earliest visibility time of the group's jobs that are not suspended, cancelled or out of attempts.
  -- Never later than the end of the running lease when the group has ready jobs.
  , gsInFlightUntil :: Maybe UTCTime
  -- ^ When the lease of the job that holds the group runs out.
  , gsInFlight :: Bool
  -- ^ A job holds the group now.
  , gsHeadJobId :: Maybe Int64
  -- ^ The job that holds the group or that its next claim takes.
  , gsHeadStatus :: Maybe JobStatus
  -- ^ The derived status of 'gsHeadJobId'.
  , gsHeadBlocked :: Bool
  -- ^ A full concurrency key or a short rate-limit bucket holds the ready head back.
  }
  deriving stock (Eq, Show)

instance ToJSON GroupSummary where
  toJSON summary =
    object
      [ "groupKey" .= gsGroupKey summary
      , "jobCount" .= gsJobCount summary
      , "readyCount" .= gsReadyCount summary
      , "nextDue" .= gsNextDue summary
      , "inFlightUntil" .= gsInFlightUntil summary
      , "inFlight" .= gsInFlight summary
      , "headJobId" .= gsHeadJobId summary
      , "headStatus" .= gsHeadStatus summary
      , "headBlocked" .= gsHeadBlocked summary
      ]

instance FromJSON GroupSummary where
  parseJSON = withObject "GroupSummary" $ \obj ->
    GroupSummary
      <$> obj .: "groupKey"
      <*> obj .: "jobCount"
      <*> obj .: "readyCount"
      <*> obj .:? "nextDue"
      <*> obj .:? "inFlightUntil"
      <*> obj .: "inFlight"
      <*> obj .:? "headJobId"
      <*> obj .:? "headStatus"
      <*> obj .: "headBlocked"

-- | A group row with its head status still raw.
groupSummaryCodec :: RowCodec (GroupSummary, Maybe Text)
groupSummaryCodec =
  (,)
    <$> ( GroupSummary
            <$> col "group_key" CText
            <*> col "job_count" CInt8
            <*> col "ready_count" CInt8
            <*> ncol "next_due" CTimestamptz
            <*> ncol "in_flight_until" CTimestamptz
            <*> col "in_flight" CBool
            <*> ncol "head_id" CInt8
            <*> pure Nothing
            <*> col "head_blocked" CBool
        )
    <*> ncol "head_status" CText

-- | A page of a queue's open groups, largest first, optionally narrowed to one key.
listGroups
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Maybe Text
  -- ^ Group key
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [GroupSummary]
listGroups schemaName tableName key limit offset = do
  found <-
    MA.executeQuery
      (Q.rows groupSummaryCodec (Tmpl.listGroupsSQL schemaName tableName key (fromIntegral limit) (fromIntegral offset)))
  traverse withStatus found
  where
    withStatus (summary, rawStatus) = do
      status <- traverse (orThrowParsing . jobStatusFromText) rawStatus
      pure summary {gsHeadStatus = status}

-- | The number of open groups 'listGroups' pages through.
countGroups :: (MonadArbiter m) => SchemaName -> TableName -> Maybe Text -> m Int64
countGroups schemaName tableName key =
  queryOne "countGroups" (Tmpl.countGroupsSQL schemaName tableName key)
