{-# LANGUAGE OverloadedStrings #-}

-- | Cron schedules, their gates and run requests.
module Arbiter.Core.Operations.Cron
  ( upsertCronDefault
  , listCronSchedules
  , getCronScheduleByName
  , updateCronSchedule
  , touchCronChecked
  , tryFireCronGate
  , tryAcquireCronLeader
  , RunRequestOutcome (..)
  , requestCronRun
  , claimCronRun
  , touchCronManualRun
  , pendingCronRuns
  ) where

import Data.Bifunctor (first)
import Data.Int (Int64)
import Data.Text (Text)
import Data.Time (UTCTime)

import Arbiter.Core.CronSchedule (CronScheduleRow, CronScheduleUpdate (..), OverlapPolicy)
import Arbiter.Core.Enum (enumFromText)
import Arbiter.Core.Exceptions (orThrowParsing)
import Arbiter.Core.Job.Schema (SchemaName)
import Arbiter.Core.MonadArbiter (MonadArbiter)
import Arbiter.Core.MonadArbiter qualified as MA
import Arbiter.Core.Operations.Rows (queryOne)
import Arbiter.Core.Sql.Cron qualified as Tmpl

-- | Upsert a cron schedule's default expression, overlap policy and timezone. User
-- overrides and the enabled flag stay. @queue_name@ is overwritten on conflict.
upsertCronDefault
  :: (MonadArbiter m)
  => SchemaName
  -> Text
  -- ^ Schedule name
  -> Text
  -- ^ Queue name
  -> Text
  -- ^ Default cron expression
  -> OverlapPolicy
  -- ^ Default overlap policy
  -> Maybe Text
  -- ^ Default IANA tz name (@Nothing@ = UTC).
  -> Bool
  -- ^ Enabled state for a row this call creates. An existing row keeps its own.
  -> m Int64
upsertCronDefault schemaName scheduleName queueName defaultExpr defaultOv defaultTz initialEnabled =
  MA.executeStatement
    (Tmpl.upsertCronDefaultSQL schemaName scheduleName queueName defaultExpr defaultOv defaultTz initialEnabled)

-- | List cron schedules ordered by name, optionally filtered by queue.
listCronSchedules
  :: (MonadArbiter m)
  => SchemaName
  -> Maybe Text
  -- ^ Queue filter. 'Nothing' returns schedules for all queues.
  -> m [CronScheduleRow]
listCronSchedules schemaName mQueue =
  MA.executeQuery (Tmpl.listCronSchedulesSQL schemaName mQueue) >>= traverse orThrowParsing

-- | Get a single cron schedule by name.
getCronScheduleByName
  :: (MonadArbiter m)
  => SchemaName
  -> Text
  -- ^ Schedule name
  -> m (Maybe CronScheduleRow)
getCronScheduleByName schemaName scheduleName =
  MA.queryMaybe (Tmpl.getCronScheduleByNameSQL schemaName scheduleName) >>= traverse orThrowParsing

-- | Patch a cron schedule. Returns rows affected, 0 for a name that is not there or an
-- empty patch.
updateCronSchedule
  :: (MonadArbiter m)
  => SchemaName
  -> Text
  -- ^ Schedule name
  -> CronScheduleUpdate
  -> m Int64
updateCronSchedule schemaName scheduleName upd =
  maybe (pure 0) MA.executeStatement (Tmpl.updateCronScheduleSQL schemaName scheduleName upd)

-- | Advance @last_checked_at@ to the supplied watermark for the given cron
-- schedule names. The watermark is the minute boundary the scheduler finished
-- evaluating. The column never moves back. Returns the number of schedules it advanced.
touchCronChecked
  :: (MonadArbiter m)
  => SchemaName
  -> [Text]
  -- ^ Schedule names
  -> UTCTime
  -- ^ Watermark (the minute the scheduler is advancing to)
  -> m Int64
touchCronChecked _ [] _ = pure 0
touchCronChecked schemaName names watermark =
  MA.executeStatement
    (Tmpl.touchCronCheckedSQL schemaName names watermark)

-- | Claim a minute floor for a schedule. 'True' when the caller proceeds with the
-- insert. 'False' when another pool fired this minute.
tryFireCronGate
  :: (MonadArbiter m)
  => SchemaName
  -> Text
  -- ^ Schedule name
  -> UTCTime
  -- ^ Minute floor for the tick being attempted
  -> m Bool
tryFireCronGate schemaName scheduleName minuteFloor =
  (> 0) <$> MA.executeStatement (Tmpl.tryFireCronGateSQL schemaName scheduleName minuteFloor)

-- | Try to acquire the (schema, queue, name) cron leader lock. Must be inside a transaction.
tryAcquireCronLeader
  :: (MonadArbiter m)
  => SchemaName
  -> Text
  -- ^ Queue name
  -> Text
  -- ^ Schedule name
  -> m Bool
tryAcquireCronLeader schemaName queueName scheduleName =
  MA.queryAny (Tmpl.tryAcquireCronLeaderSQL schemaName queueName scheduleName)

-- | Result of a manual run request.
data RunRequestOutcome
  = -- | No schedule has the name.
    RunReqNotFound
  | -- | The schedule is disabled.
    RunReqDisabled
  | -- | The request was stamped and announced.
    RunReqStamped
  | -- | An unexpired request was already pending.
    RunReqPending
  deriving stock (Bounded, Enum, Eq, Show)

-- | The status text 'Tmpl.requestCronRunSQL' returns for each outcome.
runRequestOutcomeToText :: RunRequestOutcome -> Text
runRequestOutcomeToText = \case
  RunReqNotFound -> "not_found"
  RunReqDisabled -> "disabled"
  RunReqStamped -> "stamped"
  RunReqPending -> "pending"

-- | Stamp a manual run request on an enabled schedule and NOTIFY the run-now
-- channel. A pending, unexpired request is left as it stands.
requestCronRun
  :: (MonadArbiter m)
  => SchemaName
  -> Text
  -- ^ Schedule name
  -> m RunRequestOutcome
requestCronRun schemaName scheduleName = do
  status <- queryOne "requestCronRun" (Tmpl.requestCronRunSQL schemaName scheduleName)
  orThrowParsing . first ("requestCronRun: " <>) $
    enumFromText "run request outcome" runRequestOutcomeToText status

-- | Claim a pending run request, returning the claimed row. 'Nothing' when no enabled
-- schedule of that name has a pending request.
claimCronRun
  :: (MonadArbiter m)
  => SchemaName
  -> Text
  -- ^ Schedule name
  -> m (Maybe CronScheduleRow)
claimCronRun schemaName scheduleName =
  MA.queryMaybe (Tmpl.claimCronRunSQL schemaName scheduleName) >>= traverse orThrowParsing

-- | Record when a manual run last fired a job for a cron schedule.
touchCronManualRun
  :: (MonadArbiter m)
  => SchemaName
  -> Text
  -- ^ Schedule name
  -> UTCTime
  -- ^ When the manual run fired
  -> m Int64
touchCronManualRun schemaName scheduleName firedAt =
  MA.executeStatement
    (Tmpl.touchCronManualRunSQL schemaName scheduleName firedAt)

-- | Enabled schedules among @names@ that have a pending run request.
pendingCronRuns
  :: (MonadArbiter m)
  => SchemaName
  -> [Text]
  -- ^ Schedule names
  -> m [Text]
pendingCronRuns _ [] = pure []
pendingCronRuns schemaName names =
  MA.executeQuery (Tmpl.pendingCronRunsSQL schemaName names)
