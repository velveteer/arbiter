{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE RequiredTypeArguments #-}

-- | What an operator does to a queue: lists, counts, stats, the DLQ, the archive, workers,
-- cron schedules and policy overrides. "Arbiter.Core.HighLevel" has what a producer or a
-- handler does. The row records share field names with each other and with
-- 'Arbiter.Core.Job.Types.Job', so import this module qualified.
--
-- A list of queued or archived jobs throws 'Arbiter.Core.Exceptions.ParsingException' when
-- one payload in the page does not decode. A DLQ list leaves payloads as stored.
--
-- @
-- import Arbiter.Core.Admin qualified as Admin
--
-- dead <- Admin.listDLQJobs EmailPayload 50 0
-- @
module Arbiter.Core.Admin
  ( -- * Jobs
    listJobs
  , listJobsByGroup
  , listJobsByParent
  , countJobs
  , countJobsByGroup
  , countJobsByParent
  , countChildrenBatch

    -- * Filtered queries
  , Ops.JobFilter (..)
  , Ops.JobSortColumn (..)
  , Ops.DLQSortColumn (..)
  , Ops.ArchiveSortColumn (..)
  , Ops.SortDir (..)
  , listJobsFiltered
  , listJobsFilteredOrdered
  , listJobsWithStatus
  , countJobsFiltered
  , listDLQFiltered
  , listDLQFilteredOrdered
  , countDLQFiltered
  , listArchiveFiltered
  , listArchiveFilteredOrdered
  , countArchiveFiltered

    -- * Dead-letter queue
  , listDLQJobs
  , countDLQJobs
  , countDLQChildren
  , countDLQChildrenBatch
  , dlqJobExists
  , retryFromDLQ
  , retryFromDLQWithPayload
  , retryFromDLQBatch
  , retryDLQFiltered
  , deleteDLQJob
  , deleteDLQJobsBatch

    -- * Archive
  , listArchiveJobs
  , getArchiveJobById
  , listArchiveJobsByGroup
  , deleteArchiveJob
  , deleteArchiveJobsBatch
  , reEnqueueFromArchive
  , reEnqueueFromArchiveWithPayload

    -- * Queues
  , getQueueStats
  , getAllQueueStats
  , Ops.QueueStats (..)
  , Ops.QueueOverview (..)
  , Ops.GroupSummary (..)
  , listGroups
  , countGroups
  , ensureQueue
  , setQueuePaused
  , setQueueDLQRetention
  , getQueue
  , listQueues
  , QueueRow (..)
  , refreshAllGroupsFully

    -- * Workers
  , setWorkerPaused
  , listWorkers
  , sweepStaleWorkers
  , WorkerRow (..)
  , WorkerHealth (..)
  , workerHealthFromText
  , workerHealthToText

    -- * Cron schedules
  , listCronSchedules
  , getCronScheduleByName
  , updateCronScheduleUnchecked
  , requestCronRun
  , Ops.RunRequestOutcome (..)
  , CronScheduleRow (..)
  , CronScheduleUpdate (patchExpression, patchOverlap, patchTimezone, patchEnabled)
  , unchangedCronSchedule
  , OverlapPolicy (..)
  , effectiveExpression
  , effectiveOverlap
  , effectiveTimezone

    -- * Rate-limit policies
  , listRateLimitPolicies
  , getRateLimitPolicy
  , rateLimitPolicyExists
  , updateRateLimitPolicyOverrides
  , listRateLimitBuckets
  , resetRateLimitBucketsByPrefix
  , pruneRateLimitBuckets

    -- * Concurrency policies
  , listConcurrencyPolicies
  , getConcurrencyPolicy
  , concurrencyPolicyExists
  , updateConcurrencyPolicyOverrides
  , listConcurrencyKeys
  , pruneConcurrencyKeys
  , reconcileConcurrencyCounts
  , reconcileConcurrencyCountsIfStale
  , reconcileAndPruneConcurrency
  ) where

import Control.Monad (void, when)
import Data.Int (Int64)
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Text (Text)
import Data.Time (NominalDiffTime)
import Data.UUID.Types (UUID)

import Arbiter.Core.Concurrency.Stats (ConcurrencyKeyView, ConcurrencyPolicyUpdate (..), ConcurrencyPolicyView)
import Arbiter.Core.CronSchedule
  ( CronScheduleRow (..)
  , CronScheduleUpdate (..)
  , OverlapPolicy (..)
  , effectiveExpression
  , effectiveOverlap
  , effectiveTimezone
  , unchangedCronSchedule
  )
import Arbiter.Core.Job.Archive qualified as Archive
import Arbiter.Core.Job.DLQ qualified as DLQ
import Arbiter.Core.Job.Id (ArchiveId (..), DLQId (..), JobId (..))
import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.Job.Types (JobRead, JobStatus, kindsFor)
import Arbiter.Core.MonadArbiter (MonadArbiter (..))
import Arbiter.Core.Operations qualified as Ops
import Arbiter.Core.QueueRegistry (RegistryTables, registryQueueKinds)
import Arbiter.Core.QueueScope
import Arbiter.Core.Queues (QueueRow (..))
import Arbiter.Core.RateLimit.Stats (RateLimitBucketView, RateLimitPolicyUpdate (..), RateLimitPolicyView)
import Arbiter.Core.Worker (WorkerHealth (..), WorkerRow (..), workerHealthFromText, workerHealthToText)

-- | Delete reclaimable idle (full) buckets. Returns the number pruned. The worker
-- pool reaper runs this. A full bucket re-seeds at full on next use.
pruneRateLimitBuckets
  :: forall m
   . (MonadArbiter m)
  => NominalDiffTime
  -> m Int64
pruneRateLimitBuckets idle = onSchema $ \schemaName -> Ops.pruneRateLimitBuckets schemaName idle

-- | List every rate-limit policy with its params, bucket stats, and a live count
-- of currently-throttled jobs per prefix across the registry's queues.
listRateLimitPolicies
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => m [RateLimitPolicyView]
listRateLimitPolicies = onRegistry Ops.listRateLimitPolicies

-- | One prefix's rate-limit policy with its params, bucket stats, and live throttled
-- count. 'Nothing' when the prefix has no policy.
getRateLimitPolicy
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => Text
  -> m (Maybe RateLimitPolicyView)
getRateLimitPolicy prefix = onRegistry $ \schemaName queues -> Ops.getRateLimitPolicy schemaName queues prefix

-- | Whether a rate-limit policy exists for a prefix.
rateLimitPolicyExists
  :: forall m
   . (MonadArbiter m)
  => Text
  -> m Bool
rateLimitPolicyExists prefix = onSchema $ \schemaName -> Ops.rateLimitPolicyExists schemaName prefix

-- | List a prefix's buckets with fill levels, emptiest first.
listRateLimitBuckets
  :: forall m
   . (MonadArbiter m)
  => Text
  -- ^ Prefix
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [RateLimitBucketView]
listRateLimitBuckets prefix limit offset =
  onSchema $ \schemaName ->
    Ops.listRateLimitBuckets schemaName prefix limit offset

-- | Set or clear a policy's override params and wake the prefix's throttled jobs. Returns
-- rows affected (0 if absent). Throws 'Arbiter.Core.Exceptions.InternalException' for a
-- value out of range.
updateRateLimitPolicyOverrides
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => Text
  -> RateLimitPolicyUpdate
  -> m Int64
updateRateLimitPolicyOverrides prefix upd = onRegistry $ \schemaName queues -> do
  affected <- Ops.updateRateLimitPolicyOverrides schemaName prefix upd
  -- Wake after the override commits.
  when (affected > 0) $ void $ Ops.wakeThrottledJobs schemaName queues prefix
  pure affected

-- | 'Arbiter.Core.HighLevel.resetRateLimitBuckets' for a policy named by its prefix. An
-- unknown prefix resets nothing.
resetRateLimitBucketsByPrefix
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => Text
  -> m Int64
resetRateLimitBucketsByPrefix prefix =
  withDbTransaction $ onRegistry $ \schemaName queues ->
    Ops.resetRateLimitBuckets schemaName prefix <* Ops.wakeThrottledJobs schemaName queues prefix

-- | List every concurrency policy with its default\/override limit and live key and
-- in-flight aggregates.
listConcurrencyPolicies
  :: forall m
   . (MonadArbiter m)
  => m [ConcurrencyPolicyView]
listConcurrencyPolicies = onSchema Ops.listConcurrencyPolicies

-- | One prefix's concurrency policy with its default\/override limit and live aggregates.
-- 'Nothing' when the prefix has no policy.
getConcurrencyPolicy
  :: forall m
   . (MonadArbiter m)
  => Text
  -> m (Maybe ConcurrencyPolicyView)
getConcurrencyPolicy prefix = onSchema $ \schemaName -> Ops.getConcurrencyPolicy schemaName prefix

-- | Whether a concurrency policy exists for a prefix.
concurrencyPolicyExists
  :: forall m
   . (MonadArbiter m)
  => Text
  -> m Bool
concurrencyPolicyExists prefix = onSchema $ \schemaName -> Ops.concurrencyPolicyExists schemaName prefix

-- | List a prefix's keys with effective cap and in-flight fill fraction, fullest first.
listConcurrencyKeys
  :: forall m
   . (MonadArbiter m)
  => Text
  -- ^ Prefix
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [ConcurrencyKeyView]
listConcurrencyKeys prefix limit offset =
  onSchema $ \schemaName ->
    Ops.listConcurrencyKeys schemaName prefix limit offset

-- | Apply a concurrency policy's override-limit patch on its policy row, retuning every key under
-- the prefix live. Lowering it never preempts in-flight jobs.
-- Returns rows affected.
updateConcurrencyPolicyOverrides
  :: forall m
   . (MonadArbiter m)
  => Text
  -> ConcurrencyPolicyUpdate
  -> m Int64
updateConcurrencyPolicyOverrides prefix upd =
  onSchema $ \schemaName ->
    Ops.updateConcurrencyPolicyOverrides schemaName prefix upd

-- | Delete drained concurrency rows with no live job. Returns the number pruned.
pruneConcurrencyKeys
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => m Int64
pruneConcurrencyKeys = onSchemaQueues Ops.pruneConcurrencyKeys

-- | Recompute the concurrency counts from live jobs, repairing any trigger drift.
-- Returns the rows repaired.
reconcileConcurrencyCounts
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => m Int64
reconcileConcurrencyCounts = onSchemaQueues Ops.reconcileConcurrencyCounts

-- | Rebuild the concurrency counts when a crash truncated the UNLOGGED table. Returns the
-- rows repaired.
reconcileConcurrencyCountsIfStale
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => m Int64
reconcileConcurrencyCountsIfStale = onSchemaQueues Ops.reconcileConcurrencyCountsIfStale

-- | Reconcile then prune. Skipped when no concurrency key exists. Returns the rows
-- repaired plus the rows pruned.
reconcileAndPruneConcurrency
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => m Int64
reconcileAndPruneConcurrency = onSchemaQueues Ops.reconcileAndPruneConcurrency

-- | Run an operation against the schema and every queue in it. A concurrency key can span
-- queues that the registry does not name.
onSchemaQueues
  :: forall m a
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => (SchemaName -> [TableName] -> m a)
  -> m a
onSchemaQueues operation = onRegistry $ \schemaName queues ->
  Ops.schemaQueues schemaName queues >>= operation schemaName

-- | List filtered jobs, newest first.
listJobsFiltered
  :: forall payload
  ->forall m
   . (QueueOperation m payload)
  => [Ops.JobFilter payload]
  -- ^ Composable filters
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [JobRead payload]
listJobsFiltered payload filters limit offset =
  onQueue @payload $ \schemaName tableName ->
    Ops.listJobsFiltered schemaName tableName filters limit offset >>= traverse Ops.typedRow

-- | 'listJobsFiltered' in a given order.
listJobsFilteredOrdered
  :: forall payload
  ->forall m
   . (QueueOperation m payload)
  => [Ops.JobFilter payload]
  -- ^ Composable filters
  -> Maybe Ops.JobSortColumn
  -- ^ Sort column (defaults to 'Ops.JsId')
  -> Maybe Ops.SortDir
  -- ^ Sort direction (defaults to 'Ops.SortDesc')
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [JobRead payload]
listJobsFilteredOrdered payload filters sortBy sortDir limit offset =
  onQueue @payload $ \schemaName tableName ->
    Ops.listJobsFilteredOrdered schemaName tableName filters sortBy sortDir limit offset >>= traverse Ops.typedRow

-- | 'listJobsFilteredOrdered' that also returns each job's derived status.
listJobsWithStatus
  :: forall payload
  ->forall m
   . (QueueOperation m payload)
  => [Ops.JobFilter payload]
  -- ^ Composable filters
  -> Maybe Ops.JobSortColumn
  -- ^ Sort column (defaults to 'Ops.JsId')
  -> Maybe Ops.SortDir
  -- ^ Sort direction (defaults to 'Ops.SortDesc')
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [(JobRead payload, JobStatus)]
listJobsWithStatus payload filters sortBy sortDir limit offset =
  onQueue @payload $ \schemaName tableName ->
    Ops.listJobsWithStatus schemaName tableName filters sortBy sortDir limit offset
      >>= traverse (\(job, status) -> (,status) <$> Ops.typedRow job)

-- | Count filtered jobs.
countJobsFiltered
  :: forall payload
  ->forall m
   . (QueueOperation m payload)
  => [Ops.JobFilter payload]
  -- ^ Composable filters
  -> m Int64
countJobsFiltered payload filters =
  onQueue @payload $ \schemaName tableName ->
    Ops.countJobsFiltered schemaName tableName filters

-- | List filtered DLQ jobs, most recently failed first. Payloads stay as stored, since
-- the DLQ holds payloads that failed to decode. Decode one with 'Arbiter.Core.Job.Types.decodeStored'.
listDLQFiltered
  :: forall payload
  ->forall m
   . (QueueOperation m payload)
  => [Ops.JobFilter payload]
  -- ^ Composable filters
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [DLQ.DLQJob payload]
listDLQFiltered payload filters limit offset =
  onQueue @payload $ \schemaName tableName ->
    Ops.listDLQFiltered schemaName tableName filters limit offset

-- | 'listDLQFiltered' in a given order.
listDLQFilteredOrdered
  :: forall payload
  ->forall m
   . (QueueOperation m payload)
  => [Ops.JobFilter payload]
  -- ^ Composable filters
  -> Maybe Ops.DLQSortColumn
  -- ^ Sort column (defaults to 'Ops.DlqFailedAt')
  -> Maybe Ops.SortDir
  -- ^ Sort direction (defaults to 'Ops.SortDesc')
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [DLQ.DLQJob payload]
listDLQFilteredOrdered payload filters sortBy sortDir limit offset =
  onQueue @payload $ \schemaName tableName ->
    Ops.listDLQFilteredOrdered schemaName tableName filters sortBy sortDir limit offset

-- | Count filtered DLQ jobs.
countDLQFiltered
  :: forall payload
  ->forall m
   . (QueueOperation m payload)
  => [Ops.JobFilter payload]
  -- ^ Composable filters
  -> m Int64
countDLQFiltered payload filters = onQueue @payload $ \schemaName tableName -> Ops.countDLQFiltered schemaName tableName filters

-- | List filtered archived jobs, most recently completed first.
listArchiveFiltered
  :: forall payload
  ->forall m
   . (QueueOperation m payload)
  => [Ops.JobFilter payload]
  -- ^ Composable filters
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [Archive.ArchiveJob payload]
listArchiveFiltered payload filters limit offset = onQueue @payload $ \schemaName tableName ->
  Ops.listArchiveFiltered schemaName tableName filters limit offset >>= traverse Ops.typedArchiveRow

-- | 'listArchiveFiltered' in a given order.
listArchiveFilteredOrdered
  :: forall payload
  ->forall m
   . (QueueOperation m payload)
  => [Ops.JobFilter payload]
  -- ^ Composable filters
  -> Maybe Ops.ArchiveSortColumn
  -- ^ Sort column (defaults to 'Ops.ArchiveCompletedAt')
  -> Maybe Ops.SortDir
  -- ^ Sort direction (defaults to 'Ops.SortDesc')
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [Archive.ArchiveJob payload]
listArchiveFilteredOrdered payload filters sortBy sortDir limit offset =
  onQueue @payload $ \schemaName tableName ->
    Ops.listArchiveFilteredOrdered schemaName tableName filters sortBy sortDir limit offset
      >>= traverse Ops.typedArchiveRow

-- | Count filtered archived jobs.
countArchiveFiltered
  :: forall payload
  ->forall m
   . (QueueOperation m payload)
  => [Ops.JobFilter payload]
  -- ^ Composable filters
  -> m Int64
countArchiveFiltered payload filters =
  onQueue @payload $ \schemaName tableName ->
    Ops.countArchiveFiltered schemaName tableName filters

-- | List DLQ jobs, most recently failed first. Payloads stay as stored, since the DLQ
-- holds payloads that failed to decode. Decode one with 'Arbiter.Core.Job.Types.decodeStored'.
listDLQJobs
  :: forall payload
  ->forall m
   . (QueueOperation m payload)
  => Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [DLQ.DLQJob payload]
listDLQJobs payload limit offset =
  onQueue @payload $ \schemaName tableName ->
    Ops.listDLQJobs schemaName tableName limit offset

-- | Retry the whole DLQ tree that holds a DLQ row, with a fresh attempt count. The dedup
-- key is left behind. Returns the restored job for that row. 'Nothing' when the row is
-- gone or the root's parent no longer exists or is flagged for cancellation. A payload that
-- does not decode throws 'Arbiter.Core.Exceptions.ParsingException' and stays in the DLQ.
-- Replace it with 'retryFromDLQWithPayload'.
retryFromDLQ
  :: forall payload m
   . (QueueOperation m payload)
  => DLQId payload
  -> m (Maybe (JobRead payload))
retryFromDLQ dlqId = onQueue @payload $ \schemaName tableName ->
  withDbTransaction (Ops.retryFromDLQ schemaName tableName (unDLQId dlqId) >>= traverse Ops.typedRow)

-- | 'retryFromDLQ' with a replacement payload. The columns the payload derives are
-- derived again from it.
retryFromDLQWithPayload
  :: forall payload m
   . (QueueOperation m payload)
  => DLQId payload
  -> payload
  -> m (Maybe (JobRead payload))
retryFromDLQWithPayload dlqId replacement = onQueue @payload $ \schemaName tableName ->
  withDbTransaction
    (Ops.retryFromDLQWithPayload schemaName tableName (unDLQId dlqId) (Just replacement) >>= traverse Ops.typedRow)

-- | 'retryFromDLQ' over several DLQ rows, each tree in its own transaction. A row
-- restored with an earlier row's tree is skipped. Returns the number of rows whose
-- retry restored a tree. Payloads are not decoded. One that does not decode returns to
-- the DLQ at its next claim.
retryFromDLQBatch
  :: forall payload m
   . (QueueOperation m payload)
  => [DLQId payload]
  -> m Int64
retryFromDLQBatch dlqIds =
  onQueue @payload $ \schemaName tableName ->
    Ops.retryFromDLQBatch schemaName tableName (map unDLQId dlqIds)

-- | 'retryFromDLQBatch' over every DLQ row the filters match when it starts, oldest
-- first. No filters retries the whole DLQ.
retryDLQFiltered
  :: forall payload
  ->forall m
   . (QueueOperation m payload)
  => [Ops.JobFilter payload]
  -- ^ Composable filters
  -> m Int64
retryDLQFiltered payload filters = onQueue @payload $ \schemaName tableName -> Ops.retryDLQFiltered schemaName tableName filters

-- | Whether a DLQ row with the given DLQ primary key exists.
dlqJobExists
  :: forall payload m
   . (QueueOperation m payload)
  => DLQId payload
  -> m Bool
dlqJobExists dlqId = onQueue @payload $ \schemaName tableName -> Ops.dlqJobExists schemaName tableName (unDLQId dlqId)

-- | Delete a DLQ job. Returns 0 when the row is already gone.
deleteDLQJob
  :: forall payload m
   . (QueueOperation m payload)
  => DLQId payload
  -> m Int64
deleteDLQJob dlqId = onQueue @payload $ \schemaName tableName -> Ops.deleteDLQJob schemaName tableName (unDLQId dlqId)

-- | Delete DLQ jobs by DLQ primary key. Returns the number deleted.
deleteDLQJobsBatch
  :: forall payload m
   . (QueueOperation m payload)
  => [DLQId payload]
  -> m Int64
deleteDLQJobsBatch dlqIds =
  onQueue @payload $ \schemaName tableName ->
    Ops.deleteDLQJobsBatch schemaName tableName (map unDLQId dlqIds)

-- | List archived jobs, most recently completed first.
listArchiveJobs
  :: forall payload
  ->forall m
   . (QueueOperation m payload)
  => Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [Archive.ArchiveJob payload]
listArchiveJobs payload limit offset =
  onQueue @payload $ \schemaName tableName ->
    Ops.listArchiveJobs schemaName tableName limit offset >>= traverse Ops.typedArchiveRow

-- | Fetch a single archived job by its original job id.
getArchiveJobById
  :: forall payload m
   . (QueueOperation m payload)
  => JobId payload
  -- ^ Original job id
  -> m (Maybe (Archive.ArchiveJob payload))
getArchiveJobById jobId =
  onQueue @payload $ \schemaName tableName ->
    Ops.getArchiveJobById schemaName tableName (unJobId jobId) >>= traverse Ops.typedArchiveRow

-- | List archived jobs in a group, most recently completed first, with pagination.
listArchiveJobsByGroup
  :: forall payload
  ->forall m
   . (QueueOperation m payload)
  => Text
  -- ^ Group key
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [Archive.ArchiveJob payload]
listArchiveJobsByGroup payload groupKey limit offset =
  onQueue @payload $ \schemaName tableName ->
    Ops.listArchiveJobsByGroup schemaName tableName groupKey limit offset >>= traverse Ops.typedArchiveRow

-- | Delete one archived job by its archive primary key. Returns rows deleted.
deleteArchiveJob
  :: forall payload m
   . (QueueOperation m payload)
  => ArchiveId payload
  -> m Int64
deleteArchiveJob archiveId =
  onQueue @payload $ \schemaName tableName ->
    Ops.deleteArchiveJob schemaName tableName (unArchiveId archiveId)

-- | Delete archived jobs by archive primary key. Returns rows deleted.
deleteArchiveJobsBatch
  :: forall payload m
   . (QueueOperation m payload)
  => [ArchiveId payload]
  -> m Int64
deleteArchiveJobsBatch archiveIds =
  onQueue @payload $ \schemaName tableName ->
    Ops.deleteArchiveJobsBatch schemaName tableName (map unArchiveId archiveIds)

-- | Re-enqueue an archived job as a fresh standalone job, keeping the archive
-- row. Returns the new job, or @Nothing@ if the archive row no longer exists.
reEnqueueFromArchive
  :: forall payload m
   . (QueueOperation m payload)
  => ArchiveId payload
  -> m (Maybe (JobRead payload))
reEnqueueFromArchive archiveId = onQueue @payload $ \schemaName tableName ->
  withDbTransaction (Ops.reEnqueueFromArchive schemaName tableName (unArchiveId archiveId) >>= traverse Ops.typedRow)

-- | 'reEnqueueFromArchive' with a replacement payload. The columns the payload
-- derives are derived again from it.
reEnqueueFromArchiveWithPayload
  :: forall payload m
   . (QueueOperation m payload)
  => ArchiveId payload
  -> payload
  -> m (Maybe (JobRead payload))
reEnqueueFromArchiveWithPayload archiveId replacement = onQueue @payload $ \schemaName tableName ->
  withDbTransaction
    ( Ops.reEnqueueFromArchiveWithPayload schemaName tableName (unArchiveId archiveId) (Just replacement)
        >>= traverse Ops.typedRow
    )

-- | List jobs, newest first.
listJobs
  :: forall payload
  ->forall m
   . (QueueOperation m payload)
  => Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [JobRead payload]
listJobs payload limit offset =
  onQueue @payload $ \schemaName tableName ->
    Ops.listJobs schemaName tableName limit offset >>= traverse Ops.typedRow

-- | A page of a group's jobs, newest first.
listJobsByGroup
  :: forall payload
  ->forall m
   . (QueueOperation m payload)
  => Text
  -- ^ Group key
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [JobRead payload]
listJobsByGroup payload groupKey limit offset =
  onQueue @payload $ \schemaName tableName ->
    Ops.listJobsByGroup schemaName tableName groupKey limit offset >>= traverse Ops.typedRow

-- | List a parent's children, newest first.
listJobsByParent
  :: forall payload m
   . (QueueOperation m payload)
  => JobId payload
  -- ^ Parent id
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [JobRead payload]
listJobsByParent pid limit offset =
  onQueue @payload $ \schemaName tableName ->
    Ops.listJobsByParent schemaName tableName (unJobId pid) limit offset >>= traverse Ops.typedRow

-- | A queue's per-status counts and backlog ages.
getQueueStats
  :: forall payload
  ->forall m
   . (QueueOperation m payload)
  => m Ops.QueueStats
getQueueStats payload = onQueue @payload $ \schemaName tableName -> Ops.getQueueStats schemaName tableName (kindsFor payload)

-- | Every registered queue's stats, pause state and worker counts, in one query.
getAllQueueStats
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => m [Ops.QueueOverview]
getAllQueueStats = onSchema $ \schemaName ->
  Ops.getAllQueueStats schemaName (registryQueueKinds (RegistryOf m))

-- | A page of the queue's open groups, largest first.
listGroups
  :: forall payload
  ->forall m
   . (QueueOperation m payload)
  => Maybe Text
  -- ^ Group key. 'Nothing' lists every group.
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [Ops.GroupSummary]
listGroups payload groupKey limit offset =
  onQueue @payload $ \schemaName tableName ->
    Ops.listGroups schemaName tableName groupKey limit offset

-- | Count the open groups that 'listGroups' lists.
countGroups
  :: forall payload
  ->forall m
   . (QueueOperation m payload)
  => Maybe Text
  -- ^ Group key. 'Nothing' counts every group.
  -> m Int64
countGroups payload groupKey =
  onQueue @payload $ \schemaName tableName ->
    Ops.countGroups schemaName tableName groupKey

-- | Count every job in the queue.
countJobs
  :: forall payload
  ->forall m
   . (QueueOperation m payload)
  => m Int64
countJobs payload = onQueue @payload Ops.countJobs

-- | Count a group's jobs.
countJobsByGroup
  :: forall payload
  ->forall m
   . (QueueOperation m payload)
  => Text
  -- ^ Group key
  -> m Int64
countJobsByGroup payload groupKey =
  onQueue @payload $ \schemaName tableName ->
    Ops.countJobsByGroup schemaName tableName groupKey

-- | Count a parent's children.
countJobsByParent
  :: forall payload m
   . (QueueOperation m payload)
  => JobId payload
  -- ^ Parent id
  -> m Int64
countJobsByParent pid =
  onQueue @payload $ \schemaName tableName ->
    Ops.countJobsByParent schemaName tableName (unJobId pid)

-- | Count the queue's DLQ jobs.
countDLQJobs
  :: forall payload
  ->forall m
   . (QueueOperation m payload)
  => m Int64
countDLQJobs payload = onQueue @payload Ops.countDLQJobs

-- | Child counts as @(total, suspended)@ per parent id, over a batch. Parents with none
-- are absent.
countChildrenBatch
  :: forall payload m
   . (QueueOperation m payload)
  => [JobId payload]
  -- ^ Parent job ids
  -> m (Map (JobId payload) (Int64, Int64))
countChildrenBatch ids =
  onQueue @payload $ \schemaName tableName ->
    Map.mapKeysMonotonic JobId <$> Ops.countChildrenBatch schemaName tableName (map unJobId ids)

-- | Count a parent's children in the DLQ.
countDLQChildren
  :: forall payload m
   . (QueueOperation m payload)
  => JobId payload
  -- ^ Parent job id
  -> m Int64
countDLQChildren parentJobId =
  Map.findWithDefault 0 parentJobId <$> countDLQChildrenBatch @payload [parentJobId]

-- | DLQ child counts per parent id, over a batch. Parents with none are absent.
countDLQChildrenBatch
  :: forall payload m
   . (QueueOperation m payload)
  => [JobId payload]
  -- ^ Parent job ids
  -> m (Map (JobId payload) Int64)
countDLQChildrenBatch ids =
  onQueue @payload $ \schemaName tableName ->
    Map.mapKeysMonotonic JobId <$> Ops.countDLQChildrenBatch schemaName tableName (map unJobId ids)

-- | Refresh every registered queue's groups table to the end. Returns the rows rewritten
-- and the queues that failed, with their errors.
refreshAllGroupsFully
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => m (Int64, [(Text, Text)])
refreshAllGroupsFully = onRegistry Ops.refreshAllGroupsFully

-- | Set a worker's pause flag and notify the worker.
setWorkerPaused :: (MonadArbiter m) => UUID -> Bool -> m Int64
setWorkerPaused workerId paused = onSchema $ \schemaName -> Ops.setWorkerPaused schemaName workerId paused

-- | List workers, optionally filtered by queue and heartbeat age.
listWorkers :: (MonadArbiter m) => Maybe Text -> Maybe NominalDiffTime -> m [WorkerRow]
listWorkers queue liveSecs = onSchema $ \schemaName -> Ops.listWorkers schemaName queue liveSecs

-- | Delete workers whose last heartbeat is older than their stale threshold.
sweepStaleWorkers :: (MonadArbiter m) => m Int64
sweepStaleWorkers = onSchema Ops.sweepStaleWorkers

-- | Ensure the queue's row exists.
ensureQueue :: forall payload -> forall m. (QueueOperation m payload) => m Int64
ensureQueue payload = onQueue @payload Ops.ensureQueue

-- | Set the queue's pause flag and notify its workers.
setQueuePaused :: forall payload -> forall m. (QueueOperation m payload) => Bool -> m Int64
setQueuePaused payload paused = onQueue @payload $ \schemaName tableName -> Ops.setQueuePaused schemaName tableName paused

-- | Set the age in seconds at which the reaper purges the queue's DLQ jobs, creating
-- the queue's row if missing. 'Nothing' keeps them. The retention must be positive.
-- Every pool and server sharing the schema applies it.
setQueueDLQRetention :: forall payload -> forall m. (QueueOperation m payload) => Maybe NominalDiffTime -> m ()
setQueueDLQRetention payload retention =
  onQueue @payload $ \schemaName tableName -> Ops.setQueueDLQRetention schemaName tableName retention

-- | Get the queue's row. 'Nothing' when the queue has none. Migrations add one per queue.
getQueue :: forall payload -> forall m. (QueueOperation m payload) => m (Maybe QueueRow)
getQueue payload = onQueue @payload Ops.getQueue

-- | List the queue rows, ordered by queue name.
listQueues :: (MonadArbiter m) => m [QueueRow]
listQueues = onSchema Ops.listQueues

-- | List cron schedules ordered by name, optionally filtered by queue.
listCronSchedules
  :: forall m
   . (MonadArbiter m)
  => Maybe Text
  -- ^ Queue filter. 'Nothing' returns schedules for all queues.
  -> m [CronScheduleRow]
listCronSchedules mQueue = onSchema $ \schemaName -> Ops.listCronSchedules schemaName mQueue

-- | Get a single cron schedule by name.
getCronScheduleByName
  :: forall m
   . (MonadArbiter m)
  => Text
  -- ^ Schedule name
  -> m (Maybe CronScheduleRow)
getCronScheduleByName scheduleName = onSchema $ \schemaName -> Ops.getCronScheduleByName schemaName scheduleName

-- | Patch a cron schedule, writing the overrides as given. Returns rows affected, 0 for
-- a name that is not there or an empty patch. @Arbiter.Worker.updateCronScheduleChecked@ rejects overrides
-- the scheduler cannot parse.
updateCronScheduleUnchecked
  :: forall m
   . (MonadArbiter m)
  => Text
  -- ^ Schedule name
  -> CronScheduleUpdate
  -> m Int64
updateCronScheduleUnchecked scheduleName upd =
  onSchema $ \schemaName ->
    Ops.updateCronSchedule schemaName scheduleName upd

-- | Ask the schedule's workers to run it now. The run fires apart from the schedule's
-- own times. A disabled schedule or one with a run already pending is refused.
requestCronRun
  :: forall m
   . (MonadArbiter m)
  => Text
  -- ^ Schedule name
  -> m Ops.RunRequestOutcome
requestCronRun scheduleName = onSchema $ \schemaName -> Ops.requestCronRun schemaName scheduleName
