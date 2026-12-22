{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE DuplicateRecordFields #-}

-- | Job queue operations over the registry. A payload operation gets its table from the
-- payload's registry entry.
module Arbiter.Core.HighLevel
  ( -- * Constraint aliases
    QueueOperation
  , JobOperation
  , RegistryAdmissionPolicies

    -- * Job operations
  , insertJob
  , insertJobsBatch
  , insertJobsBatch_
  , claimNextVisibleJobs
  , claimNextVisibleJobsAs
  , claimNextVisibleJobsBatched
  , ackJob
  , ackJobsBatch
  , updateJobForRetry
  , nackJob
  , nackJobAfter
  , nackJobsBatch
  , nackJobsBatchAfter
  , setVisibilityTimeout
  , setVisibilityTimeoutBatch
  , SetVisibilityResult (..)

    -- * Rate-limit operations
  , addRateLimitTokens
  , pruneRateLimitBuckets
  , resetRateLimitBuckets
  , listRateLimitPolicies
  , getRateLimitPolicy
  , rateLimitPolicyExists
  , listRateLimitBuckets
  , updateRateLimitPolicyOverrides
  , setRateLimit
  , clearRateLimit

    -- * Concurrency operations
  , listConcurrencyPolicies
  , getConcurrencyPolicy
  , concurrencyPolicyExists
  , listConcurrencyKeys
  , updateConcurrencyPolicyOverrides
  , setConcurrencyLimit
  , clearConcurrencyLimit
  , pruneConcurrencyKeys
  , reconcileConcurrencyCounts
  , reconcileConcurrencyCountsIfStale
  , reconcileAndPruneConcurrency

    -- * Filtered query operations
  , Ops.JobFilter (..)
  , Ops.JobSortColumn (..)
  , Ops.DLQSortColumn (..)
  , Ops.ArchiveSortColumn (..)
  , Ops.SortDir (..)
  , listJobsFiltered
  , countJobsFiltered
  , listDLQFiltered
  , countDLQFiltered
  , listArchiveFiltered
  , countArchiveFiltered

    -- * Dead-letter queue operations
  , moveToDLQ
  , moveToDLQBatch
  , listDLQJobs
  , retryFromDLQ
  , retryFromDLQWithPayload
  , retryFromDLQBatch
  , retryDLQFiltered
  , dlqJobExists
  , deleteDLQJob
  , deleteDLQJobsBatch

    -- * Archive operations
  , listArchiveJobs
  , getArchiveJobById
  , listArchiveJobsByGroup
  , deleteArchiveJob
  , deleteArchiveJobsBatch
  , reEnqueueFromArchive
  , reEnqueueFromArchiveWithPayload

    -- * Admin operations
  , listJobs
  , getJobById
  , jobExists
  , listJobsByGroup
  , listJobsByParent
  , cancelJob
  , cancelJobsBatch
  , forceCancelJob
  , forceCancelGroup
  , promoteJob
  , rescheduleJob
  , Ops.QueueStats (..)
  , Ops.QueueOverview (..)
  , Ops.GroupSummary (..)
  , getQueueStats

    -- * Count operations
  , countJobs
  , countJobsByGroup
  , countJobsByParent
  , countDLQJobs
  , countChildrenBatch
  , countDLQChildren
  , countDLQChildrenBatch

    -- * Job dependency operations
  , pauseChildren
  , resumeChildren
  , cancelJobCascade

    -- * Suspend and resume operations
  , suspendJob
  , resumeJob

    -- * Child results
  , insertResult
  , insertResultUnsafe
  , getResultsByParent
  , getDLQChildErrorsByParent

    -- * Groups table operations
  , refreshAllGroupsFully

    -- * Worker registry operations
  , setWorkerPaused
  , listWorkers
  , sweepStaleWorkers
  , WorkerRow (..)
  , WorkerHealth (..)

    -- * Queue operations
  , ensureQueue
  , setQueuePaused
  , setQueueDLQRetention
  , getQueue
  , listQueues
  , QueueRow (..)

    -- * Cron schedule operations
  , listCronSchedules
  , getCronScheduleByName
  , updateCronScheduleUnchecked
  , CronScheduleRow (..)
  , CronScheduleUpdate (patchExpression, patchOverlap, patchTimezone, patchEnabled)
  , unchangedCronSchedule
  , OverlapPolicy (..)

    -- * Global gate
  , runGated

    -- * Job tree DSL
  , insertJobTree
  , spawnChildren

    -- * Table lookup
  , queueTable

    -- * Re-exports
  , getSchema
  ) where

import Control.Monad (void, when)
import Data.Aeson (Value)
import Data.Foldable (toList)
import Data.Int (Int64)
import Data.List (genericLength)
import Data.List.NonEmpty (NonEmpty (..))
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Proxy (Proxy (..))
import Data.Text (Text)
import Data.Text qualified as T
import Data.Time (NominalDiffTime, UTCTime)
import Data.UUID.Types (UUID)
import GHC.TypeLits (ErrorMessage (..), KnownSymbol, TypeError, symbolVal)
import UnliftIO (MonadUnliftIO)

import Arbiter.Core.Admission (AdmissionPolicy (..))
import Arbiter.Core.Concurrency.Spec (ConcurrencyPolicy (..))
import Arbiter.Core.Concurrency.Stats (ConcurrencyKeyView, ConcurrencyPolicyUpdate (..), ConcurrencyPolicyView)
import Arbiter.Core.CronSchedule
  ( CronScheduleRow (..)
  , CronScheduleUpdate (..)
  , OverlapPolicy (..)
  , unchangedCronSchedule
  )
import Arbiter.Core.Job.Archive qualified as Archive
import Arbiter.Core.Job.DLQ qualified as DLQ
import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.Job.Types
  ( ClaimSeq
  , HasKind
  , JobId
  , JobPayload
  , JobRead
  , JobWrite
  , RegistryAdmissionPolicies
  , Stored
  , claimSeq
  , claimedBy
  , kindsFor
  , primaryKey
  )
import Arbiter.Core.Job.Types qualified as Job
import Arbiter.Core.JobResult (EncodeJobResult, encodeJobResult)
import Arbiter.Core.JobTree qualified as JT
import Arbiter.Core.MonadArbiter (MonadArbiter (..), ResultOf)
import Arbiter.Core.Operations qualified as Ops
import Arbiter.Core.QueueRegistry (RegistryTables (..), Resolved, TableForPayload)
import Arbiter.Core.Queues (QueueRow (..))
import Arbiter.Core.RateLimit.Spec (RateLimitKey (..), RateLimitPolicy (..))
import Arbiter.Core.RateLimit.Stats (RateLimitBucketView, RateLimitPolicyUpdate (..), RateLimitPolicyView)
import Arbiter.Core.Trace (withPublishSpan)
import Arbiter.Core.Worker (WorkerHealth (..), WorkerRow (..))

-- | Constraints for queue operations (requires table name lookup from registry).
type QueueOperation m payload =
  ( JobPayload payload
  , Resolved (TypeError (NotArbiterMonad m)) (RegistryOf m)
  , KnownSymbol (TableForPayload payload (RegistryOf m))
  , MonadArbiter m
  )

type NotArbiterMonad m =
  'Text "Can't run an arbiter operation in "
    ':<>: 'ShowType m
    ':<>: 'Text "."
    ':$$: 'Text "Run it in a backend's monad, through runSimpleDb, runHasqlDb, runOrvilleDb or inTransaction."

-- | Constraints for job operations (table name stored in job).
type JobOperation m payload = (JobPayload payload, MonadArbiter m)

-- | The table name @payload@'s entry in this monad's registry declares.
queueTable :: forall payload m. (KnownSymbol (TableForPayload payload (RegistryOf m))) => Text
queueTable = T.pack $ symbolVal (Proxy @(TableForPayload payload (RegistryOf m)))

-- | Run an operation against the schema and the table @payload@'s registry entry names.
onQueue
  :: forall payload m a
   . (KnownSymbol (TableForPayload payload (RegistryOf m)), MonadArbiter m)
  => (SchemaName -> TableName -> m a)
  -> m a
onQueue operation = getSchema >>= \schemaName -> operation schemaName (queueTable @payload @m)

-- | Run an operation against the schema.
onSchema :: (MonadArbiter m) => (SchemaName -> m a) -> m a
onSchema = (getSchema >>=)

-- | Run an operation against the schema and every table the registry names.
onRegistry
  :: forall m a
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => (SchemaName -> [TableName] -> m a)
  -> m a
onRegistry operation = getSchema >>= \schemaName -> operation schemaName (registryTableNames (Proxy @(RegistryOf m)))

-- | Run an operation against the schema and the table a job came from.
onJob :: (MonadArbiter m) => JobRead payload -> (SchemaName -> TableName -> m a) -> m a
onJob job operation = getSchema >>= \schemaName -> operation schemaName (Job.queueName job)

-- | 'onJob' keyed by a batch's first job, or @none@ for an empty batch.
onJobs :: (MonadArbiter m) => (item -> JobRead payload) -> a -> [item] -> (SchemaName -> TableName -> m a) -> m a
onJobs _ none [] _ = pure none
onJobs jobOf _ (item : _) operation = onJob (jobOf item) operation

publishSpan
  :: forall payload m a
   . (HasKind payload, KnownSymbol (TableForPayload payload (RegistryOf m)), MonadUnliftIO m)
  => [JobWrite payload]
  -> m a
  -> m a
publishSpan = withPublishSpan (queueTable @payload @m)

-- | Insert a job. Returns the job inserted or replaced. 'Nothing' when an
-- 'Arbiter.Core.Job.Dedup.IgnoreDuplicate' key already exists, or a
-- 'Arbiter.Core.Job.Dedup.ReplaceDuplicate' key names a job that is in flight (claimed
-- under a live lease), force-cancel-flagged, has a different parent, has children (DLQ
-- children count), or is a suspended finalizer.
insertJob
  :: forall payload m
   . (QueueOperation m payload)
  => JobWrite payload
  -> m (Maybe (JobRead payload))
insertJob job =
  publishSpan @payload [job] $ onQueue @payload $ \schemaName tableName ->
    Ops.insertJob schemaName tableName job

-- | Insert multiple jobs in one round-trip. Returns the jobs inserted or replaced. An
-- ignored duplicate is left out. Use 'insertJobTree' for parent-child relationships.
insertJobsBatch
  :: forall payload m
   . (QueueOperation m payload)
  => [JobWrite payload]
  -> m [JobRead payload]
insertJobsBatch [] = pure []
insertJobsBatch jobs =
  publishSpan @payload jobs $ onQueue @payload $ \schemaName tableName ->
    Ops.insertJobsBatch schemaName tableName jobs

-- | 'insertJobsBatch' returning the rows affected, dedup replacements included.
insertJobsBatch_
  :: forall payload m
   . (QueueOperation m payload)
  => [JobWrite payload]
  -> m Int64
insertJobsBatch_ [] = pure 0
insertJobsBatch_ jobs =
  publishSpan @payload jobs $ onQueue @payload $ \schemaName tableName ->
    Ops.insertJobsBatch_ schemaName tableName jobs

-- | Claim visible jobs, at most one per group, and fewer than the limit once the groups
-- run out. Stamps the anonymous claimant. A concurrency policy caps this path as it
-- caps any other claim. A row whose payload fails to decode moves to the DLQ.
claimNextVisibleJobs
  :: forall payload m
   . (QueueOperation m payload)
  => Int
  -- ^ Maximum number of jobs to claim.
  -> NominalDiffTime
  -- ^ How long the claimed jobs should remain invisible (in seconds).
  -> m [JobRead payload]
claimNextVisibleJobs limit timeout =
  onQueue @payload $ \schemaName tableName ->
    Ops.claimNextVisibleJobs schemaName tableName limit timeout

-- | 'claimNextVisibleJobs' under a given worker id. A row whose payload fails to decode
-- moves to the DLQ.
claimNextVisibleJobsAs
  :: forall payload m
   . (QueueOperation m payload)
  => Int
  -- ^ Maximum number of jobs to claim.
  -> NominalDiffTime
  -- ^ How long the claimed jobs should remain invisible (in seconds).
  -> UUID
  -- ^ Worker UUID stamped on each claimed row.
  -> m [JobRead payload]
claimNextVisibleJobsAs limit timeout workerId =
  onQueue @payload $ \schemaName tableName ->
    Ops.claimNextVisibleJobsAs schemaName tableName limit timeout workerId

-- | 'claimNextVisibleJobs' claiming up to @batchSize@ jobs from each group, still in
-- per-group order. Stamps the anonymous claimant. A row whose payload fails to decode
-- moves to the DLQ.
claimNextVisibleJobsBatched
  :: forall payload m
   . (QueueOperation m payload)
  => Int
  -- ^ Batch size: maximum number of jobs to claim per group.
  -> Int
  -- ^ Maximum number of batches to claim. Each batch is one group, or ungrouped jobs
  -- batched together.
  -> NominalDiffTime
  -- ^ How long the claimed jobs should remain invisible (in seconds).
  -> m [NonEmpty (JobRead payload)]
claimNextVisibleJobsBatched batchSize maxBatches timeout =
  onQueue @payload $ \schemaName tableName ->
    Ops.claimNextVisibleJobsBatched schemaName tableName batchSize maxBatches timeout

-- | Ack a completed job, deleting it or suspending it when its children are still
-- running. Either way the claim is over. Returns 1, or 0 for a job that is gone, was
-- already acked or reclaimed, or whose lapsed claim was voided by a later claim in its
-- group or by a suspend.
ackJob
  :: forall payload m
   . (MonadArbiter m)
  => JobRead payload
  -> m Int64
ackJob job = onJob job $ \schemaName tableName -> Ops.ackJob schemaName tableName job

-- | 'ackJob' over a batch from one queue in one statement, returning the ids acked.
-- Gone, already acked, reclaimed or voided jobs are absent.
ackJobsBatch
  :: forall payload m
   . (MonadArbiter m)
  => [JobRead payload]
  -> m [Int64]
ackJobsBatch jobs = onJobs id [] jobs $ \schemaName tableName -> Ops.ackJobsBatch schemaName tableName jobs

-- | Park a failed job for its retry backoff. Returns 0 for a job another worker holds or
-- a suspended job.
updateJobForRetry
  :: forall payload m
   . (MonadArbiter m)
  => NominalDiffTime
  -- ^ The delay before the retry, rounded up to whole seconds.
  -> Text
  -- ^ An error message to store with the job.
  -> JobRead payload
  -> m Int64
updateJobForRetry delay errorMsg job =
  onJob job $ \schemaName tableName -> Ops.updateJobForRetry schemaName tableName delay errorMsg job

-- | Soft-nack a job. It is reprocessed once its visibility timeout lapses. No failure
-- is recorded and no attempt is consumed. Returns 0 for a job another worker holds, a
-- suspended job, or a released claim.
nackJob
  :: forall payload m
   . (MonadArbiter m)
  => JobRead payload
  -> m Int64
nackJob job = onJob job $ \schemaName tableName -> Ops.nackJob schemaName tableName Nothing job

-- | 'nackJob' that reprocesses the job after a delay instead of at the lease's end.
nackJobAfter
  :: forall payload m
   . (MonadArbiter m)
  => NominalDiffTime
  -- ^ The delay before the job is visible again, rounded up to whole seconds.
  -> JobRead payload
  -> m Int64
nackJobAfter delay job = onJob job $ \schemaName tableName -> Ops.nackJob schemaName tableName (Just delay) job

-- | 'nackJob' over a batch from one queue in one statement, returning the ids nacked.
-- Jobs another worker holds, suspended jobs and released claims are absent.
nackJobsBatch
  :: forall payload m
   . (MonadArbiter m)
  => [JobRead payload]
  -> m [Int64]
nackJobsBatch jobs = onJobs id [] jobs $ \schemaName tableName -> Ops.nackJobsBatch schemaName tableName Nothing jobs

-- | 'nackJobsBatch' that reprocesses the jobs after a delay instead of at the lease's end.
nackJobsBatchAfter
  :: forall payload m
   . (MonadArbiter m)
  => NominalDiffTime
  -- ^ The delay before the jobs are visible again, rounded up to whole seconds.
  -> [JobRead payload]
  -> m [Int64]
nackJobsBatchAfter delay jobs =
  onJobs id [] jobs $ \schemaName tableName -> Ops.nackJobsBatch schemaName tableName (Just delay) jobs

-- | Extend a job's visibility timeout by hand, for a long-running job. Matches the claim
-- token only. A timeout shorter than the time left shortens the lease, and one at or below
-- 0 clears it. A job the caller released (nack, retry) can be extended until it is visible
-- again. Returns 0 for a job that is gone, reclaimed or suspended. An extension also
-- returns 0 for a force-cancelled job, a cleared lease, and a lapsed lease whose group has
-- another claim running or that a later claim in its group voided. For a grouped job it
-- waits for any transaction writing to the same group, and holds the group until the
-- caller's transaction ends.
setVisibilityTimeout
  :: forall payload m
   . (MonadArbiter m)
  => NominalDiffTime
  -- ^ The new visibility timeout (in seconds) from the current time.
  -> JobRead payload
  -> m Int64
setVisibilityTimeout timeout job =
  onJob job $ \schemaName tableName ->
    Ops.setVisibilityTimeout schemaName tableName timeout job

-- | Extend the visibility timeout of a batch from one queue. Each row must still match
-- its holder. A positive timeout only moves an existing lease later. It keeps a longer lease
-- and leaves a cleared one cleared. It does not extend a force-cancelled job or a lapsed
-- lease whose group has another claim running. A timeout at or below 0 clears the lease.
-- A row whose row lock is busy is skipped, as is a clear whose group summary is busy.
setVisibilityTimeoutBatch
  :: forall payload m
   . (MonadArbiter m)
  => NominalDiffTime
  -- ^ The new visibility timeout (in seconds) from the current time.
  -> [JobRead payload]
  -- ^ Jobs to heartbeat (all must be from the same queue)
  -> m [SetVisibilityResult]
setVisibilityTimeoutBatch timeout jobs =
  onJobs id [] jobs $ \schemaName tableName ->
    map toResult <$> Ops.setVisibilityTimeoutBatch schemaName tableName timeout jobs
  where
    jobMap = Map.fromList [(primaryKey job, job) | job <- jobs]
    toResult
      Ops.VisibilityUpdateInfo
        { Ops.vuiJobId = jobId
        , Ops.vuiWasHeartbeated = heartbeated
        , Ops.vuiCurrentDbClaimSeq = mActual
        , Ops.vuiCancelRequested = cancelled
        , Ops.vuiSuspended = suspended
        , Ops.vuiClaimedBy = holder
        } =
        let mJob = Map.lookup jobId jobMap
            expected = maybe 0 claimSeq mJob
            heldHere = any ((== holder) . claimedBy) mJob
         in case mActual of
              Nothing -> JobGone jobId
              Just actual
                | cancelled, heldHere, actual == expected + Ops.cancelTokenBump -> JobCancelled jobId
                | suspended -> JobSuspended jobId
                | actual /= expected -> JobReclaimed jobId expected actual
                | heartbeated -> VisibilityExtended jobId
                | otherwise -> VisibilityUnchanged jobId

-- | Result of setting visibility timeout for a single job in a batch.
data SetVisibilityResult
  = -- | Visibility timeout was successfully extended.
    VisibilityExtended JobId
  | -- | Job no longer exists (was deleted/acked).
    JobGone JobId
  | -- | The job's claim is no longer this one. Another worker claimed it, or its lease
    -- lapsed and it was suspended and resumed, rescheduled, replaced through its dedup key,
    -- deferred by a rate limit, or left behind by a later claim in its group. Also reported
    -- for a parent its ack suspended and its children woke. Carries this claim's token, then
    -- the row's current token.
    JobReclaimed JobId ClaimSeq ClaimSeq
  | -- | Job was force-cancel-flagged.
    JobCancelled JobId
  | -- | Job is suspended. It holds no lease.
    JobSuspended JobId
  | -- | Nothing was changed. The claim was released or its lease cleared, the row was
    -- locked, its group summary was locked during a clear, the row changed mid-statement,
    -- its lease lapsed while another claim in its group runs, or another claimant holds it
    -- at the same claim token.
    VisibilityUnchanged JobId
  deriving stock (Eq, Show)

-- | Add tokens to a key's bucket, clamped to @[0, max]@, and wake any of its throttled
-- jobs. A key without a bucket gets a full bucket and the amount has no effect. Without a
-- policy the bucket stays unchanged and the wake still runs. Returns the number of jobs
-- woken.
addRateLimitTokens
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => RateLimitKey
  -> Double
  -> m Int64
addRateLimitTokens key amount =
  withDbTransaction $ onRegistry $ \schemaName queues ->
    Ops.addRateLimitTokens schemaName key amount *> Ops.wakeThrottledJobsForKey schemaName queues key

-- | Delete reclaimable idle (full) buckets. Returns the number pruned. The worker
-- pool reaper runs this. A full bucket re-seeds at full on next use.
pruneRateLimitBuckets
  :: forall m
   . (MonadArbiter m)
  => NominalDiffTime
  -> m Int64
pruneRateLimitBuckets idle = onSchema $ \schemaName -> Ops.pruneRateLimitBuckets schemaName idle

-- | Reset every bucket for a prefix to full and wake its throttled jobs. Returns
-- the number of buckets reset. A manual (0-refill) policy plus a cron calling this
-- at the boundary is a fixed window.
resetRateLimitBuckets
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => Text
  -> m Int64
resetRateLimitBuckets prefix =
  withDbTransaction $ onRegistry $ \schemaName queues ->
    Ops.resetRateLimitBuckets schemaName prefix <* Ops.wakeThrottledJobs schemaName queues prefix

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
-- rows affected (0 if absent).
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

-- | Override a policy with this shape, until it is cleared. Returns rows affected.
setRateLimit :: (MonadArbiter m, RegistryTables (RegistryOf m)) => RateLimitPolicy -> m Int64
setRateLimit policy =
  updateRateLimitPolicyOverrides (policyPrefixOf policy) $
    RateLimitPolicyUpdate
      { patchMaxTokens = Just (Just (policyMax policy))
      , patchRefillAmount = Just (Just (policyRefill policy))
      , patchInterval = Just (Just (realToFrac (policyInterval policy)))
      }

-- | Drop a policy's overrides. Its declared params apply again. Returns rows affected.
clearRateLimit :: (MonadArbiter m, RegistryTables (RegistryOf m)) => RateLimitPolicy -> m Int64
clearRateLimit policy =
  updateRateLimitPolicyOverrides (policyPrefixOf policy) $
    RateLimitPolicyUpdate
      { patchMaxTokens = Just Nothing
      , patchRefillAmount = Just Nothing
      , patchInterval = Just Nothing
      }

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

-- | Override the policy's limit with its 'cpLimit', until it is cleared. Returns rows affected.
setConcurrencyLimit :: (MonadArbiter m) => ConcurrencyPolicy -> m Int64
setConcurrencyLimit policy =
  updateConcurrencyPolicyOverrides
    (policyPrefixOf policy)
    ConcurrencyPolicyUpdate {patchLimit = Just (Just (cpLimit policy))}

-- | Drop a concurrency policy's override. Its declared limit applies again. Returns rows affected.
clearConcurrencyLimit :: (MonadArbiter m) => ConcurrencyPolicy -> m Int64
clearConcurrencyLimit policy =
  updateConcurrencyPolicyOverrides (policyPrefixOf policy) ConcurrencyPolicyUpdate {patchLimit = Just Nothing}

-- | Delete drained concurrency rows with no live job. Returns the number pruned.
pruneConcurrencyKeys
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => m Int64
pruneConcurrencyKeys = onRegistry Ops.pruneConcurrencyKeys

-- | Recompute the concurrency counts from live jobs, repairing any trigger drift.
-- Returns the rows repaired.
reconcileConcurrencyCounts
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => m Int64
reconcileConcurrencyCounts = onRegistry Ops.reconcileConcurrencyCounts

-- | Rebuild the concurrency counts when a crash truncated the UNLOGGED table. Returns the
-- rows repaired.
reconcileConcurrencyCountsIfStale
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => m Int64
reconcileConcurrencyCountsIfStale = onRegistry Ops.reconcileConcurrencyCountsIfStale

-- | Reconcile then prune. Skipped when no concurrency key exists. Returns the rows
-- repaired plus the rows pruned.
reconcileAndPruneConcurrency
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => m Int64
reconcileAndPruneConcurrency = onRegistry Ops.reconcileAndPruneConcurrency

-- | List filtered jobs, newest first.
listJobsFiltered
  :: forall payload m
   . (QueueOperation m payload)
  => [Ops.JobFilter]
  -- ^ Composable filters
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [JobRead payload]
listJobsFiltered filters limit offset =
  onQueue @payload $ \schemaName tableName ->
    Ops.listJobsFiltered schemaName tableName filters limit offset >>= traverse Ops.typedRow

-- | Count filtered jobs.
countJobsFiltered
  :: forall payload m
   . (QueueOperation m payload)
  => [Ops.JobFilter]
  -- ^ Composable filters
  -> m Int64
countJobsFiltered filters =
  onQueue @payload $ \schemaName tableName ->
    Ops.countJobsFiltered schemaName tableName filters

-- | List filtered DLQ jobs, most recently failed first. Payloads stay as stored, since
-- the DLQ holds payloads that failed to decode. Decode one with 'Arbiter.Core.Job.Types.decodeStored'.
listDLQFiltered
  :: forall payload m
   . (QueueOperation m payload)
  => [Ops.JobFilter]
  -- ^ Composable filters
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [DLQ.DLQJob (Stored payload)]
listDLQFiltered filters limit offset =
  onQueue @payload $ \schemaName tableName ->
    Ops.listDLQFiltered schemaName tableName filters limit offset

-- | Count filtered DLQ jobs.
countDLQFiltered
  :: forall payload m
   . (QueueOperation m payload)
  => [Ops.JobFilter]
  -- ^ Composable filters
  -> m Int64
countDLQFiltered filters = onQueue @payload $ \schemaName tableName -> Ops.countDLQFiltered schemaName tableName filters

-- | List filtered archived jobs, most recently completed first.
listArchiveFiltered
  :: forall payload m
   . (QueueOperation m payload)
  => [Ops.JobFilter]
  -- ^ Composable filters
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [Archive.ArchiveJob payload]
listArchiveFiltered filters limit offset = onQueue @payload $ \schemaName tableName ->
  Ops.listArchiveFiltered schemaName tableName filters limit offset >>= traverse Ops.typedArchiveRow

-- | Count filtered archived jobs.
countArchiveFiltered
  :: forall payload m
   . (QueueOperation m payload)
  => [Ops.JobFilter]
  -- ^ Composable filters
  -> m Int64
countArchiveFiltered filters =
  onQueue @payload $ \schemaName tableName ->
    Ops.countArchiveFiltered schemaName tableName filters

-- | Move a job to the DLQ. Returns 0 for a job another worker holds.
moveToDLQ
  :: forall payload m
   . (MonadArbiter m)
  => Text
  -- ^ Error message (the final error that caused the DLQ move)
  -> JobRead payload
  -> m Int64
moveToDLQ errorMsg job =
  onJob job $ \schemaName tableName ->
    Ops.moveToDLQ Ops.TakeLocks schemaName tableName errorMsg job

-- | Move a batch of jobs to the DLQ, skipping any another worker holds. Returns the
-- number moved.
moveToDLQBatch
  :: forall payload m
   . (MonadArbiter m)
  => [(JobRead payload, Text)]
  -- ^ List of (job, error message) pairs. All jobs must be from the same queue.
  -> m Int64
moveToDLQBatch jobsWithErrors =
  onJobs fst 0 jobsWithErrors $ \schemaName tableName -> Ops.moveToDLQBatch schemaName tableName jobsWithErrors

-- | List DLQ jobs, most recently failed first. Payloads stay as stored, since the DLQ
-- holds payloads that failed to decode. Decode one with 'Arbiter.Core.Job.Types.decodeStored'.
listDLQJobs
  :: forall payload m
   . (QueueOperation m payload)
  => Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [DLQ.DLQJob (Stored payload)]
listDLQJobs limit offset =
  onQueue @payload $ \schemaName tableName ->
    Ops.listDLQJobs schemaName tableName limit offset

-- | Retry the whole DLQ tree that holds a DLQ row, with a fresh attempt count. The dedup
-- key is left behind. Returns the restored job for that row. 'Nothing' when the row is
-- gone or the root's parent no longer exists or is flagged for cancellation.
retryFromDLQ
  :: forall payload m
   . (QueueOperation m payload)
  => Int64
  -- ^ DLQ primary key ('Arbiter.Core.Job.DLQ.dlqPrimaryKey')
  -> m (Maybe (JobRead payload))
retryFromDLQ dlqId = onQueue @payload $ \schemaName tableName ->
  withDbTransaction (Ops.retryFromDLQ schemaName tableName dlqId >>= traverse Ops.typedRow)

-- | 'retryFromDLQ' with a replacement payload. The columns the payload derives are
-- derived again from it.
retryFromDLQWithPayload
  :: forall payload m
   . (QueueOperation m payload)
  => Int64
  -- ^ DLQ primary key ('Arbiter.Core.Job.DLQ.dlqPrimaryKey')
  -> payload
  -> m (Maybe (JobRead payload))
retryFromDLQWithPayload dlqId replacement = onQueue @payload $ \schemaName tableName ->
  withDbTransaction
    (Ops.retryFromDLQWithPayload schemaName tableName dlqId (Just replacement) >>= traverse Ops.typedRow)

-- | 'retryFromDLQ' over several DLQ rows, each tree in its own transaction. A row
-- restored with an earlier row's tree is skipped. Returns the number of rows whose
-- retry restored a tree.
retryFromDLQBatch
  :: forall payload m
   . (QueueOperation m payload)
  => [Int64]
  -- ^ DLQ primary keys ('Arbiter.Core.Job.DLQ.dlqPrimaryKey')
  -> m Int64
retryFromDLQBatch dlqIds = onQueue @payload $ \schemaName tableName -> Ops.retryFromDLQBatch schemaName tableName dlqIds

-- | 'retryFromDLQBatch' over every DLQ row the filters match when it starts, oldest
-- first. No filters retries the whole DLQ.
retryDLQFiltered
  :: forall payload m
   . (QueueOperation m payload)
  => [Ops.JobFilter]
  -- ^ Composable filters
  -> m Int64
retryDLQFiltered filters = onQueue @payload $ \schemaName tableName -> Ops.retryDLQFiltered schemaName tableName filters

-- | Whether a DLQ row with the given DLQ primary key exists.
dlqJobExists
  :: forall payload m
   . (QueueOperation m payload)
  => Int64
  -- ^ DLQ primary key ('Arbiter.Core.Job.DLQ.dlqPrimaryKey')
  -> m Bool
dlqJobExists dlqId = onQueue @payload $ \schemaName tableName -> Ops.dlqJobExists schemaName tableName dlqId

-- | Delete a DLQ job. Returns 0 when the row is already gone.
deleteDLQJob
  :: forall payload m
   . (QueueOperation m payload)
  => Int64
  -- ^ DLQ primary key ('Arbiter.Core.Job.DLQ.dlqPrimaryKey')
  -> m Int64
deleteDLQJob dlqId = onQueue @payload $ \schemaName tableName -> Ops.deleteDLQJob schemaName tableName dlqId

-- | Delete DLQ jobs by DLQ primary key. Returns the number deleted.
deleteDLQJobsBatch
  :: forall payload m
   . (QueueOperation m payload)
  => [Int64]
  -- ^ DLQ primary keys ('Arbiter.Core.Job.DLQ.dlqPrimaryKey')
  -> m Int64
deleteDLQJobsBatch dlqIds =
  onQueue @payload $ \schemaName tableName ->
    Ops.deleteDLQJobsBatch schemaName tableName dlqIds

-- | List archived jobs, most recently completed first.
listArchiveJobs
  :: forall payload m
   . (QueueOperation m payload)
  => Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [Archive.ArchiveJob payload]
listArchiveJobs limit offset =
  onQueue @payload $ \schemaName tableName ->
    Ops.listArchiveJobs schemaName tableName limit offset >>= traverse Ops.typedArchiveRow

-- | Fetch a single archived job by its original job id.
getArchiveJobById
  :: forall payload m
   . (QueueOperation m payload)
  => Int64
  -- ^ Original job id
  -> m (Maybe (Archive.ArchiveJob payload))
getArchiveJobById jobId =
  onQueue @payload $ \schemaName tableName ->
    Ops.getArchiveJobById schemaName tableName jobId >>= traverse Ops.typedArchiveRow

-- | List archived jobs in a group, most recently completed first, with pagination.
listArchiveJobsByGroup
  :: forall payload m
   . (QueueOperation m payload)
  => Text
  -- ^ Group key
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [Archive.ArchiveJob payload]
listArchiveJobsByGroup groupKey limit offset =
  onQueue @payload $ \schemaName tableName ->
    Ops.listArchiveJobsByGroup schemaName tableName groupKey limit offset >>= traverse Ops.typedArchiveRow

-- | Delete one archived job by its archive primary key. Returns rows deleted.
deleteArchiveJob
  :: forall payload m
   . (QueueOperation m payload)
  => Int64
  -- ^ Archive primary key
  -> m Int64
deleteArchiveJob archiveId =
  onQueue @payload $ \schemaName tableName ->
    Ops.deleteArchiveJob schemaName tableName archiveId

-- | Delete archived jobs by archive primary key. Returns rows deleted.
deleteArchiveJobsBatch
  :: forall payload m
   . (QueueOperation m payload)
  => [Int64]
  -- ^ Archive primary keys
  -> m Int64
deleteArchiveJobsBatch archiveIds =
  onQueue @payload $ \schemaName tableName ->
    Ops.deleteArchiveJobsBatch schemaName tableName archiveIds

-- | Re-enqueue an archived job as a fresh standalone job, keeping the archive
-- row. Returns the new job, or @Nothing@ if the archive row no longer exists.
reEnqueueFromArchive
  :: forall payload m
   . (QueueOperation m payload)
  => Int64
  -- ^ Archive primary key
  -> m (Maybe (JobRead payload))
reEnqueueFromArchive archiveId = onQueue @payload $ \schemaName tableName ->
  withDbTransaction (Ops.reEnqueueFromArchive schemaName tableName archiveId >>= traverse Ops.typedRow)

-- | 'reEnqueueFromArchive' with a replacement payload. The columns the payload
-- derives are derived again from it.
reEnqueueFromArchiveWithPayload
  :: forall payload m
   . (QueueOperation m payload)
  => Int64
  -- ^ Archive primary key
  -> payload
  -> m (Maybe (JobRead payload))
reEnqueueFromArchiveWithPayload archiveId replacement = onQueue @payload $ \schemaName tableName ->
  withDbTransaction
    (Ops.reEnqueueFromArchiveWithPayload schemaName tableName archiveId (Just replacement) >>= traverse Ops.typedRow)

-- | List jobs, newest first.
listJobs
  :: forall payload m
   . (QueueOperation m payload)
  => Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [JobRead payload]
listJobs limit offset =
  onQueue @payload $ \schemaName tableName ->
    Ops.listJobs schemaName tableName limit offset >>= traverse Ops.typedRow

-- | Fetch a job by id.
getJobById
  :: forall payload m
   . (QueueOperation m payload)
  => Int64
  -- ^ Job id
  -> m (Maybe (JobRead payload))
getJobById jobId =
  onQueue @payload $ \schemaName tableName ->
    Ops.getJobById schemaName tableName jobId >>= traverse Ops.typedRow

-- | Whether a job with the given id exists in this payload's queue table.
jobExists
  :: forall payload m
   . (QueueOperation m payload)
  => Int64
  -- ^ Job id
  -> m Bool
jobExists jobId = onQueue @payload $ \schemaName tableName -> Ops.jobExists schemaName tableName jobId

-- | A page of a group's jobs, newest first.
listJobsByGroup
  :: forall payload m
   . (QueueOperation m payload)
  => Text
  -- ^ Group key
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [JobRead payload]
listJobsByGroup groupKey limit offset =
  onQueue @payload $ \schemaName tableName ->
    Ops.listJobsByGroup schemaName tableName groupKey limit offset >>= traverse Ops.typedRow

-- | List a parent's children, newest first.
listJobsByParent
  :: forall payload m
   . (QueueOperation m payload)
  => Int64
  -- ^ Parent id
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [JobRead payload]
listJobsByParent pid limit offset =
  onQueue @payload $ \schemaName tableName ->
    Ops.listJobsByParent schemaName tableName pid limit offset >>= traverse Ops.typedRow

-- | Delete a job by id. Returns 0 for a job with children. 'cancelJobCascade' deletes
-- those.
cancelJob
  :: forall payload m
   . (QueueOperation m payload)
  => Int64
  -- ^ Job id
  -> m Int64
cancelJob jobId = onQueue @payload $ \schemaName tableName -> Ops.cancelJob schemaName tableName jobId

-- | Delete jobs by id. A job with children is skipped. Returns the number deleted.
cancelJobsBatch
  :: forall payload m
   . (QueueOperation m payload)
  => [Int64]
  -- ^ Job ids
  -> m Int64
cancelJobsBatch jobIds = onQueue @payload $ \schemaName tableName -> Ops.cancelJobsBatch schemaName tableName jobIds

-- | Cascade-cancel a job subtree. Flags still-live claimed jobs, deletes the rest,
-- and NOTIFYs the queue's cancel channel for every claimed job affected. Returns the
-- number flagged or deleted.
forceCancelJob
  :: forall payload m
   . (QueueOperation m payload)
  => Int64
  -- ^ Root job id
  -> m Int64
forceCancelJob jobId = onQueue @payload $ \schemaName tableName -> Ops.forceCancelJob schemaName tableName jobId

-- | 'forceCancelJob' on each job in a group when it starts, each tree in its own
-- transaction. Returns the number flagged or deleted.
forceCancelGroup
  :: forall payload m
   . (QueueOperation m payload)
  => Text
  -- ^ Group key
  -> m Int64
forceCancelGroup groupKey = onQueue @payload $ \schemaName tableName -> Ops.forceCancelGroup schemaName tableName groupKey

-- | Make a delayed or retrying job immediately visible. Refuses an in-flight or suspended job.
promoteJob
  :: forall payload m
   . (QueueOperation m payload)
  => Int64
  -- ^ Job id
  -> m Int64
promoteJob jobId = onQueue @payload $ \schemaName tableName -> Ops.promoteJob schemaName tableName jobId

-- | Set when a job next becomes visible. Refuses an in-flight, suspended,
-- force-cancel-flagged or exhausted job.
rescheduleJob
  :: forall payload m
   . (QueueOperation m payload)
  => Int64
  -- ^ Job id
  -> UTCTime
  -- ^ When the job becomes visible
  -> m Int64
rescheduleJob jobId runAt =
  onQueue @payload $ \schemaName tableName ->
    Ops.rescheduleJob schemaName tableName jobId runAt

-- | A queue's per-status counts and backlog ages.
getQueueStats
  :: forall payload m
   . (QueueOperation m payload)
  => m Ops.QueueStats
getQueueStats = onQueue @payload $ \schemaName tableName -> Ops.getQueueStats schemaName tableName (kindsFor @payload)

-- | Count every job in the queue.
countJobs
  :: forall payload m
   . (QueueOperation m payload)
  => m Int64
countJobs = onQueue @payload Ops.countJobs

-- | Count a group's jobs.
countJobsByGroup
  :: forall payload m
   . (QueueOperation m payload)
  => Text
  -- ^ Group key
  -> m Int64
countJobsByGroup groupKey =
  onQueue @payload $ \schemaName tableName ->
    Ops.countJobsByGroup schemaName tableName groupKey

-- | Count a parent's children.
countJobsByParent
  :: forall payload m
   . (QueueOperation m payload)
  => Int64
  -- ^ Parent id
  -> m Int64
countJobsByParent pid = onQueue @payload $ \schemaName tableName -> Ops.countJobsByParent schemaName tableName pid

-- | Count the queue's DLQ jobs.
countDLQJobs
  :: forall payload m
   . (QueueOperation m payload)
  => m Int64
countDLQJobs = onQueue @payload Ops.countDLQJobs

-- | Child counts as @(total, suspended)@ per parent id, over a batch. Parents with none
-- are absent.
countChildrenBatch
  :: forall payload m
   . (QueueOperation m payload)
  => [Int64]
  -- ^ Parent job ids
  -> m (Map Int64 (Int64, Int64))
countChildrenBatch ids = onQueue @payload $ \schemaName tableName -> Ops.countChildrenBatch schemaName tableName ids

-- | Count a parent's children in the DLQ.
countDLQChildren
  :: forall payload m
   . (QueueOperation m payload)
  => Int64
  -- ^ Parent job id
  -> m Int64
countDLQChildren parentJobId =
  Map.findWithDefault 0 parentJobId <$> countDLQChildrenBatch @payload [parentJobId]

-- | DLQ child counts per parent id, over a batch. Parents with none are absent.
countDLQChildrenBatch
  :: forall payload m
   . (QueueOperation m payload)
  => [Int64]
  -- ^ Parent job ids
  -> m (Map Int64 Int64)
countDLQChildrenBatch ids =
  onQueue @payload $ \schemaName tableName ->
    Ops.countDLQChildrenBatch schemaName tableName ids

-- | Suspend every unsuspended visible job in a parent's subtree, voiding lapsed claims.
-- Jobs with a future visibility (delayed, backoff, throttled, leased) are skipped.
-- Returns the number suspended.
pauseChildren
  :: forall payload m
   . (QueueOperation m payload)
  => Int64
  -- ^ Parent job id
  -> m Int64
pauseChildren parentJobId =
  onQueue @payload $ \schemaName tableName ->
    Ops.pauseChildren schemaName tableName parentJobId

-- | Resume the suspended jobs in a parent's subtree. A finalizer with children still in
-- the queue stays suspended. Returns the number resumed.
resumeChildren
  :: forall payload m
   . (QueueOperation m payload)
  => Int64
  -- ^ Parent job id
  -> m Int64
resumeChildren parentJobId =
  onQueue @payload $ \schemaName tableName ->
    Ops.resumeChildren schemaName tableName parentJobId

-- | Delete a job and every descendant under it. Returns the number deleted.
cancelJobCascade
  :: forall payload m
   . (QueueOperation m payload)
  => Int64
  -- ^ Root job id
  -> m Int64
cancelJobCascade jobId =
  onQueue @payload $ \schemaName tableName ->
    genericLength <$> Ops.cancelJobCascade schemaName tableName jobId

-- | Suspend a job, making it unclaimable, and void a lapsed claim. Refuses an in-flight job.
suspendJob
  :: forall payload m
   . (QueueOperation m payload)
  => Int64
  -- ^ Job id
  -> m Int64
suspendJob jobId = onQueue @payload $ \schemaName tableName -> Ops.suspendJob schemaName tableName jobId

-- | Resume a suspended job. Refuses a finalizer with children still in the main queue.
resumeJob
  :: forall payload m
   . (QueueOperation m payload)
  => Int64
  -- ^ Job id
  -> m Int64
resumeJob jobId = onQueue @payload $ \schemaName tableName -> Ops.resumeJob schemaName tableName jobId

-- | Upsert a child's result, encoded as the queue's declared result type and keyed by
-- @(parent_id, child_id)@. A second write replaces the first. Its foreign key cascades.
-- Acking the parent clears it.
-- Returns 0 for a result that stores nothing.
insertResult
  :: forall payload m
   . (EncodeJobResult (ResultOf m payload), QueueOperation m payload)
  => Int64
  -- ^ Parent job id
  -> Int64
  -- ^ Child job id
  -> ResultOf m payload
  -- ^ Result value
  -> m Int64
insertResult parentJobId childId result =
  maybe (pure 0) (insertResultUnsafe @payload parentJobId childId) (encodeJobResult result)

-- | 'insertResult' with a raw JSON value, as an upsert, bypassing the queue's declared
-- result type. A value @Arbiter.Worker.childResults@ cannot decode surfaces there as a
-- 'Left'.
insertResultUnsafe
  :: forall payload m
   . (QueueOperation m payload)
  => Int64
  -- ^ Parent job id
  -> Int64
  -- ^ Child job id
  -> Value
  -- ^ Encoded result value
  -> m Int64
insertResultUnsafe parentJobId childId result =
  onQueue @payload $ \schemaName tableName ->
    Ops.insertResult schemaName tableName parentJobId childId result

-- | A parent's child results, keyed by child id.
getResultsByParent
  :: forall payload m
   . (QueueOperation m payload)
  => Int64
  -- ^ Parent job id
  -> m (Map Int64 Value)
getResultsByParent parentJobId =
  onQueue @payload $ \schemaName tableName ->
    Ops.getResultsByParent schemaName tableName parentJobId

-- | The last errors of a parent's children in the DLQ, keyed by child id. Children with
-- no recorded error are left out.
getDLQChildErrorsByParent
  :: forall payload m
   . (QueueOperation m payload)
  => Int64
  -- ^ Parent job id
  -> m (Map Int64 Text)
getDLQChildErrorsByParent parentJobId =
  onQueue @payload $ \schemaName tableName ->
    Ops.getDLQChildErrorsByParent schemaName tableName parentJobId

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
ensureQueue :: forall payload m. (QueueOperation m payload) => m Int64
ensureQueue = onQueue @payload Ops.ensureQueue

-- | Set the queue's pause flag and notify its workers.
setQueuePaused :: forall payload m. (QueueOperation m payload) => Bool -> m Int64
setQueuePaused paused = onQueue @payload $ \schemaName tableName -> Ops.setQueuePaused schemaName tableName paused

-- | Set the age in seconds at which the reaper purges the queue's DLQ jobs, creating
-- the queue's row if missing. 'Nothing' keeps them. The retention must be positive.
-- Every pool and server sharing the schema applies it.
setQueueDLQRetention :: forall payload m. (QueueOperation m payload) => Maybe NominalDiffTime -> m ()
setQueueDLQRetention retention =
  onQueue @payload $ \schemaName tableName -> Ops.setQueueDLQRetention schemaName tableName retention

-- | Get the queue's row. 'Nothing' when no setting has created one.
getQueue :: forall payload m. (QueueOperation m payload) => m (Maybe QueueRow)
getQueue = onQueue @payload Ops.getQueue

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

-- | Run @work@ at most once per @interval@ across every worker pool sharing
-- the same schema. 'Nothing' when the gate ran too recently or another pool holds the task.
runGated
  :: forall m a
   . (MonadArbiter m)
  => Text
  -- ^ Task identifier
  -> NominalDiffTime
  -- ^ Minimum interval between runs, in seconds.
  -> m a
  -> m (Maybe a)
runGated task interval work = onSchema $ \schemaName -> Ops.runGated schemaName task interval work

-- | Insert a t'Arbiter.Core.JobTree.JobTree' atomically. Returns all inserted jobs in pre-order.
-- @Left@ on a dedup conflict at any node, with nothing committed.
insertJobTree
  :: forall payload m
   . (QueueOperation m payload)
  => JT.JobTree payload
  -> m (Either Text (NonEmpty (JobRead payload)))
insertJobTree tree = onQueue @payload $ \schemaName tableName -> JT.insertJobTree schemaName tableName tree

-- | Insert children under a claimed job, making it a rollup finalizer. Settle it in the
-- same transaction: the worker acks it after a transactional handler, a batched handler
-- acks it through its callbacks, and any other caller acks it with 'ackJob'. Throws
-- 'Arbiter.Core.Exceptions.JobGoneException' when the claim is gone, and
-- 'Arbiter.Core.Exceptions.JobScopedFailure' with 'Arbiter.Core.Exceptions.Retryable'
-- on a dedup conflict or a second spawn in the same round.
spawnChildren
  :: forall payload m
   . (JobOperation m payload)
  => JobRead payload
  -> NonEmpty (JobWrite payload)
  -> m (NonEmpty (JobRead payload))
spawnChildren job children =
  withPublishSpan (Job.queueName job) (toList children) $
    onJob job $
      \schemaName tableName -> Ops.spawnChildren schemaName tableName job children
