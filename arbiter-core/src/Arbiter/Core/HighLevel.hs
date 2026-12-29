{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE RequiredTypeArguments #-}

-- | Job queue operations over the registry. A payload operation gets its table from the
-- payload's registry entry. Operator functions are in "Arbiter.Core.Admin".
module Arbiter.Core.HighLevel
  ( -- * Constraint aliases
    QueueOperation
  , JobOperation

    -- * Job operations
  , insertJob
  , insertJobsBatch
  , insertJobsBatch_
  , claimNextVisibleJobs
  , claimNextVisibleJobsAs
  , claimNextVisibleJobsBatched
  , ackJob
  , ackJobWith
  , ackJobsBatch
  , ackJobsBatchWith
  , retryJobAfter
  , releaseJobAfterLease
  , releaseJobAfter
  , releaseJobsBatchAfterLease
  , releaseJobsBatchAfter
  , setVisibilityTimeout
  , setVisibilityTimeoutBatch
  , SetVisibilityResult (..)

    -- * Rate-limit operations
  , addRateLimitTokens
  , resetRateLimitBuckets
  , setRateLimit
  , clearRateLimit

    -- * Concurrency operations
  , setConcurrencyLimit
  , clearConcurrencyLimit

    -- * Dead-letter moves
  , moveToDLQ
  , moveToDLQBatch

    -- * Job lookup, cancel and schedule
  , getJobById
  , getJobByDedupKey
  , jobExists
  , cancelJob
  , cancelJobsBatch
  , forceCancelJob
  , forceCancelGroup
  , promoteJob
  , rescheduleJob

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

import Data.Aeson (Value)
import Data.Foldable (toList)
import Data.Int (Int64)
import Data.List (genericLength)
import Data.List.NonEmpty (NonEmpty (..))
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Text (Text)
import Data.Time (NominalDiffTime, UTCTime)
import Data.UUID.Types (UUID)
import GHC.TypeLits (KnownSymbol)
import UnliftIO (MonadUnliftIO)

import Arbiter.Core.Admin
  ( resetRateLimitBucketsByPrefix
  , updateConcurrencyPolicyOverrides
  , updateRateLimitPolicyOverrides
  )
import Arbiter.Core.Admission (AdmissionPolicy (..))
import Arbiter.Core.Concurrency.Spec (ConcurrencyPolicy (..))
import Arbiter.Core.Concurrency.Stats (ConcurrencyPolicyUpdate (..))
import Arbiter.Core.Job.Insert (InsertResult)
import Arbiter.Core.Job.Types
  ( ClaimSeq
  , JobId (..)
  , JobRead
  , JobWrite
  , QueuePayload
  , claimSeq
  , claimedBy
  , primaryKey
  )
import Arbiter.Core.Job.Types qualified as Job
import Arbiter.Core.JobResult (EncodeJobResult, encodeJobResult)
import Arbiter.Core.JobTree qualified as JT
import Arbiter.Core.MonadArbiter (MonadArbiter (..), ResultOf, getSchema)
import Arbiter.Core.Operations qualified as Ops
import Arbiter.Core.QueueRegistry (RegistryTables, TableForPayload)
import Arbiter.Core.QueueScope
import Arbiter.Core.RateLimit.Spec (RateLimitKey (..), RateLimitPolicy (..))
import Arbiter.Core.RateLimit.Stats (RateLimitPolicyUpdate (..))
import Arbiter.Core.Trace (withPublishSpan)

publishSpan
  :: forall payload m a
   . (KnownSymbol (TableForPayload payload (RegistryOf m)), MonadUnliftIO m, QueuePayload payload)
  => [JobWrite payload]
  -> m a
  -> m a
publishSpan = withPublishSpan (queueTable payload m)

-- | Insert a job. Returns the job with its database-generated fields, or why its dedup key
-- refused it.
insertJob
  :: forall payload m
   . (QueueOperation m payload)
  => JobWrite payload
  -> m (InsertResult payload)
insertJob job =
  publishSpan @payload [job] $ onQueue @payload $ \schemaName tableName ->
    Ops.insertJob schemaName tableName job

-- | Insert a batch of jobs, with one result per job in input order. Jobs
-- that share a dedup key within the batch collapse into one, and the others are
-- 'Arbiter.Core.Job.Insert.HeldByJob' it. Use 'insertJobTree' for parent-child relationships.
--
-- Concurrent batches that mix 'Arbiter.Core.Job.Types.ReplaceDuplicate' jobs with new jobs
-- in shared groups can deadlock. Retry the batch when Postgres reports one.
insertJobsBatch
  :: forall payload m
   . (QueueOperation m payload)
  => [JobWrite payload]
  -> m [InsertResult payload]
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
-- run out. A claim of more than 1000 jobs can also come back short of ungrouped jobs
-- beside another claim. Stamps the anonymous claimant. A concurrency policy caps this path
-- as it caps any other claim. A row whose payload fails to decode moves to the DLQ.
claimNextVisibleJobs
  :: forall payload
  ->forall m
   . (QueueOperation m payload)
  => Int
  -- ^ Maximum number of jobs to claim.
  -> NominalDiffTime
  -- ^ How long the claimed jobs should remain invisible (in seconds).
  -> m [JobRead payload]
claimNextVisibleJobs payload limit timeout =
  onQueue @payload $ \schemaName tableName ->
    Ops.claimNextVisibleJobs schemaName tableName limit timeout

-- | 'claimNextVisibleJobs' under a given worker id. A row whose payload fails to decode
-- moves to the DLQ.
claimNextVisibleJobsAs
  :: forall payload
  ->forall m
   . (QueueOperation m payload)
  => Int
  -- ^ Maximum number of jobs to claim.
  -> NominalDiffTime
  -- ^ How long the claimed jobs should remain invisible (in seconds).
  -> UUID
  -- ^ Worker UUID stamped on each claimed row.
  -> m [JobRead payload]
claimNextVisibleJobsAs payload limit timeout workerId =
  onQueue @payload $ \schemaName tableName ->
    Ops.claimNextVisibleJobsAs schemaName tableName limit timeout workerId

-- | 'claimNextVisibleJobs' claiming up to @batchSize@ jobs from each group, still in
-- per-group order. Stamps the anonymous claimant. A row whose payload fails to decode
-- moves to the DLQ.
claimNextVisibleJobsBatched
  :: forall payload
  ->forall m
   . (QueueOperation m payload)
  => Int
  -- ^ Batch size: maximum number of jobs to claim per group.
  -> Int
  -- ^ Maximum number of batches to claim. Each batch is one group, or ungrouped jobs
  -- batched together.
  -> NominalDiffTime
  -- ^ How long the claimed jobs should remain invisible (in seconds).
  -> m [NonEmpty (JobRead payload)]
claimNextVisibleJobsBatched payload batchSize maxBatches timeout =
  onQueue @payload $ \schemaName tableName ->
    Ops.claimNextVisibleJobsBatched schemaName tableName batchSize maxBatches timeout

-- | Ack a completed job, deleting it or suspending it when its children are still
-- running. Either way the claim is over. Returns 1, or 0 for a job that is gone, was
-- already acked or reclaimed, or whose lapsed claim was voided by a later claim in its
-- group or by a suspend.
--
-- Pass only a job that you claimed. A job from a lookup or an 'Arbiter.Core.Admin' list is
-- deleted without a run, even while a worker runs it. To delete a job, use 'cancelJob'.
--
-- Stores no result. A child acked this way is absent from its parent rollup's child results.
-- 'ackJobWith' stores one.
ackJob
  :: forall payload m
   . (MonadArbiter m)
  => JobRead payload
  -> m Int64
ackJob job = onJob job $ \schemaName tableName -> Ops.ackJob schemaName tableName job

-- | 'ackJob' storing the job's result in the same transaction. A child's result goes to its
-- parent rollup. A root's goes to its archive entry, or nowhere when it does not archive. A
-- job that is not acked stores nothing.
ackJobWith
  :: forall payload m
   . (EncodeJobResult (ResultOf m payload), MonadArbiter m)
  => JobRead payload
  -> ResultOf m payload
  -> m Int64
ackJobWith job result =
  onJob job $ \schemaName tableName -> Ops.ackJobStoring schemaName tableName job (encodeJobResult result)

-- | 'ackJob' over a batch from one queue in one statement, returning the ids acked.
-- Gone, already acked, reclaimed or voided jobs are absent.
ackJobsBatch
  :: forall payload m
   . (MonadArbiter m)
  => [JobRead payload]
  -> m [JobId payload]
ackJobsBatch jobs =
  onJobs id [] jobs $ \schemaName tableName ->
    map JobId <$> Ops.ackJobsBatch schemaName tableName jobs

-- | 'ackJobsBatch' storing each acked job's result, as 'ackJobWith' does.
ackJobsBatchWith
  :: forall payload m
   . (EncodeJobResult (ResultOf m payload), MonadArbiter m)
  => [(JobRead payload, ResultOf m payload)]
  -> m [JobId payload]
ackJobsBatchWith pairs =
  onJobs fst [] pairs $ \schemaName tableName ->
    map JobId <$> Ops.ackJobsBatchStoring schemaName tableName (map (fmap encodeJobResult) pairs)

-- | Park a failed job for its retry backoff. Returns 0 for a job another worker holds or
-- a suspended job.
retryJobAfter
  :: forall payload m
   . (MonadArbiter m)
  => NominalDiffTime
  -- ^ The delay before the retry, rounded up to whole seconds, at most one year.
  -> Text
  -- ^ An error message to store with the job.
  -> JobRead payload
  -> m Int64
retryJobAfter delay errorMsg job =
  onJob job $ \schemaName tableName -> Ops.updateJobForRetry schemaName tableName delay errorMsg job

-- | Release a job. It is reprocessed once its visibility timeout lapses. No failure
-- is recorded and no attempt is consumed. Returns 0 for a job another worker holds, a
-- suspended job, or a released claim.
releaseJobAfterLease
  :: forall payload m
   . (MonadArbiter m)
  => JobRead payload
  -> m Int64
releaseJobAfterLease job = onJob job $ \schemaName tableName -> Ops.releaseJob schemaName tableName Nothing job

-- | 'releaseJobAfterLease' that reprocesses the job after a delay instead of at the lease's end.
releaseJobAfter
  :: forall payload m
   . (MonadArbiter m)
  => NominalDiffTime
  -- ^ The delay before the job is visible again, rounded up to whole seconds, at most one year.
  -> JobRead payload
  -> m Int64
releaseJobAfter delay job = onJob job $ \schemaName tableName -> Ops.releaseJob schemaName tableName (Just delay) job

-- | 'releaseJobAfterLease' over a batch from one queue in one statement, returning the ids released.
-- Jobs another worker holds, suspended jobs and released claims are absent.
releaseJobsBatchAfterLease
  :: forall payload m
   . (MonadArbiter m)
  => [JobRead payload]
  -> m [JobId payload]
releaseJobsBatchAfterLease jobs =
  onJobs id [] jobs $ \schemaName tableName ->
    map JobId <$> Ops.releaseJobsBatch schemaName tableName Nothing jobs

-- | 'releaseJobsBatchAfterLease' that reprocesses the jobs after a delay instead of at the lease's end.
releaseJobsBatchAfter
  :: forall payload m
   . (MonadArbiter m)
  => NominalDiffTime
  -- ^ The delay before the jobs are visible again, rounded up to whole seconds, at most one year.
  -> [JobRead payload]
  -> m [JobId payload]
releaseJobsBatchAfter delay jobs =
  onJobs id [] jobs $ \schemaName tableName -> map JobId <$> Ops.releaseJobsBatch schemaName tableName (Just delay) jobs

-- | Extend a job's visibility timeout by hand, for a long-running job. Matches the claim
-- token only. A timeout shorter than the time left shortens the lease, and one at or below
-- 0 clears it. Returns 0 for a job that is gone, reclaimed or suspended. An extension also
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
  -> m [SetVisibilityResult (JobId payload)]
setVisibilityTimeoutBatch timeout jobs =
  onJobs id [] jobs $ \schemaName tableName ->
    map toResult <$> Ops.setVisibilityTimeoutBatch schemaName tableName timeout jobs
  where
    jobMap = Map.fromList [(primaryKey job, job) | job <- jobs]
    toResult
      Ops.VisibilityUpdateInfo
        { Ops.vuiJobId = rowId
        , Ops.vuiWasHeartbeated = heartbeated
        , Ops.vuiCurrentDbClaimSeq = mActual
        , Ops.vuiCancelRequested = cancelled
        , Ops.vuiSuspended = suspended
        , Ops.vuiClaimedBy = holder
        } =
        let jobId = JobId rowId
            mJob = Map.lookup jobId jobMap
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
data SetVisibilityResult jobId
  = -- | Visibility timeout was successfully extended.
    VisibilityExtended jobId
  | -- | Job no longer exists (was deleted/acked).
    JobGone jobId
  | -- | The job's claim is no longer this one. Another worker claimed it, or its lease
    -- lapsed and it was suspended and resumed, rescheduled, replaced through its dedup key,
    -- deferred by a rate limit, or left behind by a later claim in its group. Also reported
    -- for a parent its ack suspended and its children woke. Carries this claim's token, then
    -- the row's current token.
    JobReclaimed jobId ClaimSeq ClaimSeq
  | -- | Job was force-cancel-flagged.
    JobCancelled jobId
  | -- | Job is suspended. It holds no lease.
    JobSuspended jobId
  | -- | Nothing was changed. The claim was released or its lease cleared, the row was
    -- locked, its group summary was locked during a clear, the row changed mid-statement,
    -- its lease lapsed while another claim in its group runs, or another claimant holds it
    -- at the same claim token.
    VisibilityUnchanged jobId
  deriving stock (Eq, Functor, Show)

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
    -- A claim defers a job only under its bucket's lock, so an existing bucket is written
    -- before the wake. An insert waits on a new bucket while it holds its group, so a missing
    -- one is created after the wake has locked the groups.
    Ops.addRateLimitTokens schemaName key amount
      *> Ops.wakeThrottledJobs schemaName queues (rlkPrefix key) (Just key)
      <* Ops.seedRateLimitBucket schemaName key

-- | Reset every bucket of a policy to full and wake its throttled jobs. Returns
-- the number of buckets reset. A manual (0-refill) policy plus a cron calling this
-- at the boundary is a fixed window.
resetRateLimitBuckets
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => RateLimitPolicy
  -> m Int64
resetRateLimitBuckets = resetRateLimitBucketsByPrefix . policyPrefixOf

-- | Override a policy with this shape, until it is cleared. Returns rows affected. Throws
-- 'Arbiter.Core.Exceptions.InternalException' for a value out of range.
setRateLimit :: (MonadArbiter m, RegistryTables (RegistryOf m)) => RateLimitPolicy -> m Int64
setRateLimit policy =
  updateRateLimitPolicyOverrides (policyPrefixOf policy) $
    RateLimitPolicyUpdate
      { patchMaxTokens = Just (Just (policyMax policy))
      , patchRefillAmount = Just (Just (policyRefill policy))
      , patchIntervalSeconds = Just (Just (realToFrac (policyInterval policy)))
      }

-- | Drop a policy's overrides. Its declared params apply again. Returns rows affected.
clearRateLimit :: (MonadArbiter m, RegistryTables (RegistryOf m)) => RateLimitPolicy -> m Int64
clearRateLimit policy =
  updateRateLimitPolicyOverrides (policyPrefixOf policy) $
    RateLimitPolicyUpdate
      { patchMaxTokens = Just Nothing
      , patchRefillAmount = Just Nothing
      , patchIntervalSeconds = Just Nothing
      }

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

-- | Move a batch of jobs to the DLQ, skipping any another worker holds. Returns
-- the ids moved. Children that move with a rollup parent are not listed.
moveToDLQBatch
  :: forall payload m
   . (MonadArbiter m)
  => [(JobRead payload, Text)]
  -- ^ List of (job, error message) pairs. All jobs must be from the same queue.
  -> m [JobId payload]
moveToDLQBatch jobsWithErrors =
  onJobs fst [] jobsWithErrors $ \schemaName tableName -> map JobId <$> Ops.moveToDLQBatch schemaName tableName jobsWithErrors

-- | Fetch a job by id.
getJobById
  :: forall payload m
   . (QueueOperation m payload)
  => JobId payload
  -> m (Maybe (JobRead payload))
getJobById jobId =
  onQueue @payload $ \schemaName tableName ->
    Ops.getJobById schemaName tableName (unJobId jobId) >>= traverse Ops.typedRow

-- | Fetch the queued job that holds a dedup key. 'Nothing' when no job holds it, also
-- while a dedup window is open for it.
getJobByDedupKey
  :: forall payload
  ->forall m
   . (QueueOperation m payload)
  => Text
  -- ^ Dedup key
  -> m (Maybe (JobRead payload))
getJobByDedupKey payload key =
  onQueue @payload $ \schemaName tableName ->
    Ops.getJobByDedupKey schemaName tableName key >>= traverse Ops.typedRow

-- | Whether a job with the given id exists in this payload's queue table.
jobExists
  :: forall payload m
   . (QueueOperation m payload)
  => JobId payload
  -> m Bool
jobExists jobId = onQueue @payload $ \schemaName tableName -> Ops.jobExists schemaName tableName (unJobId jobId)

-- | Delete a job by id. Returns 0 for a job with children. 'cancelJobCascade' deletes
-- those. A worker stops the handler of a deleted job after its next lease renewal, and the
-- job's ack returns 0. 'forceCancelJob' stops the handler at once.
cancelJob
  :: forall payload m
   . (QueueOperation m payload)
  => JobId payload
  -> m Int64
cancelJob jobId = onQueue @payload $ \schemaName tableName -> Ops.cancelJob schemaName tableName (unJobId jobId)

-- | Delete jobs by id. A job with children is skipped. Returns the number deleted.
cancelJobsBatch
  :: forall payload m
   . (QueueOperation m payload)
  => [JobId payload]
  -> m Int64
cancelJobsBatch jobIds =
  onQueue @payload $ \schemaName tableName ->
    Ops.cancelJobsBatch schemaName tableName (map unJobId jobIds)

-- | Cascade-cancel a job subtree. Flags still-live claimed jobs, deletes the rest,
-- and NOTIFYs the queue's cancel channel for every claimed job affected. Returns the
-- number flagged or deleted.
forceCancelJob
  :: forall payload m
   . (QueueOperation m payload)
  => JobId payload
  -- ^ Root job id
  -> m Int64
forceCancelJob jobId =
  onQueue @payload $ \schemaName tableName ->
    Ops.forceCancelJob schemaName tableName (unJobId jobId)

-- | 'forceCancelJob' on each job in a group when it starts, each tree in its own
-- transaction. Returns the number flagged or deleted.
forceCancelGroup
  :: forall payload
  ->forall m
   . (QueueOperation m payload)
  => Text
  -- ^ Group key
  -> m Int64
forceCancelGroup payload groupKey =
  onQueue @payload $ \schemaName tableName ->
    Ops.forceCancelGroup schemaName tableName groupKey

-- | Make a delayed or retrying job immediately visible. Refuses an in-flight or suspended job.
promoteJob
  :: forall payload m
   . (QueueOperation m payload)
  => JobId payload
  -> m Int64
promoteJob jobId = onQueue @payload $ \schemaName tableName -> Ops.promoteJob schemaName tableName (unJobId jobId)

-- | Set when a job next becomes visible. Refuses an in-flight, suspended,
-- force-cancel-flagged or exhausted job.
rescheduleJob
  :: forall payload m
   . (QueueOperation m payload)
  => JobId payload
  -> UTCTime
  -- ^ When the job becomes visible
  -> m Int64
rescheduleJob jobId runAt =
  onQueue @payload $ \schemaName tableName ->
    Ops.rescheduleJob schemaName tableName (unJobId jobId) runAt

-- | Suspend every unsuspended visible job in a parent's subtree, voiding lapsed claims.
-- Jobs with a future visibility (delayed, backoff, throttled, leased) are skipped.
-- Returns the number suspended.
pauseChildren
  :: forall payload m
   . (QueueOperation m payload)
  => JobId payload
  -- ^ Parent job id
  -> m Int64
pauseChildren parentJobId =
  onQueue @payload $ \schemaName tableName ->
    Ops.pauseChildren schemaName tableName (unJobId parentJobId)

-- | Resume the suspended jobs in a parent's subtree. A finalizer with children still in
-- the queue stays suspended. Returns the number resumed.
resumeChildren
  :: forall payload m
   . (QueueOperation m payload)
  => JobId payload
  -- ^ Parent job id
  -> m Int64
resumeChildren parentJobId =
  onQueue @payload $ \schemaName tableName ->
    Ops.resumeChildren schemaName tableName (unJobId parentJobId)

-- | Delete a job and every descendant under it. Returns the number deleted.
cancelJobCascade
  :: forall payload m
   . (QueueOperation m payload)
  => JobId payload
  -- ^ Root job id
  -> m Int64
cancelJobCascade jobId =
  onQueue @payload $ \schemaName tableName ->
    genericLength <$> Ops.cancelJobCascade schemaName tableName (unJobId jobId)

-- | Suspend a job, making it unclaimable, and void a lapsed claim. Refuses an in-flight job.
suspendJob
  :: forall payload m
   . (QueueOperation m payload)
  => JobId payload
  -> m Int64
suspendJob jobId = onQueue @payload $ \schemaName tableName -> Ops.suspendJob schemaName tableName (unJobId jobId)

-- | Resume a suspended job. Refuses a finalizer with children still in the main queue.
resumeJob
  :: forall payload m
   . (QueueOperation m payload)
  => JobId payload
  -> m Int64
resumeJob jobId = onQueue @payload $ \schemaName tableName -> Ops.resumeJob schemaName tableName (unJobId jobId)

-- | Upsert a child's result, encoded as the queue's declared result type and keyed by
-- @(parent_id, child_id)@. A second write replaces the first. Its foreign key cascades.
-- Acking the parent clears it.
-- Returns 0 for a result that stores nothing.
insertResult
  :: forall payload m
   . (EncodeJobResult (ResultOf m payload), QueueOperation m payload)
  => JobId payload
  -- ^ Parent job id
  -> JobId payload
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
  => JobId payload
  -- ^ Parent job id
  -> JobId payload
  -- ^ Child job id
  -> Value
  -- ^ Encoded result value
  -> m Int64
insertResultUnsafe parentJobId childId result =
  onQueue @payload $ \schemaName tableName ->
    Ops.insertResult schemaName tableName (unJobId parentJobId) (unJobId childId) result

-- | A parent's child results, keyed by child id.
getResultsByParent
  :: forall payload m
   . (QueueOperation m payload)
  => JobId payload
  -- ^ Parent job id
  -> m (Map (JobId payload) Value)
getResultsByParent parentJobId =
  onQueue @payload $ \schemaName tableName ->
    Map.mapKeysMonotonic JobId <$> Ops.getResultsByParent schemaName tableName (unJobId parentJobId)

-- | The last errors of a parent's children in the DLQ, keyed by child id. Children with
-- no recorded error are left out.
getDLQChildErrorsByParent
  :: forall payload m
   . (QueueOperation m payload)
  => JobId payload
  -- ^ Parent job id
  -> m (Map (JobId payload) Text)
getDLQChildErrorsByParent parentJobId =
  onQueue @payload $ \schemaName tableName ->
    Map.mapKeysMonotonic JobId <$> Ops.getDLQChildErrorsByParent schemaName tableName (unJobId parentJobId)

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
-- @Left@ on the first dedup conflict, with nothing committed.
insertJobTree
  :: forall payload m
   . (QueueOperation m payload)
  => JT.JobTree payload
  -> m (Either (JT.TreeConflict payload) (NonEmpty (JobRead payload)))
insertJobTree tree = onQueue @payload $ \schemaName tableName -> JT.insertJobTree schemaName tableName tree

-- | Insert children under a claimed job, making it a rollup finalizer. Settle it in the
-- same transaction: the worker acks it after a transactional handler, a batched handler
-- acks it through its callbacks, and any other caller acks it with 'ackJob'. An ack in a later
-- transaction can leave the job suspended with no children to resume it. Throws
-- 'Arbiter.Core.Exceptions.JobGoneException' when the claim is gone, and
-- 'Arbiter.Core.Exceptions.JobScopedFailure' with 'Arbiter.Core.Exceptions.JobRetry'
-- on a dedup conflict or a second spawn in the same round. A retry cannot pass an open
-- 'Arbiter.Core.Job.Dedup.IgnoreWithin' window, so do not spawn a child again inside one.
-- Call it after all slow work. It locks the job's row, and the lease cannot be renewed until
-- the transaction ends.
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
