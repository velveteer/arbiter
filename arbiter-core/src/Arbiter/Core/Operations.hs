{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE OverloadedStrings #-}
{-# OPTIONS_HADDOCK not-home #-}

-- | Internal to the arbiter packages. Not covered by the PVP.
--
-- The job queue operations, over any 'MonadArbiter' backend.
module Arbiter.Core.Operations
  ( -- * Job insertion
    insertJob
  , insertJobTreeNodeStamped
  , insertJobTreeLeavesStamped
  , spawnChildren
  , insertJobsBatch
  , insertJobsBatch_
  , TraceStamp
  , traceStamp

    -- * Results and rollup state
  , insertResult
  , insertResultsBatch
  , getResultsByParent
  , getDLQChildErrorsByParent
  , persistParentState
  , getParentStateSnapshot
  , ChildResultsRaw (..)
  , readChildResultsRaw
  , mergeRawChildResults

    -- * Claiming
  , claimNextVisibleJobs
  , claimNextVisibleJobsAs
  , claimNextVisibleJobsBatched
  , JobStatements
  , mkJobStatements
  , singleJobBatchSize
  , noStagedCapacities
  , claimJobsCached
  , claimJobsBatchedCached
  , hasClaimableWork
  , RejectedRow
  , deadLetterRejected

    -- * Row decoding
  , typedRow
  , typedDLQRow
  , typedArchiveRow

    -- * Rate-limit operations
  , addRateLimitTokens
  , pruneRateLimitBuckets
  , resetRateLimitBuckets
  , wakeThrottledJobs
  , wakeThrottledJobsForKey
  , listRateLimitPolicies
  , getRateLimitPolicy
  , rateLimitPolicyExists
  , listRateLimitBuckets
  , updateRateLimitPolicyOverrides

    -- * Concurrency operations
  , listConcurrencyPolicies
  , getConcurrencyPolicy
  , concurrencyPolicyExists
  , listConcurrencyKeys
  , updateConcurrencyPolicyOverrides
  , pruneConcurrencyKeys
  , reconcileConcurrencyCounts
  , reconcileConcurrencyCountsIfStale
  , reconcileAndPruneConcurrency

    -- * Ack, nack and visibility
  , ackJob
  , statementsAck
  , AckStatements
  , ackJobWith
  , ackJobsBatchWith
  , ackJobsBatch
  , archivesOnAck
  , setVisibilityTimeout
  , setVisibilityTimeoutBatch
  , VisibilityUpdateInfo (..)
  , updateJobForRetry
  , nackJob
  , nackJobsBatch

    -- * Parent and tree locks
  , lockJobsAndParents
  , lockJobAncestors
  , lockJobTrees
  , lockJobTreesFromRoot
  , TreesLocked
  , treeLocked
  , TreeLocks (..)

    -- * Dead-letter queue operations
  , moveToDLQ
  , DLQMoveTarget (..)
  , moveToDLQFields
  , moveToDLQBatch
  , retryFromDLQ
  , retryFromDLQWithPayload
  , dlqJobExists
  , listDLQJobs
  , deleteDLQJob
  , deleteDLQJobsBatch
  , purgeDLQ
  , retryFromDLQBatch
  , retryDLQFiltered

    -- * Archive operations
  , listArchiveJobs
  , listArchiveFiltered
  , listArchiveFilteredOrdered
  , getArchiveJobById
  , listArchiveJobsByGroup
  , countArchiveFiltered
  , purgeArchives
  , deleteArchiveJob
  , deleteArchiveJobsBatch
  , reEnqueueFromArchive
  , reEnqueueFromArchiveWithPayload
  , updateArchiveResult
  , updateArchiveResultsBatch

    -- * Filtered query operations
  , Tmpl.JobFilter (..)
  , Tmpl.FilterTable (..)
  , Tmpl.SortDir (..)
  , Tmpl.sortDirName
  , Tmpl.JobSortColumn (..)
  , Tmpl.jobSortColumnName
  , Tmpl.DLQSortColumn (..)
  , Tmpl.dlqSortColumnName
  , Tmpl.ArchiveSortColumn (..)
  , Tmpl.archiveSortColumnName
  , Tmpl.buildWhereClause
  , listJobsFiltered
  , listJobsFilteredOrdered
  , listJobsWithStatus
  , countJobsFiltered
  , listDLQFiltered
  , listDLQFilteredOrdered
  , countDLQFiltered

    -- * Admin operations
  , listJobs
  , getJobById
  , getJobByIdWithStatus
  , getJobByDedupKey
  , listJobsByGroup
  , jobExists
  , listJobsByParent
  , countJobsByParent
  , cancelJob
  , cancelJobsBatch
  , promoteJob
  , rescheduleJob
  , QueueStats (..)
  , statsRowCodec
  , queueStatusCounts
  , QueueOverview (..)
  , getQueueStats
  , getAllQueueStats
  , GroupSummary (..)
  , listGroups
  , countGroups

    -- * Count operations
  , countJobs
  , countJobsByGroup
  , countDLQJobs

    -- * Parent-child operations
  , countChildrenBatch
  , countDLQChildrenBatch

    -- * Job dependency operations
  , pauseChildren
  , resumeChildren
  , cancelJobCascade
  , cancelJobTree
  , forceCancelJob
  , forceCancelGroup
  , CancelledScope (..)
  , deleteCancelledJobs
  , Tmpl.cancelTokenBump

    -- * Suspend and resume operations
  , suspendJob
  , resumeJob

    -- * Groups table operations
  , GroupsCursor (..)
  , GroupsPass (..)
  , refreshGroupsForQueue
  , refreshAllGroups
  , refreshAllGroupsFully

    -- * Reaper sweeps
  , sweepExhaustedJobs
  , sweepCancelledJobs

    -- * Cron schedule operations
  , upsertCronDefault
  , listCronSchedules
  , getCronScheduleByName
  , updateCronSchedule
  , retireCronSchedules
  , touchCronChecked
  , tryFireCronGate
  , tryAcquireCronLeader
  , RunRequestOutcome (..)
  , requestCronRun
  , claimCronRun
  , touchCronManualRun
  , pendingCronRuns

    -- * Worker registry operations
  , registerWorker
  , heartbeatWorker
  , setWorkerPaused
  , markWorkerShuttingDown
  , deregisterWorker
  , workerRegistered
  , listWorkers
  , sweepStaleWorkers

    -- * Queue operations
  , ensureQueue
  , setQueuePaused
  , setQueueDLQRetention
  , getQueue
  , listQueues
  , schemaQueues

    -- * Global gate operations
  , runGated
  , runGatedBounded
  , runGatedShared
  , runGatedState
  , runGatedStateBounded
  , setLocalStatementTimeout
  , gateNameFor
  , Shared (..)
  ) where

import Control.Applicative ((<|>))
import Control.Monad (foldM, join, unless, void, when)
import Control.Monad.IO.Class (MonadIO, liftIO)
import Data.Aeson
  ( FromJSON (..)
  , ToJSON (..)
  , Value
  , object
  , withObject
  , (.:)
  , (.:?)
  , (.=)
  )
import Data.Bifunctor (bimap, first)
import Data.Coerce (coerce)
import Data.Either (fromRight, partitionEithers)
import Data.Foldable (for_, toList, traverse_)
import Data.Int (Int64)
import Data.IntMap qualified as IntMap
import Data.List (unfoldr, unsnoc)
import Data.List.NonEmpty (NonEmpty (..))
import Data.List.NonEmpty qualified as NE
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Maybe (catMaybes, fromMaybe, isJust, listToMaybe, mapMaybe)
import Data.Sequence ((|>))
import Data.Sequence qualified as Seq
import Data.Set qualified as Set
import Data.Text (Text)
import Data.Time (NominalDiffTime, UTCTime)
import Data.Tuple (swap)
import Data.UUID.Types (UUID)
import Data.UUID.Types qualified as UUID
import GHC.Generics (Generic)
import UnliftIO (MonadUnliftIO, tryAny)

import Arbiter.Core.Codec
  ( Col (..)
  , JobWriteSource (..)
  , RowCodec
  , col
  , jobCodec
  , jobRowCodec
  , ncol
  , payloadWriteCodec
  )
import Arbiter.Core.Concurrency.Spec
  ( ConcurrencyKey (..)
  , HasConcurrency
  , concurrencyFor
  , concurrencyKeyText
  )
import Arbiter.Core.Concurrency.Stats (ConcurrencyKeyView, ConcurrencyPolicyUpdate (..), ConcurrencyPolicyView)
import Arbiter.Core.CronSchedule (CronScheduleRow, CronScheduleUpdate (..))
import Arbiter.Core.Enum (enumFromText, showText)
import Arbiter.Core.Exceptions
  ( JobException (..)
  , JobRetryableException (..)
  , displayEx
  , orThrowParsing
  , throwInternal
  , throwJobGoneIds
  , throwParsing
  , throwScopedFailure
  )
import Arbiter.Core.Job.Archive qualified as Archive
import Arbiter.Core.Job.DLQ qualified as DLQ
import Arbiter.Core.Job.Dedup (isReplaceDuplicate)
import Arbiter.Core.Job.Kind (HasKind, kindOf)
import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.Job.Types
  ( ClaimSeq
  , JobId
  , JobPayload
  , JobRead
  , JobStatus (..)
  , JobWrite
  , PayloadColumns (..)
  , Stored
  , archiveFor
  , attempts
  , claimSeq
  , claimedBy
  , decodeStored
  , dedupParts
  , groupKey
  , isRollup
  , jobStatusFromText
  , jobStatusToText
  , mapPayload
  , parentId
  , payload
  , primaryKey
  )
import Arbiter.Core.Job.Types qualified as JT
import Arbiter.Core.Job.Types.Internal (JobRecord (..))
import Arbiter.Core.Json (decodeOrEmpty)
import Arbiter.Core.MonadArbiter (MonadArbiter, countOr0, countOr0Prepared, withDbTransaction)
import Arbiter.Core.MonadArbiter qualified as MA
import Arbiter.Core.Operations.Gates
  ( Shared (..)
  , gateNameFor
  , runGated
  , runGatedBounded
  , runGatedShared
  , runGatedState
  , runGatedStateBounded
  , setLocalStatementTimeout
  )
import Arbiter.Core.Operations.Workers
  ( deregisterWorker
  , heartbeatWorker
  , listWorkers
  , markWorkerShuttingDown
  , registerWorker
  , setWorkerPaused
  , sweepStaleWorkers
  , workerRegistered
  )
import Arbiter.Core.Queues (QueueRow)
import Arbiter.Core.RateLimit.Spec
  ( HasRateLimit
  , RateLimitKey (..)
  , rateLimitCost
  , rateLimitFor
  , rateLimitKeyText
  )
import Arbiter.Core.RateLimit.Stats (RateLimitBucketView, RateLimitPolicyUpdate (..), RateLimitPolicyView)
import Arbiter.Core.Selector (runSelector, usesAnyPolicy)
import Arbiter.Core.Sql.Archive qualified as Tmpl
import Arbiter.Core.Sql.Claim qualified as Claim
import Arbiter.Core.Sql.Concurrency qualified as Tmpl
import Arbiter.Core.Sql.Cron qualified as Tmpl
import Arbiter.Core.Sql.DLQ qualified as Tmpl
import Arbiter.Core.Sql.Groups qualified as Tmpl
import Arbiter.Core.Sql.Insert (RowEdit, batchFrag, insertFrag, rowEdit)
import Arbiter.Core.Sql.Jobs qualified as Tmpl
import Arbiter.Core.Sql.Lifecycle qualified as Tmpl
import Arbiter.Core.Sql.Query qualified as Q
import Arbiter.Core.Sql.Queues qualified as Tmpl
import Arbiter.Core.Sql.RateLimit qualified as Tmpl
import Arbiter.Core.Sql.Stats qualified as Tmpl
import Arbiter.Core.Sql.Tree qualified as Tmpl
import Arbiter.Core.Trace (currentTraceContext, stampTraceContext)

-- | Decode a row's stored payload, or the reason the type rejects it.
decodeRow :: (FromJSON payload) => JobRead (Stored payload) -> Either Text (JobRead payload)
decodeRow row = (\typed -> row {payload = typed}) <$> decodeStored (payload row)

-- | 'decodeRow', throwing 'Arbiter.Core.Exceptions.ParsingException' for a payload the type rejects.
typedRow :: (FromJSON payload, MonadArbiter m) => JobRead (Stored payload) -> m (JobRead payload)
typedRow = orThrowParsing . decodeRow

-- | 'typedRow' over a DLQ entry's job snapshot.
typedDLQRow :: (FromJSON payload, MonadArbiter m) => DLQ.DLQJob (Stored payload) -> m (DLQ.DLQJob payload)
typedDLQRow entry = (\snapshot -> entry {DLQ.jobSnapshot = snapshot}) <$> typedRow (DLQ.jobSnapshot entry)

-- | 'typedRow' over an archive entry's job snapshot.
typedArchiveRow
  :: (FromJSON payload, MonadArbiter m) => Archive.ArchiveJob (Stored payload) -> m (Archive.ArchiveJob payload)
typedArchiveRow entry = (\snapshot -> entry {Archive.jobSnapshot = snapshot}) <$> typedRow (Archive.jobSnapshot entry)

-- | A claimed row its payload type rejected, with the decode error.
type RejectedRow payload = (JobRead (Stored payload), Text)

-- | Split the rows a claim holds into decoded jobs and rejected rows. The caller
-- dead-letters the rejected rows with 'deadLetterRejected'.
decodeClaimed
  :: forall payload
   . (JobPayload payload)
  => [JobRead (Stored Value)]
  -> ([JobRead payload], [RejectedRow payload])
decodeClaimed = swap . partitionEithers . map (decodeOne . mapPayload coerce)
  where
    decodeOne row = first (row,) (decodeRow row)

-- | Move a rejected row to the DLQ with its decode error.
-- Returns the number of rows moved. Zero means the claim was voided first.
deadLetterRejected :: (MonadArbiter m) => RejectedRow payload -> m Int64
deadLetterRejected (row, err) = do
  schemaName <- MA.getSchema
  moveToDLQ TakeLocks schemaName (JT.queueName row) err row

visibilityUpdateCodec :: RowCodec VisibilityUpdateInfo
visibilityUpdateCodec =
  VisibilityUpdateInfo
    <$> col "id" CInt8
    <*> col "was_heartbeated" CBool
    <*> ncol "current_db_claim_seq" CInt8
    <*> col "cancel_requested" CBool
    <*> col "suspended" CBool
    <*> ncol "claimed_by" CUuid

parentCountCodec :: RowCodec (Int64, (Int64, Int64))
parentCountCodec =
  (\pid cnt paused -> (pid, (cnt, paused)))
    <$> col "parent_id" CInt8
    <*> col "count" CInt8
    <*> col "count_suspended" CInt8

-- | Run a single-row @Query@, throwing a parse error on any other result.
queryOne :: (MonadArbiter m) => Text -> Q.Query a -> m a
queryOne label query = do
  rows <- MA.executeQuery query
  case rows of
    [row] -> pure row
    _ -> throwParsing $ label <> ": unexpected result"

-- | The columns a job derives from its payload.
payloadColumns
  :: forall payload
   . (HasConcurrency payload, HasKind payload, HasRateLimit payload)
  => payload
  -> PayloadColumns
payloadColumns payloadValue =
  let rlKey = runSelector payloadValue (rateLimitFor @payload)
      ccKey = runSelector payloadValue (concurrencyFor @payload)
   in PayloadColumns
        { pcKind = kindOf payloadValue
        , pcRateLimitKey = rateLimitKeyText <$> rlKey
        , pcRateLimitPrefix = rlkPrefix <$> rlKey
        , pcRateLimitCost = rateLimitCost payloadValue
        , pcConcurrencyKey = concurrencyKeyText <$> ccKey
        , pcConcurrencyPrefix = ckPrefix <$> ccKey
        }

-- | A payload's stored encoding and the columns derived from it, as every job write
-- stores them.
payloadWrite :: (JobPayload payload) => payload -> (Value, PayloadColumns)
payloadWrite value = (toJSON value, payloadColumns value)

-- | What an insert path puts on its jobs, carrying the ambient trace context.
type TraceStamp payload = JobWrite payload -> JobWrite payload

-- | The stamp for the context in scope. One read covers every job inserted under it.
traceStamp :: (MonadIO m) => m (TraceStamp payload)
traceStamp = stampTraceContext <$> liftIO currentTraceContext

internalStampedRow
  :: (JobPayload payload)
  => TraceStamp payload
  -> Maybe Int64
  -> Maybe Value
  -> Bool
  -> JobWrite payload
  -> JobWriteSource payload
internalStampedRow stamp parent state suspended job =
  let stamped = stamp job
      (encoded, derived) = payloadWrite (JT.payload stamped)
   in JobWriteSource
        { sourceJob = stamped
        , sourceEncoded = encoded
        , sourceColumns = derived
        , sourceParentId = parent
        , sourceParentState = state
        , sourceSuspended = suspended
        }

-- | Internal tree insertion path for engine-owned parent and suspension state.
insertJobTreeNodeStamped
  :: forall m payload
   . (JobPayload payload, MonadArbiter m)
  => SchemaName
  -> TableName
  -> TraceStamp payload
  -> Maybe Int64
  -> Maybe Value
  -> Bool
  -> JobWrite payload
  -> m (Maybe (JobRead payload))
insertJobTreeNodeStamped schemaName tableName stamp parent state suspended job =
  insertJobSource schemaName tableName (internalStampedRow stamp parent state suspended job)

insertJobSource
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> JobWriteSource payload
  -> m (Maybe (JobRead payload))
insertJobSource schemaName tableName source = do
  let job = sourceJob source
      valuesFrag = insertFrag (jobCodec tableName) source
      query
        | isReplaceDuplicate (JT.dedupKey job) = Tmpl.insertJobReplaceSQL schemaName tableName valuesFrag
        | otherwise = Tmpl.insertJobSQL schemaName tableName valuesFrag

  withDbTransaction $
    MA.executeQuery query >>= \case
      raw : _ -> pure (Just raw {payload = JT.payload job})
      []
        | isJust (JT.dedupKey job) -> pure Nothing
        | otherwise -> throwInternal "insertJob: No rows returned from INSERT"

-- | Batch-insert direct tree leaves under one parent.
insertJobTreeLeavesStamped
  :: forall m payload
   . (JobPayload payload, MonadArbiter m)
  => SchemaName
  -> TableName
  -> TraceStamp payload
  -> Int64
  -> [JobWrite payload]
  -> m [JobRead payload]
insertJobTreeLeavesStamped _ _ _ _ [] = pure []
insertJobTreeLeavesStamped schemaName tableName stamp parent jobs =
  insertBatchSource schemaName tableName (batchSource tableName stamp (Just parent) jobs)

-- | The @VALUES@ source of a batch, dedup-collapsed and stamped, under one parent.
batchSource
  :: (JobPayload payload)
  => TableName
  -> TraceStamp payload
  -> Maybe Int64
  -> [JobWrite payload]
  -> Q.Query ()
batchSource tableName stamp parent = stampedRowsSource tableName stamp parent . dedupBatch

-- | The @VALUES@ source of rows the caller has already deduped, stamped, under one parent.
stampedRowsSource
  :: (JobPayload payload)
  => TableName
  -> TraceStamp payload
  -> Maybe Int64
  -> [JobWrite payload]
  -> Q.Query ()
stampedRowsSource tableName stamp parent jobs =
  batchFrag (jobCodec tableName) [internalStampedRow stamp parent Nothing False job | job <- jobs]

insertBatchSource
  :: forall m payload
   . (JobPayload payload, MonadArbiter m)
  => SchemaName
  -> TableName
  -> Q.Query ()
  -> m [JobRead payload]
insertBatchSource schemaName tableName batchSrc =
  withDbTransaction $
    MA.executeQuery (Tmpl.insertJobsBatchSQL schemaName tableName batchSrc) >>= traverse typedRow

-- | Insert children under a job this worker holds, making it a rollup finalizer.
-- Settle it in the same transaction: the worker acks it after a transactional handler, a
-- batched handler acks it through its callbacks, and any other caller acks it with 'ackJob'.
spawnChildren
  :: forall m payload
   . (JobPayload payload, MonadArbiter m)
  => SchemaName
  -> TableName
  -> JobRead payload
  -> NonEmpty (JobWrite payload)
  -> m (NonEmpty (JobRead payload))
spawnChildren schemaName tableName job children = withDbTransaction $ do
  lockGrowthAncestors schemaName tableName [jobId]
  marked <- MA.executeStatement (Tmpl.beginSpawnSQL schemaName tableName jobId (claimSeq job))
  when (marked == 0) refuseSpawn
  when (Set.size groups > 1)
    $ void
    $ MA.executeStatement (Tmpl.lockGroupKeysSQL schemaName tableName (Set.toAscList groups))
  -- A job with no previous round has no children, so neither statement can match.
  when (isRollup job) $ do
    void $ MA.executeStatement (Tmpl.deleteResultsByParentSQL schemaName tableName jobId)
    void $ MA.executeStatement (Tmpl.detachDLQChildrenSQL schemaName tableName jobId)
  stamp <- traceStamp
  let writes = dedupBatch (toList children)
  inserted <- insertBatchSource schemaName tableName (stampedRowsSource tableName stamp (Just jobId) writes)
  let missing = length writes - length inserted
  case NE.nonEmpty inserted of
    Just spawned | missing == 0 -> pure spawned
    _ ->
      scopedRetry $
        "spawnChildren: "
          <> showText missing
          <> " of "
          <> showText (length writes)
          <> " children of job "
          <> showText jobId
          <> " hit a dedup conflict"
  where
    jobId = primaryKey job
    groups = Set.fromList (catMaybes (groupKey job : map JT.groupKey (toList children)))

    scopedRetry :: forall a. Text -> m a
    scopedRetry msg = throwScopedFailure (Retryable (JobRetryableException msg Nothing)) [jobId]

    refuseSpawn :: m ()
    refuseSpawn = do
      alreadySpawned <- MA.queryAny (Tmpl.spawnedAlreadySQL schemaName tableName jobId (claimSeq job))
      if alreadySpawned && isJust (claimedBy job)
        then
          scopedRetry $
            "spawnChildren: job " <> showText jobId <> " already spawned children in this round"
        else throwJobGoneIds "no longer claimed by this worker" [jobId]

-- | Add tokens to a key's bucket, clamped to @[0, max]@. A no-op without a policy. For
-- operator top-ups and manually-refilled policies.
addRateLimitTokens :: (MonadArbiter m) => SchemaName -> RateLimitKey -> Double -> m ()
addRateLimitTokens schemaName key amount =
  void $
    MA.executeStatement
      (Tmpl.addRateLimitTokensSQL schemaName (rlkPrefix key) (rateLimitKeyText key) amount)

-- | Delete full, idle rate-limit buckets. Returns the number pruned.
pruneRateLimitBuckets :: (MonadArbiter m) => SchemaName -> NominalDiffTime -> m Int64
pruneRateLimitBuckets schemaName idle =
  MA.executeStatement
    (Tmpl.pruneRateLimitBucketsSQL schemaName (realToFrac idle))

-- | Refill every bucket under a prefix to full. Returns the number refilled.
resetRateLimitBuckets :: (MonadArbiter m) => SchemaName -> Text -> m Int64
resetRateLimitBuckets schemaName prefix =
  MA.executeStatement
    (Tmpl.resetRateLimitBucketsSQL schemaName prefix)

-- | Make a prefix's throttled jobs claimable again across the given queue tables,
-- in one statement. Returns the number woken.
wakeThrottledJobs :: (MonadArbiter m) => SchemaName -> [TableName] -> Text -> m Int64
wakeThrottledJobs _ [] _ = pure 0
wakeThrottledJobs schemaName tableNames prefix =
  queryOne "wakeThrottledJobs" (Tmpl.wakeThrottledJobsSQL schemaName tableNames prefix)

-- | Wake one key's throttled jobs across the given tables, in one statement.
-- Returns the number woken.
wakeThrottledJobsForKey :: (MonadArbiter m) => SchemaName -> [TableName] -> RateLimitKey -> m Int64
wakeThrottledJobsForKey _ [] _ = pure 0
wakeThrottledJobsForKey schemaName tableNames key =
  queryOne
    "wakeThrottledJobsForKey"
    (Tmpl.wakeThrottledJobsForKeySQL schemaName tableNames (rlkPrefix key) (rateLimitKeyText key))

-- | List every policy with its default/override params, bucket aggregates, and
-- live throttled count across the given queue tables.
listRateLimitPolicies :: (MonadArbiter m) => SchemaName -> [TableName] -> m [RateLimitPolicyView]
listRateLimitPolicies schemaName tableNames =
  MA.executeQuery (Tmpl.rateLimitPoliciesSQL schemaName tableNames Nothing)

-- | One prefix's policy view with bucket aggregates and live throttled count.
getRateLimitPolicy :: (MonadArbiter m) => SchemaName -> [TableName] -> Text -> m (Maybe RateLimitPolicyView)
getRateLimitPolicy schemaName tableNames prefix =
  MA.queryMaybe (Tmpl.rateLimitPoliciesSQL schemaName tableNames (Just prefix))

-- | Whether a rate-limit policy exists for a prefix.
rateLimitPolicyExists :: (MonadArbiter m) => SchemaName -> Text -> m Bool
rateLimitPolicyExists schemaName prefix =
  MA.queryAny (Tmpl.rateLimitPolicyExistsSQL schemaName prefix)

-- | List a prefix's buckets with effective max and fill fraction, paginated.
listRateLimitBuckets :: (MonadArbiter m) => SchemaName -> Text -> Int -> Int -> m [RateLimitBucketView]
listRateLimitBuckets schemaName prefix limit offset =
  MA.executeQuery
    (Tmpl.listRateLimitBucketsSQL schemaName prefix (fromIntegral limit) (fromIntegral offset))

-- | Set or clear a policy's override params. Returns rows affected (0 if absent).
updateRateLimitPolicyOverrides :: (MonadArbiter m) => SchemaName -> Text -> RateLimitPolicyUpdate -> m Int64
updateRateLimitPolicyOverrides schemaName prefix RateLimitPolicyUpdate {overrideMaxTokens = mMax, overrideRefillAmount = mRefill, overrideInterval = mInterval} =
  MA.executeStatement
    (Tmpl.updateRateLimitPolicyOverridesSQL schemaName mMax mRefill mInterval prefix)

-- | Apply a concurrency policy's override-limit patch (retunes every key under the prefix).
-- Returns rows affected.
updateConcurrencyPolicyOverrides :: (MonadArbiter m) => SchemaName -> Text -> ConcurrencyPolicyUpdate -> m Int64
updateConcurrencyPolicyOverrides schemaName prefix ConcurrencyPolicyUpdate {overrideLimit = mLim} =
  MA.executeStatement
    (Tmpl.updateConcurrencyPolicyOverridesSQL schemaName mLim prefix)

-- | List every concurrency policy with its default/override limit and live key and
-- in-flight aggregates.
listConcurrencyPolicies :: (MonadArbiter m) => SchemaName -> m [ConcurrencyPolicyView]
listConcurrencyPolicies schemaName =
  MA.executeQuery (Tmpl.concurrencyPoliciesSQL schemaName Nothing)

-- | One prefix's concurrency policy view with live aggregates. 'Nothing' when the
-- prefix has no policy.
getConcurrencyPolicy :: (MonadArbiter m) => SchemaName -> Text -> m (Maybe ConcurrencyPolicyView)
getConcurrencyPolicy schemaName prefix =
  MA.queryMaybe (Tmpl.concurrencyPoliciesSQL schemaName (Just prefix))

-- | Whether a concurrency policy exists for a prefix.
concurrencyPolicyExists :: (MonadArbiter m) => SchemaName -> Text -> m Bool
concurrencyPolicyExists schemaName prefix =
  MA.queryAny (Tmpl.concurrencyPolicyExistsSQL schemaName prefix)

-- | List a prefix's keys with effective cap and fill fraction, paginated.
listConcurrencyKeys :: (MonadArbiter m) => SchemaName -> Text -> Int -> Int -> m [ConcurrencyKeyView]
listConcurrencyKeys schemaName prefix limit offset =
  MA.executeQuery
    (Tmpl.listConcurrencyKeysSQL schemaName prefix (fromIntegral limit) (fromIntegral offset))

-- | Delete drained concurrency rows with no live job across the given tables. Returns
-- the number pruned. A key whose advisory try-lock is contended is skipped until the next pass.
pruneConcurrencyKeys :: (MonadArbiter m) => SchemaName -> [TableName] -> m Int64
pruneConcurrencyKeys _ [] = pure 0
pruneConcurrencyKeys schemaName tableNames = withDbTransaction $ do
  dead <- MA.executeQuery (Tmpl.lockDeadConcurrencyKeysSQL schemaName tableNames)
  locked <- if null dead then pure [] else MA.executeQuery (Tmpl.tryLockDeadConcurrencyAdvisorySQL dead)
  if null locked
    then pure 0
    else MA.executeStatement (Tmpl.pruneLockedConcurrencyKeysSQL schemaName tableNames locked)

-- | Lock the count rows, then recount those keys under the lock. A key seeded after
-- the lock pass is left to its triggers. Seeds a count row for a live key that has none.
-- Returns the rows repaired.
reconcileConcurrencyCounts :: (MonadArbiter m) => SchemaName -> [TableName] -> m Int64
reconcileConcurrencyCounts _ [] = pure 0
reconcileConcurrencyCounts schemaName tableNames = withDbTransaction $ do
  held <- MA.executeQuery (Tmpl.lockConcurrencyCountsSQL schemaName)
  countOr0 (Tmpl.reconcileConcurrencyCountsSQL schemaName tableNames held)

-- | Rebuild the counts when a crash truncated the UNLOGGED table, skipped when no
-- concurrency policy exists. Returns the rows it repaired.
reconcileConcurrencyCountsIfStale :: (MonadArbiter m) => SchemaName -> [TableName] -> m Int64
reconcileConcurrencyCountsIfStale _ [] = pure 0
reconcileConcurrencyCountsIfStale schemaName tableNames = do
  hasPolicies <- MA.queryAny (Tmpl.concurrencyHasAnyPolicySQL schemaName)
  stale <-
    if hasPolicies then MA.queryAny (Tmpl.concurrencyCountsStaleSQL schemaName tableNames) else pure False
  if stale then reconcileConcurrencyCounts schemaName tableNames else pure 0

-- | Reconcile then prune, skipped when no concurrency key exists. Returns
-- the rows repaired and pruned.
reconcileAndPruneConcurrency :: (MonadArbiter m) => SchemaName -> [TableName] -> m Int64
reconcileAndPruneConcurrency schemaName tableNames = do
  hasKeys <- MA.queryAny (Tmpl.concurrencyHasAnyKeySQL schemaName)
  if hasKeys
    then
      (+)
        <$> reconcileConcurrencyCounts schemaName tableNames
        <*> pruneConcurrencyKeys schemaName tableNames
    else pure 0

-- | Insert a job, returning it with its database-generated fields. 'Nothing' when an
-- @IgnoreDuplicate@ key already exists, or a @ReplaceDuplicate@ one names a job that is
-- in flight (claimed under a live lease), force-cancel-flagged, has a different parent,
-- has children (DLQ children count), or is a suspended finalizer. Parent and rollup state
-- come from 'Arbiter.Core.JobTree.insertJobTree'.
insertJob
  :: forall m payload
   . (JobPayload payload, MonadArbiter m)
  => SchemaName
  -> TableName
  -> JobWrite payload
  -> m (Maybe (JobRead payload))
insertJob schemaName tableName job =
  traceStamp >>= \stamp -> insertJobSource schemaName tableName (internalStampedRow stamp Nothing Nothing False job)

-- | 'insertJob' over a batch in one round trip, returning the jobs inserted or
-- replaced. Jobs sharing a dedup key within the batch collapse the way
-- sequential 'insertJob' calls would.
insertJobsBatch
  :: forall m payload
   . (JobPayload payload, MonadArbiter m)
  => SchemaName
  -> TableName
  -> [JobWrite payload]
  -- ^ Jobs to insert
  -> m [JobRead payload]
insertJobsBatch _ _ [] = pure []
insertJobsBatch schemaName tableName jobs =
  traceStamp >>= \stamp -> insertBatchSource schemaName tableName (batchSource tableName stamp Nothing jobs)

-- | 'insertJobsBatch' discarding the rows, returning the rows affected, dedup replacements included.
insertJobsBatch_
  :: forall m payload
   . (JobPayload payload, MonadArbiter m)
  => SchemaName
  -> TableName
  -> [JobWrite payload]
  -> m Int64
insertJobsBatch_ _ _ [] = pure 0
insertJobsBatch_ schemaName tableName jobs =
  traceStamp >>= \stamp ->
    withDbTransaction $
      MA.executeStatement (Tmpl.insertJobsBatchSQL_ schemaName tableName (batchSource tableName stamp Nothing jobs))

-- | Upsert a child's result, keyed by @(parent_id, child_id)@. A second write replaces
-- the first. Its foreign key cascades on the parent's ack.
insertResult
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ Parent job id
  -> Int64
  -- ^ Child job id
  -> Value
  -- ^ Encoded result value
  -> m Int64
insertResult schemaName tableName parentJobId childId result =
  MA.executeStatement
    (Tmpl.insertResultSQL schemaName tableName parentJobId childId result)

-- | 'insertResult' for several @(parent id, child id, result)@ rows in one statement.
-- Each row is an upsert.
insertResultsBatch
  :: (MonadArbiter m) => SchemaName -> TableName -> [(Int64, Int64, Value)] -> m Int64
insertResultsBatch _ _ [] = pure 0
insertResultsBatch schemaName tableName rows =
  let (parentIds, childIds, results) = unzip3 rows
   in MA.executeStatement
        (Tmpl.insertResultsBatchSQL schemaName tableName parentIds childIds results)

-- | A parent's child results, keyed by child id.
getResultsByParent
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ Parent job id
  -> m (Map Int64 Value)
getResultsByParent schemaName tableName parentJobId =
  Map.fromList <$> MA.executeQuery (Tmpl.getResultsByParentSQL schemaName tableName parentJobId)

-- | The last errors of a parent's children in the DLQ, keyed by child id. Children
-- with no recorded error are left out.
getDLQChildErrorsByParent
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ Parent job id
  -> m (Map Int64 Text)
getDLQChildErrorsByParent schemaName tableName parentJobId =
  Map.fromList . mapMaybe (\(jid, mErr) -> (jid,) <$> mErr)
    <$> MA.executeQuery (Tmpl.getDLQChildErrorsByParentSQL schemaName tableName parentJobId)

-- | Snapshot results into @parent_state@ before DLQ move.
persistParentState
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ Job id
  -> Value
  -- ^ The pre-populated parent state to persist
  -> m Int64
persistParentState schemaName tableName jobId state =
  MA.executeStatement
    (Tmpl.persistParentStateSQL schemaName tableName jobId state)

-- | Read a job's raw @parent_state@ snapshot, which a DLQ-retried finalizer comes back
-- carrying.
getParentStateSnapshot
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ Job id
  -> m (Maybe Value)
getParentStateSnapshot schemaName tableName jobId =
  join <$> MA.queryMaybe (Tmpl.getParentStateSnapshotSQL schemaName tableName jobId)

-- | A rollup finalizer's child results, DLQ errors and @parent_state@ snapshot.
data ChildResultsRaw = ChildResultsRaw
  { rawResults :: !(Map Int64 Value)
  -- ^ Results by child id
  , rawChildErrors :: !(Map Int64 Text)
  -- ^ DLQ errors by child id
  , rawSnapshot :: !(Maybe Value)
  , rawDLQErrors :: !(Map Int64 Text)
  -- ^ DLQ errors by DLQ row id
  }

-- | Read child results, DLQ errors, and the @parent_state@ snapshot for a rollup
-- finalizer in a single query.
readChildResultsRaw
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ Parent job id
  -> m ChildResultsRaw
readChildResultsRaw schemaName tableName parentJobId = do
  rows <- MA.executeQuery (Tmpl.readChildResultsSQL schemaName tableName parentJobId)
  foldM parseRow (ChildResultsRaw Map.empty Map.empty Nothing Map.empty) rows
  where
    parseRow !raw row = case row of
      ("r", Just cid, Just val, _, _) ->
        pure raw {rawResults = Map.insert cid val (rawResults raw)}
      ("e", Just jid, _, mErr, Just dlqPk) ->
        let err = fromMaybe "" mErr
         in pure
              raw
                { rawChildErrors = Map.insert jid err (rawChildErrors raw)
                , rawDLQErrors = Map.insert dlqPk err (rawDLQErrors raw)
                }
      ("s", _, Just val, _, _) ->
        pure raw {rawSnapshot = Just val}
      _ -> throwParsing $ "readChildResultsRaw: unexpected row: " <> showText row

-- | Merge DLQ errors, child results and the snapshot, left-biased in that order.
mergeRawChildResults :: ChildResultsRaw -> Map Int64 (Either Text Value)
mergeRawChildResults raw =
  Map.map Left (rawChildErrors raw)
    `Map.union` Map.map Right (rawResults raw)
    `Map.union` foldMap decodeOrEmpty (rawSnapshot raw)

-- | Collapse a batch's own dedup keys in input order, matching sequential 'insertJob'
-- calls. An ignore key keeps its first job, a replace key its last, and a replace
-- anywhere in a key's run wins over the ignores.
dedupBatch :: [JobWrite payload] -> [JobWrite payload]
dedupBatch = toList . snd . foldl' step (Map.empty, Seq.empty)
  where
    step (!seen, !rows) job = case fst (dedupParts (JT.dedupKey job)) of
      Nothing -> (seen, rows |> job)
      Just key -> case Map.lookup key seen of
        Nothing -> (Map.insert key (Seq.length rows) seen, rows |> job)
        Just idx
          | isReplaceDuplicate (JT.dedupKey job) -> (seen, Seq.update idx job rows)
          | otherwise -> (seen, rows)

-- | The 'Claim.ClaimAdmission' for this payload type.
claimAdmissionFor :: forall payload. (HasConcurrency payload, HasRateLimit payload) => Claim.ClaimAdmission
claimAdmissionFor =
  Claim.ClaimAdmission
    { Claim.admitRateLimited = usesAnyPolicy (rateLimitFor @payload)
    , Claim.admitConcurrent = usesAnyPolicy (concurrencyFor @payload)
    }

-- | The claimant stamped by the claim variants that take no worker id.
anonymousClaimant :: UUID
anonymousClaimant = UUID.fromWords 0xa4b17e40 0 0 1

-- | Claim up to @maxJobs@ visible jobs, one per group. Stamps the anonymous claimant.
claimNextVisibleJobs
  :: forall m payload
   . (JobPayload payload, MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int
  -> NominalDiffTime
  -> m [JobRead payload]
claimNextVisibleJobs schemaName tableName maxJobs timeout =
  claimNextVisibleJobsAs schemaName tableName maxJobs timeout anonymousClaimant

-- | 'claimNextVisibleJobs' under a given worker id.
claimNextVisibleJobsAs
  :: forall m payload
   . (JobPayload payload, MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int
  -> NominalDiffTime
  -> UUID
  -> m [JobRead payload]
claimNextVisibleJobsAs schemaName tableName maxJobs timeout workerId =
  claimJobsCached
    (mkJobStatements @payload schemaName tableName singleJobBatchSize noStagedCapacities timeout workerId)
    maxJobs
    >>= deadLetterRest

-- | 'claimNextVisibleJobsAs' over a pool's staged statements. Returns the rejected rows
-- for 'deadLetterRejected'.
claimJobsCached
  :: forall m payload
   . (JobPayload payload, MonadArbiter m)
  => JobStatements
  -> Int
  -> m ([JobRead payload], [RejectedRow payload])
claimJobsCached statements maxJobs =
  decodeClaimed <$> MA.executeQueryPrepared (claimFor statements maxJobs)

-- | Whether the queue holds work a claim could take, over a pool's staged statements.
-- False when the check returns no row.
hasClaimableWork :: (MonadArbiter m) => JobStatements -> m Bool
hasClaimableWork statements = or <$> MA.executeQueryPrepared (claimableWork statements)

-- | Dead-letter a claim's rejected rows and keep the decoded jobs. A row whose move
-- fails stays claimed until its visibility timeout, so the next claim retries it.
deadLetterRest :: (MonadArbiter m) => (a, [RejectedRow payload]) -> m a
deadLetterRest (jobs, rejected) = jobs <$ traverse_ (tryAny . deadLetterRejected) rejected

-- | 'claimNextVisibleJobs' claiming at most @maxBatches@ batches of up to @batchSize@ jobs.
-- Each batch is one group, or ungrouped jobs batched together. Stamps the anonymous claimant.
claimNextVisibleJobsBatched
  :: forall m payload
   . (JobPayload payload, MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int
  -> Int
  -> NominalDiffTime
  -> m [NonEmpty (JobRead payload)]
claimNextVisibleJobsBatched schemaName tableName batchSize maxBatches timeout =
  claimJobsBatchedCached
    (mkJobStatements @payload schemaName tableName batchSize noStagedCapacities timeout anonymousClaimant)
    maxBatches
    >>= deadLetterRest

-- | 'claimNextVisibleJobsBatched' over a pool's staged statements.
claimJobsBatchedCached
  :: forall m payload
   . (JobPayload payload, MonadArbiter m)
  => JobStatements
  -> Int
  -> m ([NonEmpty (JobRead payload)], [RejectedRow payload])
claimJobsBatchedCached statements maxBatches
  | claimBatchSize statements < 1 = pure ([], [])
  | maxBatches < 1 = pure ([], [])
  | otherwise = do
      (jobs, rejected) <- decodeClaimed <$> MA.executeQueryPrepared (claimFor statements maxBatches)
      pure (concatMap (chunksOfNE (claimBatchSize statements)) (NE.groupAllWith groupKey jobs), rejected)

-- | Split a NonEmpty list into chunks of at most @size@ elements.
chunksOfNE :: Int -> NonEmpty a -> [NonEmpty a]
chunksOfNE size = unfoldr (fmap split . NE.nonEmpty) . toList
  where
    split (next :| more) = first (next :|) (splitAt (size - 1) more)

-- | Whether acking this job tees it into the archive (positive @archiveFor@).
archivesOnAck :: JobRead payload -> Bool
archivesOnAck = any (> 0) . archiveFor

-- | Ack a completed job. Deletes a childless job, suspends a parent whose children are
-- still running, and wakes a parent whose last child finished. A child's ack takes
-- the parent's advisory lock, and a finalizer's takes its own. Returns 1, or 0 for a job
-- gone, reclaimed or voided.
ackJob
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> JobRead payload
  -> m Int64
ackJob schemaName tableName = withDbTransaction . ackJobWith (mkAckStatements schemaName tableName)

-- | A table's ack statements, rendered once. A call binds only its parameters.
data AckStatements = AckStatements
  { ackSchema :: SchemaName
  , ackTable :: TableName
  , ackFor :: Bool -> Int64 -> Int64 -> Q.Query Int64
  -- ^ The ack, archiving or not, for a job id and claim token.
  , ackBatchFor :: Bool -> [Int64] -> [Int64] -> Q.Query Int64
  }

mkAckStatements :: SchemaName -> TableName -> AckStatements
mkAckStatements schemaName tableName =
  AckStatements
    { ackSchema = schemaName
    , ackTable = tableName
    , ackFor = \archiving -> if archiving then ackArchiving else ackPlain
    , ackBatchFor = \archiving -> if archiving then ackBatchArchiving else ackBatchPlain
    }
  where
    ackPlain = Tmpl.smartAckJobSQL schemaName tableName False
    ackArchiving = Tmpl.smartAckJobSQL schemaName tableName True
    ackBatchPlain = Tmpl.smartAckJobsBatchSQL schemaName tableName False
    ackBatchArchiving = Tmpl.smartAckJobsBatchSQL schemaName tableName True

-- | A pool's statements, rendered once. A call binds only its parameters.
data JobStatements = JobStatements
  { claimBatchSize :: Int
  -- ^ Jobs per claim batch.
  , claimFor :: Int -> Q.Query (JobRead (Stored Value))
  -- ^ The claim at a capacity, with this pool's claimant bound.
  , claimableWork :: Q.Query Bool
  -- ^ Whether the queue holds work a claim could take.
  , statementsAck :: AckStatements
  -- ^ The pool's ack statements.
  }

-- | Assemble a pool's statements once. Batch size 1 is the single-job claim.
mkJobStatements
  :: forall payload
   . (JobPayload payload)
  => SchemaName
  -> TableName
  -> Int
  -- ^ Batch size
  -> Int
  -- ^ Pool size
  -> NominalDiffTime
  -- ^ Visibility timeout
  -> UUID
  -- ^ Bound as the claim's @claimed_by@
  -> JobStatements
mkJobStatements schemaName tableName batchSize poolSize timeout workerId =
  JobStatements
    { claimBatchSize = batchSize
    , claimFor = \capacity -> IntMap.findWithDefault (renderClaim capacity) capacity claims
    , claimableWork = Claim.claimableWorkSQL schemaName tableName
    , statementsAck = mkAckStatements schemaName tableName
    }
  where
    admission = claimAdmissionFor @payload
    codec = jobRowCodec tableName
    renderClaim capacity =
      Q.rows codec (Claim.claimJobsBatchedSQL schemaName tableName admission batchSize capacity timeout workerId)
    claims = IntMap.fromList [(capacity, renderClaim capacity) | capacity <- [1 .. poolSize]]

-- | The 'mkJobStatements' batch size of a claim that takes one job per batch.
singleJobBatchSize :: Int
singleJobBatchSize = 1

-- | The 'mkJobStatements' pool size that stages no claim statement. Each claim renders its own.
noStagedCapacities :: Int
noStagedCapacities = 0

-- | 'ackJob' inside the caller's transaction, over staged statements.
ackJobWith :: (MonadArbiter m) => AckStatements -> JobRead payload -> m Int64
ackJobWith statements job = do
  lockForAck statements [job]
  countOr0Prepared (ackFor statements (archivesOnAck job) (primaryKey job) (claimSeq job))

-- | The distinct parents named, ascending.
distinctParents :: [Maybe Int64] -> [Int64]
distinctParents = Set.toAscList . Set.fromList . catMaybes

-- | Take the advisory lock of every distinct parent named, ascending, before any
-- row lock the caller goes on to take.
lockJobParents :: (MonadArbiter m) => SchemaName -> TableName -> [Maybe Int64] -> m ()
lockJobParents schemaName tableName parents =
  unless (null pids) $ void $ MA.executeQueryPrepared (Tmpl.advisoryXactLockManySQL schemaName tableName pids)
  where
    pids = distinctParents parents

-- | Take the advisory locks of the jobs named and of every ancestor above them, in one
-- ordered pass before locking any row.
lockJobAncestors :: (MonadArbiter m) => SchemaName -> TableName -> [Int64] -> m ()
lockJobAncestors _ _ [] = pure ()
lockJobAncestors schemaName tableName ids =
  void $ MA.executeQuery (Tmpl.advisoryXactLockAncestorsSQL schemaName tableName False ids)

-- | The advisory locks a spawn or restore under the named jobs takes: exclusive on the
-- jobs and their parents, shared on every ancestor above. A tree move holds its root
-- exclusively and waits on these.
lockGrowthAncestors :: (MonadArbiter m) => SchemaName -> TableName -> [Int64] -> m ()
lockGrowthAncestors _ _ [] = pure ()
lockGrowthAncestors schemaName tableName ids =
  void $ MA.executeQuery (Tmpl.advisoryXactLockAncestorsSQL schemaName tableName True ids)

-- | Take the advisory locks of the jobs named and of their parents.
lockJobsAndParents :: (MonadArbiter m) => SchemaName -> TableName -> [(Int64, Maybe Int64)] -> m ()
lockJobsAndParents schemaName tableName pairs =
  lockJobParents schemaName tableName ([Just jobId | (jobId, _) <- pairs] <> map snd pairs)

-- | Take the advisory locks of the jobs' parents and of the finalizers among them. A DLQ
-- retry under a finalizer holds its lock, and the ack then sees the restored child.
lockForAck :: (MonadArbiter m) => AckStatements -> [JobRead payload] -> m ()
lockForAck statements jobs =
  lockJobParents (ackSchema statements) (ackTable statements) $
    map parentId jobs <> [Just (primaryKey job) | job <- jobs, isRollup job]

-- | Read a job's parent and take the advisory locks of both, before any row lock.
lockParentAndSelf :: (MonadArbiter m) => SchemaName -> TableName -> Int64 -> m (Maybe Int64)
lockParentAndSelf schemaName tableName jobId = do
  mParentId <- join <$> MA.queryMaybe (Tmpl.getParentIdsSQL schemaName tableName [jobId])
  mParentId <$ lockJobsAndParents schemaName tableName [(jobId, mParentId)]

-- | Wake every distinct parent named, ascending, matching the order the locks were taken.
resumeJobParents :: (MonadArbiter m) => TreesLocked -> SchemaName -> TableName -> [Maybe Int64] -> m ()
resumeJobParents held schemaName tableName =
  traverse_ (tryResumeParent held schemaName tableName) . distinctParents

-- | Proof that this transaction ran 'lockJobTrees' or 'lockJobTreesFromRoot', so it
-- holds the rows and their groups before it wakes a parent. Carries the named ids it locked.
newtype TreesLocked = TreesLocked (Set.Set Int64)

-- | Whether the tree locks hold this row.
treeLocked :: TreesLocked -> Int64 -> Bool
treeLocked (TreesLocked ids) jobId = Set.member jobId ids

-- | Lock every job named, all of its descendants and its parent, in one descending pass,
-- then the groups of those rows. A job gone by the time the pass reaches it is left out.
lockJobTrees :: (MonadArbiter m) => SchemaName -> TableName -> [Int64] -> m TreesLocked
lockJobTrees schemaName tableName = lockTreesWith schemaName tableName True

-- | 'lockJobTrees' without the parents.
lockJobSubtrees :: (MonadArbiter m) => SchemaName -> TableName -> [Int64] -> m TreesLocked
lockJobSubtrees schemaName tableName = lockTreesWith schemaName tableName False

-- | 'lockJobTrees', with the parents when the flag is set.
lockTreesWith :: (MonadArbiter m) => SchemaName -> TableName -> Bool -> [Int64] -> m TreesLocked
lockTreesWith schemaName tableName withParents ids =
  treesLockedBy ids (Tmpl.lockJobTreesSQL schemaName tableName withParents ids)

-- | 'lockJobsAndParents', then 'lockJobTrees' over the jobs named.
lockJobsParentsAndTrees :: (MonadArbiter m) => SchemaName -> TableName -> [(Int64, Maybe Int64)] -> m TreesLocked
lockJobsParentsAndTrees schemaName tableName pairs = do
  lockJobsAndParents schemaName tableName pairs
  lockJobTrees schemaName tableName (map fst pairs)

-- | Take the parents' advisory locks, then 'lockJobTrees' over the jobs named.
lockParentsAndTrees :: (MonadArbiter m) => SchemaName -> TableName -> [Int64] -> m TreesLocked
lockParentsAndTrees schemaName tableName ids = do
  lockJobParents schemaName tableName =<< MA.executeQuery (Tmpl.getParentIdsSQL schemaName tableName ids)
  lockJobTrees schemaName tableName ids

-- | Apply 'lockJobTrees' to the complete tree of each named job. Use these locks
-- before tree cancellation.
lockJobTreesFromRoot :: (MonadArbiter m) => SchemaName -> TableName -> [Int64] -> m TreesLocked
lockJobTreesFromRoot schemaName tableName ids =
  treesLockedBy ids (Tmpl.lockJobTreesFromRootSQL schemaName tableName ids)

-- | Run a tree lock query over the ids named, unless there are none.
treesLockedBy :: (MonadArbiter m) => [Int64] -> Q.Query (Maybe Int64) -> m TreesLocked
treesLockedBy [] _ = pure (TreesLocked Set.empty)
treesLockedBy _ query = TreesLocked . Set.fromList . catMaybes <$> MA.executeQuery query

-- | Wake a suspended parent when all children are done. The caller holds the parent's
-- advisory lock.
tryResumeParent :: (MonadArbiter m) => TreesLocked -> SchemaName -> TableName -> Int64 -> m ()
tryResumeParent (TreesLocked _) schemaName tableName pid =
  void $
    MA.executeStatement
      (Tmpl.tryWakeAncestorSQL schemaName tableName pid)

-- | 'ackJob' over a batch in one statement, taking every advisory lock in one ordered
-- pass to serialize with concurrent sibling acks.
ackJobsBatch
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> [JobRead payload]
  -> m [Int64]
  -- ^ Ids acked (deleted or suspended). Gone or reclaimed jobs are absent.
ackJobsBatch schemaName tableName = withDbTransaction . ackJobsBatchWith (mkAckStatements schemaName tableName)

-- | 'ackJobsBatch' inside the caller's transaction, over staged statements.
ackJobsBatchWith :: (MonadArbiter m) => AckStatements -> [JobRead payload] -> m [Int64]
ackJobsBatchWith _ [] = pure []
ackJobsBatchWith statements jobs = do
  lockForAck statements jobs
  MA.executeQueryPrepared (ackBatchFor statements (any archivesOnAck jobs) (map primaryKey jobs) (map claimSeq jobs))

-- | Extend a job's visibility timeout. Matches the claim token only.
setVisibilityTimeout
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> NominalDiffTime
  -- ^ Timeout in seconds
  -> JobRead payload
  -> m Int64
  -- ^ Rows updated. 0 for a row that is gone, reclaimed, voided or suspended, and for an
  -- extension of a cancel-flagged row, a visible unheld row, a cleared lease or a lapsed
  -- lease beside another claim's live one.
setVisibilityTimeout schemaName tableName timeout job =
  countOr0
    (Tmpl.setVisibilityTimeoutSQL schemaName tableName (realToFrac timeout) (primaryKey job) (claimSeq job))

-- | What a batch visibility update found for one job.
data VisibilityUpdateInfo = VisibilityUpdateInfo
  { vuiJobId :: JobId
  -- ^ The job this row is for.
  , vuiWasHeartbeated :: Bool
  -- ^ Whether the update extended this row.
  , vuiCurrentDbClaimSeq :: Maybe ClaimSeq
  -- ^ The row's claim token now. 'Nothing' when the row is gone.
  , vuiCancelRequested :: Bool
  -- ^ 'True' when a force-cancel has flagged this job.
  , vuiSuspended :: Bool
  -- ^ 'True' when the row is suspended.
  , vuiClaimedBy :: Maybe UUID
  -- ^ Who holds the row's claim now.
  }
  deriving stock (Eq, Generic, Show)

-- | 'setVisibilityTimeout' over a batch, reporting each row through 'VisibilityUpdateInfo'.
-- Each row must also match its holder. A row whose row lock is busy is not changed, nor
-- is a lease cleared while its group summary is busy.
setVisibilityTimeoutBatch
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> NominalDiffTime
  -- ^ Timeout in seconds
  -> [JobRead payload]
  -> m [VisibilityUpdateInfo]
  -- ^ One status record per job targeted.
setVisibilityTimeoutBatch _ _ _ [] = pure []
setVisibilityTimeoutBatch schemaName tableName timeout jobs =
  MA.executeQuery
    $ Q.rows visibilityUpdateCodec
    $ Tmpl.setVisibilityTimeoutBatchSQL schemaName tableName (realToFrac timeout) jobs

-- | Park a failed job for its retry backoff, recording the error. Returns 0 for a job
-- another worker holds or a suspended job.
updateJobForRetry
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> NominalDiffTime
  -- ^ Backoff, rounded up to whole seconds
  -> Text
  -- ^ Error message
  -> JobRead payload
  -> m Int64
updateJobForRetry schemaName tableName backoff errorMsg job =
  MA.executeStatement
    (Tmpl.updateJobForRetrySQL schemaName tableName (ceiling backoff) errorMsg (primaryKey job) (claimSeq job))

-- | Soft-nack a job. Hands back the attempt the claim consumed and records no failure.
-- A delay parks the job for that long, rounded up to whole seconds. Without one, it
-- is reprocessed once its lease lapses. Returns 0 for a job another worker holds, a
-- suspended job, or a released claim.
nackJob
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Maybe NominalDiffTime
  -- ^ Delay in seconds
  -> JobRead payload
  -> m Int64
nackJob schemaName tableName delay job =
  MA.executeStatement
    (Tmpl.nackJobSQL schemaName tableName (ceiling <$> delay) (primaryKey job) (claimSeq job) (attempts job))

-- | 'nackJob' over a batch in one statement, returning the ids nacked. Jobs another
-- worker holds, suspended jobs and released claims are absent.
nackJobsBatch
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Maybe NominalDiffTime
  -- ^ Delay in seconds
  -> [JobRead payload]
  -> m [Int64]
nackJobsBatch _ _ _ [] = pure []
nackJobsBatch schemaName tableName delay jobs =
  MA.executeQuery
    ( Tmpl.nackJobsBatchSQL
        schemaName
        tableName
        (ceiling <$> delay)
        (map primaryKey jobs)
        (map claimSeq jobs)
        (map attempts jobs)
    )

-- | Whether the caller already took the parent and tree locks over its whole set.
data TreeLocks
  = -- | The callee takes the parent and tree locks.
    TakeLocks
  | -- | The caller holds the locks already.
    LocksHeld TreesLocked

-- | The held tree locks, or the locks that @takeLocks@ takes.
holdTreeLocks :: (Applicative m) => TreeLocks -> m TreesLocked -> m TreesLocked
holdTreeLocks (LocksHeld held) _ = pure held
holdTreeLocks TakeLocks takeLocks = takeLocks

-- | Move a job to the DLQ, cascading a rollup parent's descendants with it and waking
-- the parent of a child. A held job is moved too. Returns 0 when the job's claim token changed
-- or the job was deleted after the read.
moveToDLQ
  :: forall m payload
   . (MonadArbiter m)
  => TreeLocks
  -> SchemaName
  -> TableName
  -> Text
  -- ^ Error message (the final error that caused the DLQ move)
  -> JobRead payload
  -> m Int64
moveToDLQ locks schemaName tableName errorMsg job =
  moveToDLQFields
    locks
    Tmpl.MoveNow
    schemaName
    tableName
    errorMsg
    DLQMoveTarget {moveJobId = primaryKey job, moveClaimSeq = claimSeq job, moveParentId = parentId job}

-- | The rollup finalizers among these rows that the move will take. The caller holds the rows.
movableRollups :: (MonadArbiter m) => SchemaName -> TableName -> Tmpl.DLQMove -> [(Int64, Int64)] -> m [Int64]
movableRollups schemaName tableName move targets =
  MA.executeQueryPrepared (Tmpl.movableRollupsSQL schemaName tableName move (map fst targets) (map snd targets))

-- | The fields of a job that 'moveToDLQFields' moves.
data DLQMoveTarget = DLQMoveTarget
  { moveJobId :: !Int64
  , moveClaimSeq :: !Int64
  -- ^ Claim token (for the optimistic move check)
  , moveParentId :: !(Maybe Int64)
  -- ^ Parent id, if a child
  }

-- | 'moveToDLQ' driven by scalar fields, for callers without a typed 'JobRead'.
moveToDLQFields
  :: (MonadArbiter m)
  => TreeLocks
  -> Tmpl.DLQMove
  -> SchemaName
  -> TableName
  -> Text
  -- ^ Error message (the final error that caused the DLQ move)
  -> DLQMoveTarget
  -> m Int64
moveToDLQFields locks move schemaName tableName errorMsg target =
  fst <$> moveTreeToDLQFields locks move schemaName tableName errorMsg target

-- | 'moveToDLQFields', returning the job's moved row count and its descendants' count.
moveTreeToDLQFields
  :: (MonadArbiter m)
  => TreeLocks
  -> Tmpl.DLQMove
  -> SchemaName
  -> TableName
  -> Text
  -> DLQMoveTarget
  -> m (Int64, Int64)
moveTreeToDLQFields locks move schemaName tableName errorMsg target =
  withDbTransaction $ moveToDLQFieldsInner locks move schemaName tableName errorMsg target

-- | 'moveTreeToDLQFields' run inside the caller's transaction.
moveToDLQFieldsInner
  :: (MonadArbiter m)
  => TreeLocks
  -> Tmpl.DLQMove
  -> SchemaName
  -> TableName
  -> Text
  -> DLQMoveTarget
  -> m (Int64, Int64)
moveToDLQFieldsInner locks move schemaName tableName errorMsg DLQMoveTarget {moveJobId = jobId, moveClaimSeq = cseq, moveParentId = mParentId} = do
  held <- holdTreeLocks locks (lockJobsParentsAndTrees schemaName tableName [(jobId, mParentId)])
  if treeLocked held jobId then moveLocked held else pure (0, 0)
  where
    moveLocked held = do
      rollup <- not . null <$> movableRollups schemaName tableName move [(jobId, cseq)]
      when rollup $ snapshotTreeRollups schemaName tableName jobId
      rows <- countOr0 (Tmpl.moveToDLQSQL schemaName tableName move jobId cseq errorMsg)
      if rows > 0
        then do
          cascaded <- if rollup then cascadeChildrenToDLQ schemaName tableName jobId parentMovedToDLQ else pure 0
          for_ mParentId $ \pid ->
            tryResumeParent held schemaName tableName pid
          pure (rows, cascaded)
        else pure (rows, 0)

-- | The error message a rollup parent's move to the DLQ gives its children.
parentMovedToDLQ :: Text
parentMovedToDLQ = "Parent moved to DLQ"

-- | Move every descendant of a rollup parent to the DLQ under one error message.
-- Returns the number moved.
cascadeChildrenToDLQ
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ Parent job id
  -> Text
  -- ^ Error message for cascaded children
  -> m Int64
cascadeChildrenToDLQ schemaName tableName parentJobId errorMsg =
  queryOne
    "cascadeChildrenToDLQ"
    (Tmpl.cascadeChildrenToDLQSQL schemaName tableName parentJobId errorMsg)

-- | Snapshot child results for every rollup finalizer in a job's subtree, the job
-- included. Persists accumulated results into @parent_state@.
snapshotTreeRollups
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ Root of the tree being moved
  -> m ()
snapshotTreeRollups schemaName tableName parentJobId = do
  rollupIds <- MA.executeQuery (Tmpl.treeRollupIdsSQL schemaName tableName parentJobId)
  for_ rollupIds $ \rid -> do
    merged <- mergeRawChildResults <$> readChildResultsRaw schemaName tableName rid
    unless (Map.null merged)
      $ void
      $ persistParentState schemaName tableName rid (toJSON merged)

-- | 'moveToDLQ' over a batch, each job under its own error message. Jobs another worker
-- reclaimed are skipped. Returns the number moved.
moveToDLQBatch
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> [(JobRead payload, Text)]
  -- ^ List of (job, error message) pairs
  -> m Int64
moveToDLQBatch _ _ [] = pure 0
moveToDLQBatch schemaName tableName jobsWithErrors = withDbTransaction $ do
  -- Every row the move will lock, plus the trees, in one descending pass.
  held <- lockJobsParentsAndTrees schemaName tableName [(primaryKey job, parentId job) | (job, _) <- jobsWithErrors]
  let lockedJobs = filter (treeLocked held . primaryKey . fst) jobsWithErrors
      (jobs, msgs) = unzip lockedJobs
      ids = map primaryKey jobs
      cseqs = map claimSeq jobs
  rollupIds <- Set.fromList <$> movableRollups schemaName tableName Tmpl.MoveNow (zip ids cseqs)
  -- Before the move, which takes a named rollup's results with it.
  for_ (Set.toAscList rollupIds) $ snapshotTreeRollups schemaName tableName
  moved <- Set.fromList <$> MA.executeQuery (Tmpl.moveToDLQBatchSQL schemaName tableName ids cseqs msgs)
  let movedJobs = filter (flip Set.member moved . primaryKey . fst) lockedJobs
  for_ movedJobs $ \(job, _) ->
    when (Set.member (primaryKey job) rollupIds)
      $ void
      $ cascadeChildrenToDLQ schemaName tableName (primaryKey job) parentMovedToDLQ
  resumeJobParents held schemaName tableName (map (parentId . fst) movedJobs)
  pure (fromIntegral (Set.size moved))

-- | Retry the whole DLQ tree that holds a DLQ row, with a fresh attempt count. The dedup
-- key is left behind. Returns the restored job for that row. 'Nothing' when the row is
-- gone or the root's parent no longer exists or is flagged for cancellation.
retryFromDLQ
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ DLQ primary key ('Arbiter.Core.Job.DLQ.dlqPrimaryKey')
  -> m (Maybe (JobRead (Stored payload)))
retryFromDLQ schemaName tableName dlqId = retryFromDLQEditing schemaName tableName dlqId Nothing

-- | 'retryFromDLQ' with an optional replacement payload. The columns the payload
-- derives are derived again from it. 'Nothing' retries the stored payload.
retryFromDLQWithPayload
  :: forall m payload
   . (JobPayload payload, MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ DLQ primary key ('Arbiter.Core.Job.DLQ.dlqPrimaryKey')
  -> Maybe payload
  -> m (Maybe (JobRead (Stored payload)))
retryFromDLQWithPayload schemaName tableName dlqId =
  retryFromDLQEditing schemaName tableName dlqId . fmap payloadEdit

retryFromDLQEditing
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -> Maybe RowEdit
  -> m (Maybe (JobRead (Stored payload)))
retryFromDLQEditing schemaName tableName dlqId edit = withDbTransaction $ do
  lockGrowthAncestors schemaName tableName =<< MA.executeQuery (Tmpl.dlqRetryParentSQL schemaName tableName dlqId)
  void (MA.executeQuery (Tmpl.lockDLQRetryParentSQL schemaName tableName dlqId))
  void (MA.executeStatement (Tmpl.lockDLQRetryGroupsSQL schemaName tableName dlqId))
  MA.queryMaybe (Tmpl.retryFromDLQSQL schemaName tableName dlqId edit)

-- | 'retryFromDLQ' over several DLQ rows, each tree in its own transaction. A row
-- restored with an earlier row's tree is skipped. Returns the number of rows whose
-- retry restored a tree.
retryFromDLQBatch
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> [Int64]
  -- ^ DLQ primary keys ('Arbiter.Core.Job.DLQ.dlqPrimaryKey')
  -> m Int64
retryFromDLQBatch schemaName tableName =
  fmap (fromIntegral . length . catMaybes) . traverse (retryFromDLQ @_ @Value schemaName tableName)

-- | 'retryFromDLQBatch' over every DLQ row the filters match when it starts, oldest
-- first.
retryDLQFiltered
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> [Tmpl.JobFilter]
  -> m Int64
retryDLQFiltered schemaName tableName filters =
  MA.executeQuery (Tmpl.dlqIdsFilteredSQL schemaName tableName (Tmpl.buildWhereClause Tmpl.DLQTable filters))
    >>= retryFromDLQBatch schemaName tableName

-- | The edit that writes a payload and every column derived from it, as an insert does.
payloadEdit :: (JobPayload payload) => payload -> RowEdit
payloadEdit = rowEdit payloadWriteCodec . payloadWrite

-- | Whether a DLQ row with the given DLQ primary key exists.
dlqJobExists
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -> m Bool
dlqJobExists schemaName tableName dlqId =
  MA.queryAny (Tmpl.dlqJobExistsSQL schemaName tableName dlqId)

-- | List DLQ jobs, most recently failed first.
listDLQJobs
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [DLQ.DLQJob (Stored payload)]
listDLQJobs schemaName tableName = listDLQFiltered schemaName tableName []

-- | Delete a DLQ job, resuming its parent when no child of it is left in the main queue.
deleteDLQJob
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ DLQ primary key ('Arbiter.Core.Job.DLQ.dlqPrimaryKey')
  -> m Int64
deleteDLQJob schemaName tableName dlqId = deleteDLQJobsBatch schemaName tableName [dlqId]

-- | Run a delete query, then resume any parents left childless. The query must
-- return each deleted row's id and parent_id. Returns the ids deleted.
deleteJobsResumingParents
  :: (MonadArbiter m)
  => TreesLocked
  -> SchemaName
  -> TableName
  -> Q.Query (Int64, Maybe Int64)
  -> m [Int64]
deleteJobsResumingParents held schemaName tableName query = do
  rows <- MA.executeQuery query
  resumeJobParents held schemaName tableName (map snd rows)
  pure (map fst rows)

-- | Delete multiple jobs from the dead letter queue, resuming any parents left
-- childless. Returns the total number of DLQ jobs deleted.
deleteDLQJobsBatch
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> [Int64]
  -- ^ DLQ primary keys ('Arbiter.Core.Job.DLQ.dlqPrimaryKey')
  -> m Int64
deleteDLQJobsBatch _ _ [] = pure 0
deleteDLQJobsBatch schemaName tableName dlqIds = withDbTransaction $ do
  parents <- MA.executeQuery (Tmpl.dlqParentIdsSQL schemaName tableName dlqIds)
  lockJobParents schemaName tableName parents
  held <- lockJobSubtrees schemaName tableName (catMaybes parents)
  fromIntegral . length
    <$> deleteJobsResumingParents held schemaName tableName (Tmpl.deleteDLQJobsBatchSQL schemaName tableName dlqIds)

-- | Delete one batch of DLQ jobs per given queue that failed longer ago than the
-- queue's DLQ retention ('setQueueDLQRetention'), resuming any parents left
-- childless. A queue without a retention is skipped. Returns the rows deleted and
-- the queues that failed, with their errors.
purgeDLQ
  :: (MonadArbiter m)
  => SchemaName
  -> [TableName]
  -> m (Int64, [(Text, Text)])
purgeDLQ schemaName queues = do
  retentions <- Map.fromList <$> MA.executeQuery (Tmpl.queueDLQRetentionsSQL schemaName)
  let purgeOne schema queue = case Map.lookup queue retentions of
        Nothing -> pure 0
        Just retention ->
          MA.executeQuery (Tmpl.selectExpiredDLQSQL schema queue retention dlqPurgeBatch)
            >>= deleteDLQJobsBatch schema queue
  sweepQueues purgeOne schemaName (filter (`Map.member` retentions) queues)

-- | Per-queue cap on DLQ jobs purged in one reaper pass.
dlqPurgeBatch :: Int
dlqPurgeBatch = 1000

-- | List archived (completed) jobs with composable filters and a typed sort
-- (defaulting to most recent first).
listArchiveFilteredOrdered
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> [Tmpl.JobFilter]
  -> Maybe Tmpl.ArchiveSortColumn
  -> Maybe Tmpl.SortDir
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [Archive.ArchiveJob (Stored payload)]
listArchiveFilteredOrdered schemaName tableName filters mSortBy mSortDir limit offset =
  map toArchiveRow
    <$> MA.executeQuery
      ( Tmpl.listArchiveFilteredSQL
          schemaName
          tableName
          (Tmpl.buildWhereClause Tmpl.ArchiveTable filters)
          (Tmpl.buildArchiveOrderBy mSortBy mSortDir)
          (fromIntegral limit)
          (fromIntegral offset)
      )

-- | List filtered archived jobs, most recent first.
listArchiveFiltered
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> [Tmpl.JobFilter]
  -- ^ Composable filters
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [Archive.ArchiveJob (Stored payload)]
listArchiveFiltered schemaName tableName filters =
  listArchiveFilteredOrdered schemaName tableName filters Nothing Nothing

-- | List archived jobs (most recent first).
listArchiveJobs
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int
  -> Int
  -> m [Archive.ArchiveJob (Stored payload)]
listArchiveJobs schemaName tableName = listArchiveFiltered schemaName tableName []

-- | Fetch a single archived job by its original job id.
getArchiveJobById
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -> m (Maybe (Archive.ArchiveJob (Stored payload)))
getArchiveJobById schemaName tableName jobId =
  listToMaybe
    <$> listArchiveFiltered schemaName tableName [Tmpl.FilterJobId jobId] 1 0

-- | Delete one archived job by its archive primary key. Returns rows deleted.
deleteArchiveJob :: (MonadArbiter m) => SchemaName -> TableName -> Int64 -> m Int64
deleteArchiveJob schemaName tableName archiveId = deleteArchiveJobsBatch schemaName tableName [archiveId]

-- | Delete archived jobs by archive primary key. Returns rows deleted.
deleteArchiveJobsBatch :: (MonadArbiter m) => SchemaName -> TableName -> [Int64] -> m Int64
deleteArchiveJobsBatch _ _ [] = pure 0
deleteArchiveJobsBatch schemaName tableName archiveIds =
  MA.executeStatement (Tmpl.deleteArchiveJobsBatchSQL schemaName tableName archiveIds)

-- | Re-enqueue an archived job as a fresh standalone job, keeping the archive
-- row. Returns the new job, or @Nothing@ when the archive row no longer exists.
reEnqueueFromArchive
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName -> TableName -> Int64 -> m (Maybe (JobRead (Stored payload)))
reEnqueueFromArchive schemaName tableName archiveId = reEnqueueFromArchiveEditing schemaName tableName archiveId Nothing

-- | 'reEnqueueFromArchive' with an optional replacement payload. The columns the
-- payload derives are derived again from it. The archive row keeps its payload.
-- 'Nothing' re-enqueues the stored payload.
reEnqueueFromArchiveWithPayload
  :: forall m payload
   . (JobPayload payload, MonadArbiter m)
  => SchemaName -> TableName -> Int64 -> Maybe payload -> m (Maybe (JobRead (Stored payload)))
reEnqueueFromArchiveWithPayload schemaName tableName archiveId =
  reEnqueueFromArchiveEditing schemaName tableName archiveId . fmap payloadEdit

reEnqueueFromArchiveEditing
  :: (MonadArbiter m)
  => SchemaName -> TableName -> Int64 -> Maybe RowEdit -> m (Maybe (JobRead (Stored payload)))
reEnqueueFromArchiveEditing schemaName tableName archiveId edit =
  withDbTransaction $ MA.queryMaybe (Tmpl.reEnqueueFromArchiveSQL schemaName tableName archiveId edit)

-- | Store a completed root job's result on its archive row. No-ops when the job
-- was not archived. Returns rows updated.
updateArchiveResult
  :: (MonadArbiter m) => SchemaName -> TableName -> Int64 -> Value -> m Int64
updateArchiveResult schemaName tableName jobId result =
  MA.executeStatement
    (Tmpl.updateArchiveResultSQL schemaName tableName jobId result)

-- | 'updateArchiveResult' for several @(job id, result)@ pairs in one statement.
updateArchiveResultsBatch
  :: (MonadArbiter m) => SchemaName -> TableName -> [(Int64, Value)] -> m Int64
updateArchiveResultsBatch _ _ [] = pure 0
updateArchiveResultsBatch schemaName tableName pairs =
  MA.executeStatement
    (uncurry (Tmpl.updateArchiveResultsBatchSQL schemaName tableName) (unzip pairs))

-- | List archived jobs in a group, most recent first.
listArchiveJobsByGroup
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Text
  -> Int
  -> Int
  -> m [Archive.ArchiveJob (Stored payload)]
listArchiveJobsByGroup schemaName tableName key =
  listArchiveFiltered schemaName tableName [Tmpl.FilterGroupKey key]

-- | Count archived jobs with composable filters.
countArchiveFiltered
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> [Tmpl.JobFilter]
  -> m Int64
countArchiveFiltered schemaName tableName filters =
  queryOne
    "countArchiveFiltered"
    (Tmpl.countArchiveFilteredSQL schemaName tableName (Tmpl.buildWhereClause Tmpl.ArchiveTable filters))

toArchiveRow :: (Int64, UTCTime, JobRead (Stored payload), Maybe Value) -> Archive.ArchiveJob (Stored payload)
toArchiveRow (aId, aCompletedAt, snapshot, aResult) =
  Archive.ArchiveJob
    { Archive.archivePrimaryKey = aId
    , Archive.completedAt = aCompletedAt
    , Archive.jobSnapshot = snapshot
    , Archive.archivedResult = aResult
    }

-- | Purge one batch of expired archived jobs per given queue. Each row uses its
-- @archive_expires_at@ value. Returns the rows purged and the queues that failed,
-- with their errors.
purgeArchives
  :: (MonadArbiter m)
  => SchemaName -> [TableName] -> m (Int64, [(Text, Text)])
purgeArchives =
  sweepQueues $ \schemaName queue ->
    withDbTransaction (MA.executeStatement (Tmpl.purgeArchiveSQL schemaName queue archivePurgeBatch))

-- | Per-queue cap on archived jobs purged in one reaper pass.
archivePurgeBatch :: Int
archivePurgeBatch = 10000

-- | List filtered jobs under an explicit sort spec. @Nothing@ for both sort arguments
-- orders by @id DESC@.
listJobsFilteredOrdered
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> [Tmpl.JobFilter]
  -- ^ Composable filters
  -> Maybe Tmpl.JobSortColumn
  -- ^ Sort column (defaults to 'Arbiter.Core.Sql.Jobs.JsId')
  -> Maybe Tmpl.SortDir
  -- ^ Sort direction (defaults to 'Arbiter.Core.Sql.Jobs.SortDesc')
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [JobRead (Stored payload)]
listJobsFilteredOrdered schemaName tableName filters mSortBy mSortDir limit offset
  | any isStatusFilter filters =
      map fst <$> listJobsWithStatus schemaName tableName filters mSortBy mSortDir limit offset
  | otherwise =
      MA.executeQuery $
        Tmpl.listJobsFilteredSQL
          schemaName
          tableName
          (Tmpl.buildWhereClause Tmpl.MainTable filters)
          (Tmpl.buildJobsOrderBy mSortBy mSortDir)
          (fromIntegral limit)
          (fromIntegral offset)

isStatusFilter :: Tmpl.JobFilter -> Bool
isStatusFilter (Tmpl.FilterStatus _) = True
isStatusFilter _ = False

-- | Decode a job row and its derived @status@ column. Validate the status after
-- the backend codec runs. An unknown SQL value causes a parsing failure.
jobRowWithStatusCodec :: TableName -> RowCodec (JobRead (Stored payload), Text)
jobRowWithStatusCodec tableName =
  (,) <$> jobRowCodec tableName <*> col "status" CText

-- | 'listJobsFilteredOrdered' that also returns each job's derived status.
listJobsWithStatus
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> [Tmpl.JobFilter]
  -> Maybe Tmpl.JobSortColumn
  -> Maybe Tmpl.SortDir
  -> Int
  -> Int
  -> m [(JobRead (Stored payload), JobStatus)]
listJobsWithStatus schemaName tableName filters mSortBy mSortDir limit offset = do
  let orderBy = Tmpl.buildJobsOrderBy mSortBy mSortDir
      query =
        Tmpl.listJobsWithStatusSQL
          schemaName
          tableName
          (Tmpl.buildWhereClause Tmpl.MainTable filters)
          orderBy
          (fromIntegral limit)
          (fromIntegral offset)
  rows <- MA.executeQuery (Q.rows (jobRowWithStatusCodec tableName) query)
  traverse decodeJobStatusRow rows

-- | Strictly validate the SQL-derived status.
decodeJobStatusRow
  :: (MonadArbiter m)
  => (JobRead (Stored payload), Text)
  -> m (JobRead (Stored payload), JobStatus)
decodeJobStatusRow (job, rawStatus) = (,) job <$> orThrowParsing (jobStatusFromText rawStatus)

-- | List filtered jobs, newest first.
listJobsFiltered
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> [Tmpl.JobFilter]
  -- ^ Composable filters
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [JobRead (Stored payload)]
listJobsFiltered schemaName tableName filters =
  listJobsFilteredOrdered schemaName tableName filters Nothing Nothing

-- | Count jobs with composable filters.
countJobsFiltered
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> [Tmpl.JobFilter]
  -- ^ Composable filters
  -> m Int64
countJobsFiltered schemaName tableName filters =
  queryOne
    "countJobsFiltered"
    (Tmpl.countJobsFilteredSQL schemaName tableName (Tmpl.buildWhereClause Tmpl.MainTable filters))

-- | List filtered DLQ jobs under an explicit sort spec. @Nothing@ for both sort
-- arguments orders by @failed_at DESC@.
listDLQFilteredOrdered
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> [Tmpl.JobFilter]
  -- ^ Composable filters
  -> Maybe Tmpl.DLQSortColumn
  -- ^ Sort column (defaults to 'Arbiter.Core.Sql.Jobs.DlqFailedAt')
  -> Maybe Tmpl.SortDir
  -- ^ Sort direction (defaults to 'Arbiter.Core.Sql.Jobs.SortDesc')
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [DLQ.DLQJob (Stored payload)]
listDLQFilteredOrdered schemaName tableName filters mSortBy mSortDir limit offset =
  map toDLQRow
    <$> MA.executeQuery
      ( Tmpl.listDLQFilteredSQL
          schemaName
          tableName
          (Tmpl.buildWhereClause Tmpl.DLQTable filters)
          (Tmpl.buildDLQOrderBy mSortBy mSortDir)
          (fromIntegral limit)
          (fromIntegral offset)
      )

-- | List filtered DLQ jobs, most recently failed first.
listDLQFiltered
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> [Tmpl.JobFilter]
  -- ^ Composable filters
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [DLQ.DLQJob (Stored payload)]
listDLQFiltered schemaName tableName filters =
  listDLQFilteredOrdered schemaName tableName filters Nothing Nothing

-- | Count DLQ jobs with composable filters.
countDLQFiltered
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> [Tmpl.JobFilter]
  -- ^ Composable filters
  -> m Int64
countDLQFiltered schemaName tableName filters =
  queryOne
    "countDLQFiltered"
    (Tmpl.countDLQFilteredSQL schemaName tableName (Tmpl.buildWhereClause Tmpl.DLQTable filters))

toDLQRow :: (Int64, UTCTime, JobRead (Stored payload)) -> DLQ.DLQJob (Stored payload)
toDLQRow (dlqId, dlqFailedAt, jobSnapshot) =
  DLQ.DLQJob
    { DLQ.dlqPrimaryKey = dlqId
    , DLQ.failedAt = dlqFailedAt
    , DLQ.jobSnapshot = jobSnapshot
    }

-- | List jobs, newest first.
listJobs
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [JobRead (Stored payload)]
listJobs schemaName tableName = listJobsFiltered schemaName tableName []

-- | Fetch a job by id.
getJobById
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ Job id
  -> m (Maybe (JobRead (Stored payload)))
getJobById schemaName tableName jobId =
  MA.queryMaybe (Tmpl.getJobByIdSQL schemaName tableName jobId)

-- | 'getJobById' that also returns the job's derived status.
getJobByIdWithStatus
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -> m (Maybe (JobRead (Stored payload), JobStatus))
getJobByIdWithStatus schemaName tableName jobId = do
  row <-
    MA.queryMaybe (Q.rows (jobRowWithStatusCodec tableName) (Tmpl.getJobByIdWithStatusSQL schemaName tableName jobId))
  traverse decodeJobStatusRow row

-- | Get a single job by its dedup key.
getJobByDedupKey
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Text
  -> m (Maybe (JobRead (Stored payload)))
getJobByDedupKey schemaName tableName key =
  MA.queryMaybe (Tmpl.getJobByDedupKeySQL schemaName tableName key)

-- | A page of a group's jobs, newest first.
listJobsByGroup
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Text
  -- ^ Group key
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [JobRead (Stored payload)]
listJobsByGroup schemaName tableName key =
  listJobsFiltered schemaName tableName [Tmpl.FilterGroupKey key]

-- | Whether a job with the given id exists in the table, without decoding it.
jobExists :: (MonadArbiter m) => SchemaName -> TableName -> Int64 -> m Bool
jobExists schemaName tableName jobId =
  MA.queryAny (Tmpl.jobExistsSQL schemaName tableName jobId)

-- | Delete a job by id. Returns 0 for a job with children, which 'cancelJobCascade'
-- takes. A deleted child with no siblings left resumes its parent for a
-- completion round.
cancelJob
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ Job id
  -> m Int64
cancelJob schemaName tableName jobId = withDbTransaction $ do
  void $ lockParentAndSelf schemaName tableName jobId
  countOr0 (Tmpl.cancelJobSQL schemaName tableName jobId)

-- | 'cancelJob' over several ids in one transaction. A job with children is skipped.
-- The last sibling cancelled finds the parent childless and resumes it. Locks the union
-- of parents and rows first. Returns the number deleted.
cancelJobsBatch
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> [Int64]
  -- ^ Job ids
  -> m Int64
cancelJobsBatch _ _ [] = pure 0
cancelJobsBatch schemaName tableName jobIds =
  withDbTransaction $ do
    let ids = Set.toList (Set.fromList jobIds)
    held <- lockParentsAndTrees schemaName tableName ids
    sum <$> traverse (countOr0 . Tmpl.cancelJobSQL schemaName tableName) (filter (treeLocked held) ids)

-- | Make a delayed or retrying job immediately visible. Refuses an in-flight or suspended job.
promoteJob
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ Job id
  -> m Int64
  -- ^ Number of rows updated
promoteJob schemaName tableName jobId =
  MA.executeStatement
    (Tmpl.promoteJobSQL schemaName tableName jobId)

-- | Set when a job next becomes visible. Refuses an in-flight, suspended,
-- force-cancel-flagged or exhausted job.
rescheduleJob
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ Job id
  -> UTCTime
  -- ^ When the job becomes visible
  -> m Int64
  -- ^ Number of rows updated
rescheduleJob schemaName tableName jobId runAt =
  MA.executeStatement
    (Tmpl.rescheduleJobSQL schemaName tableName jobId runAt)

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
      [ "queue" .= overviewQueue overview
      , "stats" .= overviewStats overview
      , "paused" .= overviewQueuePaused overview
      , "workersLive" .= overviewWorkersLive overview
      , "workersPaused" .= overviewWorkersPaused overview
      ]

instance FromJSON QueueOverview where
  parseJSON = withObject "QueueOverview" $ \obj ->
    QueueOverview
      <$> obj .: "queue"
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

-- | Count every job in a table.
countJobs
  :: (MonadArbiter m)
  => SchemaName -> TableName -> m Int64
countJobs schemaName tableName = countJobsFiltered schemaName tableName []

-- | Count a group's jobs.
countJobsByGroup
  :: (MonadArbiter m)
  => SchemaName -> TableName -> Text -> m Int64
countJobsByGroup schemaName tableName key =
  countJobsFiltered schemaName tableName [Tmpl.FilterGroupKey key]

-- | Count a queue's DLQ jobs.
countDLQJobs
  :: (MonadArbiter m)
  => SchemaName -> TableName -> m Int64
countDLQJobs schemaName tableName = countDLQFiltered schemaName tableName []

-- | List jobs filtered by @parent_id@ with pagination.
listJobsByParent
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ Parent id
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [JobRead (Stored payload)]
listJobsByParent schemaName tableName pid =
  listJobsFiltered schemaName tableName [Tmpl.FilterParentId pid]

-- | Count jobs matching a @parent_id@.
countJobsByParent
  :: (MonadArbiter m)
  => SchemaName -> TableName -> Int64 -> m Int64
countJobsByParent schemaName tableName pid =
  countJobsFiltered schemaName tableName [Tmpl.FilterParentId pid]

-- | Child counts as @(total, suspended)@ per parent id, over a batch. Parents with none
-- are absent.
countChildrenBatch
  :: (MonadArbiter m)
  => SchemaName -> TableName -> [Int64] -> m (Map Int64 (Int64, Int64))
countChildrenBatch _ _ [] = pure Map.empty
countChildrenBatch schemaName tableName ids =
  Map.fromList <$> MA.executeQuery (Q.rows parentCountCodec (Tmpl.countChildrenBatchSQL schemaName tableName ids))

-- | DLQ child counts per parent id, over a batch. Parents with none are absent.
countDLQChildrenBatch
  :: (MonadArbiter m)
  => SchemaName -> TableName -> [Int64] -> m (Map Int64 Int64)
countDLQChildrenBatch _ _ [] = pure Map.empty
countDLQChildrenBatch schemaName tableName ids =
  Map.fromList <$> MA.executeQuery (Tmpl.countDLQChildrenBatchSQL schemaName tableName ids)

-- | Suspend every unsuspended visible job in a parent's subtree, voiding lapsed claims.
-- Jobs with a future visibility (delayed, backoff, throttled, leased) are skipped.
-- Returns the number suspended.
pauseChildren
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ Parent job id
  -> m Int64
pauseChildren schemaName tableName parentJobId =
  MA.executeStatement
    (Tmpl.pauseChildrenSQL schemaName tableName parentJobId)

-- | Resume the suspended jobs in a parent's subtree. A finalizer with children still in
-- the queue stays suspended. Returns the number resumed.
resumeChildren
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ Parent job id
  -> m Int64
resumeChildren schemaName tableName parentJobId =
  MA.executeStatement
    (Tmpl.resumeChildrenSQL schemaName tableName parentJobId)

-- | Delete a job and every descendant under it, resuming the parent of a root that is
-- itself a child. Returns the ids deleted.
cancelJobCascade
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ Root job id
  -> m [Int64]
cancelJobCascade schemaName tableName =
  cascadeDeleteJob [] (not . null) (MA.executeQuery . Tmpl.cancelJobCascadeSQL schemaName tableName) schemaName tableName

-- | Transactional wrapper for cascade-delete SQL. Reads the root's parent, runs the
-- supplied delete, and wakes the parent for a completion round when the delete changed
-- anything. A root gone before its lock gives @none@.
cascadeDeleteJob
  :: (MonadArbiter m)
  => a
  -- ^ The result for a root gone before its lock.
  -> (a -> Bool)
  -- ^ Whether the delete changed anything.
  -> (Int64 -> m a)
  -> SchemaName
  -> TableName
  -> Int64
  -> m a
cascadeDeleteJob none deletedAny delete schemaName tableName jobId = withDbTransaction $ do
  rootParentId <- lockParentAndSelf schemaName tableName jobId
  held <- lockJobTrees schemaName tableName [jobId]
  if treeLocked held jobId
    then do
      deleted <- delete jobId
      when (deletedAny deleted)
        $ for_ rootParentId
        $ tryResumeParent held schemaName tableName
      pure deleted
    else pure none

-- | Delete a whole job tree, named by any node in it. Walks up to the root, then deletes
-- from there down. The root has no parent to resume. The caller holds
-- 'lockJobAncestors' and 'lockJobTreesFromRoot'. Returns the ids deleted.
cancelJobTree
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ Any job id in the tree
  -> m [Int64]
cancelJobTree schemaName tableName jobId =
  MA.executeQuery (Tmpl.cancelJobTreeSQL schemaName tableName jobId)

-- | Cascade-cancel a job subtree. Flags still-live claimed jobs, deletes the rest,
-- and NOTIFYs the queue's cancel channel for every claimed job affected. Returns the
-- number flagged or deleted.
forceCancelJob
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ Root job id
  -> m Int64
forceCancelJob schemaName tableName =
  cascadeDeleteJob 0 (> 0) (countOr0 . Tmpl.forceCancelJobSQL schemaName tableName) schemaName tableName

-- | 'forceCancelJob' on each job in a group when it starts, each tree in its own
-- transaction. Returns the number flagged or deleted.
forceCancelGroup
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Text
  -- ^ Group key
  -> m Int64
forceCancelGroup schemaName tableName key =
  MA.executeQuery (Tmpl.groupJobIdsSQL schemaName tableName key)
    >>= fmap sum . traverse (forceCancelJob schemaName tableName)

-- | Which force-cancel-flagged jobs 'deleteCancelledJobs' deletes.
data CancelledScope payload
  = -- | Jobs that have no live lease. The reaper uses this scope.
    LapsedOnly [Int64]
  | -- | Jobs that this worker holds, as its claim returned them. Do not use a row from
    -- a later read of a flagged job.
    HeldBy UUID [JobRead payload]

-- | Delete the force-cancel-flagged jobs in @scope@ and resume the parents that have
-- no children after the delete. Returns the deleted ids.
deleteCancelledJobs
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> CancelledScope payload
  -> m [Int64]
deleteCancelledJobs schemaName tableName scope
  | null jobIds = pure []
  | otherwise = withDbTransaction $ do
      held <- lockParentsAndTrees schemaName tableName jobIds
      deleteJobsResumingParents held schemaName tableName (deleteSql (treeLocked held))
  where
    (jobIds, deleteSql) = case scope of
      LapsedOnly ids -> (ids, \locked -> Tmpl.deleteLapsedCancelledJobsSQL schemaName tableName (filter locked ids))
      HeldBy owner jobs ->
        ( map primaryKey jobs
        , \locked ->
            Tmpl.deleteHeldCancelledJobsSQL
              schemaName
              tableName
              owner
              [(primaryKey job, claimSeq job) | job <- jobs, locked (primaryKey job)]
        )

-- | Suspend a job, making it unclaimable, and void a lapsed claim. Refuses an in-flight job.
suspendJob
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ Job id
  -> m Int64
suspendJob schemaName tableName jobId =
  MA.executeStatement
    (Tmpl.suspendJobSQL schemaName tableName jobId)

-- | Resume a suspended job. Refuses a finalizer with children still in the main queue.
resumeJob
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ Job id
  -> m Int64
resumeJob schemaName tableName jobId =
  MA.executeStatement
    (Tmpl.resumeJobSQL schemaName tableName jobId)

-- | Where a queue's next groups pass resumes. The summary window and the emptied scan
-- walk the key space independently.
data GroupsCursor = GroupsCursor
  { groupsWindowFrom :: Maybe Text
  -- ^ The last key the summary window reached. 'Nothing' starts at the first key.
  , groupsEmptiedFrom :: Maybe Text
  -- ^ The last key the emptied scan reached. 'Nothing' starts at the first key.
  }
  deriving stock (Eq, Show)

instance ToJSON GroupsCursor where
  toJSON GroupsCursor {groupsWindowFrom = window, groupsEmptiedFrom = emptied} =
    object (catMaybes [("window" .=) <$> window, ("emptied" .=) <$> emptied])

instance FromJSON GroupsCursor where
  parseJSON = withObject "GroupsCursor" $ \obj ->
    GroupsCursor <$> obj .:? "window" <*> obj .:? "emptied"

-- | What one queue's groups pass did: the rows it rewrote, what its missing-summary
-- repair threw, and where the next pass resumes.
data GroupsPass = GroupsPass
  { passRewritten :: Int64
  -- ^ Summary rows the pass rewrote.
  , passRepairError :: Maybe Text
  -- ^ What the missing-summary repair threw.
  , passResume :: Maybe GroupsCursor
  -- ^ Where the next pass resumes. 'Nothing' once both walks have wrapped.
  }

-- | 'Nothing' once both walks have wrapped. The queue starts over at its first key.
resumeCursor :: Maybe Text -> Maybe Text -> Maybe GroupsCursor
resumeCursor Nothing Nothing = Nothing
resumeCursor window emptied = Just GroupsCursor {groupsWindowFrom = window, groupsEmptiedFrom = emptied}

-- | Recompute the groups table from the main queue, over one bounded batch of rows past
-- the resume cursor. Locks the window's groups rows and the emptied ones (FOR UPDATE SKIP LOCKED),
-- then rewrites them, which deletes the emptied. The rewrite and the missing-summary
-- repair each run in their own transaction, or a savepoint inside the caller's. The
-- caller owns any cross-pool coordination (see 'runGatedState' and 'refreshAllGroups').
refreshGroupsForQueue
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int
  -- ^ Rows this pass covers.
  -> Maybe GroupsCursor
  -- ^ Resume past these keys, or start at the first.
  -> m GroupsPass
refreshGroupsForQueue schemaName tableName batch resume = do
  (rewritten, windowEnd, nextEmptied) <- withDbTransaction $ do
    window <- MA.executeQuery (Tmpl.groupsWindowSQL schemaName tableName batch cursor)
    emptied <- MA.executeQuery (Tmpl.emptiedWindowSQL schemaName tableName batch emptiedCursor)
    let upper = lastRow window
    locked <- MA.executeQuery (Tmpl.lockGroupsSQL schemaName tableName cursor upper emptied)
    rewrittenCount <-
      if null locked
        then pure 0
        else sum <$> MA.executeQuery (Tmpl.refreshGroupsSQL schemaName tableName locked)
    -- A short emptied batch reached the last emptied key.
    pure (rewrittenCount, upper, if length emptied < batch then Nothing else lastRow emptied)
  repair <-
    tryAny . withDbTransaction $
      MA.executeQuery (Tmpl.insertMissingGroupsSQL schemaName tableName batch cursor windowEnd)
  let repaired = fromRight [] repair
      -- A filled repair batch left keys behind.
      nextWindow = if length repaired >= batch then lastRow (map fst repaired) else windowEnd
  pure
    GroupsPass
      { passRewritten = rewritten + fromIntegral (length (filter snd repaired))
      , passRepairError = either (Just . displayEx) (const Nothing) repair
      , passResume = resumeCursor nextWindow nextEmptied
      }
  where
    cursor = resume >>= groupsWindowFrom
    emptiedCursor = resume >>= groupsEmptiedFrom

-- | The last row, in the order the database returned it.
lastRow :: [a] -> Maybe a
lastRow = fmap snd . unsnoc

-- | Groups rows one refresh transaction recomputes, split across the queues sharing
-- it.
groupsRefreshBatch :: Int
groupsRefreshBatch = 20000

-- | Schema-wide groups refresh over one bounded pass. Under 'runGatedState', one worker
-- pool runs it per interval and every worker pool resumes from the same cursors. Each
-- queue's rewrite and repair run in their own savepoints. One queue's failure leaves
-- the rest. Its row locks stand until the caller's transaction ends. Returns the rows
-- rewritten, the queues that failed or whose repair failed with their errors, and where
-- each queue resumes.
refreshAllGroups
  :: (MonadArbiter m)
  => SchemaName
  -> [TableName]
  -> Map TableName GroupsCursor
  -- ^ Where the previous pass left off, per queue.
  -> m ((Int64, [(Text, Text)]), Map TableName GroupsCursor)
refreshAllGroups schemaName queues cursors = do
  (refreshed, failed) <- sweepEachQueue one schemaName queues
  let rewritten = sum [passRewritten pass | (_, pass) <- refreshed]
      unrepaired = [(tbl, err) | (tbl, pass) <- refreshed, Just err <- [passRepairError pass]]
      resumed = foldl' (\acc (tbl, pass) -> Map.alter (const (passResume pass)) tbl acc) cursors refreshed
  pure ((rewritten, failed <> unrepaired), resumed)
  where
    perQueue = max 1 (groupsRefreshBatch `div` max 1 (length queues))
    one schema tbl = refreshGroupsForQueue schema tbl perQueue (Map.lookup tbl cursors)

-- | Run 'refreshGroupsForQueue' on each queue at the full batch size until it scans the
-- queue's complete groups table.
refreshAllGroupsFully
  :: (MonadArbiter m)
  => SchemaName
  -> [TableName]
  -> m (Int64, [(Text, Text)])
refreshAllGroupsFully schemaName queues = do
  (walked, failed) <- sweepEachQueue walk schemaName queues
  let unrepaired = [(tbl, err) | (tbl, (_, Just err)) <- walked]
  pure (sum [count | (_, (count, _)) <- walked], failed <> unrepaired)
  where
    walk schema tbl = go 0 Nothing Nothing
      where
        go acc repairError cursor = do
          pass <- refreshGroupsForQueue schema tbl groupsRefreshBatch cursor
          let total = acc + passRewritten pass
              errorYet = repairError <|> passRepairError pass
          maybe (pure (total, errorYet)) (go total errorYet . Just) (passResume pass)

-- | Run a per-queue sweep over every queue, returning what each one swept and the
-- queues whose sweep threw, with what they threw.
sweepEachQueue
  :: (MonadUnliftIO m)
  => (SchemaName -> TableName -> m a)
  -> SchemaName
  -> [TableName]
  -> m ([(TableName, a)], [(Text, Text)])
sweepEachQueue sweepOne schemaName queues = do
  (failures, swept) <- partitionEithers <$> traverse run queues
  pure (swept, failures)
  where
    run queue = bimap ((queue,) . displayEx) (queue,) <$> tryAny (sweepOne schemaName queue)

-- | 'sweepEachQueue' for a sweep reporting the rows it touched, totalled.
sweepQueues
  :: (MonadUnliftIO m)
  => (SchemaName -> TableName -> m Int64)
  -> SchemaName
  -> [TableName]
  -> m (Int64, [(Text, Text)])
sweepQueues sweepOne schemaName queues =
  first (sum . map snd) <$> sweepEachQueue sweepOne schemaName queues

-- | Sweep exhausted jobs across the given queues. Returns the total moved and the
-- queues whose sweep failed, with their errors.
sweepExhaustedJobs
  :: (MonadArbiter m)
  => SchemaName
  -> [TableName]
  -> m (Int64, [(Text, Text)])
sweepExhaustedJobs = sweepQueues sweepExhaustedForQueue

-- | Move each exhausted job to the DLQ via the tree-aware 'moveTreeToDLQFields'. One
-- transaction for the pass, taking every parent and every tree the moves will touch
-- up front. Counts every row moved, the descendants a rollup takes with it included.
sweepExhaustedForQueue
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> m Int64
sweepExhaustedForQueue schemaName tableName = withDbTransaction $ do
  exhausted <- MA.executeQuery (Tmpl.selectExhaustedJobsSQL schemaName tableName exhaustedSweepBatch)
  held <- lockJobsParentsAndTrees schemaName tableName [(jobId, mParentId) | (jobId, _, mParentId) <- exhausted]
  sum <$> traverse (moveOne held) exhausted
  where
    moveOne held (jobId, cseq, mParentId) =
      fromRight 0
        <$> tryAny
          ( uncurry (+)
              <$> moveTreeToDLQFields
                (LocksHeld held)
                Tmpl.MoveIfExhausted
                schemaName
                tableName
                sweepError
                DLQMoveTarget {moveJobId = jobId, moveClaimSeq = cseq, moveParentId = mParentId}
          )
    sweepError = "max attempts exceeded (reaper sweep)"

-- | Per-queue cap on jobs swept to the DLQ in one reaper pass.
exhaustedSweepBatch :: Int
exhaustedSweepBatch = 1000

-- | Sweep force-cancel-flagged jobs whose lease has lapsed across the given queues.
-- A job under a live lease is left for its holder's cancel handler. Returns the
-- total deleted and the queues whose sweep failed, with their errors.
sweepCancelledJobs
  :: (MonadArbiter m)
  => SchemaName
  -> [TableName]
  -> m (Int64, [(Text, Text)])
sweepCancelledJobs = sweepQueues sweepCancelledForQueue

-- | Delete one queue's lease-lapsed flagged jobs, resuming any parents left
-- childless. 'deleteCancelledJobs' runs in its own transaction and re-checks
-- the lease under the row lock.
sweepCancelledForQueue
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> m Int64
sweepCancelledForQueue schemaName tableName = do
  ids <- MA.executeQuery (Tmpl.selectCancelledReapableJobsSQL schemaName tableName cancelledSweepBatch)
  fromIntegral . length <$> deleteCancelledJobs schemaName tableName (LapsedOnly ids)

-- | Per-queue cap on flagged jobs reaped in one pass.
cancelledSweepBatch :: Int
cancelledSweepBatch = 1000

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
  -> Text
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
  MA.executeQuery (Tmpl.listCronSchedulesSQL schemaName mQueue)

-- | Get a single cron schedule by name.
getCronScheduleByName
  :: (MonadArbiter m)
  => SchemaName
  -> Text
  -- ^ Schedule name
  -> m (Maybe CronScheduleRow)
getCronScheduleByName schemaName scheduleName =
  MA.queryMaybe (Tmpl.getCronScheduleByNameSQL schemaName scheduleName)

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

-- | Delete the named cron schedules that belong to a queue. A schedule of that name
-- on another queue stays. Returns rows affected.
retireCronSchedules
  :: (MonadArbiter m)
  => SchemaName
  -> Text
  -- ^ Queue name
  -> [Text]
  -- ^ Schedule names
  -> m Int64
retireCronSchedules _ _ [] = pure 0
retireCronSchedules schemaName queueName names =
  MA.executeStatement (Tmpl.retireCronSchedulesSQL schemaName queueName names)

-- | Advance @last_checked_at@ to the supplied watermark for the given cron
-- schedule names. The watermark is the minute boundary the scheduler finished
-- evaluating. The column never moves back.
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
  MA.queryMaybe (Tmpl.claimCronRunSQL schemaName scheduleName)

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

-- | Insert an @arbiter_queues@ row with defaults when absent.
ensureQueue
  :: (MonadArbiter m)
  => SchemaName
  -> Text
  -- ^ Queue name
  -> m Int64
ensureQueue schemaName queue =
  MA.executeStatement
    (Tmpl.ensureQueueSQL schemaName queue)

-- | Set the queue's @paused@ flag, creating the row if missing, and notify its workers.
setQueuePaused
  :: (MonadArbiter m)
  => SchemaName
  -> Text
  -- ^ Queue name
  -> Bool
  -> m Int64
setQueuePaused schemaName queue paused =
  countOr0 (Tmpl.setQueuePausedSQL schemaName queue paused)

-- | Set the age in seconds at which the reaper purges the queue's DLQ jobs, creating
-- the row if missing. 'Nothing' keeps them. A retention that rounds up to zero or
-- below fails the column's check constraint.
setQueueDLQRetention
  :: (MonadArbiter m)
  => SchemaName
  -> Text
  -- ^ Queue name
  -> Maybe NominalDiffTime
  -> m ()
setQueueDLQRetention schemaName queue retention =
  void (MA.executeStatement (Tmpl.setQueueDLQRetentionSQL schemaName queue (ceiling <$> retention)))

-- | The given queues and every queue migrated into the schema, keeping those whose
-- tables exist, in name order. Maintenance covers this set, whatever registry the
-- caller holds. A dropped queue still in the registry drops out.
schemaQueues
  :: (MonadArbiter m)
  => SchemaName
  -> [TableName]
  -> m [TableName]
schemaQueues schemaName queues =
  Set.toAscList . Set.fromList <$> MA.executeQuery (Tmpl.existingQueuesSQL schemaName queues)

-- | Get the @arbiter_queues@ row for a single queue. 'Nothing' when absent.
getQueue
  :: (MonadArbiter m)
  => SchemaName
  -> Text
  -- ^ Queue name
  -> m (Maybe QueueRow)
getQueue schemaName queue =
  MA.queryMaybe (Tmpl.getQueueSQL schemaName queue)

-- | List all @arbiter_queues@ rows, ordered by queue name.
listQueues
  :: (MonadArbiter m)
  => SchemaName
  -> m [QueueRow]
listQueues schemaName =
  MA.executeQuery (Tmpl.listQueuesSQL schemaName)
