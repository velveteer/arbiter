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
  , encodeChildResults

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
  , Claimed (..)
  , seedUnseededKeys

    -- * Row decoding
  , decodeRow
  , typedRow
  , typedArchiveRow

    -- * Rate-limit operations
  , addRateLimitTokens
  , seedRateLimitBucket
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

    -- * Ack, release and visibility
  , ackJob
  , ackJobStoring
  , statementsAck
  , AckStatements
  , ackJobWith
  , ackJobsBatchWith
  , ackJobsBatch
  , ackJobsBatchStoring
  , storeAckedResult
  , storeAckedResults
  , archivesOnAck
  , setVisibilityTimeout
  , setVisibilityTimeoutBatch
  , VisibilityUpdateInfo (..)
  , updateJobForRetry
  , releaseJob
  , releaseJobsBatch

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
  , purgeDedupWindows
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

import Arbiter.Core.Operations.Ack
import Arbiter.Core.Operations.Archive
import Arbiter.Core.Operations.Claim
import Arbiter.Core.Operations.Concurrency
import Arbiter.Core.Operations.Cron
import Arbiter.Core.Operations.DLQ
import Arbiter.Core.Operations.DedupWindows (purgeDedupWindows)
import Arbiter.Core.Operations.Gates
import Arbiter.Core.Operations.Groups
import Arbiter.Core.Operations.Insert
import Arbiter.Core.Operations.Jobs
import Arbiter.Core.Operations.Lifecycle
import Arbiter.Core.Operations.Queues
import Arbiter.Core.Operations.RateLimit
import Arbiter.Core.Operations.Reaper
import Arbiter.Core.Operations.Results
import Arbiter.Core.Operations.Rows
import Arbiter.Core.Operations.Stats
import Arbiter.Core.Operations.Tree
import Arbiter.Core.Operations.Visibility
import Arbiter.Core.Operations.Workers
import Arbiter.Core.Sql.Jobs qualified as Tmpl
import Arbiter.Core.Sql.Tree qualified as Tmpl
