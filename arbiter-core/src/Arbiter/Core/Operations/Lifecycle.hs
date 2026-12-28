-- | Cancel, promote, reschedule, suspend and resume.
module Arbiter.Core.Operations.Lifecycle
  ( cancelJob
  , cancelJobsBatch
  , promoteJob
  , rescheduleJob
  , pauseChildren
  , resumeChildren
  , cancelJobCascade
  , cancelJobTree
  , forceCancelJob
  , forceCancelGroup
  , CancelledScope (..)
  , deleteCancelledJobs
  , suspendJob
  , resumeJob
  ) where

import Control.Monad (void, when)
import Data.Foldable (for_)
import Data.Int (Int64)
import Data.Set qualified as Set
import Data.Text (Text)
import Data.Time (UTCTime)
import Data.UUID.Types (UUID)

import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.Job.Types (JobId (..), JobRead, claimSeq, primaryKey)
import Arbiter.Core.MonadArbiter (MonadArbiter, countOr0, withDbTransaction)
import Arbiter.Core.MonadArbiter qualified as MA
import Arbiter.Core.Operations.Tree
  ( deleteJobsResumingParents
  , lockJobParents
  , lockJobTrees
  , lockParentAndSelf
  , lockParentsAndTrees
  , treeLocked
  , tryResumeParent
  )
import Arbiter.Core.Sql.Jobs qualified as Tmpl
import Arbiter.Core.Sql.Lifecycle qualified as Tmpl
import Arbiter.Core.Sql.Tree qualified as Tmpl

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
resumeChildren schemaName tableName parentJobId = withDbTransaction $ do
  -- A restore or a spawn anywhere under the parent takes this lock too.
  lockJobParents schemaName tableName [Just parentJobId]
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
        ( map (unJobId . primaryKey) jobs
        , \locked ->
            Tmpl.deleteHeldCancelledJobsSQL
              schemaName
              tableName
              owner
              [(unJobId (primaryKey job), claimSeq job) | job <- jobs, locked (unJobId (primaryKey job))]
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
resumeJob schemaName tableName jobId = withDbTransaction $ do
  lockJobParents schemaName tableName [Just jobId]
  MA.executeStatement
    (Tmpl.resumeJobSQL schemaName tableName jobId)
