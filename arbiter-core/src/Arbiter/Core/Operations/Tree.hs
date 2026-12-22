-- | Parent and tree locks, and the parent wakes that need them.
module Arbiter.Core.Operations.Tree
  ( lockJobParents
  , lockJobAncestors
  , lockGrowthAncestors
  , lockJobsAndParents
  , lockParentAndSelf
  , resumeJobParents
  , TreesLocked
  , treeLocked
  , lockJobTrees
  , lockJobSubtrees
  , lockJobsParentsAndTrees
  , lockParentsAndTrees
  , lockJobTreesFromRoot
  , tryResumeParent
  , TreeLocks (..)
  , holdTreeLocks
  , deleteJobsResumingParents
  ) where

import Control.Monad (join, unless, void)
import Data.Foldable (traverse_)
import Data.Int (Int64)
import Data.Maybe (catMaybes)
import Data.Set qualified as Set

import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.MonadArbiter (MonadArbiter)
import Arbiter.Core.MonadArbiter qualified as MA
import Arbiter.Core.Sql.Query qualified as Q
import Arbiter.Core.Sql.Tree qualified as Tmpl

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
