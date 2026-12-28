{-# LANGUAGE DeriveAnyClass #-}
{-# LANGUAGE OverloadedStrings #-}

-- | Dead-letter moves, retries, queries and deletes.
module Arbiter.Core.Operations.DLQ
  ( moveToDLQ
  , DLQMoveTarget (..)
  , moveToDLQFields
  , moveTreeToDLQFields
  , moveToDLQBatch
  , retryFromDLQ
  , retryFromDLQWithPayload
  , retryFromDLQBatch
  , retryDLQFiltered
  , dlqJobExists
  , listDLQJobs
  , deleteDLQJob
  , deleteDLQJobsBatch
  , purgeDLQ
  , listDLQFilteredOrdered
  , listDLQFiltered
  , countDLQFiltered
  , countDLQJobs
  , countDLQChildrenBatch
  ) where

import Control.Exception (Exception)
import Control.Monad (unless, void, when)
import Data.Aeson (Value)
import Data.Foldable (for_)
import Data.Int (Int64)
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Maybe (catMaybes)
import Data.Set qualified as Set
import Data.Text (Text)
import Data.Time (UTCTime)
import UnliftIO.Exception (throwIO, try)

import Arbiter.Core.Job.DLQ qualified as DLQ
import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.Job.Types (Job, JobId (..), JobRead, QueuePayload, StoredJob, claimSeq, parentId, primaryKey)
import Arbiter.Core.MonadArbiter (MonadArbiter, countOr0, withDbTransaction)
import Arbiter.Core.MonadArbiter qualified as MA
import Arbiter.Core.Operations.Results
  ( encodeChildResults
  , mergeRawChildResults
  , persistParentState
  , readChildResultsRaw
  )
import Arbiter.Core.Operations.Rows (payloadEdit, queryOne)
import Arbiter.Core.Operations.Sweep (sweepQueues)
import Arbiter.Core.Operations.Tree
  ( TreeLocks (..)
  , deleteJobsResumingParents
  , holdTreeLocks
  , lockGrowthAncestors
  , lockJobParents
  , lockJobSubtrees
  , lockJobsParentsAndTrees
  , resumeJobParents
  , treeLocked
  , tryResumeParent
  )
import Arbiter.Core.Sql.DLQ qualified as Tmpl
import Arbiter.Core.Sql.Insert (RowEdit)
import Arbiter.Core.Sql.Jobs qualified as Tmpl
import Arbiter.Core.Sql.Queues qualified as Tmpl
import Arbiter.Core.Sql.Tree qualified as Tmpl

-- | Move a job to the DLQ, cascading a rollup parent's descendants with it and waking
-- the parent of a child. A held job is moved too. Returns 0 when the job's claim token changed
-- or the job was deleted after the read.
moveToDLQ
  :: (MonadArbiter m)
  => TreeLocks
  -> SchemaName
  -> TableName
  -> Text
  -- ^ Error message (the final error that caused the DLQ move)
  -> Job payload (JobId queue) queueName insertedAt keys
  -> m Int64
moveToDLQ locks schemaName tableName errorMsg job =
  moveToDLQFields
    locks
    Tmpl.MoveNow
    schemaName
    tableName
    errorMsg
    DLQMoveTarget
      { moveJobId = unJobId (primaryKey job)
      , moveClaimSeq = claimSeq job
      , moveParentId = unJobId <$> parentId job
      }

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
      $ persistParentState schemaName tableName rid (encodeChildResults merged)

-- | 'moveToDLQ' over a batch, each job under its own error message. Jobs another worker
-- reclaimed are skipped. Returns the ids moved, without the children that move with a parent.
moveToDLQBatch
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> [(JobRead payload, Text)]
  -- ^ List of (job, error message) pairs
  -> m [Int64]
moveToDLQBatch _ _ [] = pure []
moveToDLQBatch schemaName tableName jobsWithErrors = withDbTransaction $ do
  -- Every row the move will lock, plus the trees, in one descending pass.
  held <-
    lockJobsParentsAndTrees
      schemaName
      tableName
      [(unJobId (primaryKey job), unJobId <$> parentId job) | (job, _) <- jobsWithErrors]
  let lockedJobs = filter (treeLocked held . unJobId . primaryKey . fst) jobsWithErrors
      (jobs, msgs) = unzip lockedJobs
      ids = map (unJobId . primaryKey) jobs
      cseqs = map claimSeq jobs
  rollupIds <- Set.fromList <$> movableRollups schemaName tableName Tmpl.MoveNow (zip ids cseqs)
  -- Before the move, which takes a named rollup's results with it.
  for_ (Set.toAscList rollupIds) $ snapshotTreeRollups schemaName tableName
  moved <- Set.fromList <$> MA.executeQuery (Tmpl.moveToDLQBatchSQL schemaName tableName ids cseqs msgs)
  let movedJobs = filter (flip Set.member moved . unJobId . primaryKey . fst) lockedJobs
  for_ movedJobs $ \(job, _) ->
    when (Set.member (unJobId (primaryKey job)) rollupIds)
      $ void
      $ cascadeChildrenToDLQ schemaName tableName (unJobId (primaryKey job)) parentMovedToDLQ
  resumeJobParents held schemaName tableName (map (fmap unJobId . parentId . fst) movedJobs)
  pure (Set.toList moved)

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
  -> m (Maybe (StoredJob payload))
retryFromDLQ schemaName tableName dlqId = retryFromDLQEditing schemaName tableName dlqId Nothing

-- | 'retryFromDLQ' with an optional replacement payload. The columns the payload
-- derives are derived again from it. 'Nothing' retries the stored payload.
retryFromDLQWithPayload
  :: forall m payload
   . (MonadArbiter m, QueuePayload payload)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ DLQ primary key ('Arbiter.Core.Job.DLQ.dlqPrimaryKey')
  -> Maybe payload
  -> m (Maybe (StoredJob payload))
retryFromDLQWithPayload schemaName tableName dlqId =
  retryFromDLQEditing schemaName tableName dlqId . fmap payloadEdit

retryFromDLQEditing
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -> Maybe RowEdit
  -> m (Maybe (StoredJob payload))
retryFromDLQEditing schemaName tableName dlqId edit =
  try attempt >>= \case
    Left RetryParentChanged -> retryFromDLQEditing schemaName tableName dlqId edit
    Right restored -> pure restored
  where
    -- The advisory locks name the parent read before them. A rollback releases them.
    attempt = withDbTransaction $ do
      parent <- MA.executeQuery (Tmpl.dlqRetryParentSQL schemaName tableName dlqId)
      lockGrowthAncestors schemaName tableName parent
      locked <- MA.executeQuery (Tmpl.lockDLQRetryParentSQL schemaName tableName dlqId)
      when (locked /= parent) $ throwIO RetryParentChanged
      void (MA.executeStatement (Tmpl.lockDLQRetryGroupsSQL schemaName tableName dlqId))
      -- A delete of a tree member finishes before the restore takes its snapshot.
      void (MA.executeQuery (Tmpl.lockDLQRetryTreeSQL schemaName tableName dlqId))
      MA.queryMaybe (Tmpl.retryFromDLQSQL schemaName tableName dlqId edit)

-- | Aborts a DLQ retry whose main-queue parent changed before it was locked.
data RetryParentChanged = RetryParentChanged
  deriving stock (Show)
  deriving anyclass (Exception)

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
  -> [Tmpl.JobFilter payload]
  -> m Int64
retryDLQFiltered schemaName tableName filters =
  MA.executeQuery (Tmpl.dlqIdsFilteredSQL schemaName tableName (Tmpl.buildWhereClause Tmpl.DLQTable filters))
    >>= retryFromDLQBatch schemaName tableName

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
  -> m [DLQ.DLQJob payload]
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
-- queue's DLQ retention ('setQueueDLQRetention'). A job whose parent is still in the main
-- queue is kept until the parent leaves. A queue without a retention is skipped. Returns the rows deleted and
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

-- | List filtered DLQ jobs under an explicit sort spec. @Nothing@ for both sort
-- arguments orders by @failed_at DESC@.
listDLQFilteredOrdered
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> [Tmpl.JobFilter payload]
  -- ^ Composable filters
  -> Maybe Tmpl.DLQSortColumn
  -- ^ Sort column (defaults to 'Arbiter.Core.Sql.Jobs.DlqFailedAt')
  -> Maybe Tmpl.SortDir
  -- ^ Sort direction (defaults to 'Arbiter.Core.Sql.Jobs.SortDesc')
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [DLQ.DLQJob payload]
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
  -> [Tmpl.JobFilter payload]
  -- ^ Composable filters
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [DLQ.DLQJob payload]
listDLQFiltered schemaName tableName filters =
  listDLQFilteredOrdered schemaName tableName filters Nothing Nothing

-- | Count DLQ jobs with composable filters.
countDLQFiltered
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> [Tmpl.JobFilter payload]
  -- ^ Composable filters
  -> m Int64
countDLQFiltered schemaName tableName filters =
  queryOne
    "countDLQFiltered"
    (Tmpl.countDLQFilteredSQL schemaName tableName (Tmpl.buildWhereClause Tmpl.DLQTable filters))

toDLQRow :: (Int64, UTCTime, StoredJob payload) -> DLQ.DLQJob payload
toDLQRow (dlqId, dlqFailedAt, jobSnapshot) =
  DLQ.DLQJob
    { DLQ.dlqPrimaryKey = DLQ.DLQId dlqId
    , DLQ.failedAt = dlqFailedAt
    , DLQ.jobSnapshot = jobSnapshot
    }

-- | Count a queue's DLQ jobs.
countDLQJobs
  :: (MonadArbiter m)
  => SchemaName -> TableName -> m Int64
countDLQJobs schemaName tableName = countDLQFiltered schemaName tableName []

-- | DLQ child counts per parent id, over a batch. Parents with none are absent.
countDLQChildrenBatch
  :: (MonadArbiter m)
  => SchemaName -> TableName -> [Int64] -> m (Map Int64 Int64)
countDLQChildrenBatch _ _ [] = pure Map.empty
countDLQChildrenBatch schemaName tableName ids =
  Map.fromList <$> MA.executeQuery (Tmpl.countDLQChildrenBatchSQL schemaName tableName ids)
