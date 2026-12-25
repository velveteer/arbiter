{-# LANGUAGE OverloadedStrings #-}

-- | Archive queries, results, deletes and re-enqueues.
module Arbiter.Core.Operations.Archive
  ( listArchiveFilteredOrdered
  , listArchiveFiltered
  , listArchiveJobs
  , getArchiveJobById
  , deleteArchiveJob
  , deleteArchiveJobsBatch
  , reEnqueueFromArchive
  , reEnqueueFromArchiveWithPayload
  , updateArchiveResult
  , updateArchiveResultsBatch
  , listArchiveJobsByGroup
  , countArchiveFiltered
  , purgeArchives
  ) where

import Data.Aeson (Value)
import Data.Coerce (coerce)
import Data.Int (Int64)
import Data.Maybe (listToMaybe)
import Data.Text (Text)
import Data.Time (UTCTime)

import Arbiter.Core.Job.Archive qualified as Archive
import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.Job.Types (JobId (..), QueuePayload, Stored, StoredJob)
import Arbiter.Core.MonadArbiter (MonadArbiter, withDbTransaction)
import Arbiter.Core.MonadArbiter qualified as MA
import Arbiter.Core.Operations.Rows (payloadEdit, queryOne)
import Arbiter.Core.Operations.Sweep (sweepQueues)
import Arbiter.Core.Sql.Archive qualified as Tmpl
import Arbiter.Core.Sql.Insert (RowEdit)
import Arbiter.Core.Sql.Jobs qualified as Tmpl

-- | List archived (completed) jobs with composable filters and a typed sort
-- (defaulting to most recent first).
listArchiveFilteredOrdered
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> [Tmpl.JobFilter payload]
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
  -> [Tmpl.JobFilter payload]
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
    <$> listArchiveFiltered schemaName tableName [Tmpl.FilterJobId (JobId jobId)] 1 0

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
  => SchemaName -> TableName -> Int64 -> m (Maybe (StoredJob payload))
reEnqueueFromArchive schemaName tableName archiveId = reEnqueueFromArchiveEditing schemaName tableName archiveId Nothing

-- | 'reEnqueueFromArchive' with an optional replacement payload. The columns the
-- payload derives are derived again from it. The archive row keeps its payload.
-- 'Nothing' re-enqueues the stored payload.
reEnqueueFromArchiveWithPayload
  :: forall m payload
   . (MonadArbiter m, QueuePayload payload)
  => SchemaName -> TableName -> Int64 -> Maybe payload -> m (Maybe (StoredJob payload))
reEnqueueFromArchiveWithPayload schemaName tableName archiveId =
  reEnqueueFromArchiveEditing schemaName tableName archiveId . fmap payloadEdit

reEnqueueFromArchiveEditing
  :: (MonadArbiter m)
  => SchemaName -> TableName -> Int64 -> Maybe RowEdit -> m (Maybe (StoredJob payload))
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
  -> [Tmpl.JobFilter payload]
  -> m Int64
countArchiveFiltered schemaName tableName filters =
  queryOne
    "countArchiveFiltered"
    (Tmpl.countArchiveFilteredSQL schemaName tableName (Tmpl.buildWhereClause Tmpl.ArchiveTable filters))

toArchiveRow :: (Int64, UTCTime, StoredJob payload, Maybe Value) -> Archive.ArchiveJob (Stored payload)
toArchiveRow (aId, aCompletedAt, snapshot, aResult) =
  Archive.ArchiveJob
    { Archive.archivePrimaryKey = Archive.ArchiveId aId
    , Archive.completedAt = aCompletedAt
    , Archive.jobSnapshot = coerce snapshot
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
