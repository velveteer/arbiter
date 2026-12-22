{-# LANGUAGE OverloadedStrings #-}

-- | Reads and counts over the main job table.
module Arbiter.Core.Operations.Jobs
  ( listJobsFilteredOrdered
  , listJobsWithStatus
  , listJobsFiltered
  , countJobsFiltered
  , listJobs
  , getJobById
  , getJobByIdWithStatus
  , getJobByDedupKey
  , listJobsByGroup
  , jobExists
  , countJobs
  , countJobsByGroup
  , listJobsByParent
  , countJobsByParent
  , countChildrenBatch
  ) where

import Data.Int (Int64)
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Text (Text)

import Arbiter.Core.Codec (Col (..), RowCodec, col, jobRowCodec)
import Arbiter.Core.Exceptions (orThrowParsing)
import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.Job.Types (JobRead, JobStatus (..), Stored, jobStatusFromText)
import Arbiter.Core.MonadArbiter (MonadArbiter)
import Arbiter.Core.MonadArbiter qualified as MA
import Arbiter.Core.Operations.Rows (queryOne)
import Arbiter.Core.Sql.Jobs qualified as Tmpl
import Arbiter.Core.Sql.Query qualified as Q
import Arbiter.Core.Sql.Stats qualified as Tmpl
import Arbiter.Core.Sql.Tree qualified as Tmpl

parentCountCodec :: RowCodec (Int64, (Int64, Int64))
parentCountCodec =
  (\pid cnt paused -> (pid, (cnt, paused)))
    <$> col "parent_id" CInt8
    <*> col "count" CInt8
    <*> col "count_suspended" CInt8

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
