{-# LANGUAGE OverloadedStrings #-}

-- | Reads and counts over the main job table.
module Arbiter.Core.Operations.Jobs
  ( listJobsFilteredOrdered
  , listJobsWithStatus
  , countJobsFiltered
  , getJobById
  , getJobByIdWithStatus
  , getJobByDedupKey
  , jobExists
  , countChildrenBatch
  ) where

import Data.Int (Int64)
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Text (Text)

import Arbiter.Core.Codec (Col (..), RowCodec, col, jobRowCodec)
import Arbiter.Core.Exceptions (orThrowParsing)
import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.Job.Types (JobStatus (..), StoredJob, jobStatusFromText)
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
  -> [Tmpl.JobFilter payload]
  -- ^ Composable filters
  -> Maybe Tmpl.JobSortColumn
  -- ^ Sort column (defaults to 'Arbiter.Core.Sql.Jobs.JsId')
  -> Maybe Tmpl.SortDir
  -- ^ Sort direction (defaults to 'Arbiter.Core.Sql.Jobs.SortDesc')
  -> Int
  -- ^ Limit
  -> Int
  -- ^ Offset
  -> m [StoredJob payload]
listJobsFilteredOrdered schemaName tableName filters mSortBy mSortDir limit offset =
  map fst <$> listJobsWithStatus schemaName tableName filters mSortBy mSortDir limit offset

-- | Decode a job row and its derived @status@ column. Validate the status after
-- the backend codec runs. An unknown SQL value causes a parsing failure.
jobRowWithStatusCodec :: TableName -> RowCodec (StoredJob payload, Text)
jobRowWithStatusCodec tableName =
  (,) <$> jobRowCodec tableName <*> col "status" CText

-- | 'listJobsFilteredOrdered' that also returns each job's derived status.
listJobsWithStatus
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> [Tmpl.JobFilter payload]
  -> Maybe Tmpl.JobSortColumn
  -> Maybe Tmpl.SortDir
  -> Int
  -> Int
  -> m [(StoredJob payload, JobStatus)]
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
  => (StoredJob payload, Text)
  -> m (StoredJob payload, JobStatus)
decodeJobStatusRow (job, rawStatus) = (,) job <$> orThrowParsing (jobStatusFromText rawStatus)

-- | Count jobs with composable filters.
countJobsFiltered
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> [Tmpl.JobFilter payload]
  -- ^ Composable filters
  -> m Int64
countJobsFiltered schemaName tableName filters =
  queryOne
    "countJobsFiltered"
    (Tmpl.countJobsFilteredSQL schemaName tableName (Tmpl.buildWhereClause Tmpl.MainTable filters))

-- | Fetch a job by id.
getJobById
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ Job id
  -> m (Maybe (StoredJob payload))
getJobById schemaName tableName jobId =
  MA.queryMaybe (Tmpl.getJobByIdSQL schemaName tableName jobId)

-- | 'getJobById' that also returns the job's derived status.
getJobByIdWithStatus
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -> m (Maybe (StoredJob payload, JobStatus))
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
  -> m (Maybe (StoredJob payload))
getJobByDedupKey schemaName tableName key =
  MA.queryMaybe (Tmpl.getJobByDedupKeySQL schemaName tableName key)

-- | Whether a job with the given id exists in the table, without decoding it.
jobExists :: (MonadArbiter m) => SchemaName -> TableName -> Int64 -> m Bool
jobExists schemaName tableName jobId =
  MA.queryAny (Tmpl.jobExistsSQL schemaName tableName jobId)

-- | Child counts as @(total, suspended)@ per parent id, over a batch. Parents with none
-- are absent.
countChildrenBatch
  :: (MonadArbiter m)
  => SchemaName -> TableName -> [Int64] -> m (Map Int64 (Int64, Int64))
countChildrenBatch _ _ [] = pure Map.empty
countChildrenBatch schemaName tableName ids =
  Map.fromList <$> MA.executeQuery (Q.rows parentCountCodec (Tmpl.countChildrenBatchSQL schemaName tableName ids))
