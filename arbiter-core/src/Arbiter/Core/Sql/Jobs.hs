{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}
{-# OPTIONS_HADDOCK not-home #-}

-- | Internal to the arbiter packages. Not covered by the PVP.
--
-- Jobs SQL templates.
module Arbiter.Core.Sql.Jobs
  ( JobFilter (..)
  , FilterTable (..)
  , JobSortColumn (..)
  , jobSortColumnName
  , DLQSortColumn (..)
  , dlqSortColumnName
  , ArchiveSortColumn (..)
  , archiveSortColumnName
  , SortDir (..)
  , sortDirName
  , throttledPredicateSQL
  , jobStatusCaseSQL
  , claimablePred
  , visiblePred
  , listJobsFilteredSQL
  , listJobsWithStatusSQL
  , countJobsFilteredSQL
  , getJobByIdWithStatusSQL
  , buildJobsOrderBy
  , buildDLQOrderBy
  , buildArchiveOrderBy
  , countWhereSQL
  , buildWhereClause
  , jobColsExceptId
  , dlqCarriedCols
  , requeuedCols
  , requeuedValsEditing
  , enqueuedAgainCols
  , enqueuedAgainValsEditing
  , jobReadColumns
  , insertJobSQL
  , insertJobReplaceSQL
  , insertJobsBatchSQL
  , insertJobsBatchKeysSQL
  , insertJobsBatchSQL_
  , getJobByIdSQL
  , groupJobIdsSQL
  , getJobByDedupKeySQL
  , cancelJobSQL
  , unionAllOverQueueTables
  ) where

import Data.Int (Int64)
import Data.Maybe (fromMaybe)
import Data.Text (Text)
import Data.Text qualified as T
import Data.Time (UTCTime)
import Data.UUID.Types (UUID)
import NeatInterpolation (text)

import Arbiter.Core.Admission (excludedAssignment)
import Arbiter.Core.Codec (Col (..), codecColumns, col, jobRowCodec, joinColumns, ncol, writeColumnNames)
import Arbiter.Core.Job.Schema
  ( SchemaName
  , TableName
  , jobQueueDLQTable
  , jobQueueTable
  )
import Arbiter.Core.Job.Types (JobId (..), JobStatus, StoredJob, jobStatusToText)
import Arbiter.Core.Sql.Groups (settleGroupLocksCte)
import Arbiter.Core.Sql.Insert (BatchSource (..), OnHeldKey (..))
import Arbiter.Core.Sql.QQ (sql)
import Arbiter.Core.Sql.Query (Query, mwhen, raw, rows, sepBy)
import Arbiter.Core.Sql.Tree (wakeParentCte)
import Arbiter.Core.SqlLiterals (attemptsLeftSQL, attemptsSpentSQL, defaultMaxAttemptsSQL, minMaxAttemptsSQL)

-- | A narrowing predicate on a job listing. Filters combine with AND.
data JobFilter payload
  = -- | Jobs in this group.
    FilterGroupKey Text
  | -- | Children of this parent.
    FilterParentId (JobId payload)
  | -- | Jobs with no parent.
    FilterRootsOnly
  | -- | Jobs with this derived status. Matches nothing on the DLQ or archive.
    FilterStatus JobStatus
  | -- | The row with this primary key.
    FilterId Int64
  | -- | The row with this original job id. On the main table, the row with this id.
    FilterJobId (JobId payload)
  | -- | Jobs claimed by this worker.
    FilterClaimedBy UUID
  | -- | Jobs with this kind label.
    FilterKind Text
  | -- | Jobs whose payload text holds this substring, ignoring case.
    FilterPayloadText Text
  | -- | Jobs whose last error holds this substring, ignoring case.
    FilterErrorText Text
  | -- | Jobs under this rate-limit prefix.
    FilterRateLimitPrefix Text
  | -- | Jobs under this concurrency prefix.
    FilterConcurrencyPrefix Text
  | -- | Jobs inserted at or after this time.
    FilterInsertedAfter UTCTime
  | -- | Jobs inserted before this time.
    FilterInsertedBefore UTCTime
  | -- | Jobs completed at or after this time. Matches nothing outside the archive.
    FilterCompletedAfter UTCTime
  | -- | Jobs completed before this time. Matches nothing outside the archive.
    FilterCompletedBefore UTCTime
  deriving stock (Eq, Show)

-- | The table a 'JobFilter' narrows.
data FilterTable
  = MainTable
  | DLQTable
  | ArchiveTable
  deriving stock (Eq, Show)

-- | Sortable columns on the main jobs table.
data JobSortColumn
  = -- | By @id@.
    JsId
  | -- | By @priority@.
    JsPriority
  | -- | By @attempts@.
    JsAttempts
  | -- | By @inserted_at@.
    JsInsertedAt
  | -- | By @not_visible_until@.
    JsNotVisibleUntil
  | -- | By @group_key@.
    JsGroupKey
  | -- | By @parent_id@.
    JsParentId
  | -- | By @last_attempted_at@.
    JsLastAttemptedAt
  deriving stock (Bounded, Enum, Eq, Show)

-- | Underlying SQL column name for a 'JobSortColumn'.
jobSortColumnName :: JobSortColumn -> Text
jobSortColumnName = \case
  JsId -> "id"
  JsPriority -> "priority"
  JsAttempts -> "attempts"
  JsInsertedAt -> "inserted_at"
  JsNotVisibleUntil -> "not_visible_until"
  JsGroupKey -> "group_key"
  JsParentId -> "parent_id"
  JsLastAttemptedAt -> "last_attempted_at"

-- | Sortable columns on the DLQ table. 'DlqId' is the DLQ primary key and
-- 'DlqJobId' the original job id.
data DLQSortColumn
  = -- | By @id@, the DLQ primary key.
    DlqId
  | -- | By @failed_at@.
    DlqFailedAt
  | -- | By @job_id@, the original job id.
    DlqJobId
  | -- | By @priority@.
    DlqPriority
  | -- | By @attempts@.
    DlqAttempts
  | -- | By @inserted_at@.
    DlqInsertedAt
  | -- | By @group_key@.
    DlqGroupKey
  | -- | By @parent_id@.
    DlqParentId
  | -- | By @last_attempted_at@.
    DlqLastAttemptedAt
  deriving stock (Bounded, Enum, Eq, Show)

-- | The DLQ column a sort key names.
dlqSortColumnName :: DLQSortColumn -> Text
dlqSortColumnName = \case
  DlqId -> "id"
  DlqFailedAt -> "failed_at"
  DlqJobId -> "job_id"
  DlqPriority -> "priority"
  DlqAttempts -> "attempts"
  DlqInsertedAt -> "inserted_at"
  DlqGroupKey -> "group_key"
  DlqParentId -> "parent_id"
  DlqLastAttemptedAt -> "last_attempted_at"

-- | Sortable columns on the archive table. 'ArchiveId' is the archive primary
-- key and 'ArchiveJobId' the original job id.
data ArchiveSortColumn
  = -- | By @id@, the archive primary key.
    ArchiveId
  | -- | By @completed_at@.
    ArchiveCompletedAt
  | -- | By @inserted_at@.
    ArchiveInsertedAt
  | -- | By @job_id@, the original job id.
    ArchiveJobId
  | -- | By @attempts@.
    ArchiveAttempts
  | -- | By @group_key@.
    ArchiveGroupKey
  | -- | By @parent_id@.
    ArchiveParentId
  deriving stock (Bounded, Enum, Eq, Show)

-- | The archive column a sort key names.
archiveSortColumnName :: ArchiveSortColumn -> Text
archiveSortColumnName = \case
  ArchiveId -> "id"
  ArchiveCompletedAt -> "completed_at"
  ArchiveInsertedAt -> "inserted_at"
  ArchiveJobId -> "job_id"
  ArchiveAttempts -> "attempts"
  ArchiveGroupKey -> "group_key"
  ArchiveParentId -> "parent_id"

-- | Sort direction.
data SortDir
  = -- | Ascending.
    SortAsc
  | -- | Descending.
    SortDesc
  deriving stock (Bounded, Enum, Eq, Show)

-- | A sort direction as SQL.
sortDirSql :: SortDir -> Text
sortDirSql SortAsc = "ASC"
sortDirSql SortDesc = "DESC"

-- | A sort direction as a query parameter.
sortDirName :: SortDir -> Text
sortDirName = T.toLower . sortDirSql

-- | A throttle-deferred job with a live marker, still parked. Claiming clears
-- the marker.
throttledPredicateSQL :: Text
throttledPredicateSQL =
  "throttled_until > NOW() AND not_visible_until > NOW()"

-- | The derived job status. Its string values match 'Arbiter.Core.Job.Status.jobStatusToText'.
-- An exhausted job is visible but out of attempts, awaiting the reaper's DLQ sweep.
jobStatusCaseSQL :: Text
jobStatusCaseSQL =
  [text|
    CASE
      WHEN cancel_requested_at IS NOT NULL THEN 'cancelled'
      WHEN suspended THEN 'suspended'
      WHEN ${throttledPredicateSQL} THEN 'throttled'
      WHEN claimed_by IS NULL AND attempts > 0
           AND not_visible_until IS NOT NULL AND not_visible_until > NOW() THEN 'backoff'
      WHEN attempts > 0 AND not_visible_until IS NOT NULL AND not_visible_until > NOW() THEN 'in_flight'
      WHEN not_visible_until IS NOT NULL AND not_visible_until > NOW() THEN 'scheduled'
      WHEN ${spent} THEN 'exhausted'
      ELSE 'ready'
    END
  |]
  where
    spent = attemptsSpentSQL ""

-- | The rows a claim considers, over a row alias: unsuspended, uncancelled, visible,
-- and within the attempt budget.
claimablePred :: Text -> Text
claimablePred alias =
  let visible = visiblePred alias
      attemptsLeft = attemptsLeftSQL (alias <> ".")
   in [text|
        ${visible}
        AND ${attemptsLeft}
      |]

-- | 'claimablePred' without the attempt budget.
visiblePred :: Text -> Text
visiblePred alias =
  [text|
    NOT ${alias}.suspended
    AND ${alias}.cancel_requested_at IS NULL
    AND (${alias}.not_visible_until IS NULL OR ${alias}.not_visible_until <= NOW())
  |]

-- | The job read columns plus the derived @status@ column, aliased @job@, for filtering.
jobsWithStatusSubquery :: SchemaName -> TableName -> Text
jobsWithStatusSubquery schemaName tableName =
  let tbl = jobQueueTable schemaName tableName
   in [text|(SELECT ${jobReadColumns}, ${jobStatusCaseSQL} AS status FROM ${tbl}) job|]

-- | List filtered jobs without the derived status.
listJobsFilteredSQL :: SchemaName -> TableName -> Query () -> Text -> Int64 -> Int64 -> Query (StoredJob payload)
listJobsFilteredSQL schemaName tableName whereFrag orderBy limit offset =
  let tbl = jobQueueTable schemaName tableName
   in rows
        (jobRowCodec tableName)
        [sql|
          SELECT ${jobReadColumns}
          FROM ${tbl}
          ${whereFrag}
          ORDER BY ${orderBy} LIMIT #{limit :: CInt8} OFFSET #{offset :: CInt8}
        |]

-- | List filtered jobs with @status@ as a trailing column. The caller attaches the row decoder.
listJobsWithStatusSQL :: SchemaName -> TableName -> Query () -> Text -> Int64 -> Int64 -> Query ()
listJobsWithStatusSQL schemaName tableName whereFrag orderBy limit offset =
  let sub = jobsWithStatusSubquery schemaName tableName
   in [sql|
        SELECT * FROM ${sub}
        ${whereFrag}
        ORDER BY ${orderBy} LIMIT #{limit :: CInt8} OFFSET #{offset :: CInt8}
      |]

-- | Count filtered jobs through the status subquery.
countJobsFilteredSQL :: SchemaName -> TableName -> Query () -> Query Int64
countJobsFilteredSQL schemaName tableName whereFrag =
  let sub = jobsWithStatusSubquery schemaName tableName
   in countWhereSQL sub whereFrag

-- | Fetch a single job by id with its derived @status@ trailing column. The caller attaches the row decoder.
getJobByIdWithStatusSQL :: SchemaName -> TableName -> Int64 -> Query ()
getJobByIdWithStatusSQL schemaName tableName jobId =
  let sub = jobsWithStatusSubquery schemaName tableName
   in [sql|SELECT * FROM ${sub} WHERE id = #{jobId :: CInt8}|]

-- | How NULLs in a sort column should order relative to non-NULL values.
data NullsBehavior
  = -- | Column is NOT NULL. Emit no NULLS clause.
    NullsNotApplicable
  | -- | NULL means absent. Always sorts last.
    NullsAsAbsent
  | -- | NULL is the column's minimum (e.g. @not_visible_until IS NULL@ means visible now).
    -- NULLS FIRST when ASC, NULLS LAST when DESC.
    NullsAsMinimum

-- | The @NULLS@ placement for a column's null semantics and direction.
nullsClause :: NullsBehavior -> SortDir -> Text
nullsClause NullsNotApplicable _ = ""
nullsClause NullsAsAbsent _ = " NULLS LAST"
nullsClause NullsAsMinimum SortAsc = " NULLS FIRST"
nullsClause NullsAsMinimum SortDesc = " NULLS LAST"

-- | How nulls sort for a job column.
jobColumnNulls :: JobSortColumn -> NullsBehavior
jobColumnNulls = \case
  JsId -> NullsNotApplicable
  JsPriority -> NullsNotApplicable
  JsAttempts -> NullsNotApplicable
  JsInsertedAt -> NullsNotApplicable
  JsNotVisibleUntil -> NullsAsMinimum
  JsGroupKey -> NullsAsAbsent
  JsParentId -> NullsAsAbsent
  JsLastAttemptedAt -> NullsAsMinimum

-- | How nulls sort for a DLQ column.
dlqColumnNulls :: DLQSortColumn -> NullsBehavior
dlqColumnNulls = \case
  DlqId -> NullsNotApplicable
  DlqFailedAt -> NullsNotApplicable
  DlqJobId -> NullsNotApplicable
  DlqInsertedAt -> NullsNotApplicable
  DlqPriority -> NullsNotApplicable
  DlqAttempts -> NullsNotApplicable
  DlqGroupKey -> NullsAsAbsent
  DlqParentId -> NullsAsAbsent
  DlqLastAttemptedAt -> NullsAsMinimum

archiveColumnNulls :: ArchiveSortColumn -> NullsBehavior
archiveColumnNulls = \case
  ArchiveId -> NullsNotApplicable
  ArchiveCompletedAt -> NullsNotApplicable
  ArchiveInsertedAt -> NullsNotApplicable
  ArchiveJobId -> NullsNotApplicable
  ArchiveAttempts -> NullsNotApplicable
  ArchiveGroupKey -> NullsAsAbsent
  ArchiveParentId -> NullsAsAbsent

-- | Build an ORDER BY clause from a typed sort spec. @nullsFn@ places NULLs per
-- column. A stable @id@ tie-breaker in the primary sort's direction follows any
-- sort column other than @idCol@.
buildOrderBy :: (Eq a) => (a -> Text) -> (a -> NullsBehavior) -> a -> a -> Maybe a -> Maybe SortDir -> Text
buildOrderBy nameFn nullsFn defCol idCol mCol mDir =
  let sortCol = fromMaybe defCol mCol
      dir = fromMaybe SortDesc mDir
      columnName = nameFn sortCol
      dirText = sortDirSql dir
      nulls = nullsClause (nullsFn sortCol) dir
      tieBreaker = mwhen (sortCol /= idCol) [text|, id ${dirText}|]
   in [text|${columnName} ${dirText}${nulls}${tieBreaker}|]

-- | ORDER BY for the jobs table. Defaults to @id DESC@.
buildJobsOrderBy :: Maybe JobSortColumn -> Maybe SortDir -> Text
buildJobsOrderBy = buildOrderBy jobSortColumnName jobColumnNulls JsId JsId

-- | ORDER BY for the DLQ table. Defaults to @failed_at DESC@.
buildDLQOrderBy :: Maybe DLQSortColumn -> Maybe SortDir -> Text
buildDLQOrderBy = buildOrderBy dlqSortColumnName dlqColumnNulls DlqFailedAt DlqId

-- | ORDER BY for the archive table. Defaults to @completed_at DESC@.
buildArchiveOrderBy :: Maybe ArchiveSortColumn -> Maybe SortDir -> Text
buildArchiveOrderBy = buildOrderBy archiveSortColumnName archiveColumnNulls ArchiveCompletedAt ArchiveId

-- | The @WHERE@ clause a set of filters narrows a listing of one table by. Empty for no filters.
buildWhereClause :: FilterTable -> [JobFilter payload] -> Query ()
buildWhereClause _ [] = mempty
buildWhereClause table filters = raw "WHERE " <> sepBy " AND " (map (filterToClause table) filters)

filterToClause :: FilterTable -> JobFilter payload -> Query ()
filterToClause _ (FilterGroupKey key) = [sql|group_key = #{key :: CText}|]
filterToClause _ (FilterParentId (JobId pid)) = [sql|parent_id = #{pid :: CInt8}|]
filterToClause _ FilterRootsOnly = raw "parent_id IS NULL"
filterToClause MainTable (FilterStatus status) = [sql|status = #{statusText :: CText}|]
  where
    statusText = jobStatusToText status
filterToClause _ (FilterStatus _) = matchNothing
filterToClause _ (FilterId jobId) = [sql|id = #{jobId :: CInt8}|]
filterToClause MainTable (FilterJobId (JobId jobId)) = [sql|id = #{jobId :: CInt8}|]
filterToClause _ (FilterJobId (JobId jobId)) = [sql|job_id = #{jobId :: CInt8}|]
filterToClause _ (FilterClaimedBy workerId) = [sql|claimed_by = #{workerId :: CUuid}|]
filterToClause _ (FilterKind kind) = [sql|kind = #{kind :: CText}|]
filterToClause _ (FilterRateLimitPrefix prefix) = [sql|rate_limit_prefix = #{prefix :: CText}|]
filterToClause _ (FilterConcurrencyPrefix prefix) = [sql|concurrency_prefix = #{prefix :: CText}|]
filterToClause _ (FilterInsertedAfter time) = [sql|inserted_at >= #{time :: CTimestamptz}|]
filterToClause _ (FilterInsertedBefore time) = [sql|inserted_at < #{time :: CTimestamptz}|]
filterToClause ArchiveTable (FilterCompletedAfter time) = [sql|completed_at >= #{time :: CTimestamptz}|]
filterToClause ArchiveTable (FilterCompletedBefore time) = [sql|completed_at < #{time :: CTimestamptz}|]
filterToClause _ (FilterCompletedAfter _) = matchNothing
filterToClause _ (FilterCompletedBefore _) = matchNothing
filterToClause _ (FilterPayloadText needle) = containsClause "payload::text" needle
filterToClause _ (FilterErrorText needle) = containsClause "last_error" needle

-- | A predicate on a column the table does not have.
matchNothing :: Query ()
matchNothing = raw "FALSE"

-- | A case-insensitive match of any @column@ text that contains @needle@ literally.
containsClause :: Text -> Text -> Query ()
containsClause column needle = [sql|${column} ILIKE #{pat :: CText} ESCAPE '\' |]
  where
    pat = "%" <> likeEscape needle <> "%"

-- | Escape the LIKE metacharacters in a substring searched for literally.
likeEscape :: Text -> Text
likeEscape = T.concatMap escape
  where
    escape ch = if ch `elem` likeMeta then T.pack ['\\', ch] else T.singleton ch

-- | The characters LIKE reads as pattern syntax, plus its own escape character.
likeMeta :: String
likeMeta = "\\%_"

-- | Count the rows of @src@ under a dynamic WHERE.
countWhereSQL :: Text -> Query () -> Query Int64
countWhereSQL src whereFrag = [sql|SELECT COUNT(*) AS @{count :: CInt8} FROM ${src} ${whereFrag}|]

-- | The job read columns, in codec order, for SELECT and RETURNING.
jobReadColumns :: Text
jobReadColumns = joinColumns jobReadColumnNames

-- | The job read column names, in codec order.
jobReadColumnNames :: [Text]
jobReadColumnNames = codecColumns (jobRowCodec "")

-- | The job read columns except @id@. The archive INSERT copies them with the main
-- table's @id@ as @job_id@.
jobColsExceptId :: Text
jobColsExceptId = joinColumns (drop 1 jobReadColumnNames)

-- | Job columns carried through a DLQ round-trip. The read columns except @id@ and
-- @last_error@, plus write-only @rate_limit_cost@.
dlqCarriedCols :: Text
dlqCarriedCols = joinColumns (filter (/= "last_error") (drop 1 jobReadColumnNames) <> ["rate_limit_cost"])

-- | Job columns a DLQ retry carries back to the main table. The retry re-arms the rest.
requeuedColumnNames :: [Text]
requeuedColumnNames =
  [ "payload"
  , "group_key"
  , "priority"
  , "max_attempts"
  , "parent_id"
  , "parent_state"
  , "traceparent"
  , "tracestate"
  , "archive_for"
  , "backoff"
  , "kind"
  , "rate_limit_key"
  , "rate_limit_prefix"
  , "concurrency_key"
  , "concurrency_prefix"
  , "rate_limit_cost"
  ]

-- | The job columns a DLQ retry carries back to the main table, as a column list.
requeuedCols :: Text
requeuedCols = joinColumns requeuedColumnNames

-- | 'requeuedCols' as select expressions, with the attempt limit clamped. Each
-- column in @edited@ is read through @reader@.
requeuedValsEditing :: [Text] -> (Text -> Text) -> Text
requeuedValsEditing edited reader = valsEditing edited reader requeuedColumnNames

-- | 'requeuedColumnNames' for an archive re-enqueue, without the parent link.
enqueuedAgainColumnNames :: [Text]
enqueuedAgainColumnNames = filter (`notElem` ["parent_id", "parent_state"]) requeuedColumnNames

-- | The job columns an archive re-enqueue carries, as a column list. No parent link.
enqueuedAgainCols :: Text
enqueuedAgainCols = joinColumns enqueuedAgainColumnNames

-- | 'enqueuedAgainCols' as select expressions, with the attempt limit clamped. Each
-- column in @edited@ is read through @reader@.
enqueuedAgainValsEditing :: [Text] -> (Text -> Text) -> Text
enqueuedAgainValsEditing edited reader = valsEditing edited reader enqueuedAgainColumnNames

valsEditing :: [Text] -> (Text -> Text) -> [Text] -> Text
valsEditing edited reader = joinColumns . map pick
  where
    pick column
      | column `elem` edited = reader column
      | column == "max_attempts" = clampedMaxAttempts
      | otherwise = column
    clampedMaxAttempts = [text|GREATEST(COALESCE(max_attempts, ${defaultMaxAttemptsSQL}), ${minMaxAttemptsSQL})|]

-- | @DO UPDATE SET@ body for a replace-dedup upsert. Copies each writable column
-- from the excluded row, then re-arms the replaced job for a fresh run.
dedupUpdateSet :: Text -> Text
dedupUpdateSet tbl =
  let copied = T.intercalate ", " (map excludedAssignment (filter (`notElem` dedupResetColumns) writeColumnNames))
   in [text|
    ${copied},
    attempts = 0,
    claim_seq = ${tbl}.claim_seq + 1,
    last_error = NULL,
    updated_at = NOW(),
    throttled_until = NULL,
    last_attempted_at = NULL,
    claimed_by = NULL
  |]

-- | Writable columns a replace re-arms.
dedupResetColumns :: [Text]
dedupResetColumns = ["dedup_key", "attempts", "last_error"]

-- | An existing row is replaceable when idle, unflagged, childless and same-parent. A
-- suspended finalizer counts as having children. A replace that waited for the transaction
-- that inserted them cannot see them.
replaceableGuard :: Text -> Text -> Text
replaceableGuard tbl dlqTbl =
  [text|
    (${tbl}.attempts = 0
      OR ${tbl}.claimed_by IS NULL
      OR ${tbl}.not_visible_until IS NULL
      OR ${tbl}.not_visible_until <= NOW())
      AND ${tbl}.cancel_requested_at IS NULL
      AND NOT (${tbl}.suspended AND ${tbl}.parent_state IS NOT NULL)
      AND ${tbl}.parent_id IS NOT DISTINCT FROM EXCLUDED.parent_id
      AND NOT EXISTS (SELECT 1 FROM ${tbl} child WHERE child.parent_id = ${tbl}.id)
      AND NOT EXISTS (SELECT 1 FROM ${dlqTbl} dlq_child WHERE dlq_child.parent_id = ${tbl}.id)
  |]

-- | Insert a job. The write fragment carries the column list and parameters.
insertJobSQL :: SchemaName -> TableName -> Query () -> Query (StoredJob payload)
insertJobSQL schemaName tableName valuesFrag =
  let tbl = jobQueueTable schemaName tableName
   in rows
        (jobRowCodec tableName)
        [sql|
          INSERT INTO ${tbl} ${valuesFrag}
          ON CONFLICT (dedup_key) WHERE dedup_key IS NOT NULL DO NOTHING
          RETURNING ${jobReadColumns}
        |]

-- | Insert under the replace dedup strategy. Replaces an existing job that is idle
-- and childless in the main queue and the DLQ. @ON CONFLICT DO UPDATE@ fires the
-- groups UPDATE trigger, which maintains a cross-group move.
insertJobReplaceSQL :: SchemaName -> TableName -> Query () -> Query (StoredJob payload)
insertJobReplaceSQL schemaName tableName valuesFrag =
  let tbl = jobQueueTable schemaName tableName
      dlqTbl = jobQueueDLQTable schemaName tableName
      guard = replaceableGuard tbl dlqTbl
      dedupSet = dedupUpdateSet tbl
   in rows
        (jobRowCodec tableName)
        [sql|
          INSERT INTO ${tbl} ${valuesFrag}
          ON CONFLICT (dedup_key) WHERE dedup_key IS NOT NULL DO UPDATE SET
            ${dedupSet}
          WHERE ${guard}
          RETURNING ${jobReadColumns}
        |]

-- | Batch insert over @unnest@ed parallel arrays. An ignore-dedup job is skipped on
-- conflict. A replace-dedup job updates an idle existing row. A row whose parent
-- is absent is skipped.
insertJobsBatchSQL :: SchemaName -> TableName -> BatchSource -> Query (StoredJob payload)
insertJobsBatchSQL schemaName tableName batchSrc =
  rows (jobRowCodec tableName) (insertJobsBatchBase schemaName tableName batchSrc [text|RETURNING ${jobReadColumns}|])

-- | 'insertJobsBatchSQL' returning only each row's id, dedup key and claim sequence.
insertJobsBatchKeysSQL :: SchemaName -> TableName -> BatchSource -> Query (Int64, Maybe Text, Int64)
insertJobsBatchKeysSQL schemaName tableName batchSrc =
  rows
    ((,,) <$> col "id" CInt8 <*> ncol "dedup_key" CText <*> col "claim_seq" CInt8)
    (insertJobsBatchBase schemaName tableName batchSrc "RETURNING id, dedup_key, claim_seq")

-- | 'insertJobsBatchSQL' with no @RETURNING@.
insertJobsBatchSQL_ :: SchemaName -> TableName -> BatchSource -> Query ()
insertJobsBatchSQL_ schemaName tableName batchSrc =
  insertJobsBatchBase schemaName tableName batchSrc ""

-- | The conflict action for a held dedup key.
heldKeyAction :: SchemaName -> TableName -> OnHeldKey -> Text
heldKeyAction _ _ SkipRow = "DO NOTHING"
heldKeyAction schemaName tableName ReplaceJob =
  let tbl = jobQueueTable schemaName tableName
      guard = replaceableGuard tbl (jobQueueDLQTable schemaName tableName)
      dedupSet = dedupUpdateSet tbl
   in [text|
        DO UPDATE SET
          ${dedupSet}
        WHERE EXCLUDED.dedup_strategy = 'replace'
          AND ${guard}
      |]

-- | Batch insert with dedup and replaceable-job handling, plus a caller's @RETURNING@.
insertJobsBatchBase :: SchemaName -> TableName -> BatchSource -> Text -> Query ()
insertJobsBatchBase schemaName tableName batchSrc returning =
  let tbl = jobQueueTable schemaName tableName
      sourceRows = batchRows batchSrc
      order = batchOrder batchSrc
      onHeldKey = heldKeyAction schemaName tableName (batchOnHeldKey batchSrc)
   in [sql|
        INSERT INTO ${tbl} ${sourceRows}
        WHERE (src.parent_id IS NULL
            OR EXISTS (SELECT 1 FROM ${tbl} parent WHERE parent.id = src.parent_id))
        ${order}
        ON CONFLICT (dedup_key) WHERE dedup_key IS NOT NULL ${onHeldKey}
        ${returning}
      |]

-- ---------------------------------------------------------------------------
-- Admin Operations
-- ---------------------------------------------------------------------------

-- | The ids of a group's jobs, ascending.
groupJobIdsSQL :: SchemaName -> TableName -> Text -> Query Int64
groupJobIdsSQL schemaName tableName key =
  let tbl = jobQueueTable schemaName tableName
   in [sql|SELECT @{id :: CInt8} FROM ${tbl} WHERE group_key = #{key :: CText} ORDER BY id|]

-- | Fetch a job by id.
getJobByIdSQL :: SchemaName -> TableName -> Int64 -> Query (StoredJob payload)
getJobByIdSQL schemaName tableName jobId =
  let tbl = jobQueueTable schemaName tableName
   in rows
        (jobRowCodec tableName)
        [sql|
          SELECT ${jobReadColumns}
          FROM ${tbl}
          WHERE id = #{jobId :: CInt8}
        |]

-- | Fetch a job by its dedup key. The partial unique index guarantees at most one row.
getJobByDedupKeySQL :: SchemaName -> TableName -> Text -> Query (StoredJob payload)
getJobByDedupKeySQL schemaName tableName key =
  let tbl = jobQueueTable schemaName tableName
   in rows
        (jobRowCodec tableName)
        [sql|
          SELECT ${jobReadColumns}
          FROM ${tbl}
          WHERE dedup_key = #{key :: CText}
        |]

-- | Delete a job by id. Refuses one with children, which 'Arbiter.Core.Sql.Tree.cancelJobCascadeSQL' takes.
-- A deleted child with no siblings left resumes its parent for a completion round.
cancelJobSQL :: SchemaName -> TableName -> Int64 -> Query Int64
cancelJobSQL schemaName tableName jobId =
  let tbl = jobQueueTable schemaName tableName
      wakeParent = wakeParentCte tbl "cancel"
      groupLocks = settleGroupLocksCte schemaName tableName "cancel" ["wake_parent"]
   in [sql|
        WITH cancel AS (
          DELETE FROM ${tbl}
          WHERE id = #{jobId :: CInt8}
            AND NOT EXISTS (SELECT 1 FROM ${tbl} child WHERE child.parent_id = #{jobId :: CInt8})
          RETURNING id, parent_id, group_key
        ),
        ${wakeParent},
        ${groupLocks}
        SELECT (SELECT count(*) FROM cancel) AS @{result :: CInt8}
        FROM (SELECT count(*) FROM group_locks) held
      |]

-- | @UNION ALL@ of @body@ over each job table, passing its raw name and schema-qualified reference.
unionAllOverQueueTables :: SchemaName -> [TableName] -> (TableName -> Text -> Text) -> Text
unionAllOverQueueTables schemaName tableNames body =
  T.intercalate " UNION ALL " (map (\tableName -> body tableName (jobQueueTable schemaName tableName)) tableNames)
