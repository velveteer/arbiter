{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}
{-# OPTIONS_HADDOCK not-home #-}

-- | Internal to the arbiter packages. Not covered by the PVP.
--
-- DLQ SQL templates.
module Arbiter.Core.Sql.DLQ
  ( DLQMove (..)
  , movableRollupsSQL
  , moveToDLQSQL
  , selectExhaustedJobsSQL
  , retryFromDLQSQL
  , dlqRetryParentSQL
  , lockDLQRetryParentSQL
  , lockDLQRetryGroupsSQL
  , lockDLQRetryTreeSQL
  , dlqJobExistsSQL
  , moveToDLQBatchSQL
  , deleteDLQJobsBatchSQL
  , selectExpiredDLQSQL
  , dlqParentIdsSQL
  , cascadeChildrenToDLQSQL
  , countDLQChildrenBatchSQL
  , listDLQFilteredSQL
  , countDLQFilteredSQL
  , dlqIdsFilteredSQL
  ) where

import Data.Int (Int64)
import Data.Text (Text)
import Data.Time (UTCTime)
import NeatInterpolation (text)

import Arbiter.Core.Codec (codecColumns, dlqRowCodec, jobRowCodec, joinColumns, storableText)
import Arbiter.Core.Job.Schema (SchemaName, TableName, jobQueueDLQTable, jobQueueGroupsTable, jobQueueTable)
import Arbiter.Core.Job.Types (StoredJob)
import Arbiter.Core.Sql.Insert (RowEdit (..), editJoin)
import Arbiter.Core.Sql.Jobs (countWhereSQL, dlqCarriedCols, jobReadColumns, requeuedCols, requeuedValsEditing)
import Arbiter.Core.Sql.QQ (sql)
import Arbiter.Core.Sql.Query (Query, rows)
import Arbiter.Core.Sql.Tree (childDescendantsCte, lockedByIdsCte)
import Arbiter.Core.SqlLiterals (attemptsSpentSQL, intLiteral, lockGroupKeyOnConflictSQL)

-- | The DLQ read columns, in codec order. The DLQ uses @job_id@ for the main-table @id@.
allDLQColumns :: Text
allDLQColumns = joinColumns (codecColumns (dlqRowCodec ""))

-- | What a DLQ move checks in addition to the claim token.
data DLQMove
  = -- | Move the job without a re-check.
    MoveNow
  | -- | Move the job only while its claim is not released.
    MoveIfHeld
  | -- | Move the job only while it is still unsuspended, uncancelled, visible and out of attempts.
    MoveIfExhausted
  deriving stock (Eq, Show)

-- | The sweep's predicate. Unsuspended, uncancelled, visible, and out of attempts.
sweepableGuard :: Text
sweepableGuard =
  let spent = attemptsSpentSQL ""
   in [text|
        NOT suspended AND cancel_requested_at IS NULL
        AND ${spent}
        AND (not_visible_until IS NULL OR not_visible_until <= NOW())
      |]

-- | The rollup finalizers among these that a move under the given tokens will take.
movableRollupsSQL :: SchemaName -> TableName -> DLQMove -> [Int64] -> [Int64] -> Query Int64
movableRollupsSQL schemaName tableName move ids cseqs =
  let tbl = jobQueueTable schemaName tableName
      guard = moveGuard move
   in [sql|
        SELECT @{id :: CInt8} FROM ${tbl}
        WHERE (id, claim_seq) IN (SELECT * FROM unnest(#{ids :: [CInt8]}::bigint[], #{cseqs :: [CInt8]}::bigint[]))
          AND parent_state IS NOT NULL ${guard}
      |]

-- | The condition that a move adds to the claim token.
moveGuard :: DLQMove -> Text
moveGuard move = case move of
  MoveNow -> ""
  MoveIfHeld -> "AND claimed_by IS NOT NULL"
  MoveIfExhausted -> [text|AND ${sweepableGuard}|]

-- | Move a job to the DLQ in one statement. Copy the carried job columns
-- ('Arbiter.Core.Sql.Jobs.dlqCarriedCols') and the failure message.
moveToDLQSQL :: SchemaName -> TableName -> DLQMove -> Int64 -> Int64 -> Text -> Query Int64
moveToDLQSQL schemaName tableName move jobId cseq errorMsg =
  let tbl = jobQueueTable schemaName tableName
      dlqTbl = jobQueueDLQTable schemaName tableName
      guard = moveGuard move
      storedError = storableText errorMsg
   in [sql|
        WITH deleted_job AS (
          DELETE FROM ${tbl}
          WHERE id = #{jobId :: CInt8} AND claim_seq = #{cseq :: CInt8} ${guard}
          RETURNING *
        ),
        inserted_dlq AS (
          INSERT INTO ${dlqTbl} (job_id, ${dlqCarriedCols}, last_error)
          SELECT id, ${dlqCarriedCols}, #{storedError :: CText}
          FROM deleted_job
        )
        SELECT count(*) AS @{count :: CInt8} FROM deleted_job
      |]

-- | Up to @limit@ visible, unsuspended, uncancelled jobs with no attempts left.
selectExhaustedJobsSQL :: SchemaName -> TableName -> Int -> Query (Int64, Int64, Maybe Int64)
selectExhaustedJobsSQL schemaName tableName limit =
  let tbl = jobQueueTable schemaName tableName
      lim = intLiteral limit
   in [sql|
        SELECT @{id :: CInt8}, @{claim_seq :: CInt8}, @{parent_id :: Maybe CInt8}
        FROM ${tbl}
        WHERE ${sweepableGuard}
        ORDER BY id ASC
        LIMIT ${lim}
      |]

-- | Retry a DLQ job and its complete DLQ tree in one statement. Any member
-- identifies the tree. Restore the root, all descendants in the DLQ, and their
-- finalizers. Keep a finalizer suspended when it has children in the retry or the
-- main queue. Make it ready when it has no children. Re-suspend a main-queue
-- rollup parent that gains restored children, unless it is under a live lease. Refuse a
-- root whose parent is absent from the main queue or flagged for cancellation. Remove the
-- deduplication key during the retry. An @edit@ replaces its columns on the target row
-- only. Returns the target's restored row.
retryFromDLQSQL :: SchemaName -> TableName -> Int64 -> Maybe RowEdit -> Query (StoredJob payload)
retryFromDLQSQL schemaName tableName dlqId edit =
  let dlqTbl = jobQueueDLQTable schemaName tableName
      tbl = jobQueueTable schemaName tableName
      joinedEdit = editJoin edit
      vals = requeuedValsEditing ("parent_state" : foldMap editColumns edit) restoredColumn
      restoredColumn "parent_state" = withoutRestoredChildren
      restoredColumn column = targetEdited column
      -- A finalizer's snapshot without the children in this retry. Each reports its new
      -- outcome. The test keeps the scan of the children off the leaves.
      withoutRestoredChildren =
        [text|
          CASE WHEN dead.parent_state IS NOT NULL
            THEN dead.parent_state - ARRAY(SELECT child.job_id::text FROM deleted child WHERE child.parent_id = dead.job_id)
          END
        |]
      walk = dlqRetryTreeCte dlqTbl tbl dlqId
      canRetry = canRetryCte dlqTbl tbl
   in rows
        (jobRowCodec tableName)
        [sql|
        ${walk},
        ${canRetry},
        -- Delete all tree members from DLQ (guarded by can_retry)
        deleted AS (
          DELETE FROM ${dlqTbl}
          WHERE id IN (SELECT dlq_id FROM tree)
            AND (SELECT val FROM can_retry)
          RETURNING job_id, claim_seq, ${requeuedCols}
        ),
        -- Re-insert into the main queue. A rollup finalizer is suspended when
        -- it has children in this retry batch or in the main queue.
        inserted AS (
          INSERT INTO ${tbl} (id, attempts, claim_seq, suspended, ${requeuedCols})
          SELECT dead.job_id, 0, dead.claim_seq + 1,
                 CASE WHEN dead.parent_state IS NOT NULL
                   THEN EXISTS (SELECT 1 FROM deleted child WHERE child.parent_id = dead.job_id)
                     OR EXISTS (SELECT 1 FROM ${tbl} WHERE parent_id = dead.job_id)
                   ELSE FALSE
                 END,
                 ${vals}
          FROM deleted dead ${joinedEdit}
          RETURNING *
        ),
        -- Re-suspend any rollup parents already in the main queue that just
        -- got fresh children re-inserted under them, voiding a lapsed claim.
        parent_resuspend AS (
          UPDATE ${tbl}
          SET suspended = TRUE, claimed_by = NULL, claim_seq = claim_seq + 1, updated_at = NOW()
          WHERE parent_state IS NOT NULL
            AND id IN (SELECT DISTINCT parent_id FROM inserted WHERE parent_id IS NOT NULL)
            AND NOT suspended
            AND NOT (claimed_by IS NOT NULL AND not_visible_until IS NOT NULL AND not_visible_until > NOW())
        )
        SELECT ${jobReadColumns} FROM inserted WHERE id = (SELECT job_id FROM target)
      |]

-- | CTE binding @can_retry@ to whether the root's parent is absent or lives in the main
-- queue unflagged.
canRetryCte :: Text -> Text -> Query ()
canRetryCte dlqTbl tbl =
  [sql|
    can_retry AS (
      SELECT EXISTS (
        SELECT 1
        FROM root_job_id root
        JOIN ${dlqTbl} dead ON dead.job_id = root.job_id
        WHERE dead.parent_id IS NULL
           OR EXISTS (SELECT 1 FROM ${tbl} WHERE id = dead.parent_id AND cancel_requested_at IS NULL)
      ) AS val
    )
  |]

-- | Recursive CTEs binding @root_job_id@ to the root of the DLQ tree that holds
-- @dlqId@, and @tree@ to that tree's members.
dlqRetryTreeCte :: Text -> Text -> Int64 -> Query ()
dlqRetryTreeCte dlqTbl tbl dlqId =
  [sql|
    WITH RECURSIVE
    target AS (
      SELECT * FROM ${dlqTbl} WHERE id = #{dlqId :: CInt8}
    ),
    -- Walk up through DLQ ancestors to find the root of the tree.
    -- Stops when parent_id IS NULL, parent is in main queue, or
    -- parent is not found in DLQ (orphaned).
    ancestors AS (
      SELECT dead.job_id, dead.parent_id, 0 AS depth
      FROM ${dlqTbl} dead
      WHERE dead.job_id = (SELECT parent_id FROM target)
        AND (SELECT parent_id FROM target) IS NOT NULL
        AND NOT EXISTS (SELECT 1 FROM ${tbl} WHERE id = (SELECT parent_id FROM target))
      UNION ALL
      SELECT dead.job_id, dead.parent_id, ancestor.depth + 1
      FROM ${dlqTbl} dead
      JOIN ancestors ancestor ON dead.job_id = ancestor.parent_id
      WHERE ancestor.parent_id IS NOT NULL
        AND NOT EXISTS (SELECT 1 FROM ${tbl} WHERE id = ancestor.parent_id)
    ),
    -- Root is the topmost DLQ ancestor, or the target itself
    root_job_id AS (
      SELECT COALESCE(
        (SELECT job_id FROM ancestors ORDER BY depth DESC LIMIT 1),
        (SELECT job_id FROM target)
      ) AS job_id
    ),
    -- Walk down from root to collect all DLQ tree members
    tree AS (
      SELECT dead.id AS dlq_id, dead.job_id
      FROM ${dlqTbl} dead
      WHERE dead.job_id = (SELECT job_id FROM root_job_id)
      UNION ALL
      SELECT dead.id AS dlq_id, dead.job_id
      FROM ${dlqTbl} dead
      JOIN tree member ON dead.parent_id = member.job_id
    )
  |]

-- | The main-queue parent of the tree a DLQ retry restores.
dlqRetryParentSQL :: SchemaName -> TableName -> Int64 -> Query Int64
dlqRetryParentSQL schemaName tableName dlqId = dlqRetryParent schemaName tableName dlqId ""

-- | Lock the main-queue parent of the tree a DLQ retry restores.
lockDLQRetryParentSQL :: SchemaName -> TableName -> Int64 -> Query Int64
lockDLQRetryParentSQL schemaName tableName dlqId = dlqRetryParent schemaName tableName dlqId "FOR UPDATE"

dlqRetryParent :: SchemaName -> TableName -> Int64 -> Text -> Query Int64
dlqRetryParent schemaName tableName dlqId lockClause =
  let dlqTbl = jobQueueDLQTable schemaName tableName
      tbl = jobQueueTable schemaName tableName
      walk = dlqRetryTreeCte dlqTbl tbl dlqId
   in [sql|
        ${walk}
        SELECT @{id :: CInt8} FROM ${tbl}
        WHERE id = (SELECT dead.parent_id FROM ${dlqTbl} dead WHERE dead.job_id = (SELECT job_id FROM root_job_id))
        ${lockClause}
      |]

-- | Create and lock, in key order, the group summaries of the tree a DLQ retry restores
-- and of its parent. A retry the parent refuses creates none.
lockDLQRetryGroupsSQL :: SchemaName -> TableName -> Int64 -> Query ()
lockDLQRetryGroupsSQL schemaName tableName dlqId =
  let dlqTbl = jobQueueDLQTable schemaName tableName
      tbl = jobQueueTable schemaName tableName
      groupsTbl = jobQueueGroupsTable schemaName tableName
      walk = dlqRetryTreeCte dlqTbl tbl dlqId
      canRetry = canRetryCte dlqTbl tbl
   in [sql|
        ${walk},
        ${canRetry}
        INSERT INTO ${groupsTbl} (group_key)
        SELECT DISTINCT group_key FROM (
          SELECT dead.group_key FROM ${dlqTbl} dead WHERE dead.job_id IN (SELECT job_id FROM tree)
          UNION
          SELECT parent.group_key FROM ${tbl} parent
          JOIN ${dlqTbl} dead ON parent.id = dead.parent_id
          WHERE dead.job_id = (SELECT job_id FROM root_job_id)
        ) keys
        WHERE group_key IS NOT NULL AND (SELECT val FROM can_retry)
        ORDER BY group_key
        ${lockGroupKeyOnConflictSQL}
      |]

-- | Lock the DLQ rows of the tree a DLQ retry restores, by ascending id.
lockDLQRetryTreeSQL :: SchemaName -> TableName -> Int64 -> Query Int64
lockDLQRetryTreeSQL schemaName tableName dlqId =
  let dlqTbl = jobQueueDLQTable schemaName tableName
      tbl = jobQueueTable schemaName tableName
      walk = dlqRetryTreeCte dlqTbl tbl dlqId
   in [sql|
        ${walk}
        SELECT @{id :: CInt8} FROM ${dlqTbl}
        WHERE id IN (SELECT dlq_id FROM tree)
        ORDER BY id
        FOR UPDATE
      |]

-- | An edited column, taken from the edit on the target row and kept on the others.
targetEdited :: Text -> Text
targetEdited column =
  [text|CASE WHEN dead.job_id = (SELECT job_id FROM target) THEN edit.${column} ELSE dead.${column} END|]

-- | Whether a DLQ job with the given id exists.
dlqJobExistsSQL :: SchemaName -> TableName -> Int64 -> Query Bool
dlqJobExistsSQL schemaName tableName dlqId =
  let dlqTbl = jobQueueDLQTable schemaName tableName
   in [sql|SELECT EXISTS (SELECT 1 FROM ${dlqTbl} WHERE id = #{dlqId :: CInt8}) AS @{result :: CBool}|]

-- | 'moveToDLQSQL' over @unnest@ed @(id, claim_seq, error_msg)@ arrays. Locks rows in
-- descending id order. Returns the ids moved.
moveToDLQBatchSQL :: SchemaName -> TableName -> [Int64] -> [Int64] -> [Text] -> Query Int64
moveToDLQBatchSQL schemaName tableName ids cseqs errs =
  let tbl = jobQueueTable schemaName tableName
      dlqTbl = jobQueueDLQTable schemaName tableName
      locked = lockedByIdsCte tbl ids
      storedErrors = map storableText errs
   in [sql|
        WITH input_jobs AS (
          SELECT unnest(#{ids :: [CInt8]}::bigint[]) AS id,
                 unnest(#{cseqs :: [CInt8]}::bigint[]) AS expected_claim_seq,
                 unnest(#{storedErrors :: [CText]}::text[]) AS error_msg
        ),
        ${locked},
        deleted_jobs AS (
          DELETE FROM ${tbl} job
          USING input_jobs input_job
          WHERE job.id = input_job.id AND job.claim_seq = input_job.expected_claim_seq
            AND job.id IN (SELECT id FROM locked)
          RETURNING job.*, input_job.error_msg AS new_error
        ),
        inserted_dlq AS (
          INSERT INTO ${dlqTbl} (job_id, failed_at, ${dlqCarriedCols}, last_error)
          SELECT id, NOW(), ${dlqCarriedCols}, new_error
          FROM deleted_jobs
        )
        SELECT id AS @{result :: CInt8} FROM deleted_jobs
      |]

-- | Delete DLQ jobs by id, returning each one's id and parent id. Locks rows in
-- ascending id order, as 'lockDLQRetryTreeSQL' does.
deleteDLQJobsBatchSQL :: SchemaName -> TableName -> [Int64] -> Query (Int64, Maybe Int64)
deleteDLQJobsBatchSQL schemaName tableName dlqIds =
  let dlqTbl = jobQueueDLQTable schemaName tableName
   in [sql|
        WITH locked AS (
          SELECT id FROM ${dlqTbl} WHERE id = ANY(#{dlqIds :: [CInt8]})
          ORDER BY id
          FOR UPDATE
        )
        DELETE FROM ${dlqTbl} WHERE id IN (SELECT id FROM locked)
        RETURNING @{id :: CInt8}, @{parent_id :: Maybe CInt8}
      |]

-- | Up to @limit@ DLQ ids, oldest first, of rows that failed more than @retention@
-- seconds ago. A row whose parent is in the main queue is left out, because the parent reads
-- its error.
selectExpiredDLQSQL :: SchemaName -> TableName -> Int64 -> Int -> Query Int64
selectExpiredDLQSQL schemaName tableName retention limit =
  let dlqTbl = jobQueueDLQTable schemaName tableName
      tbl = jobQueueTable schemaName tableName
      lim = intLiteral limit
   in [sql|
        SELECT @{id :: CInt8} FROM ${dlqTbl} dead
        WHERE dead.failed_at < NOW() - (#{retention :: CInt8} * interval '1 second')
          AND NOT EXISTS (SELECT 1 FROM ${tbl} parent WHERE parent.id = dead.parent_id)
        ORDER BY dead.failed_at
        LIMIT ${lim}
      |]

-- | The parents of the given DLQ rows.
dlqParentIdsSQL :: SchemaName -> TableName -> [Int64] -> Query (Maybe Int64)
dlqParentIdsSQL schemaName tableName dlqIds =
  let dlqTbl = jobQueueDLQTable schemaName tableName
   in [sql|SELECT @{parent_id :: Maybe CInt8} FROM ${dlqTbl} WHERE id = ANY(#{dlqIds :: [CInt8]})|]

-- | Move every descendant of a rollup parent to the DLQ alongside it.
cascadeChildrenToDLQSQL :: SchemaName -> TableName -> Int64 -> Text -> Query Int64
cascadeChildrenToDLQSQL schemaName tableName parentId errorMsg =
  let tbl = jobQueueTable schemaName tableName
      dlqTbl = jobQueueDLQTable schemaName tableName
      cte = childDescendantsCte tbl parentId
      storedError = storableText errorMsg
   in [sql|
        ${cte},
        deleted AS (
          DELETE FROM ${tbl}
          WHERE id IN (SELECT id FROM descendants)
          RETURNING id, ${dlqCarriedCols}
        ),
        inserted_dlq AS (
          INSERT INTO ${dlqTbl} (job_id, ${dlqCarriedCols}, last_error)
          SELECT id, ${dlqCarriedCols}, #{storedError :: CText}
          FROM deleted
        )
        SELECT count(*) AS @{count :: CInt8} FROM deleted
      |]

-- | DLQ child count per parent, over a set of job ids.
countDLQChildrenBatchSQL :: SchemaName -> TableName -> [Int64] -> Query (Int64, Int64)
countDLQChildrenBatchSQL schemaName tableName jobIds =
  let dlqTbl = jobQueueDLQTable schemaName tableName
   in [sql|
        SELECT @{parent_id :: CInt8}, COUNT(*) AS @{count :: CInt8}
        FROM ${dlqTbl}
        WHERE parent_id = ANY(#{jobIds :: [CInt8]})
        GROUP BY parent_id
      |]

-- | List DLQ jobs under a dynamic WHERE and an @orderBy@ from 'Arbiter.Core.Sql.Jobs.buildDLQOrderBy'.
listDLQFilteredSQL
  :: SchemaName -> TableName -> Query () -> Text -> Int64 -> Int64 -> Query (Int64, UTCTime, StoredJob payload)
listDLQFilteredSQL schemaName tableName whereFrag orderBy limit offset =
  let dlqTbl = jobQueueDLQTable schemaName tableName
   in rows
        (dlqRowCodec tableName)
        [sql|
          SELECT ${allDLQColumns}
          FROM ${dlqTbl}
          ${whereFrag}
          ORDER BY ${orderBy}
          LIMIT #{limit :: CInt8} OFFSET #{offset :: CInt8}
        |]

-- | The ids of the DLQ jobs under a dynamic WHERE, oldest first.
dlqIdsFilteredSQL :: SchemaName -> TableName -> Query () -> Query Int64
dlqIdsFilteredSQL schemaName tableName whereFrag =
  let dlqTbl = jobQueueDLQTable schemaName tableName
   in [sql|SELECT @{id :: CInt8} FROM ${dlqTbl} ${whereFrag} ORDER BY id|]

-- | Count DLQ jobs under a dynamic WHERE.
countDLQFilteredSQL :: SchemaName -> TableName -> Query () -> Query Int64
countDLQFilteredSQL schemaName tableName whereFrag =
  let dlqTbl = jobQueueDLQTable schemaName tableName
   in countWhereSQL dlqTbl whereFrag
