{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}
{-# OPTIONS_HADDOCK not-home #-}

-- | Internal to the arbiter packages. Not covered by the PVP.
--
-- Tree SQL templates.
module Arbiter.Core.Sql.Tree
  ( pauseChildrenSQL
  , resumeChildrenSQL
  , lockedByIdsCte
  , childDescendantsCte
  , wakeParentCte
  , lockJobTreesSQL
  , lockJobTreesFromRootSQL
  , cancelJobCascadeSQL
  , forceCancelJobSQL
  , cancelTokenBump
  , deleteLapsedCancelledJobsSQL
  , deleteHeldCancelledJobsSQL
  , selectCancelledReapableJobsSQL
  , cancelJobTreeSQL
  , tryWakeAncestorSQL
  , treeRollupIdsSQL
  , suspendJobSQL
  , resumeJobSQL
  , beginSpawnSQL
  , spawnedAlreadySQL
  , getParentIdsSQL
  , advisoryXactLockAncestorsSQL
  , advisoryXactLockManySQL
  , jobLockKey
  , jobExistsSQL
  , insertResultSQL
  , insertResultsBatchSQL
  , getResultsByParentSQL
  , deleteResultsByParentsSQL
  , detachDLQChildrenSQL
  , getDLQChildErrorsByParentSQL
  , persistParentStateSQL
  , getParentStateSnapshotSQL
  , readChildResultsSQL
  ) where

import Data.Aeson (Value)
import Data.Int (Int64)
import Data.Text (Text)
import Data.UUID.Types (UUID)

import Arbiter.Core.Concurrency.Schema (arbiterConcurrencyTable)
import Arbiter.Core.Job.Schema
  ( SchemaName
  , TableName
  , cancelNotifyChannel
  , jobQueueDLQTable
  , jobQueueGroupsTable
  , jobQueueResultsTable
  , jobQueueTable
  )
import Arbiter.Core.Sql.QQ (sql)
import Arbiter.Core.Sql.Query (Query)
import Arbiter.Core.SqlLiterals (intLiteral, lockGroupKeyOnConflictSQL, textLiteral)

-- | Suspend every unsuspended visible job in a parent's subtree, lapsed leases included.
-- Moves each claim token, which voids a lapsed claim.
-- Jobs with a future visibility (delayed, backoff, throttled, leased) are skipped.
pauseChildrenSQL :: SchemaName -> TableName -> Int64 -> Query ()
pauseChildrenSQL schemaName tableName parentId =
  let tbl = jobQueueTable schemaName tableName
      cte = childDescendantsCte tbl parentId
      locked = lockDescendantsCte tbl
   in [sql|
        ${cte},
        ${locked}
        UPDATE ${tbl}
        SET suspended = TRUE, claimed_by = NULL, claim_seq = claim_seq + 1, updated_at = NOW()
        WHERE id IN (SELECT id FROM locked)
          AND NOT suspended
          AND (not_visible_until IS NULL OR not_visible_until <= NOW())
      |]

-- | Resume the suspended jobs in a parent's subtree. A finalizer with children still
-- in the queue stays suspended.
resumeChildrenSQL :: SchemaName -> TableName -> Int64 -> Query ()
resumeChildrenSQL schemaName tableName parentId =
  let tbl = jobQueueTable schemaName tableName
      cte = childDescendantsCte tbl parentId
      locked = lockDescendantsCte tbl
   in [sql|
        ${cte},
        ${locked}
        UPDATE ${tbl} job
        SET suspended = FALSE, updated_at = NOW()
        WHERE job.id IN (SELECT id FROM locked)
          AND job.suspended = TRUE
          AND NOT (
            job.parent_state IS NOT NULL
            AND EXISTS (SELECT 1 FROM ${tbl} child WHERE child.parent_id = job.id)
          )
      |]

-- | Recursive CTE binding @descendants@ to the rows @seed@ names and all of theirs.
-- The walk does not deduplicate.
descendantsFromCte :: Text -> Query () -> Query ()
descendantsFromCte tbl seed =
  let walk = descendantsAs tbl "UNION ALL" seed
   in [sql|WITH RECURSIVE ${walk}|]

-- | The @descendants@ CTE body. @setOp@ joins the seed rows and each step down.
descendantsAs :: Text -> Text -> Query () -> Query ()
descendantsAs tbl setOp seed =
  [sql|
    descendants AS (
      SELECT id FROM ${tbl} WHERE ${seed}
      ${setOp}
      SELECT job.id FROM ${tbl} job JOIN descendants descendant ON job.parent_id = descendant.id
    )
  |]

-- | 'descendantsFromCte' seeded from a parent's children, excluding the parent itself.
childDescendantsCte :: Text -> Int64 -> Query ()
childDescendantsCte tbl parentId = descendantsFromCte tbl [sql|parent_id = #{parentId :: CInt8}|]

-- | CTE binding @wake_parent@ to the suspended parent of @source@'s rows, resumed when no other child remains.
wakeParentCte :: Text -> Text -> Query ()
wakeParentCte tbl source =
  [sql|
    wake_parent AS (
      UPDATE ${tbl}
      SET suspended = FALSE, updated_at = NOW()
      WHERE id = (SELECT parent_id FROM ${source} WHERE parent_id IS NOT NULL)
        AND suspended = TRUE
        AND NOT EXISTS (
          SELECT 1 FROM ${tbl} child
          WHERE child.parent_id = (SELECT parent_id FROM ${source} WHERE parent_id IS NOT NULL)
            AND child.id NOT IN (SELECT id FROM ${source})
        )
      RETURNING id, group_key
    )
  |]

-- | 'descendantsFromCte' seeded from a job id.
descendantsCte :: Text -> Int64 -> Query ()
descendantsCte tbl jobId = descendantsFromCte tbl [sql|id = #{jobId :: CInt8}|]

-- | CTE binding @locked@ to the rows @descendants@ names, locked children-first to
-- match ack and force-cancel. Each row's columns are those of the version locked.
lockDescendantsCte :: Text -> Query ()
lockDescendantsCte tbl = lockRowsOfCte tbl "descendants"

-- | CTE binding @locked@ to the rows the CTE @source@ names, as 'lockDescendantsCte'.
lockRowsOfCte :: Text -> Text -> Query ()
lockRowsOfCte tbl source =
  [sql|
    locked AS (
      SELECT id, group_key, parent_id, concurrency_key, claimed_by FROM ${tbl}
      WHERE id IN (SELECT id FROM ${source})
      ORDER BY id DESC
      FOR UPDATE
    )
  |]

-- | CTE binding @locked@ to the ids named, locked in descending id order. The statement carries
-- @id IN (SELECT id FROM locked)@ to keep the CTE.
lockedByIdsCte :: Text -> [Int64] -> Query ()
lockedByIdsCte tbl ids =
  [sql|
    locked AS (
      SELECT id FROM ${tbl} WHERE id = ANY(#{ids :: [CInt8]})
      ORDER BY id DESC
      FOR UPDATE
    )
  |]

-- | Recursive CTEs binding @ancestors@ to the rows @seed@ names and every parent above
-- them, and @roots@ to the tops of those trees. Deduplicating. An orphan, whose walk
-- ends at a parent missing from the table, gives no root.
rootsFromCte :: Text -> Query () -> Query ()
rootsFromCte tbl seed =
  [sql|
    WITH RECURSIVE ancestors AS (
      SELECT id, parent_id FROM ${tbl} WHERE ${seed}
      UNION
      SELECT job.id, job.parent_id FROM ${tbl} job JOIN ancestors ancestor ON job.id = ancestor.parent_id
    ),
    roots AS (
      SELECT id FROM ancestors WHERE parent_id IS NULL
    )
  |]

-- | Recursive CTE binding @descendants@ to several roots and all of theirs. Their union
-- locks in one pass. Deduplicating.
descendantsOfCte :: Text -> [Int64] -> Query ()
descendantsOfCte tbl jobIds =
  let walk = descendantsAs tbl "UNION" [sql|id = ANY(#{jobIds :: [CInt8]})|]
   in [sql|WITH RECURSIVE ${walk}|]

-- | Lock the named jobs and all their descendants, several trees in one pass, plus the
-- named jobs' parents when @withParents@ is set. Locks rows in descending id order. Then
-- lock the group summaries of the locked rows in key order, and after them the concurrency
-- count rows of the claimed ones. Returns the named ids locked.
lockJobTreesSQL :: SchemaName -> TableName -> Bool -> [Int64] -> Query (Maybe Int64)
lockJobTreesSQL schemaName tableName withParents jobIds =
  let tbl = jobQueueTable schemaName tableName
      cte = descendantsOfCte tbl jobIds
      targets = targetsCte tbl withParents jobIds
      locked = lockRowsOfCte tbl "targets"
      groups = lockTreeGroupsCte (jobQueueGroupsTable schemaName tableName)
      counts = lockTreeCountsCte (arbiterConcurrencyTable schemaName)
   in [sql|
        ${cte},
        ${targets},
        ${locked},
        ${groups},
        ${counts}
        SELECT locked.id AS @{id :: Maybe CInt8}
        FROM (SELECT count(*) FROM tree_groups) held_groups
        CROSS JOIN (SELECT count(*) FROM tree_counts) held_counts
        LEFT JOIN locked ON locked.id = ANY(#{jobIds :: [CInt8]})
      |]

-- | CTE binding @targets@ to the @descendants@ ids, plus the named jobs' parents when
-- @withParents@ is set.
targetsCte :: Text -> Bool -> [Int64] -> Query ()
targetsCte tbl withParents jobIds =
  [sql|
    targets AS (
      SELECT id FROM descendants
      UNION
      SELECT parent_id FROM ${tbl}
      WHERE #{withParents :: CBool}::boolean AND id = ANY(#{jobIds :: [CInt8]}) AND parent_id IS NOT NULL
    )
  |]

-- | CTE that locks the group summaries of the @locked@ rows in key order, after the rows.
-- A row whose lock was waited on can name a group newer than the statement's snapshot. A
-- locking read does not see that group's summary. The insert conflicts with it and locks it.
lockTreeGroupsCte :: Text -> Query ()
lockTreeGroupsCte groupsTbl =
  [sql|
    tree_groups AS (
      INSERT INTO ${groupsTbl} (group_key)
      SELECT DISTINCT group_key FROM locked WHERE group_key IS NOT NULL ORDER BY group_key
      ${lockGroupKeyOnConflictSQL}
      RETURNING 1
    )
  |]

-- | CTE binding @tree_counts@ to the concurrency count rows of the claimed @locked@ rows,
-- locked in key order after the groups. A settle of an unclaimed row writes no count.
lockTreeCountsCte :: Text -> Query ()
lockTreeCountsCte countsTbl =
  [sql|
    tree_counts AS (
      SELECT 1 FROM ${countsTbl} tree_count
      WHERE tree_count.concurrency_key = ANY(ARRAY(
        SELECT locked.concurrency_key
        FROM locked CROSS JOIN (SELECT count(*) FROM tree_groups) grouped
        WHERE locked.concurrency_key IS NOT NULL AND locked.claimed_by IS NOT NULL
      ))
      ORDER BY tree_count.concurrency_key
      FOR UPDATE
    )
  |]

-- | Extend 'lockJobTreesSQL', parents included, to the complete tree of each named job.
-- This locks all rows that tree cancellation can delete. The named identifiers also start
-- the downward walk. An orphan locks its subtree. Returns the named ids locked.
lockJobTreesFromRootSQL :: SchemaName -> TableName -> [Int64] -> Query (Maybe Int64)
lockJobTreesFromRootSQL schemaName tableName jobIds =
  let tbl = jobQueueTable schemaName tableName
      cte = rootsFromCte tbl [sql|id = ANY(#{jobIds :: [CInt8]})|]
      walk = descendantsAs tbl "UNION" [sql|id = ANY(#{jobIds :: [CInt8]}) OR id IN (SELECT id FROM roots)|]
      targets = targetsCte tbl True jobIds
      locked = lockRowsOfCte tbl "targets"
      groups = lockTreeGroupsCte (jobQueueGroupsTable schemaName tableName)
      counts = lockTreeCountsCte (arbiterConcurrencyTable schemaName)
   in [sql|
        ${cte},
        ${walk},
        ${targets},
        ${locked},
        ${groups},
        ${counts}
        SELECT locked.id AS @{id :: Maybe CInt8}
        FROM (SELECT count(*) FROM tree_groups) held_groups
        CROSS JOIN (SELECT count(*) FROM tree_counts) held_counts
        LEFT JOIN locked ON locked.id = ANY(#{jobIds :: [CInt8]})
      |]

-- | Cancel a job and all its descendants recursively. Locks rows in descending id order.
-- Returns the ids deleted.
cancelJobCascadeSQL :: SchemaName -> TableName -> Int64 -> Query Int64
cancelJobCascadeSQL schemaName tableName jobId =
  let tbl = jobQueueTable schemaName tableName
      cte = descendantsCte tbl jobId
      locked = lockDescendantsCte tbl
   in [sql|
        ${cte},
        ${locked},
        deleted AS (
          DELETE FROM ${tbl} WHERE id IN (SELECT id FROM locked)
          RETURNING id
        )
        SELECT @{id :: CInt8} FROM deleted
      |]

-- | Force-cancel a job subtree. Flags still-live claimed jobs and bumps their claim
-- token once, deletes the rest, and NOTIFYs every claimed job affected.
forceCancelJobSQL :: SchemaName -> TableName -> Int64 -> Query Int64
forceCancelJobSQL schemaName tableName jobId =
  let tbl = jobQueueTable schemaName tableName
      cte = descendantsCte tbl jobId
      chan = textLiteral (cancelNotifyChannel schemaName tableName)
   in [sql|
        ${cte},
        locked AS (
          SELECT id, claimed_by, not_visible_until
          FROM ${tbl}
          WHERE id IN (SELECT id FROM descendants)
          ORDER BY id DESC
          FOR UPDATE
        ),
        cancelled AS (
          UPDATE ${tbl} job
          SET cancel_requested_at = COALESCE(job.cancel_requested_at, NOW()),
              claim_seq = job.claim_seq + CASE WHEN job.cancel_requested_at IS NULL THEN #{cancelTokenBump :: CInt8} ELSE 0 END
          FROM locked held
          WHERE job.id = held.id
            AND held.claimed_by IS NOT NULL
            AND held.not_visible_until IS NOT NULL AND held.not_visible_until > NOW()
          RETURNING job.id, job.claimed_by
        ),
        deleted AS (
          DELETE FROM ${tbl} job
          USING locked held
          WHERE job.id = held.id
            AND (held.claimed_by IS NULL OR held.not_visible_until IS NULL OR held.not_visible_until <= NOW())
          RETURNING job.id, job.claimed_by
        ),
        notif AS (
          SELECT pg_notify(
            ${chan},
            json_build_object('worker_id', notified.claimed_by, 'job_id', notified.id)::text
          )
          FROM (
            SELECT id, claimed_by FROM cancelled
            UNION ALL
            SELECT id, claimed_by FROM deleted WHERE claimed_by IS NOT NULL
          ) notified
        )
        SELECT ((SELECT count(*) FROM cancelled) + (SELECT count(*) FROM deleted))::int8 AS @{count :: CInt8}
        WHERE (SELECT count(*) FROM notif) >= 0
      |]

-- | The amount that a force-cancel flag adds to the claim token.
cancelTokenBump :: Int64
cancelTokenBump = 1

-- | Delete the force-cancel-flagged jobs that have no live lease.
deleteLapsedCancelledJobsSQL :: SchemaName -> TableName -> [Int64] -> Query (Int64, Maybe Int64)
deleteLapsedCancelledJobsSQL schemaName tableName jobIds =
  let tbl = jobQueueTable schemaName tableName
   in deleteLockedSQL
        tbl
        [sql|
          SELECT job.id FROM ${tbl} job
          WHERE job.id = ANY(#{jobIds :: [CInt8]})
            AND job.cancel_requested_at IS NOT NULL
            AND (job.not_visible_until IS NULL OR job.not_visible_until <= NOW())
          ORDER BY job.id DESC
          FOR UPDATE
        |]

-- | Delete the force-cancel-flagged jobs that @owner@ holds.
-- Each pair is a job id and the claim token that its claim returned.
deleteHeldCancelledJobsSQL :: SchemaName -> TableName -> UUID -> [(Int64, Int64)] -> Query (Int64, Maybe Int64)
deleteHeldCancelledJobsSQL schemaName tableName owner claims =
  let tbl = jobQueueTable schemaName tableName
      ids = map fst claims
      tokens = map snd claims
   in deleteLockedSQL
        tbl
        [sql|
          SELECT job.id FROM ${tbl} job
          JOIN unnest(#{ids :: [CInt8]}::bigint[], #{tokens :: [CInt8]}::bigint[]) AS held(id, claim_seq)
            ON held.id = job.id AND job.claim_seq = held.claim_seq + #{cancelTokenBump :: CInt8}
          WHERE job.cancel_requested_at IS NOT NULL
            AND job.claimed_by = #{owner :: CUuid}
          ORDER BY job.id DESC
          FOR UPDATE OF job
        |]

-- | Delete the rows that @locked@ selects. Returns each id and its parent id.
deleteLockedSQL :: Text -> Query () -> Query (Int64, Maybe Int64)
deleteLockedSQL tbl locked =
  [sql|
    WITH locked AS (${locked})
    DELETE FROM ${tbl} WHERE id IN (SELECT id FROM locked)
    RETURNING @{id :: CInt8}, @{parent_id :: Maybe CInt8}
  |]

-- | Flagged jobs whose lease has lapsed. The reaper deletes them and resumes their
-- parents.
selectCancelledReapableJobsSQL :: SchemaName -> TableName -> Int -> Query Int64
selectCancelledReapableJobsSQL schemaName tableName limit =
  let tbl = jobQueueTable schemaName tableName
      lim = intLiteral limit
   in [sql|
        SELECT @{id :: CInt8}
        FROM ${tbl}
        WHERE cancel_requested_at IS NOT NULL
          AND (not_visible_until IS NULL OR not_visible_until <= NOW())
        ORDER BY id ASC
        LIMIT ${lim}
      |]

-- | Cancel an entire job tree by walking up from any node to the root,
-- then cascade-deleting everything from the root down. Locks rows in descending id
-- order. Deletes nothing for an orphan. Returns the ids deleted.
cancelJobTreeSQL :: SchemaName -> TableName -> Int64 -> Query Int64
cancelJobTreeSQL schemaName tableName jobId =
  let tbl = jobQueueTable schemaName tableName
      cte = rootsFromCte tbl [sql|id = #{jobId :: CInt8}|]
      walk = descendantsAs tbl "UNION ALL" [sql|id IN (SELECT id FROM roots)|]
      locked = lockDescendantsCte tbl
   in [sql|
        ${cte},
        ${walk},
        ${locked},
        deleted AS (
          DELETE FROM ${tbl} WHERE id IN (SELECT id FROM locked)
          RETURNING id
        )
        SELECT @{id :: CInt8} FROM deleted
      |]

-- | Resume a suspended parent for its completion round, once no child of it is left in
-- the main queue.
tryWakeAncestorSQL :: SchemaName -> TableName -> Int64 -> Query ()
tryWakeAncestorSQL schemaName tableName ancestorId =
  let tbl = jobQueueTable schemaName tableName
   in [sql|
        UPDATE ${tbl}
        SET suspended = FALSE, updated_at = NOW()
        WHERE id = #{ancestorId :: CInt8}
          AND suspended = TRUE
          AND NOT EXISTS (SELECT 1 FROM ${tbl} child WHERE child.parent_id = #{ancestorId :: CInt8})
      |]

-- | Rollup finalizer ids in a job's subtree, the job itself included. Read before a DLQ
-- move.
treeRollupIdsSQL :: SchemaName -> TableName -> Int64 -> Query Int64
treeRollupIdsSQL schemaName tableName jobId =
  let tbl = jobQueueTable schemaName tableName
   in [sql|
        WITH RECURSIVE descendants AS (
          SELECT id, parent_state FROM ${tbl} WHERE id = #{jobId :: CInt8}
          UNION ALL
          SELECT job.id, job.parent_state FROM ${tbl} job JOIN descendants descendant ON job.parent_id = descendant.id
        )
        SELECT id AS @{result :: CInt8} FROM descendants WHERE parent_state IS NOT NULL
      |]

-- | Mark a claimed, childless job as a rollup finalizer, matched on the claim token.
-- The ack's suspend branch refunds the attempt.
beginSpawnSQL :: SchemaName -> TableName -> Int64 -> Int64 -> Query ()
beginSpawnSQL schemaName tableName jobId cseq =
  let tbl = jobQueueTable schemaName tableName
   in [sql|
        UPDATE ${tbl}
        SET parent_state = '{}'::jsonb, updated_at = NOW()
        WHERE id = #{jobId :: CInt8} AND claim_seq = #{cseq :: CInt8}
          AND NOT suspended AND claimed_by IS NOT NULL
          AND NOT EXISTS (SELECT 1 FROM ${tbl} child WHERE child.parent_id = #{jobId :: CInt8})
      |]

-- | Whether a job has already spawned a round under the given claim token.
spawnedAlreadySQL :: SchemaName -> TableName -> Int64 -> Int64 -> Query Bool
spawnedAlreadySQL schemaName tableName jobId cseq =
  let tbl = jobQueueTable schemaName tableName
   in [sql|
        SELECT (suspended OR EXISTS (SELECT 1 FROM ${tbl} child WHERE child.parent_id = #{jobId :: CInt8})) AS @{spawned :: CBool}
        FROM ${tbl}
        WHERE id = #{jobId :: CInt8} AND claim_seq = #{cseq :: CInt8}
      |]

-- | Suspend a job, making it unclaimable, and void a lapsed claim. Refuses an in-flight job.
suspendJobSQL :: SchemaName -> TableName -> Int64 -> Query ()
suspendJobSQL schemaName tableName jobId =
  let tbl = jobQueueTable schemaName tableName
   in [sql|
        UPDATE ${tbl}
        SET suspended = TRUE, claimed_by = NULL, claim_seq = claim_seq + 1, updated_at = NOW()
        WHERE id = #{jobId :: CInt8}
          AND NOT suspended
          AND NOT (claimed_by IS NOT NULL AND not_visible_until IS NOT NULL AND not_visible_until > NOW())
      |]

-- | Resume a suspended job. Refuses a finalizer with children still in the main queue.
-- A child in the DLQ is terminal. The finalizer reads its error through
-- 'readChildResultsSQL' and decides for itself.
resumeJobSQL :: SchemaName -> TableName -> Int64 -> Query ()
resumeJobSQL schemaName tableName jobId =
  let tbl = jobQueueTable schemaName tableName
   in [sql|
        UPDATE ${tbl}
        SET suspended = FALSE, updated_at = NOW()
        WHERE id = #{jobId :: CInt8} AND suspended = TRUE
          AND NOT (
            parent_state IS NOT NULL
            AND EXISTS (SELECT 1 FROM ${tbl} child WHERE child.parent_id = ${tbl}.id)
          )
      |]

-- | Check whether a job with the given id exists.
jobExistsSQL :: SchemaName -> TableName -> Int64 -> Query Bool
jobExistsSQL schemaName tableName jobId =
  let tbl = jobQueueTable schemaName tableName
   in [sql|SELECT EXISTS (SELECT 1 FROM ${tbl} WHERE id = #{jobId :: CInt8}) AS @{result :: CBool}|]

-- | Take the transaction-scoped advisory locks of the jobs named and of every ancestor
-- above them, ascending, in one round trip. With @shareAbove@, ancestors more than one
-- level above every named job take shared locks and the rest take exclusive locks.
-- Otherwise every lock is exclusive.
advisoryXactLockAncestorsSQL :: SchemaName -> TableName -> Bool -> [Int64] -> Query (Maybe Text)
advisoryXactLockAncestorsSQL schemaName tableName shareAbove jobIds =
  let tbl = jobQueueTable schemaName tableName
      key = jobLockKey schemaName tableName
   in [sql|
        WITH RECURSIVE ancestors AS (
          SELECT id, parent_id, 0 AS depth FROM ${tbl} WHERE id = ANY(#{jobIds :: [CInt8]})
          UNION
          SELECT
            ancestor.parent_id,
            (SELECT parent.parent_id FROM ${tbl} parent WHERE parent.id = ancestor.parent_id),
            ancestor.depth + 1
          FROM ancestors ancestor
          WHERE ancestor.parent_id IS NOT NULL
        ),
        levels AS (
          SELECT id, min(depth) AS depth FROM ancestors GROUP BY id
        )
        SELECT (CASE
          WHEN #{shareAbove :: CBool}::boolean AND depth > 1
            THEN pg_advisory_xact_lock_shared(hashtextextended(#{key :: CText}, id))
          ELSE pg_advisory_xact_lock(hashtextextended(#{key :: CText}, id))
        END)::text AS @{result :: Maybe CText}
        FROM levels
        ORDER BY id
      |]

-- | Fetch the parent ids of several jobs.
getParentIdsSQL :: SchemaName -> TableName -> [Int64] -> Query (Maybe Int64)
getParentIdsSQL schemaName tableName jobIds =
  let tbl = jobQueueTable schemaName tableName
   in [sql|SELECT @{parent_id :: Maybe CInt8} FROM ${tbl} WHERE id = ANY(#{jobIds :: [CInt8]})|]

-- | The @schema.table@ string that keys a queue's job advisory locks.
jobLockKey :: SchemaName -> TableName -> Text
jobLockKey schemaName tableName = schemaName <> "." <> tableName

-- | Take the transaction-scoped advisory locks of the ids named, ascending, in one
-- round trip.
advisoryXactLockManySQL :: SchemaName -> TableName -> [Int64] -> Query (Maybe Text)
advisoryXactLockManySQL schemaName tableName pids =
  let key = jobLockKey schemaName tableName
   in [sql|SELECT pg_advisory_xact_lock(hashtextextended(#{key :: CText}, id))::text AS @{result :: Maybe CText} FROM unnest(#{pids :: [CInt8]}::bigint[]) AS job_ids(id) ORDER BY id|]

-- ---------------------------------------------------------------------------
-- Results Table Operations
-- ---------------------------------------------------------------------------

-- | Insert a child's result into the results table.
insertResultSQL :: SchemaName -> TableName -> Int64 -> Int64 -> Value -> Query ()
insertResultSQL schemaName tableName parentId childId result =
  let resultsTbl = jobQueueResultsTable schemaName tableName
   in [sql|
        INSERT INTO ${resultsTbl} (parent_id, child_id, result)
        VALUES (#{parentId :: CInt8}, #{childId :: CInt8}, #{result :: CJsonb})
        ON CONFLICT (parent_id, child_id) DO UPDATE SET result = EXCLUDED.result
      |]

-- | 'insertResultSQL' for several children in one statement.
insertResultsBatchSQL :: SchemaName -> TableName -> [Int64] -> [Int64] -> [Value] -> Query ()
insertResultsBatchSQL schemaName tableName parentIds childIds results =
  let resultsTbl = jobQueueResultsTable schemaName tableName
   in [sql|
        INSERT INTO ${resultsTbl} (parent_id, child_id, result)
        SELECT parent_id, child_id, result FROM (
          SELECT unnest(#{parentIds :: [CInt8]}::bigint[]) AS parent_id,
                 unnest(#{childIds :: [CInt8]}::bigint[]) AS child_id,
                 unnest(#{results :: [CJsonb]}::jsonb[]) AS result
        ) src
        ON CONFLICT (parent_id, child_id) DO UPDATE SET result = EXCLUDED.result
      |]

-- | Get all child results for a parent from the results table.
getResultsByParentSQL :: SchemaName -> TableName -> Int64 -> Query (Int64, Value)
getResultsByParentSQL schemaName tableName parentId =
  let resultsTbl = jobQueueResultsTable schemaName tableName
   in [sql|
        SELECT @{child_id :: CInt8}, @{result :: CJsonb} FROM ${resultsTbl} WHERE parent_id = #{parentId :: CInt8}
      |]

-- | Drop the stored child results of each parent.
deleteResultsByParentsSQL :: SchemaName -> TableName -> [Int64] -> Query ()
deleteResultsByParentsSQL schemaName tableName parentIds =
  let resultsTbl = jobQueueResultsTable schemaName tableName
   in [sql|DELETE FROM ${resultsTbl} WHERE parent_id = ANY(#{parentIds :: [CInt8]})|]

-- | Detach a parent's DLQ children.
detachDLQChildrenSQL :: SchemaName -> TableName -> Int64 -> Query ()
detachDLQChildrenSQL schemaName tableName parentId =
  let dlqTbl = jobQueueDLQTable schemaName tableName
   in [sql|UPDATE ${dlqTbl} SET parent_id = NULL WHERE parent_id = #{parentId :: CInt8}|]

-- | Get DLQ child errors for a parent, one @(job_id, last_error)@ row per DLQ'd child.
getDLQChildErrorsByParentSQL :: SchemaName -> TableName -> Int64 -> Query (Int64, Maybe Text)
getDLQChildErrorsByParentSQL schemaName tableName parentId =
  let dlqTbl = jobQueueDLQTable schemaName tableName
   in [sql|
        SELECT @{job_id :: CInt8}, @{last_error :: Maybe CText} FROM ${dlqTbl} WHERE parent_id = #{parentId :: CInt8}
      |]

-- | Snapshot child results into @parent_state@ before a DLQ move.
persistParentStateSQL :: SchemaName -> TableName -> Int64 -> Value -> Query ()
persistParentStateSQL schemaName tableName jobId parentState =
  let tbl = jobQueueTable schemaName tableName
   in [sql|
        UPDATE ${tbl} SET parent_state = #{parentState :: CJsonb}, updated_at = NOW() WHERE id = #{jobId :: CInt8}
      |]

-- | Read a job's raw @parent_state@ snapshot.
getParentStateSnapshotSQL :: SchemaName -> TableName -> Int64 -> Query (Maybe Value)
getParentStateSnapshotSQL schemaName tableName jobId =
  let tbl = jobQueueTable schemaName tableName
   in [sql|SELECT @{parent_state :: Maybe CJsonb} FROM ${tbl} WHERE id = #{jobId :: CInt8}|]

-- | A rollup finalizer's child results, DLQ child errors, and @parent_state@ snapshot in
-- one query, tagged @r@, @e@ and @s@ respectively.
readChildResultsSQL
  :: SchemaName -> TableName -> Int64 -> Query (Text, Maybe Int64, Maybe Value, Maybe Text, Maybe Int64)
readChildResultsSQL schemaName tableName parentId =
  let resultsTbl = jobQueueResultsTable schemaName tableName
      dlqTbl = jobQueueDLQTable schemaName tableName
      tbl = jobQueueTable schemaName tableName
   in [sql|
        SELECT 'r'::text AS @{source :: CText}, @{child_id :: Maybe CInt8}, @{result :: Maybe CJsonb},
               NULL::text AS @{error :: Maybe CText}, NULL::bigint AS @{dlq_pk :: Maybe CInt8}
        FROM ${resultsTbl} WHERE parent_id = #{parentId :: CInt8}
        UNION ALL
        SELECT 'e' AS source, job_id AS child_id, NULL::jsonb AS result, last_error AS error, id AS dlq_pk
        FROM ${dlqTbl} WHERE parent_id = #{parentId :: CInt8}
        UNION ALL
        SELECT 's' AS source, NULL::bigint AS child_id, parent_state AS result, NULL::text AS error,
               NULL::bigint AS dlq_pk
        FROM ${tbl} WHERE id = #{parentId :: CInt8} AND parent_state IS NOT NULL
      |]
