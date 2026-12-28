{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}
{-# OPTIONS_HADDOCK not-home #-}

-- | Internal to the arbiter packages. Not covered by the PVP.
--
-- Lifecycle SQL templates.
module Arbiter.Core.Sql.Lifecycle
  ( smartAckJobSQL
  , smartAckJobsBatchSQL
  , setVisibilityTimeoutSQL
  , setVisibilityTimeoutBatchSQL
  , updateJobForRetrySQL
  , releaseJobSQL
  , releaseJobsBatchSQL
  , promoteJobSQL
  , rescheduleJobSQL
  ) where

import Data.Int (Int32, Int64)
import Data.Text (Text)
import Data.Time (UTCTime)
import NeatInterpolation (text)

import Arbiter.Core.Codec (storableText)
import Arbiter.Core.Concurrency.Schema (arbiterConcurrencyTable)
import Arbiter.Core.Job.Schema (SchemaName, TableName, jobQueueGroupsTable, jobQueueTable)
import Arbiter.Core.Job.Schema.Groups (inFlightPredicate)
import Arbiter.Core.Job.Types (JobId (..), JobRead, claimSeq, claimedBy, primaryKey)
import Arbiter.Core.Sql.Archive (archiveAckCte)
import Arbiter.Core.Sql.Groups (settleGroupLocksCte)
import Arbiter.Core.Sql.QQ (sql, stmt)
import Arbiter.Core.Sql.Query (Query, mwhen, sepBy)
import Arbiter.Core.Sql.Tree (lockedByIdsCte, wakeParentCte)
import Arbiter.Core.SqlLiterals (attemptsLeftSQL)

-- | Parent-aware ack. Deletes a childless job, suspends one whose children are still
-- running, and wakes a suspended parent whose last child left the queue. The suspend ends
-- the claim. Returns 1, or 0 for a job gone, reclaimed, cancelled or already acked. When
-- @archiveEnabled@, the deleted row is teed into the archive per-row on @archive_for@.
smartAckJobSQL :: SchemaName -> TableName -> Bool -> Int64 -> Int64 -> Query Int64
smartAckJobSQL schemaName tableName archiveEnabled =
  let tbl = jobQueueTable schemaName tableName
      returning = if archiveEnabled then "*" else "id, parent_id, group_key" :: Text
      archived = mwhen archiveEnabled (archiveAckCte schemaName tableName "ack")
      wakeParent = wakeParentCte tbl "ack"
      groupLocks = settleGroupLocksCte schemaName tableName "ack" ["wake_parent"]
   in [stmt|
        WITH ack AS (
          DELETE FROM ${tbl}
          WHERE id = #{jobId :: CInt8} AND claim_seq = #{cseq :: CInt8}
            AND NOT EXISTS (SELECT 1 FROM ${tbl} WHERE parent_id = #{jobId :: CInt8})
          RETURNING ${returning}
        ),
        ${archived}
        suspend AS (
          UPDATE ${tbl}
          SET suspended = TRUE, not_visible_until = NULL, claimed_by = NULL, claim_seq = claim_seq + 1,
              attempts = GREATEST(attempts - 1, 0), updated_at = NOW()
          WHERE id = #{jobId :: CInt8} AND claim_seq = #{cseq :: CInt8}
            AND NOT EXISTS (SELECT 1 FROM ack)
            AND EXISTS (SELECT 1 FROM ${tbl} WHERE parent_id = #{jobId :: CInt8})
          RETURNING id
        ),
        ${wakeParent},
        ${groupLocks}
        SELECT
          (SELECT count(*) FROM ack) + (SELECT count(*) FROM suspend) AS @{result :: CInt8}
        FROM (SELECT count(*) FROM group_locks) held
      |]

-- | Set-based smart ack over @unnest@ed @(id, claim_seq)@ arrays. Deletes leaves,
-- suspends finalizers that still have children, ending their claims, and wakes parents
-- whose last child completed. A finalizer acked with its last children is left ready
-- instead. The wake check excludes acked children explicitly. Returns the ids acked,
-- suspended or left ready. Gone, already acked or reclaimed jobs are absent. Locks rows in
-- descending id order. An ack that suspends a row then locks the group summaries and the
-- concurrency count rows, each in key order. The caller holds the parent locks.
smartAckJobsBatchSQL :: SchemaName -> TableName -> Bool -> [Int64] -> [Int64] -> Query Int64
smartAckJobsBatchSQL schemaName tableName archiveEnabled =
  let tbl = jobQueueTable schemaName tableName
      returning = if archiveEnabled then "job.*" else "job.id, job.parent_id, job.group_key" :: Text
      archived = mwhen archiveEnabled (archiveAckCte schemaName tableName "ack")
      groupLocks = settleGroupLocksCte schemaName tableName "ack" ["suspend", "wake_parent"]
      countsTbl = arbiterConcurrencyTable schemaName
   in [stmt|
        WITH input AS (
          SELECT unnest(#{ids :: [CInt8]}::bigint[]) AS id, unnest(#{cseqs :: [CInt8]}::bigint[]) AS cseq
        ),
        locked AS (
          SELECT id, concurrency_key, claimed_by FROM ${tbl} WHERE id = ANY(#{ids :: [CInt8]})
          ORDER BY id DESC
          FOR UPDATE
        ),
        ack AS (
          DELETE FROM ${tbl} job
          USING input input_row
          WHERE job.id = input_row.id AND job.claim_seq = input_row.cseq
            AND job.id IN (SELECT id FROM locked)
            AND NOT EXISTS (SELECT 1 FROM ${tbl} child WHERE child.parent_id = job.id)
          RETURNING ${returning}
        ),
        ${archived}
        suspend AS (
          UPDATE ${tbl} job
          SET suspended = EXISTS (
                SELECT 1 FROM ${tbl} child
                WHERE child.parent_id = job.id AND NOT EXISTS (SELECT 1 FROM ack acked WHERE acked.id = child.id)
              ),
              not_visible_until = NULL, claimed_by = NULL, claim_seq = job.claim_seq + 1,
              attempts = GREATEST(job.attempts - 1, 0), updated_at = NOW()
          FROM input input_row
          WHERE job.id = input_row.id AND job.claim_seq = input_row.cseq
            AND job.id IN (SELECT id FROM locked)
            AND NOT EXISTS (SELECT 1 FROM ack acked WHERE acked.id = job.id)
            AND EXISTS (SELECT 1 FROM ${tbl} child WHERE child.parent_id = job.id)
          RETURNING job.id, job.group_key
        ),
        wake_parent AS (
          UPDATE ${tbl} parent
          SET suspended = FALSE, updated_at = NOW()
          WHERE parent.id IN (SELECT DISTINCT parent_id FROM ack WHERE parent_id IS NOT NULL)
            AND parent.suspended = TRUE
            AND NOT EXISTS (
              SELECT 1 FROM ${tbl} child
              WHERE child.parent_id = parent.id
                AND NOT EXISTS (SELECT 1 FROM ack acked WHERE acked.id = child.id)
            )
          RETURNING parent.id, parent.group_key
        ),
        ${groupLocks},
        settled AS (
          SELECT id FROM ack UNION SELECT id FROM suspend
        ),
        count_locks AS (
          SELECT 1 FROM ${countsTbl} locked_count
          WHERE EXISTS (SELECT 1 FROM suspend)
            AND locked_count.concurrency_key = ANY(ARRAY(
              SELECT locked.concurrency_key
              FROM locked CROSS JOIN (SELECT count(*) FROM group_locks) grouped
              WHERE locked.concurrency_key IS NOT NULL AND locked.claimed_by IS NOT NULL
                AND locked.id IN (SELECT id FROM settled)
            ))
          ORDER BY locked_count.concurrency_key
          FOR UPDATE
        )
        SELECT @{id :: CInt8} FROM settled
        CROSS JOIN (SELECT count(*) FROM group_locks) held_groups
        CROSS JOIN (SELECT count(*) FROM count_locks) held_counts
      |]

-- | Whether a positive extension may push out the row: its deadline is still ahead, or has
-- passed while the row names a holder and no other claim holds a live lease in its group.
-- Reads the clock, which passes the deadline inside a long transaction too. Jobs taken by
-- one claim share its holder and time.
extendablePred :: Text -> Text
extendablePred tbl =
  let inFlight = inFlightPredicate "live."
   in [text|
        (job.not_visible_until > clock_timestamp()
         OR (job.not_visible_until IS NOT NULL AND job.claimed_by IS NOT NULL AND NOT EXISTS (
           SELECT 1 FROM ${tbl} live
           WHERE live.group_key = job.group_key AND live.id <> job.id
             AND ${inFlight}
             AND live.claimed_by IS NOT NULL
             AND (live.claimed_by, live.last_attempted_at)
                 IS DISTINCT FROM (job.claimed_by, job.last_attempted_at)
         )))
      |]

-- | Extend a job's visibility timeout. Matches on the claim token and does not check
-- which worker holds it. Suspended rows hold no lease. A released claim is not extended. @secs@ at or below 0 clears the lease. A
-- cancel-flagged row's lease can be cleared but not extended. A cleared lease stays
-- cleared, and 'extendablePred' limits the extension of a lapsed one.
-- Waits for the group summary after updating the row, in the triggers' lock order, and
-- holds it until the transaction ends. Returns the number of rows updated.
setVisibilityTimeoutSQL :: SchemaName -> TableName -> Double -> Int64 -> Int64 -> Query Int64
setVisibilityTimeoutSQL schemaName tableName secs jobId cseq =
  let tbl = jobQueueTable schemaName tableName
      groupsTbl = jobQueueGroupsTable schemaName tableName
      leaseUntil = leaseDeadline secs
      extendable = extendablePred tbl
      extending = mwhen (secs > 0) [sql|AND job.claimed_by IS NOT NULL AND job.cancel_requested_at IS NULL AND ${extendable}|]
   in [sql|
        WITH updated AS (
          UPDATE ${tbl} job
          SET not_visible_until = ${leaseUntil},
              updated_at = NOW()
          WHERE job.id = #{jobId :: CInt8} AND job.claim_seq = #{cseq :: CInt8} AND NOT job.suspended
            ${extending}
          RETURNING job.group_key
        ),
        group_locks AS (
          SELECT 1 FROM ${groupsTbl} held
          WHERE held.group_key IN (SELECT group_key FROM updated)
          FOR UPDATE
        )
        SELECT @{updated_rows :: CInt8}
        FROM (SELECT count(*) AS updated_rows FROM updated) counted
        CROSS JOIN (SELECT count(*) FROM group_locks) held
      |]

-- | 'setVisibilityTimeoutSQL' over a batch, for the heartbeat. Updates every job still
-- under this claim, held by the same worker and unsuspended, and reports per row whether
-- the update landed alongside its claim token, holder, cancel flag and suspension.
-- A positive @secs@ only moves an existing lease later. It keeps a longer lease and leaves a
-- cleared one cleared. It does not extend a cancel-flagged row. @secs@ at or below 0 clears
-- the lease. A row that another transaction holds reads back unchanged, as does a clear whose
-- group summary another transaction holds. The caller attaches the row decoder.
--
-- The locks are job rows by descending id, then group summaries by ascending key.
setVisibilityTimeoutBatchSQL :: SchemaName -> TableName -> Double -> [JobRead payload] -> Query ()
setVisibilityTimeoutBatchSQL schemaName tableName secs jobs =
  let tbl = jobQueueTable schemaName tableName
      groupsTbl = jobQueueGroupsTable schemaName tableName
      leaseUntil = leaseDeadline secs
      ids = map (unJobId . primaryKey) jobs
      valuesFrag = sepBy "," (map inputRow jobs)
      inputRow job =
        let jid = unJobId (primaryKey job)
            cseq = claimSeq job
            holder = claimedBy job
         in [sql|(#{jid :: CInt8}, #{cseq :: CInt8}, #{holder :: Maybe CUuid})|]
      clearing = secs <= 0
      groupLocks =
        mwhen
          clearing
          [sql|
        held_groups AS MATERIALIZED (
          SELECT group_key FROM ${groupsTbl}
          WHERE group_key IN (SELECT group_key FROM locked WHERE group_key IS NOT NULL)
          ORDER BY group_key
          FOR UPDATE SKIP LOCKED
        ),
          |]
      groupFree =
        mwhen
          clearing
          [sql|
            AND (job.group_key IS NULL
                 OR job.group_key IN (SELECT group_key FROM held_groups)
                 OR NOT EXISTS (SELECT 1 FROM ${groupsTbl} summary WHERE summary.group_key = job.group_key))
          |]
      deadline
        | clearing = leaseUntil
        | otherwise = [sql|GREATEST(job.not_visible_until, ${leaseUntil})|]
      extendable = extendablePred tbl
      leased =
        mwhen
          (not clearing)
          [sql|AND job.claimed_by IS NOT NULL AND job.cancel_requested_at IS NULL AND ${extendable}|]
   in [sql|
        WITH input_jobs AS (
          SELECT input_values.id::bigint AS id,
                 input_values.expected_claim_seq::bigint AS expected_claim_seq,
                 input_values.expected_claimed_by::uuid AS expected_claimed_by
          FROM (VALUES ${valuesFrag}) AS input_values(id, expected_claim_seq, expected_claimed_by)
        ),
        locked AS MATERIALIZED (
          SELECT id, group_key FROM ${tbl} job
          WHERE job.id = ANY(#{ids :: [CInt8]})
          ORDER BY id DESC
          FOR UPDATE SKIP LOCKED
        ),
        ${groupLocks}
        updated AS (
          UPDATE ${tbl} job
          SET not_visible_until = ${deadline},
              updated_at = NOW()
          FROM input_jobs input_job
          WHERE job.id = input_job.id AND job.id IN (SELECT id FROM locked)
            AND job.claim_seq = input_job.expected_claim_seq AND NOT job.suspended
            AND job.claimed_by IS NOT DISTINCT FROM input_job.expected_claimed_by
            ${groupFree}
            ${leased}
          RETURNING job.id
        )
        SELECT
          input_job.id,
          (heartbeated.id IS NOT NULL) as was_heartbeated,
          job.claim_seq as current_db_claim_seq,
          (job.cancel_requested_at IS NOT NULL) as cancel_requested,
          (job.suspended IS TRUE) as suspended,
          job.claimed_by as claimed_by
        FROM input_jobs input_job
        LEFT JOIN updated heartbeated ON heartbeated.id = input_job.id
        LEFT JOIN ${tbl} job ON job.id = input_job.id
      |]

-- | Whether the row at alias @job@ is one of the finalizers and has a child in the main
-- queue. The caller holds the advisory locks of the finalizers from an earlier statement, so
-- the children it sees are current. Without the lock, a row can wait for a child that is gone.
awaitsChildren :: Text -> [Int64] -> Query ()
awaitsChildren tbl finalizers =
  [sql|(job.id = ANY(#{finalizers :: [CInt8]}::bigint[]) AND EXISTS (SELECT 1 FROM ${tbl} child WHERE child.parent_id = job.id))|]

-- | Park a failed job for its retry backoff. Matches on the claim token of a claim
-- that is not released. Suspends a named finalizer that has children in the main queue.
updateJobForRetrySQL :: SchemaName -> TableName -> [Int64] -> Int64 -> Text -> Int64 -> Int64 -> Query ()
updateJobForRetrySQL schemaName tableName finalizers backoff errorMsg jobId cseq =
  let tbl = jobQueueTable schemaName tableName
      storedError = storableText errorMsg
      waiting = awaitsChildren tbl finalizers
      parkedUntil = delayDeadline (Just backoff)
   in [sql|
        UPDATE ${tbl} job
        SET not_visible_until = ${parkedUntil},
            suspended = ${waiting},
            last_error = #{storedError :: CText},
            updated_at = NOW(),
            claimed_by = NULL
        WHERE id = #{jobId :: CInt8} AND claim_seq = #{cseq :: CInt8} AND NOT suspended
          AND claimed_by IS NOT NULL
      |]

-- | Releases the claim and hands back the attempt it consumed, recording no
-- failure. A delay in seconds parks the job for that long. Without one,
-- @not_visible_until@ stands. Suspends a named finalizer that has children in the main queue.
releaseJobSQL :: SchemaName -> TableName -> [Int64] -> Maybe Int64 -> Int64 -> Int64 -> Int32 -> Query ()
releaseJobSQL schemaName tableName finalizers delay jobId cseq att =
  let tbl = jobQueueTable schemaName tableName
      waiting = awaitsChildren tbl finalizers
      parkedUntil = delayDeadline delay
   in [sql|
        UPDATE ${tbl} job
        SET suspended = ${waiting},
            attempts = LEAST(GREATEST(#{att :: CInt4} - 1, attempts - 1, 0), attempts),
            not_visible_until = COALESCE(${parkedUntil}, not_visible_until),
            claimed_by = NULL,
            updated_at = NOW()
        WHERE id = #{jobId :: CInt8} AND claim_seq = #{cseq :: CInt8} AND NOT suspended
          AND claimed_by IS NOT NULL
      |]

-- | 'releaseJobSQL' over @unnest@ed @(id, claim_seq, attempts)@ arrays. Locks rows in
-- descending id order. Returns the ids released.
releaseJobsBatchSQL :: SchemaName -> TableName -> [Int64] -> Maybe Int64 -> [Int64] -> [Int64] -> [Int32] -> Query Int64
releaseJobsBatchSQL schemaName tableName finalizers delay ids cseqs atts =
  let tbl = jobQueueTable schemaName tableName
      locked = lockedByIdsCte tbl ids
      waiting = awaitsChildren tbl finalizers
      parkedUntil = delayDeadline delay
   in [sql|
        WITH input AS (
          SELECT unnest(#{ids :: [CInt8]}::bigint[]) AS in_id,
                 unnest(#{cseqs :: [CInt8]}::bigint[]) AS cseq,
                 unnest(#{atts :: [CInt4]}::int[]) AS att
        ),
        ${locked}
        UPDATE ${tbl} job
        SET suspended = ${waiting},
            attempts = LEAST(GREATEST(input_row.att - 1, job.attempts - 1, 0), job.attempts),
            not_visible_until = COALESCE(${parkedUntil}, job.not_visible_until),
            claimed_by = NULL,
            updated_at = NOW()
        FROM input input_row
        WHERE job.id = input_row.in_id AND job.id IN (SELECT id FROM locked)
          AND job.claim_seq = input_row.cseq AND NOT job.suspended
          AND job.claimed_by IS NOT NULL
        RETURNING @{id :: CInt8}
      |]

-- | Make a delayed or retrying job immediately visible. Refuses an in-flight or suspended job.
promoteJobSQL :: SchemaName -> TableName -> Int64 -> Query ()
promoteJobSQL schemaName tableName jobId =
  let tbl = jobQueueTable schemaName tableName
   in [sql|
        UPDATE ${tbl}
        SET not_visible_until = NULL,
            updated_at = NOW()
        WHERE id = #{jobId :: CInt8}
          AND NOT suspended
          AND not_visible_until IS NOT NULL
          AND not_visible_until > NOW()
          AND claimed_by IS NULL
      |]

-- | Set when a job next becomes visible, clear its throttle marker and void a lapsed
-- claim. Refuses an in-flight, suspended, force-cancel-flagged or exhausted job.
rescheduleJobSQL :: SchemaName -> TableName -> Int64 -> UTCTime -> Query ()
rescheduleJobSQL schemaName tableName jobId runAt =
  let tbl = jobQueueTable schemaName tableName
      attemptsLeft = attemptsLeftSQL ""
   in [sql|
        UPDATE ${tbl}
        SET not_visible_until = CASE WHEN #{runAt :: CTimestamptz}::timestamptz > NOW() THEN #{runAt :: CTimestamptz}::timestamptz END,
            throttled_until = NULL,
            claimed_by = NULL,
            claim_seq = claim_seq + 1,
            updated_at = NOW()
        WHERE id = #{jobId :: CInt8}
          AND NOT suspended
          AND (claimed_by IS NULL OR not_visible_until IS NULL OR not_visible_until <= NOW())
          AND cancel_requested_at IS NULL
          AND ${attemptsLeft}
      |]

-- | The lease deadline @secs@ from now, or NULL when @secs@ is at or below 0. Reads the
-- clock, because @NOW()@ is the start of the transaction.
leaseDeadline :: Double -> Query ()
leaseDeadline secs =
  [sql|CASE WHEN #{secs :: CFloat8}::double precision <= 0 THEN NULL ELSE clock_timestamp() + (#{secs :: CFloat8}::double precision * interval '1 second') END|]

-- | The time @delay@ seconds from now, or NULL without a delay. Reads the clock, as
-- 'leaseDeadline' does.
delayDeadline :: Maybe Int64 -> Query ()
delayDeadline delay =
  [sql|clock_timestamp() + (#{delay :: Maybe CInt8}::bigint * interval '1 second')|]
