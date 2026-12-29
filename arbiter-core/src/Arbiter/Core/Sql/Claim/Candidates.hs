{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}

-- | The candidate stages of the claim. They find rows, choose among them, then lock them.
-- The last stage emits @locked@, the rows that the gates judge.
--
-- The CTE names use one word for each step:
--
-- [candidates] The scans found them, and no other transaction holds them.
-- [allocated] They have a slot in this claim.
-- [reserved] No other claim can choose them.
-- [held] This claim has their row locks.
-- [claimable] They passed the checks after the lock.
module Arbiter.Core.Sql.Claim.Candidates
  ( groupCtes
  , ungroupedCtes
  , slotCtes
  , rowCtes
  , lockCtes
  , groupHeadBatch
  , concHeadroomPred
  , rateLimitHeadroomPred
  , roomColumns
  , readyScan
  , dueScan
  , readyGroups
  , dueGroups
  ) where

import Data.Text (Text)
import Data.Text qualified as T
import NeatInterpolation (text)

import Arbiter.Core.Admission (effectivePolicyCol)
import Arbiter.Core.Job.Schema.Groups (inFlightPredicate)
import Arbiter.Core.Sql.Claim.Admission (clampedCost)
import Arbiter.Core.Sql.Claim.Reserve (busyPred, reservePred, xidEpoch)
import Arbiter.Core.Sql.Claim.Shape (ClaimAdmission (..), ClaimShape (..), idsIn, isGated)
import Arbiter.Core.Sql.Cte (Cte, cte, materialized)
import Arbiter.Core.Sql.Jobs (claimablePred, visiblePred)
import Arbiter.Core.Sql.Query (mwhen)
import Arbiter.Core.Sql.RateLimit (refilledBucketTokens)
import Arbiter.Core.SqlLiterals (attemptsLeftSQL)

-- * Stage one: groups

-- | Find the groups with ready or due work and the head of each, its first row in claim
-- order. Reserves the groups but takes no row locks. Emits @group_candidates@, one row per group
-- this claim can try.
--
-- Each group keeps the rank that its scan gave it, the better one if both scans found it. The
-- choice of the slots uses the same rank. With a different one, a group could come first in its
-- scan, lose its slot in each claim, and hide the groups behind it.
groupCtes :: ClaimShape -> [Cte]
groupCtes shape@ClaimShape {groups, slotBudget} =
  [ xidEpoch
  , cte "ready_groups" (groupSource shape (readyGroups groups))
  , cte "due_groups" (groupSource shape (dueGroups groups))
  , cte
      "group_candidates"
      [text|
        SELECT candidate.*
        FROM (
          SELECT DISTINCT ON (found.group_key) found.*
          FROM (
            SELECT * FROM ready_groups
            UNION ALL
            SELECT * FROM due_groups
          ) found
          ORDER BY found.group_key, found.rank_priority ASC, found.rank_id ASC
        ) candidate
        ORDER BY candidate.rank_priority ASC, candidate.rank_id ASC
        LIMIT ${slotBudget}
      |]
  ]

-- | The groups of @ordered@ that this claim reserved, in its order. The filters sit
-- below the limit, so a skipped group takes none of it, and the limit stops the scan early.
groupSource :: ClaimShape -> Text -> Text
groupSource shape@ClaimShape {groups, slotBudget} ordered =
  [text|
    SELECT free_group.group_key, free_group.in_flight_until, free_group.rank_priority,
           free_group.rank_id, free_group.head_priority, free_group.head_id
    FROM (
      ${free}
    ) free_group
    WHERE ${reserved}
    LIMIT ${slotBudget}
  |]
  where
    free = freeGroups shape ordered
    reserved = reservePred groups "group_key" "hashtext" "free_group"

-- | The groups of @ordered@ that this claim can take, each with its head row.
--
-- A group is skipped when a job row in it holds a live lease, because a lease extension
-- leaves a summary locked by another transaction behind. It is also skipped when another
-- transaction holds its summary, a lapsed lease in it or its head, or when the keys of its
-- head have no room for it. OFFSET 0 keeps the lease probes correlated, and at the end it keeps
-- these filters ahead of the reservation.
freeGroups :: ClaimShape -> Text -> Text
freeGroups shape@ClaimShape {admission, jobs} ordered =
  [text|
    SELECT candidate_group.group_key, candidate_group.in_flight_until,
           candidate_group.rank_priority, COALESCE(candidate_group.rank_id, head.id) AS rank_id,
           candidate_group.xmax AS seen_xmax,
           head.priority AS head_priority, head.id AS head_id
    FROM (
      ${ordered}
    ) candidate_group
    CROSS JOIN LATERAL (
      ${headRow}
    ) head
    WHERE NOT ${summaryBusy}
      AND NOT EXISTS (
        SELECT 1 FROM ${jobs} live
        WHERE live.group_key = candidate_group.group_key AND ${inFlight}
        OFFSET 0
      )
      AND NOT EXISTS (
        SELECT 1 FROM ${jobs} lapsed
        WHERE lapsed.group_key = candidate_group.group_key AND ${lapsed} AND ${lapsedBusy}
        OFFSET 0
      )
      AND NOT ${headBusy}
      ${headroom}
    OFFSET 0
  |]
  where
    headroom = roomFilter shape "head"
    inFlight = inFlightPredicate "live."
    lapsed = lapsedLeasePred "lapsed"
    lapsedBusy = busyPred "lapsed"
    summaryBusy = busyPred "candidate_group"
    headBusy = busyPred "head"
    headRow =
      groupHeadBatch
        jobs
        "candidate_group.group_key"
        (["xmin", "xmax"] <> mwhen (isGated admission) roomColumns)
        "1"

-- | The groups with a ready job and no live lease, in the order of their ready jobs.
readyGroups :: Text -> Text
readyGroups groups =
  orderedGroups
    groups
    "ordered.ready_priority AS rank_priority, ordered.ready_id AS rank_id"
    "ordered.ready_count > 0 AND ordered.in_flight_until IS NULL"
    "ordered.ready_priority ASC, ordered.ready_id ASC"

-- | The groups with a due job, by the lowest priority of all their jobs, longest due first
-- within a priority. The id of the rank is NULL, because the summary has none for a due job.
dueGroups :: Text -> Text
dueGroups groups =
  byParkedPriority groups "min_priority" "parked.next_due IS NOT NULL" $
    orderedGroups
      groups
      "ordered.min_priority AS rank_priority, NULL::bigint AS rank_id"
      "ordered.min_priority = level.priority AND ordered.next_due <= NOW()"
      "ordered.next_due ASC"

-- | The group summaries that match @found@ with their @rank@, in @order@, with no other checks.
-- So a plan that sorts does not first run the other filters for each group.
orderedGroups :: Text -> Text -> Text -> Text -> Text
orderedGroups groups rank found order =
  [text|
    SELECT ordered.group_key, ordered.in_flight_until, ${rank}, ordered.xmin, ordered.xmax
    FROM ${groups} ordered
    WHERE ${found} AND ordered.job_count > 0
    ORDER BY ${order}
    ${indexOrder}
  |]

-- | Run @scan@ once for each priority that has a parked row, most urgent first. @scan@ reads
-- one priority, @level.priority@. An index on the priority and then the due time serves each
-- step, and an outer limit stops the walk early. Parked rows that are not due yet cost only the
-- step for their priority.
byParkedPriority
  :: Text
  -> Text
  -- ^ Priority column
  -> Text
  -- ^ Whether a row of alias @parked@ has a due time, as in the index
  -> Text
  -> Text
byParkedPriority tbl priority isParked scan =
  [text|
    SELECT due.*
    FROM (
      WITH RECURSIVE levels AS (
        SELECT (${first}) AS priority
        UNION ALL
        SELECT (${next}) FROM levels level WHERE level.priority IS NOT NULL
      )
      SELECT levels.priority FROM levels WHERE levels.priority IS NOT NULL
    ) level
    CROSS JOIN LATERAL (
      ${scan}
    ) due
  |]
  where
    first = lowest ""
    next = lowest ("AND parked." <> priority <> " > level.priority")
    lowest above =
      [text|
        SELECT parked.${priority} FROM ${tbl} parked
        WHERE ${isParked} ${above}
        ORDER BY parked.${priority} ASC
        LIMIT 1
      |]

-- | A limit of NULL, which is no limit. The planner cannot see its value, and then expects to
-- read only the first rows. That favors an index in order over a sort of every row, also with
-- old statistics.
indexOrder :: Text
indexOrder = "LIMIT (SELECT NULL::bigint)"

-- | A group's claimable rows in claim order: the two index-served head runs,
-- merged with retried rows first. Projects @extras@, @attempts@, @priority@ and @id@ over alias @job@.
groupHeadBatch :: Text -> Text -> [Text] -> Text -> Text
groupHeadBatch tbl groupKey extras limit =
  let claimable = claimablePred "job"
      runCols = T.intercalate ", " (map ("job." <>) (extras <> ["attempts", "priority", "id"]))
      mergedCols = T.intercalate ", " (map ("merged." <>) (extras <> ["attempts", "priority", "id"]))
   in [text|
    SELECT ${mergedCols}
    FROM (
      (
        SELECT ${runCols}
        FROM ${tbl} job
        WHERE job.group_key = ${groupKey}
          AND ${claimable}
          AND job.attempts > 0
        ORDER BY job.attempts DESC, job.priority ASC, job.id ASC
        LIMIT ${limit}
      )
      UNION ALL
      (
        SELECT ${runCols}
        FROM ${tbl} job
        WHERE job.group_key = ${groupKey}
          AND ${claimable}
          AND job.attempts = 0
        ORDER BY job.priority ASC, job.id ASC
        LIMIT ${limit}
      )
    ) merged
    ORDER BY merged.attempts DESC, merged.priority ASC, merged.id ASC
    LIMIT ${limit}
  |]

-- | Whether a job's holder has no live lease but could still renew it. A cancel flag has
-- already moved the claim token.
lapsedLeasePred :: Text -> Text
lapsedLeasePred alias =
  [text|
    ${alias}.claimed_by IS NOT NULL
    AND (${alias}.not_visible_until IS NULL OR ${alias}.not_visible_until <= NOW())
    AND NOT ${alias}.suspended
    AND ${alias}.cancel_requested_at IS NULL
    AND ${alias}.attempts > 0
  |]

-- * Stage two: ungrouped jobs

-- | Read the ungrouped ready and due pools and number their rows into batches. Reserves the
-- jobs but takes no row locks. Emits @ungrouped_candidates@ and @ungrouped_batch_info@.
ungroupedCtes :: ClaimShape -> [Cte]
ungroupedCtes shape@ClaimShape {batchRows, rowBudget} =
  [ cte
      "ungrouped_pool"
      [text|
        (${ready})
        UNION ALL
        (${due})
      |]
  , cte
      "ungrouped_candidates"
      [text|
        SELECT id, priority,
          ((ROW_NUMBER() OVER (ORDER BY priority ASC, id ASC) - 1)
            / ${batchRows}) + 1 AS batch_num
        FROM ungrouped_pool
        ORDER BY priority ASC, id ASC
        LIMIT ${rowBudget}
      |]
  , -- The first row of each batch, which places the batch among the slots.
    cte
      "ungrouped_batch_info"
      [text|
        SELECT batch_num, MIN(priority) AS min_priority,
          (MIN(ARRAY[priority::bigint, id]))[2] AS min_id
        FROM ungrouped_candidates
        GROUP BY batch_num
      |]
  ]
  where
    ready = reservedJobs shape readyScan
    due = reservedJobs shape dueScan

-- | The jobs of one ungrouped pool that this claim reserved. The filters sit below the limit,
-- so a skipped job takes none of it, and the limit stops the scan early. A claim past
-- 'maxClaimLocks' takes the free jobs as they are.
reservedJobs :: ClaimShape -> (Text -> Text -> Text -> Text) -> Text
reservedJobs shape@ClaimShape {jobs, rowBudget, reservesJobs} scan =
  [text|
    SELECT free_job.id, free_job.priority
    FROM (
      ${free}
    ) free_job
    WHERE ${reserved}
    LIMIT ${rowBudget}
  |]
  where
    free = scan jobs (freeJobFilter shape) "ALL"
    reserved
      | reservesJobs = reservePred jobs "id" "hashint8" "free_job"
      | otherwise = "TRUE"

-- | An @AND@ that keeps the jobs that no other transaction holds, under 'roomFilter'.
freeJobFilter :: ClaimShape -> Text
freeJobFilter shape = "AND NOT " <> busyPred "job" <> " " <> roomFilter shape "job"

-- | The ungrouped jobs that were never hidden, in priority order. @extra@ is appended to
-- the filter.
readyScan :: Text -> Text -> Text -> Text
readyScan tbl extra = ungroupedScan tbl extra "job.not_visible_until IS NULL" "job.priority ASC, job.id ASC"

-- | The ungrouped jobs whose hidden time has passed, in priority order, longest due first
-- within a priority.
dueScan :: Text -> Text -> Text -> Text
dueScan tbl extra limit =
  [text|
    ${walk}
    LIMIT ${limit}
  |]
  where
    walk =
      byParkedPriority
        tbl
        "priority"
        "parked.group_key IS NULL AND parked.not_visible_until IS NOT NULL AND NOT parked.suspended"
        ( ungroupedScan
            tbl
            extra
            "job.priority = level.priority AND job.not_visible_until <= NOW()"
            "job.not_visible_until ASC"
            limit
        )

-- | One ungrouped pool in its index order, over alias @job@. The inner scan has only the
-- filters of the index, so that the planner does not expect too few rows from it.
ungroupedScan :: Text -> Text -> Text -> Text -> Text -> Text
ungroupedScan tbl extra visible order limit =
  let attemptsLeft = attemptsLeftSQL "job."
      roomCols = T.intercalate ", " (map ("job." <>) roomColumns)
   in [text|
    SELECT job.id, job.priority, job.xmax AS seen_xmax
    FROM (
      SELECT job.id, job.priority, job.xmin, job.xmax, job.cancel_requested_at,
             job.attempts, job.max_attempts, ${roomCols}
      FROM ${tbl} job
      WHERE job.group_key IS NULL
        AND NOT job.suspended
        AND ${visible}
      ORDER BY ${order}
      ${indexOrder}
    ) job
    WHERE job.cancel_requested_at IS NULL
      AND ${attemptsLeft}
      ${extra}
    LIMIT ${limit}
  |]

-- * Stage three: slots

-- | Interleave groups and ungrouped batches by rank and keep the first
-- @slotBudget@. Each slot is one group or one ungrouped batch. Emits @allocated_slots@.
slotCtes :: ClaimShape -> [Cte]
slotCtes ClaimShape {slotBudget} =
  [ cte
      "allocated_slots"
      [text|
        SELECT slot.group_key, slot.ungrouped_batch
        FROM (
          SELECT group_key, NULL::bigint AS ungrouped_batch, rank_priority AS min_priority, rank_id AS min_id
          FROM group_candidates
          UNION ALL
          SELECT NULL::text, batch_num, min_priority, min_id
          FROM ungrouped_batch_info
          ORDER BY min_priority ASC, min_id ASC
        ) slot
        LIMIT ${slotBudget}
      |]
  , cte "allocated_groups" ("SELECT group_key FROM allocated_slots WHERE group_key IS NOT NULL" :: Text)
  ]

-- * Stage four: rows

-- | Resolve the slots to rows. The scans reserved them already. Emits @grouped_rows@ and
-- @ungrouped_rows@.
rowCtes :: ClaimShape -> [Cte]
rowCtes shape =
  [ cte "grouped_rows" (groupedRows shape)
  , cte
      "ungrouped_rows"
      [text|
        SELECT id
        FROM ungrouped_candidates
        WHERE batch_num IN (
          SELECT ungrouped_batch
          FROM allocated_slots
          WHERE ungrouped_batch IS NOT NULL
        )
      |]
  ]

-- | The rows each allocated group offers. A batch of one is the head, which stage one
-- found. A larger batch is read in claim order, with each row's place in @pos@.
groupedRows :: ClaimShape -> Text
groupedRows ClaimShape {jobs, batchSize, batchRows}
  | batchSize == 1 =
      [text|
        SELECT head.head_id AS id, head.group_key AS expected_group
        FROM group_candidates head
        WHERE head.group_key IN (SELECT group_key FROM allocated_groups)
      |]
  | otherwise =
      let groupBatch = groupHeadBatch jobs "allocated.group_key" [] batchRows
       in [text|
            SELECT batch.id, allocated.group_key AS expected_group, batch.pos
            FROM allocated_groups allocated
            CROSS JOIN LATERAL (
              SELECT head_batch.id,
                     ROW_NUMBER() OVER (
                       ORDER BY head_batch.attempts DESC, head_batch.priority ASC, head_batch.id ASC
                     ) AS pos
              FROM (
                ${groupBatch}
              ) head_batch
            ) batch
          |]

-- * Stage five: locks

-- | Lock the chosen rows and check them again. Emits @locked@ and @lapsed_held@, the lapsed
-- leases it locked in the claimed groups.
--
-- The locks follow the order of every other statement: job rows in one pass by descending
-- id, then group summaries by ascending key. PostgreSQL can wait on a row in spite of
-- @SKIP LOCKED@ when an update of that row commits during the lock attempt.
lockCtes :: ClaimShape -> [Cte]
lockCtes shape = concat [jobLockCtes shape, groupLockCtes shape, claimableCtes shape]

-- | Lock the chosen jobs, and with them every lapsed lease in the allocated groups. Emits
-- @rows_held@ and @lapsed_held@.
jobLockCtes :: ClaimShape -> [Cte]
jobLockCtes ClaimShape {jobs} =
  [ -- Every lapsed lease in the allocated groups. OFFSET 0 keeps the probe correlated, one
    -- index lookup per group.
    materialized
      "lapsed_leases"
      [text|
        SELECT lapsed.id, lapsed.group_key
        FROM allocated_groups allocated
        CROSS JOIN LATERAL (
          SELECT lapsed.id, lapsed.group_key FROM ${jobs} lapsed
          WHERE lapsed.group_key = allocated.group_key AND ${lapsed}
          OFFSET 0
        ) lapsed
      |]
  , cte
      "selected"
      [text|
        SELECT id, expected_group FROM grouped_rows
        UNION
        SELECT id, group_key FROM lapsed_leases
        UNION ALL
        SELECT id, NULL::text FROM ungrouped_rows
      |]
  , materialized
      "rows_held"
      [text|
        SELECT job.id, job.priority, job.attempts, job.group_key,
               job.concurrency_key, job.claimed_by,
               job.rate_limit_key, job.rate_limit_prefix, job.rate_limit_cost,
               ${attemptsLeft} AS attempts_left
        FROM selected
        INNER JOIN ${jobs} job ON job.id = selected.id
        WHERE ${selectedIds}
          AND ${visible}
          AND job.group_key IS NOT DISTINCT FROM selected.expected_group
        ORDER BY job.id DESC
        FOR UPDATE OF job SKIP LOCKED
      |]
  , -- The lapsed leases this claim could lock.
    cte
      "lapsed_held"
      [text|
        SELECT held.id, held.group_key, held.concurrency_key
        FROM rows_held held
        WHERE held.id IN (SELECT id FROM lapsed_leases)
          AND held.claimed_by IS NOT NULL
          AND held.attempts > 0
      |]
  ]
  where
    attemptsLeft = attemptsLeftSQL "job."
    lapsed = lapsedLeasePred "lapsed"
    selectedIds = idsIn "job" "selected"
    visible = visiblePred "job"

-- | Lock the summaries of the groups that have a locked job. The claim reads job rows as of
-- its snapshot, so this drops a group whose leases changed after that. Emits @groups_held@.
groupLockCtes :: ClaimShape -> [Cte]
groupLockCtes ClaimShape {groups} =
  [ materialized
      "groups_held"
      [text|
        SELECT summary.group_key
        FROM group_candidates candidate
        INNER JOIN ${groups} summary ON summary.group_key = candidate.group_key
        WHERE summary.group_key = ANY(ARRAY(SELECT group_key FROM rows_held WHERE group_key IS NOT NULL))
          AND summary.job_count > 0
          AND summary.in_flight_until IS NOT DISTINCT FROM candidate.in_flight_until
          AND (summary.in_flight_until IS NULL OR summary.in_flight_until <= NOW())
        ORDER BY summary.group_key ASC
        FOR UPDATE OF summary SKIP LOCKED
      |]
  ]

-- | Keep the locked jobs that this claim can take. This drops a group in which it could not
-- lock every lapsed lease, because the holder may be extending one. Emits @locked@.
claimableCtes :: ClaimShape -> [Cte]
claimableCtes ClaimShape {batchSize, rowBudget} =
  [ cte
      "claimable_groups"
      [text|
        SELECT held.group_key FROM groups_held held
        WHERE NOT EXISTS (
          SELECT 1 FROM lapsed_leases seen
          WHERE seen.group_key = held.group_key
            AND seen.id NOT IN (SELECT id FROM lapsed_held)
        )
      |]
  , cte
      (if batchSize == 1 then "locked" else "claimable_rows")
      [text|
        SELECT held.id, held.priority, held.attempts, held.group_key,
               held.concurrency_key, held.claimed_by,
               held.rate_limit_key, held.rate_limit_prefix, held.rate_limit_cost
        FROM rows_held held
        WHERE held.attempts_left
          AND (
            held.group_key IS NULL
            OR held.group_key IN (SELECT group_key FROM claimable_groups)
              AND held.id IN (SELECT id FROM grouped_rows)
          )
        ORDER BY held.priority ASC, held.id ASC
        LIMIT ${rowBudget}
      |]
  ]
    <> mwhen (batchSize /= 1) [cte "locked" withoutGroupGaps]

-- | The locked rows without those that come after a gap in their group. A group keeps only
-- the rows ahead of its first row that this claim could not lock.
withoutGroupGaps :: Text
withoutGroupGaps =
  [text|
    SELECT held.*
    FROM claimable_rows held
    WHERE NOT EXISTS (
      SELECT 1
      FROM grouped_rows later
      INNER JOIN grouped_rows earlier
        ON earlier.expected_group = later.expected_group AND earlier.pos < later.pos
      WHERE later.id = held.id
        AND earlier.id NOT IN (SELECT id FROM claimable_rows)
    )
  |]

-- * Headroom

-- | Concurrency headroom over a candidate row alias. Keeps a full key off the
-- bounded candidate window, in the ungrouped pool and at each group's head. A key without a
-- count row passes, so that the claim reports it as unseeded. OFFSET 0 keeps the probe correlated.
concHeadroomPred :: Text -> Text -> Text -> Text
concHeadroomPred concTbl policies alias =
  let effLimit = effectivePolicyCol "policy" "limit"
   in [text|
        (${alias}.claimed_by IS NOT NULL OR ${alias}.concurrency_key IS NULL OR NOT EXISTS (
          SELECT 1 FROM ${concTbl} counts
          LEFT JOIN ${policies} policy ON policy.prefix_id = counts.concurrency_prefix
          WHERE counts.concurrency_key = ${alias}.concurrency_key
            AND counts.in_flight >= ${effLimit}
          OFFSET 0
        ))
      |]

-- | Whether a job's rate-limit policy admits its cost, over a row alias. A key without
-- a policy is admitted. A key without a bucket is held only to the policy cap. The first
-- claim seeds a full bucket for it. OFFSET 0 keeps the probe correlated.
rateLimitHeadroomPred :: Text -> Text -> Text -> Text
rateLimitHeadroomPred buckets rlPolicies alias =
  let effMax = effectivePolicyCol "policy" "max_tokens"
      cost = clampedCost alias effMax
   in [text|
        (${alias}.rate_limit_key IS NULL OR NOT EXISTS (
          SELECT 1 FROM ${rlPolicies} policy
          LEFT JOIN ${buckets} bucket ON bucket.rate_limit_key = ${alias}.rate_limit_key
          WHERE policy.prefix_id = ${alias}.rate_limit_prefix
            AND NOT (${effMax} > 0
                     AND (bucket.rate_limit_key IS NULL
                          OR ${cost} <= ${refilledBucketTokens}))
          OFFSET 0
        ))
      |]

-- | The job columns that 'concHeadroomPred' and 'rateLimitHeadroomPred' read.
roomColumns :: [Text]
roomColumns = ["claimed_by", "concurrency_key", "rate_limit_key", "rate_limit_prefix", "rate_limit_cost"]

-- | An @AND@ for each rendered gate that keeps the rows of @alias@ whose key has room. A row
-- with a lapsed lease passes, so that the gate can park it and take it from its holder.
roomFilter :: ClaimShape -> Text -> Text
roomFilter ClaimShape {admission, keyCounts, concPolicies, buckets, ratePolicies} alias =
  mwhen (admitConcurrent admission) ("AND " <> concHeadroomPred keyCounts concPolicies alias)
    <> mwhen
      (admitRateLimited admission)
      (" AND (" <> alias <> ".claimed_by IS NOT NULL OR " <> rateLimitHeadroomPred buckets ratePolicies alias <> ")")
