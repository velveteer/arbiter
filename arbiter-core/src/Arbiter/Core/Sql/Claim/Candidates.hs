{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}

-- | The candidate stages of the claim. They choose the rows to try and lock them.
-- The last stage emits @locked@, the rows that the gates judge.
module Arbiter.Core.Sql.Claim.Candidates
  ( groupCtes
  , ungroupedCtes
  , slotCtes
  , lockCtes
  , groupHeadBatch
  , concHeadroomPred
  , readyScan
  , dueScan
  ) where

import Data.Text (Text)
import Data.Text qualified as T
import NeatInterpolation (text)

import Arbiter.Core.Admission (effectivePolicyCol)
import Arbiter.Core.Job.Schema.Groups (inFlightPredicate)
import Arbiter.Core.Sql.Claim.Shape (ClaimAdmission (..), ClaimShape (..), idsIn)
import Arbiter.Core.Sql.Cte (Cte, cte, materialized)
import Arbiter.Core.Sql.Jobs (claimablePred)
import Arbiter.Core.Sql.Query (mwhen)
import Arbiter.Core.SqlLiterals (attemptsLeftSQL)

-- * Stage one: groups

-- | Lock the groups with ready or due work and find the head of each, its first row in
-- claim order. Emits @eligible_heads@, one row per group this claim can serve, and
-- @lapsed_held@, the lapsed leases it locked in them.
--
-- The claim reads job rows as of its snapshot, so it skips a group whose leases changed
-- after that. It also skips a group in which it cannot lock every lapsed lease, because the
-- holder may be extending one.
groupCtes :: ClaimShape -> [Cte]
groupCtes shape@ClaimShape {jobs, groups, groupWindow} =
  [ cte "ready_groups" (groupSource shape "ready_count > 0 AND in_flight_until IS NULL" "min_priority ASC, min_id ASC")
  , cte "due_groups" (groupSource shape "next_due <= NOW()" "next_due ASC")
  , cte
      "group_candidates"
      [text|
        SELECT group_key, in_flight_until FROM ready_groups
        UNION
        SELECT group_key, in_flight_until FROM due_groups
      |]
  , -- The candidates whose lease did not change after the snapshot, in priority order.
    cte
      "eligible_groups"
      [text|
        SELECT summary.group_key FROM ${groups} summary
        INNER JOIN group_candidates candidate ON candidate.group_key = summary.group_key
        WHERE summary.job_count > 0
          AND summary.in_flight_until IS NOT DISTINCT FROM candidate.in_flight_until
          AND (summary.in_flight_until IS NULL OR summary.in_flight_until <= NOW())
        ORDER BY summary.min_priority ASC, summary.min_id ASC
        LIMIT ${groupWindow}
      |]
  , -- Every lapsed lease in those groups. OFFSET 0 keeps the probe correlated, one index
    -- lookup per group.
    materialized
      "lapsed_seen"
      [text|
        SELECT lapsed.id, lapsed.group_key
        FROM eligible_groups eligible
        CROSS JOIN LATERAL (
          SELECT lapsed.id, lapsed.group_key FROM ${jobs} lapsed
          WHERE lapsed.group_key = eligible.group_key AND ${lapsed}
          OFFSET 0
        ) lapsed
      |]
  , -- The lapsed leases this claim could lock.
    materialized
      "lapsed_held"
      [text|
        SELECT lapsed.id, lapsed.group_key, lapsed.concurrency_key
        FROM lapsed_seen seen
        INNER JOIN ${jobs} lapsed ON lapsed.id = seen.id AND lapsed.group_key = seen.group_key
        WHERE lapsed.id = ANY(ARRAY(SELECT id FROM lapsed_seen))
          AND ${lapsed}
        FOR UPDATE OF lapsed SKIP LOCKED
      |]
  , -- The head of each group with no lapsed lease left unlocked.
    cte
      "eligible_heads"
      [text|
        SELECT eligible.group_key, head.priority AS head_priority, head.id AS head_id
        FROM eligible_groups eligible
        CROSS JOIN LATERAL (
          ${headRow}
        ) head
        WHERE NOT EXISTS (
          SELECT 1 FROM lapsed_seen seen
          WHERE seen.group_key = eligible.group_key
            AND seen.id NOT IN (SELECT id FROM lapsed_held)
        )
      |]
  ]
  where
    headRow = groupHeadBatch jobs "eligible.group_key" [] "1"
    lapsed = lapsedLeasePred "lapsed"

-- | The groups that match @found@, in @order@, each locked with its head row.
--
-- A group is skipped when a job row in it holds a live lease, because a lease extension
-- leaves a summary locked by another transaction behind. It is also skipped when another
-- transaction holds its summary or its head, which keeps its later rows waiting. Skipped
-- groups take none of the limit. The head is locked in the filter, so the limit sits on the
-- ordered scan and stops it early. OFFSET 0 keeps the live-lease probe correlated.
groupSource :: ClaimShape -> Text -> Text -> Text
groupSource shape@ClaimShape {jobs, groups, groupWindow} found order =
  [text|
    SELECT candidate_group.group_key, candidate_group.in_flight_until FROM ${groups} candidate_group
    WHERE ${found}
      ${headGate}
      AND NOT EXISTS (
        SELECT 1 FROM ${jobs} live
        WHERE live.group_key = candidate_group.group_key AND ${inFlight}
        OFFSET 0
      )
      AND EXISTS (
        SELECT 1
        FROM ${jobs} job
        WHERE job.id = (SELECT head.id FROM (${headRow}) head)
          AND job.group_key = candidate_group.group_key
          AND ${claimable}
        FOR UPDATE OF job SKIP LOCKED
      )
    ORDER BY ${order}
    LIMIT ${groupWindow}
    FOR UPDATE OF candidate_group SKIP LOCKED
  |]
  where
    headGate = headRoomFilter shape "candidate_group.group_key"
    inFlight = inFlightPredicate "live."
    claimable = claimablePred "job"
    headRow = groupHeadBatch jobs "candidate_group.group_key" [] "1"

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

-- | Read the ungrouped ready and due pools and number their rows into batches. Takes no
-- locks. Emits @ungrouped_numbered@ and @ungrouped_batch_info@.
ungroupedCtes :: ClaimShape -> [Cte]
ungroupedCtes shape@ClaimShape {jobs, batchRows, rowBudget} =
  [ cte
      "ungrouped_pool"
      [text|
        (SELECT ready_scan.*, TRUE AS ready FROM (${ready}) ready_scan)
        UNION ALL
        (SELECT due_scan.*, FALSE AS ready FROM (${due}) due_scan)
      |]
  , cte
      "ungrouped_numbered"
      [text|
        SELECT id, priority, ready,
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
        FROM ungrouped_numbered
        GROUP BY batch_num
      |]
  ]
  where
    ready = readyScan jobs (jobRoomFilter shape) rowBudget
    due = dueScan jobs (jobRoomFilter shape) rowBudget

-- | The ungrouped jobs that were never hidden, in priority order. @extra@ is appended to
-- the filter.
readyScan :: Text -> Text -> Text -> Text
readyScan tbl extra = ungroupedScan tbl extra "job.not_visible_until IS NULL" "job.priority ASC, job.id ASC"

-- | The ungrouped jobs whose hidden time has passed, longest due first.
dueScan :: Text -> Text -> Text -> Text
dueScan tbl extra = ungroupedScan tbl extra "job.not_visible_until <= NOW()" "job.not_visible_until ASC"

-- | One ungrouped pool in its index order, over alias @job@.
ungroupedScan :: Text -> Text -> Text -> Text -> Text -> Text
ungroupedScan tbl extra visible order limit =
  let attemptsLeft = attemptsLeftSQL "job."
   in [text|
    SELECT job.id, job.priority
    FROM ${tbl} job
    WHERE job.group_key IS NULL
      AND NOT job.suspended
      AND job.cancel_requested_at IS NULL
      AND ${visible}
      AND ${attemptsLeft}
      ${extra}
    ORDER BY ${order}
    LIMIT ${limit}
  |]

-- * Stage three: slots

-- | Interleave group heads and ungrouped batches by priority and keep the first
-- @slotBudget@. Each slot is one group or one ungrouped batch. Emits @allocated_slots@.
slotCtes :: ClaimShape -> [Cte]
slotCtes ClaimShape {slotBudget} =
  [ cte
      "allocated_slots"
      [text|
        SELECT slot.group_key, slot.ungrouped_batch
        FROM (
          SELECT group_key, NULL::bigint AS ungrouped_batch, head_priority AS min_priority, head_id AS min_id
          FROM eligible_heads
          UNION ALL
          SELECT NULL::text, batch_num, min_priority, min_id
          FROM ungrouped_batch_info
          ORDER BY min_priority ASC, min_id ASC
        ) slot
        LIMIT ${slotBudget}
      |]
  , cte "final_locked_groups" ("SELECT group_key FROM allocated_slots WHERE group_key IS NOT NULL" :: Text)
  ]

-- * Stage four: row locks

-- | Resolve the slots to rows and lock them. Emits @locked@.
lockCtes :: ClaimShape -> [Cte]
lockCtes shape@ClaimShape {jobs, batchSize, rowBudget} =
  [cte "grouped_candidates" (groupedRows shape)]
    <> ungroupedLockCtes shape
    <> [ cte
           "selected"
           [text|
             SELECT id, expected_group FROM grouped_candidates
             UNION ALL
             SELECT id, expected_group FROM ungrouped_candidates
           |]
       , cte
           (if batchSize == 1 then "locked" else "locked_rows")
           [text|
             SELECT job.id, job.priority, job.attempts, job.group_key,
                    job.concurrency_key, job.claimed_by,
                    job.rate_limit_key, job.rate_limit_prefix, job.rate_limit_cost
             FROM selected
             INNER JOIN ${jobs} job ON job.id = selected.id
             WHERE ${selectedIds}
               AND ${claimable}
               AND job.group_key IS NOT DISTINCT FROM selected.expected_group
             ORDER BY job.priority ASC, job.id ASC
             FOR UPDATE OF job SKIP LOCKED
             LIMIT ${rowBudget}
           |]
       ]
    <> mwhen (batchSize /= 1) [cte "locked" withoutGroupGaps]
  where
    claimable = claimablePred "job"
    selectedIds = idsIn "job" "selected"

-- | The rows each allocated group offers. A batch of one is the head, which stage one
-- found and locked. A larger batch is read in claim order, with each row's place in @pos@.
groupedRows :: ClaimShape -> Text
groupedRows ClaimShape {jobs, batchSize, batchRows}
  | batchSize == 1 =
      [text|
        SELECT head.head_id AS id, head.group_key AS expected_group
        FROM eligible_heads head
        WHERE head.group_key IN (SELECT group_key FROM final_locked_groups)
      |]
  | otherwise =
      let groupBatch = groupHeadBatch jobs "target_group.group_key" [] batchRows
       in [text|
            SELECT batch.id, target_group.group_key AS expected_group, batch.pos
            FROM final_locked_groups target_group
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

-- | The locked rows without those that come after a gap in their group. A group keeps only
-- the rows ahead of its first row that this claim could not lock.
withoutGroupGaps :: Text
withoutGroupGaps =
  [text|
    SELECT held.*
    FROM locked_rows held
    WHERE NOT EXISTS (
      SELECT 1
      FROM grouped_candidates later
      INNER JOIN grouped_candidates earlier
        ON earlier.expected_group = later.expected_group AND earlier.pos < later.pos
      WHERE later.id = held.id
        AND earlier.id NOT IN (SELECT id FROM locked_rows)
    )
  |]

-- | Lock the rows of the allocated ungrouped batches. When another claim holds some of
-- them, lock the same number of other rows from the same pool in their place.
-- Emits @ungrouped_candidates@.
ungroupedLockCtes :: ClaimShape -> [Cte]
ungroupedLockCtes shape@ClaimShape {jobs, rowBudget} =
  [ cte
      "ungrouped_allocated"
      [text|
        SELECT id, ready
        FROM ungrouped_numbered
        WHERE batch_num IN (
          SELECT ungrouped_batch
          FROM allocated_slots
          WHERE ungrouped_batch IS NOT NULL
        )
      |]
  , materialized
      "ungrouped_held"
      [text|
        SELECT job.id, allocated.ready
        FROM ${jobs} job
        INNER JOIN ungrouped_allocated allocated ON allocated.id = job.id
        WHERE ${allocatedIds}
          AND job.group_key IS NULL
          AND ${claimable}
        FOR UPDATE OF job SKIP LOCKED
      |]
  , -- How many allocated rows each pool lost to other claims.
    cte
      "ungrouped_shortfall"
      [text|
        SELECT COUNT(*) FILTER (WHERE allocated.ready) AS ready_rows,
               COUNT(*) FILTER (WHERE NOT allocated.ready) AS due_rows
        FROM ungrouped_allocated allocated
        LEFT JOIN ungrouped_held held ON held.id = allocated.id
        WHERE held.id IS NULL
      |]
  , materialized "ungrouped_ready_locked" (replacements readyScan "ready_rows")
  , materialized "ungrouped_due_locked" (replacements dueScan "due_rows")
  , cte
      "ungrouped_candidates"
      [text|
        SELECT id, NULL::text AS expected_group
        FROM (SELECT id FROM ungrouped_held LIMIT ${rowBudget}) held
        UNION ALL
        SELECT id, NULL::text
        FROM (SELECT id FROM ungrouped_ready_locked LIMIT ${rowBudget}) ready_locked
        UNION ALL
        SELECT id, NULL::text
        FROM (SELECT id FROM ungrouped_due_locked LIMIT ${rowBudget}) due_locked
      |]
  ]
  where
    claimable = claimablePred "job"
    allocatedIds = idsIn "job" "ungrouped_allocated"
    unheld = jobRoomFilter shape <> " AND job.id NOT IN (SELECT id FROM ungrouped_held)"
    replacements scan lost =
      scan jobs unheld ("(SELECT " <> lost <> " FROM ungrouped_shortfall)") <> "\nFOR UPDATE OF job SKIP LOCKED"

-- * Concurrency headroom

-- | Concurrency headroom over a candidate row alias. Keeps a full key off the
-- bounded candidate window, in the ungrouped pool and at each group's head.
-- OFFSET 0 keeps the probe correlated.
concHeadroomPred :: Text -> Text -> Text -> Text
concHeadroomPred concTbl policies alias =
  let effLimit = effectivePolicyCol "policy" "limit"
   in [text|
        (${alias}.claimed_by IS NOT NULL OR ${alias}.concurrency_key IS NULL OR EXISTS (
          SELECT 1 FROM ${concTbl} counts
          LEFT JOIN ${policies} policy ON policy.prefix_id = counts.concurrency_prefix
          WHERE counts.concurrency_key = ${alias}.concurrency_key
            AND (${effLimit} IS NULL
                 OR counts.in_flight < ${effLimit})
          OFFSET 0
        ))
      |]

-- | Under the concurrency gate, an @AND@ that keeps the jobs whose key has headroom.
jobRoomFilter :: ClaimShape -> Text
jobRoomFilter ClaimShape {admission, keyCounts, concPolicies} =
  mwhen (admitConcurrent admission) ("AND " <> concHeadroomPred keyCounts concPolicies "job")

-- | Under the concurrency gate, an @AND@ that keeps the groups whose head has headroom.
-- It comes before the group limit, so a full key cannot pin every poll to the same prefix
-- of blocked groups.
headRoomFilter :: ClaimShape -> Text -> Text
headRoomFilter ClaimShape {admission, jobs, keyCounts, concPolicies} groupKey =
  let headRow = groupHeadBatch jobs groupKey ["concurrency_key", "claimed_by"] "1"
      headroom = concHeadroomPred keyCounts concPolicies "gated_head"
   in mwhen
        (admitConcurrent admission)
        [text|
          AND EXISTS (
            SELECT 1
            FROM (
              ${headRow}
            ) gated_head
            WHERE ${headroom}
          )
        |]
