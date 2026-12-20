{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}
{-# OPTIONS_HADDOCK not-home #-}

-- | Internal to the arbiter packages. Not covered by the PVP.
--
-- Claim-time SQL: candidate selection, admission gates, and the batched claim.
module Arbiter.Core.Sql.Claim
  ( ClaimAdmission (..)
  , claimJobsBatchedSQL
  , claimableWorkSQL
  , clampedCost
  , concHeadroomPred
  , groupHeadBatch
  ) where

import Data.Text (Text)
import Data.Text qualified as T
import Data.Time (NominalDiffTime)
import Data.UUID.Types (UUID)
import NeatInterpolation (text)

import Arbiter.Core.Admission (effectivePolicyCol)
import Arbiter.Core.Concurrency.Schema (arbiterConcurrencyPoliciesTable, arbiterConcurrencyTable)
import Arbiter.Core.Job.Schema (SchemaName, TableName, jobQueueGroupsTable, jobQueueTable)
import Arbiter.Core.Job.Schema.Groups (inFlightPredicate)
import Arbiter.Core.RateLimit.Schema (arbiterRateLimitPoliciesTable, arbiterRateLimitsTable, bucketSeedInsert)
import Arbiter.Core.Sql.Jobs (claimablePred, jobReadColumns)
import Arbiter.Core.Sql.QQ (sql)
import Arbiter.Core.Sql.Query (Query, mwhen)
import Arbiter.Core.Sql.RateLimit (defaultThrottleWaitSeconds, refilledExpr)
import Arbiter.Core.SqlLiterals (attemptsLeftSQL, doubleLiteral, intLiteral)

-- | Which admission filters the claim SQL renders. A payload type that declares
-- no policy of a kind gets no filter for it.
data ClaimAdmission = ClaimAdmission
  { admitRateLimited :: Bool
  -- ^ Render the rate-limit gate.
  , admitConcurrent :: Bool
  -- ^ Render the concurrency gate.
  }
  deriving stock (Eq, Show)

-- | The locked rows (alias @candidate@) with the keys every gate orders them by: each
-- group at its slot's place, and a group's rows in claim order. @grp_rank@ is a grouped
-- row's rank in its group.
rankedCandidates :: Text
rankedCandidates =
  [text|
    (
      SELECT candidate.*,
             CASE WHEN candidate.group_key IS NOT NULL
                  THEN ROW_NUMBER() OVER (
                         PARTITION BY candidate.group_key
                         ORDER BY candidate.attempts DESC, candidate.priority ASC, candidate.id ASC
                       )
                  END AS grp_rank,
             COALESCE(slot.head_priority, candidate.priority) AS slot_priority,
             COALESCE(slot.head_id, candidate.id) AS slot_id
      FROM locked candidate
      LEFT JOIN eligible_heads slot ON slot.group_key = candidate.group_key
    ) candidate
  |]

-- | The judging order of 'rankedCandidates'.
judgedOrder :: Text
judgedOrder = "candidate.slot_priority ASC, candidate.slot_id ASC, candidate.grp_rank ASC"

-- | The cost of the job row @alias@, floored at 0 and capped at @maxExpr@.
clampedCost :: Text -> Text -> Text
clampedCost alias maxExpr = "LEAST(GREATEST(" <> alias <> ".rate_limit_cost, 0), " <> maxExpr <> ")"

-- | A candidate's cost, floored at 0 and capped at the bucket max.
clampedCostExpr :: Text
clampedCostExpr = clampedCost "candidate" "bucket.max_tokens"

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

-- | The headroom check on the row a claim of the group takes first.
gatedHeadPred :: Text -> Text -> Text -> Text
gatedHeadPred tbl groupKey headGate =
  let headBatch = groupHeadBatch tbl groupKey ["concurrency_key", "claimed_by"] "1"
   in [text|
    EXISTS (
      SELECT 1
      FROM (
        ${headBatch}
      ) gated_head
      WHERE ${headGate}
    )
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

-- | One source of candidate groups, locked in @order@ with each group's head row. A group
-- whose job rows hold a live lease is skipped, because a lease extension leaves a summary
-- locked by another transaction behind. A group is also skipped when another transaction
-- holds its summary or its head. Skipped groups take none of @limit@. The head is locked
-- in the filter, so the limit sits on the ordered scan and stops it early. OFFSET 0 keeps
-- the live-lease probe correlated.
groupSource :: Text -> Text -> Text -> Text -> Text -> Text -> Text
groupSource groupsTbl tbl headGate limit found order =
  let inFlight = inFlightPredicate "live."
      claimable = claimablePred "job"
      headRow = groupHeadBatch tbl "candidate_group.group_key" [] "1"
   in [text|
    SELECT candidate_group.group_key, candidate_group.in_flight_until FROM ${groupsTbl} candidate_group
    WHERE ${found}
      ${headGate}
      AND NOT EXISTS (
        SELECT 1 FROM ${tbl} live
        WHERE live.group_key = candidate_group.group_key AND ${inFlight}
        OFFSET 0
      )
      AND EXISTS (
        SELECT 1
        FROM ${tbl} job
        WHERE job.id = (SELECT head.id FROM (${headRow}) head)
          AND job.group_key = candidate_group.group_key
          AND ${claimable}
        FOR UPDATE OF job SKIP LOCKED
      )
    ORDER BY ${order}
    LIMIT ${limit}
    FOR UPDATE OF candidate_group SKIP LOCKED
  |]

-- | Candidate stage one. Groups with ready or due work, locked and reduced
-- to each head row. A gated group is judged on the row its next batch would take.
-- A group whose leases changed after this claim's snapshot is skipped,
-- because the claim reads its job rows as of that snapshot. A group is also skipped, before
-- it takes a slot, unless this claim locks every lapsed or cleared lease in it. A row it
-- cannot lock may be one its holder is extending. A group whose first row in claim order
-- another transaction holds is skipped by its source, which keeps its later rows waiting.
-- A group's head is its first row in claim order, which places the group among the slots.
-- OFFSET 0 keeps the lapsed-lease probe correlated, one index lookup per group.
groupCandidateCtes :: Text -> Text -> Text -> Text -> Text
groupCandidateCtes groupsTbl tbl overfetch headGate =
  let headRow = groupHeadBatch tbl "eligible.group_key" [] "1"
      lapsed = lapsedLeasePred "lapsed"
      source = groupSource groupsTbl tbl headGate overfetch
      ready = source "ready_count > 0 AND in_flight_until IS NULL" "min_priority ASC, min_id ASC"
      due = source "next_due <= NOW()" "next_due ASC"
   in [text|
    ready_groups AS (
      ${ready}
    ),
    due_groups AS (
      ${due}
    ),
    group_candidates AS (
      SELECT group_key, in_flight_until FROM ready_groups
      UNION
      SELECT group_key, in_flight_until FROM due_groups
    ),
    eligible_groups AS (
      SELECT summary.group_key FROM ${groupsTbl} summary
      INNER JOIN group_candidates candidate ON candidate.group_key = summary.group_key
      WHERE summary.job_count > 0
        AND summary.in_flight_until IS NOT DISTINCT FROM candidate.in_flight_until
        AND (summary.in_flight_until IS NULL OR summary.in_flight_until <= NOW())
      ORDER BY summary.min_priority ASC, summary.min_id ASC
      LIMIT ${overfetch}
    ),
    lapsed_seen AS MATERIALIZED (
      SELECT lapsed.id, lapsed.group_key
      FROM eligible_groups eligible
      CROSS JOIN LATERAL (
        SELECT lapsed.id, lapsed.group_key FROM ${tbl} lapsed
        WHERE lapsed.group_key = eligible.group_key AND ${lapsed}
        OFFSET 0
      ) lapsed
    ),
    lapsed_held AS MATERIALIZED (
      SELECT lapsed.id, lapsed.group_key, lapsed.concurrency_key
      FROM lapsed_seen seen
      INNER JOIN ${tbl} lapsed ON lapsed.id = seen.id AND lapsed.group_key = seen.group_key
      WHERE lapsed.id = ANY(ARRAY(SELECT id FROM lapsed_seen))
        AND ${lapsed}
      FOR UPDATE OF lapsed SKIP LOCKED
    ),
    eligible_heads AS (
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
    )
  |]

-- | One ungrouped pool in its index order, ready or due, over alias @job@.
ungroupedScan :: Text -> Text -> Text -> Text -> Text -> Text
ungroupedScan tbl ccGate visible order limit =
  let attemptsLeft = attemptsLeftSQL "job."
   in [text|
    SELECT job.id, job.priority
    FROM ${tbl} job
    WHERE job.group_key IS NULL
      AND NOT job.suspended
      AND job.cancel_requested_at IS NULL
      AND ${visible}
      AND ${attemptsLeft}
      ${ccGate}
    ORDER BY ${order}
    LIMIT ${limit}
  |]

readyScan :: Text -> Text -> Text -> Text
readyScan tbl ccGate = ungroupedScan tbl ccGate "job.not_visible_until IS NULL" "job.priority ASC, job.id ASC"

dueScan :: Text -> Text -> Text -> Text
dueScan tbl ccGate = ungroupedScan tbl ccGate "job.not_visible_until <= NOW()" "job.not_visible_until ASC"

-- | Candidate stage two. The ungrouped ready and due pools, numbered into batches.
ungroupedPoolCtes :: Text -> Text -> Text -> Text -> Text
ungroupedPoolCtes tbl ungroupedLimit batchLimit ccGate =
  let ready = readyScan tbl ccGate ungroupedLimit
      due = dueScan tbl ccGate ungroupedLimit
   in [text|
    ungrouped_pool AS (
      (SELECT ready_scan.*, TRUE AS ready FROM (${ready}) ready_scan)
      UNION ALL
      (SELECT due_scan.*, FALSE AS ready FROM (${due}) due_scan)
    ),
    ungrouped_numbered AS (
      SELECT id, priority, ready,
        ((ROW_NUMBER() OVER (ORDER BY priority ASC, id ASC) - 1)
          / ${batchLimit}) + 1 AS batch_num
      FROM ungrouped_pool
      ORDER BY priority ASC, id ASC
      LIMIT ${ungroupedLimit}
    ),
    ungrouped_batch_info AS (
      SELECT batch_num, MIN(priority) AS min_priority,
        (MIN(ARRAY[priority::bigint, id]))[2] AS min_id
      FROM ungrouped_numbered
      GROUP BY batch_num
    )
  |]

-- | Candidate stage three. Interleaves group heads and ungrouped batches by
-- priority, capped at the batch budget.
allocatedSlotCtes :: Text -> Text
allocatedSlotCtes batchBudget =
  [text|
    allocated_slots AS (
      SELECT slot.group_key, slot.ungrouped_batch
      FROM (
        SELECT group_key, NULL::bigint AS ungrouped_batch, head_priority AS min_priority, head_id AS min_id
        FROM eligible_heads
        UNION ALL
        SELECT NULL::text, batch_num, min_priority, min_id
        FROM ungrouped_batch_info
        ORDER BY min_priority ASC, min_id ASC
      ) slot
      LIMIT ${batchBudget}
    ),
    final_locked_groups AS (
      SELECT group_key FROM allocated_slots WHERE group_key IS NOT NULL
    )
  |]

-- | Keeps @alias@'s scan on the primary key, bounded by the ids in @source@.
idsIn :: Text -> Text -> Text
idsIn alias source = alias <> ".id = ANY(ARRAY(SELECT id FROM " <> source <> "))"

-- | Candidate stage four. Resolves the allocated slots to rows and locks the claimable set.
-- Each ungrouped pool locks as many rows as its allocated batches hold, skipping locked rows.
-- A group keeps only the rows ahead of its first row this claim could not lock. A batch of
-- one is the group's head, which stage one found and locked.
lockedCandidateCtes :: Text -> Int -> Text -> Text -> Text
lockedCandidateCtes tbl batchSize ungroupedLimit ccGate =
  let claimable = claimablePred "job"
      heldIds = idsIn "job" "ungrouped_allocated"
      selectedIds = idsIn "job" "selected"
      unheld = ccGate <> " AND job.id NOT IN (SELECT id FROM ungrouped_held)"
      ready = readyScan tbl unheld "(SELECT ready_rows FROM ungrouped_shortfall)"
      due = dueScan tbl unheld "(SELECT due_rows FROM ungrouped_shortfall)"
      groupedCandidates
        | batchSize == 1 =
            [text|
              SELECT head.head_id AS id, head.group_key AS expected_group
              FROM eligible_heads head
              WHERE head.group_key IN (SELECT group_key FROM final_locked_groups)
            |]
        | otherwise =
            let groupBatch = groupHeadBatch tbl "target_group.group_key" [] (intLiteral batchSize)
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
      lockedName
        | batchSize == 1 = "locked" :: Text
        | otherwise = "locked_rows"
      gapCut =
        mwhen
          (batchSize /= 1)
          [text|,
            locked AS (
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
            )
          |]
   in [text|
    grouped_candidates AS (
      ${groupedCandidates}
    ),
    ungrouped_allocated AS (
      SELECT id, ready
      FROM ungrouped_numbered
      WHERE batch_num IN (
        SELECT ungrouped_batch
        FROM allocated_slots
        WHERE ungrouped_batch IS NOT NULL
      )
    ),
    ungrouped_held AS MATERIALIZED (
      SELECT job.id, allocated.ready
      FROM ${tbl} job
      INNER JOIN ungrouped_allocated allocated ON allocated.id = job.id
      WHERE ${heldIds}
        AND job.group_key IS NULL
        AND ${claimable}
      FOR UPDATE OF job SKIP LOCKED
    ),
    ungrouped_shortfall AS (
      SELECT COUNT(*) FILTER (WHERE allocated.ready) AS ready_rows,
             COUNT(*) FILTER (WHERE NOT allocated.ready) AS due_rows
      FROM ungrouped_allocated allocated
      LEFT JOIN ungrouped_held held ON held.id = allocated.id
      WHERE held.id IS NULL
    ),
    ungrouped_ready_locked AS MATERIALIZED (
      ${ready}
      FOR UPDATE OF job SKIP LOCKED
    ),
    ungrouped_due_locked AS MATERIALIZED (
      ${due}
      FOR UPDATE OF job SKIP LOCKED
    ),
    ungrouped_candidates AS (
      SELECT id, NULL::text AS expected_group
      FROM (SELECT id FROM ungrouped_held LIMIT ${ungroupedLimit}) held
      UNION ALL
      SELECT id, NULL::text
      FROM (SELECT id FROM ungrouped_ready_locked LIMIT ${ungroupedLimit}) ready_locked
      UNION ALL
      SELECT id, NULL::text
      FROM (SELECT id FROM ungrouped_due_locked LIMIT ${ungroupedLimit}) due_locked
    ),
    selected AS (
      SELECT id, expected_group FROM grouped_candidates
      UNION ALL
      SELECT id, expected_group FROM ungrouped_candidates
    ),
    ${lockedName} AS (
      SELECT job.id, job.priority, job.attempts, job.group_key,
             job.concurrency_key, job.claimed_by,
             job.rate_limit_key, job.rate_limit_prefix, job.rate_limit_cost
      FROM selected
      INNER JOIN ${tbl} job ON job.id = selected.id
      WHERE ${selectedIds}
        AND ${claimable}
        AND job.group_key IS NOT DISTINCT FROM selected.expected_group
      ORDER BY job.priority ASC, job.id ASC
      FOR UPDATE OF job SKIP LOCKED
      LIMIT ${ungroupedLimit}
    )${gapCut}
  |]

-- | Concurrency headroom over a candidate row alias. Keeps a full key off the
-- bounded candidate window, in the ungrouped pool and at each group's head.
-- OFFSET 0 keeps the probe correlated.
concHeadroomPred :: Text -> Text -> Text -> Text
concHeadroomPred concTbl concPolicies alias =
  let effLimit = effectivePolicyCol "policy" "limit"
   in [text|
        (${alias}.claimed_by IS NOT NULL OR ${alias}.concurrency_key IS NULL OR EXISTS (
          SELECT 1 FROM ${concTbl} counts
          LEFT JOIN ${concPolicies} policy ON policy.prefix_id = counts.concurrency_prefix
          WHERE counts.concurrency_key = ${alias}.concurrency_key
            AND (${effLimit} IS NULL
                 OR counts.in_flight < ${effLimit})
          OFFSET 0
        ))
      |]

-- | Lock each referenced count row. Whoever holds the row gates that key this cycle.
-- eff_limit is COALESCE(policy override, default). An undeclared prefix leaves it NULL
-- and runs uncapped. Emits @conc_locked@.
concLockedCte :: Text -> Text -> Text
concLockedCte concTbl concPolicies =
  let effLimit = effectivePolicyCol "policy" "limit"
   in [text|
        conc_locked AS (
          SELECT counts.concurrency_key, counts.in_flight,
                 ${effLimit} AS eff_limit
          FROM ${concTbl} counts
          LEFT JOIN ${concPolicies} policy ON policy.prefix_id = counts.concurrency_prefix
          WHERE counts.concurrency_key IN (
            SELECT concurrency_key FROM locked WHERE concurrency_key IS NOT NULL
          )
          FOR UPDATE OF counts SKIP LOCKED
        ),
      |]

-- | Seed a bucket for each candidate key without one. This claim does not see it.
rlSeedCte :: Text -> Text -> Text
rlSeedCte buckets rlPolicies =
  let seed = bucketSeedInsert buckets rlPolicies "locked n" "n.rate_limit_key IS NOT NULL"
   in [text|
        rl_seed AS (
          ${seed}
        ),
      |]

-- | The candidate's bucket, locked and refilled under its policy. Absent when another
-- claimer holds it.
rlBucketLateral :: Text -> Text -> Text
rlBucketLateral buckets rlPolicies =
  let maxCol = effectivePolicyCol "policy" "max_tokens"
      refillCol = effectivePolicyCol "policy" "refill_amount"
      intervalCol = effectivePolicyCol "policy" "interval"
      availCol = refilledExpr maxCol "stored_bucket.tokens" "stored_bucket.last_refill" refillCol intervalCol
   in [text|
        LEFT JOIN LATERAL (
          SELECT stored_bucket.rate_limit_key,
                 ${maxCol} AS max_tokens, ${refillCol} AS refill_amount, ${intervalCol} AS refill_interval,
                 ${availCol} AS available
          FROM ${buckets} stored_bucket
          JOIN ${rlPolicies} policy ON policy.prefix_id = stored_bucket.policy_prefix
          WHERE stored_bucket.rate_limit_key = candidate.rate_limit_key
          FOR UPDATE OF stored_bucket SKIP LOCKED
        ) bucket ON TRUE
      |]

-- | The conjunction of every rendered gate's admission column.
admitExpr :: ClaimAdmission -> Text
admitExpr admission =
  T.intercalate " AND " $
    ["conc_admit" | admitConcurrent admission] <> ["rl_admit" | admitRateLimited admission]

-- | Every rendered gate's verdict on every locked row, decided one row at a time in
-- judging order. A row is admitted when each gate it meets has room after the rows
-- admitted before it and no earlier row of its group was refused. A group's first refused
-- row cuts the rest of the group, by the gates that refused it. Emits @judged@ with each
-- row's admission per gate and the cost its key admits.
judgedCte :: ClaimAdmission -> Text -> Text -> Text -> Text
judgedCte admission rlPolicies concJoin rlJoin =
  let cc = admitConcurrent admission
      rl = admitRateLimited admission
      admit = admitExpr admission
      concInput =
        mwhen
          cc
          [text|,
            (pool.concurrency_key IS NOT NULL) AS pool_held,
            pool.in_flight AS pool_in_flight,
            pool.eff_limit AS pool_limit
          |]
      rlInput =
        mwhen
          rl
          [text|,
            (bucket.rate_limit_key IS NOT NULL) AS bucket_held,
            bucket.max_tokens, bucket.refill_amount, bucket.refill_interval, bucket.available,
            ${clampedCostExpr} AS clamped_cost,
            (candidate.rate_limit_key IS NULL
              OR NOT EXISTS (
                SELECT 1 FROM ${rlPolicies} policy WHERE policy.prefix_id = candidate.rate_limit_prefix
              )) AS rl_unpoliced
          |]
      concRoom
        | cc =
            [text|
              step_row.concurrency_key IS NULL
              OR (step_row.pool_held
                  AND (step_row.claimed_by IS NOT NULL OR step_row.pool_limit IS NULL
                       OR step_row.pool_in_flight + seen.conc_before + 1 <= step_row.pool_limit))
            |]
        | otherwise = "TRUE"
      rlRoom
        | rl =
            [text|
              CASE WHEN step_row.bucket_held
                   THEN step_row.max_tokens > 0 AND seen.rl_before + step_row.clamped_cost <= step_row.available
                   ELSE step_row.rl_unpoliced
              END
            |]
        | otherwise = "TRUE"
      concCounts
        | cc = "step_row.concurrency_key IS NOT NULL AND step_row.claimed_by IS NULL"
        | otherwise = "FALSE"
      rlCounts
        | rl = "step_row.rate_limit_key IS NOT NULL AND step_row.bucket_held"
        | otherwise = "FALSE"
      rlBefore
        | rl = "COALESCE((walk.rl_used ->> step_row.rate_limit_key)::float8, 0)"
        | otherwise = "0::float8"
      rlSpent
        | rl = "to_jsonb(seen.rl_before + step_row.clamped_cost)"
        | otherwise = "'0'::jsonb"
      rlKey
        | rl = "step_row.rate_limit_key"
        | otherwise = "NULL::text"
      concBefore
        | cc = "COALESCE((walk.conc_used ->> step_row.concurrency_key)::bigint, 0)"
        | otherwise = "0::bigint"
      concKey
        | cc = "step_row.concurrency_key"
        | otherwise = "NULL::text"
      keyCost =
        mwhen
          rl
          [text|,
            SUM(CASE WHEN ${admit} THEN judged_input.clamped_cost ELSE 0 END)
              OVER (PARTITION BY judged_input.rate_limit_key) AS key_admitted_cost
          |]
   in [text|
        judged_input AS MATERIALIZED (
          SELECT candidate.id, candidate.priority, candidate.group_key, candidate.claimed_by,
                 candidate.concurrency_key, candidate.rate_limit_key, candidate.rate_limit_prefix,
                 candidate.rate_limit_cost, candidate.grp_rank,
                 ROW_NUMBER() OVER (ORDER BY ${judgedOrder}, candidate.id ASC) AS ord${concInput}${rlInput}
          FROM ${rankedCandidates}
          ${concJoin}
          ${rlJoin}
        ),
        judged_walk AS (
          SELECT 0::bigint AS ord, '{}'::jsonb AS conc_used, '{}'::jsonb AS rl_used, '{}'::jsonb AS cuts,
                 NULL::boolean AS conc_admit, NULL::boolean AS rl_admit
          UNION ALL
          SELECT step_row.ord,
                 CASE WHEN verdict.conc_admit AND verdict.rl_admit AND ${concCounts}
                      THEN jsonb_set(walk.conc_used, ARRAY[${concKey}], to_jsonb(seen.conc_before + 1))
                      ELSE walk.conc_used
                 END,
                 CASE WHEN verdict.conc_admit AND verdict.rl_admit AND ${rlCounts}
                      THEN jsonb_set(walk.rl_used, ARRAY[${rlKey}], ${rlSpent})
                      ELSE walk.rl_used
                 END,
                 CASE WHEN NOT (verdict.conc_admit AND verdict.rl_admit)
                           AND step_row.group_key IS NOT NULL AND seen.cut IS NULL
                      THEN walk.cuts || jsonb_build_object(
                             step_row.group_key,
                             jsonb_build_object('conc', NOT room.conc_room, 'rl', NOT room.rl_room)
                           )
                      ELSE walk.cuts
                 END,
                 verdict.conc_admit, verdict.rl_admit
          FROM judged_walk walk
          INNER JOIN judged_input step_row ON step_row.ord = walk.ord + 1
          CROSS JOIN LATERAL (
            SELECT ${concBefore} AS conc_before,
                   ${rlBefore} AS rl_before,
                   walk.cuts -> step_row.group_key AS cut
          ) seen
          CROSS JOIN LATERAL (
            SELECT (${concRoom}) AS conc_room, (${rlRoom}) AS rl_room
          ) room
          CROSS JOIN LATERAL (
            SELECT room.conc_room AND NOT COALESCE((seen.cut ->> 'conc')::boolean, FALSE) AS conc_admit,
                   room.rl_room AND NOT COALESCE((seen.cut ->> 'rl')::boolean, FALSE) AS rl_admit
          ) verdict
        ),
        judged AS MATERIALIZED (
          SELECT judged_input.*, walk.conc_admit, walk.rl_admit${keyCost}
          FROM judged_input
          INNER JOIN judged_walk walk ON walk.ord = judged_input.ord
        ),
      |]

-- | The share of a denied job's wait that its defer adds at most as jitter.
deferJitterShare :: Double
deferJitterShare = 0.5

-- | The most jitter a denied job's defer adds, in seconds.
maxDeferJitterSeconds :: Double
maxDeferJitterSeconds = 2.0

-- | Rate-limit spend. Debits each held bucket by the cost admitted by every gate, only
-- where that cost is above 0, banks the accrued refill, then computes a jittered defer
-- time for denied jobs whose bucket this claim holds. A stale-leased job on a count row
-- this claim does not hold stays visible for a later cycle.
rlSpendCtes :: ClaimAdmission -> Text -> Text
rlSpendCtes admission buckets =
  let fallback = doubleLiteral defaultThrottleWaitSeconds
      jitterShare = doubleLiteral deferJitterShare
      maxJitter = doubleLiteral maxDeferJitterSeconds
      admit = admitExpr admission
      deferGuard = mwhen (admitConcurrent admission) " AND (claimed_by IS NULL OR concurrency_key IS NULL OR pool_held)"
      -- Time to accrue the token deficit when the policy refills, else one
      -- interval, else the fallback.
      rlWaitExpr =
        [text|
          CASE WHEN judged.refill_amount > 0 AND judged.refill_interval > 0 AND judged.max_tokens > 0
               THEN (judged.refill_interval / judged.refill_amount)
                    * GREATEST(1.0, judged.clamped_cost - (judged.available - judged.key_admitted_cost))
               ELSE COALESCE(NULLIF(judged.refill_interval, 0), ${fallback})
          END
        |]
   in [text|
        rl_spend_agg AS (
          SELECT rate_limit_key, MAX(available) AS available, SUM(clamped_cost) AS admitted_cost
          FROM judged
          WHERE ${admit} AND rate_limit_key IS NOT NULL AND bucket_held
          GROUP BY rate_limit_key
        ),
        rl_spent AS (
          UPDATE ${buckets} stored_bucket
          SET tokens = spend.available - spend.admitted_cost, last_refill = NOW()
          FROM rl_spend_agg spend
          WHERE stored_bucket.rate_limit_key = spend.rate_limit_key AND spend.admitted_cost > 0
          RETURNING stored_bucket.rate_limit_key
        ),
        rl_deferred AS (
          SELECT id,
            NOW() + ((wait + random() * LEAST(wait * ${jitterShare}, ${maxJitter}))
                     * interval '1 second') AS defer_until
          FROM (
            SELECT judged.id, GREATEST(${rlWaitExpr}, 0) AS wait
            FROM judged
            WHERE NOT rl_admit AND bucket_held${deferGuard}
          ) denied
        ),
      |]

-- | The claimable set. The rows every rendered gate admits, or the full locked set
-- when no gate is rendered.
admittedCte :: ClaimAdmission -> Text
admittedCte admission =
  [text|
    admitted AS (
      ${body}
    ),
  |]
  where
    body
      | admitConcurrent admission || admitRateLimited admission =
          let admit = admitExpr admission
           in [text|SELECT id FROM judged WHERE ${admit}|]
      | otherwise = "SELECT id FROM locked"

-- | With rate limiting the claim splits into an admit/defer decision. Denied jobs whose
-- bucket this claim holds are parked with a defer time alongside the claimed ids.
decisionCte :: ClaimAdmission -> Text
decisionCte admission =
  mwhen
    (admitRateLimited admission)
    [text|
      decision AS (
        SELECT id, TRUE AS _admit, NULL::timestamptz AS _defer FROM admitted
        UNION ALL
        SELECT id, FALSE, defer_until FROM rl_deferred
      ),
    |]

-- | The @claimed@ UPDATE and the final SELECT, over the CTEs rendered before them. The
-- @voided@ UPDATE moves the token of every lapsed lease left behind in a claimed group.
-- Its old holder can no longer renew it beside the new claim. It also clears the holder,
-- which marks the row as voided for later claims. A row keeps its holder while another
-- transaction holds its concurrency key's count row, and a later claim voids it again.
claimStatement :: ClaimAdmission -> Text -> Text -> Text -> Text -> UUID -> Query ()
claimStatement admission tbl concTbl timeout ctes claimant =
  let claimed = claimedCte admission tbl timeout claimant
      admitFilter = mwhen (admitRateLimited admission) (" WHERE _admit" :: Text)
      leftBehind =
        [text|
          SELECT held.id FROM lapsed_held held
          WHERE held.group_key IN (SELECT group_key FROM claimed${admitFilter})
            AND held.id NOT IN (SELECT id FROM claimed)
        |]
      voidedCounts =
        mwhen
          (admitConcurrent admission)
          [text|
            voided_counts AS MATERIALIZED (
              SELECT counts.concurrency_key FROM ${concTbl} counts
              WHERE counts.concurrency_key IN (
                SELECT keyed.concurrency_key FROM lapsed_held keyed WHERE keyed.id IN (${leftBehind})
              )
              FOR UPDATE SKIP LOCKED
            ),
          |]
      countHeld =
        mwhen
          (admitConcurrent admission)
          ("OR job.concurrency_key IN (SELECT concurrency_key FROM voided_counts)" :: Text)
      withKeyword
        | admitConcurrent admission || admitRateLimited admission = "WITH RECURSIVE" :: Text
        | otherwise = "WITH"
   in [sql|
        ${withKeyword}
        ${ctes}
        ${claimed},
        ${voidedCounts}
        voided AS (
          UPDATE ${tbl} job
          SET claim_seq = job.claim_seq + 1,
              claimed_by = CASE WHEN job.concurrency_key IS NULL ${countHeld} THEN NULL ELSE job.claimed_by END,
              updated_at = NOW()
          WHERE job.id = ANY(ARRAY(${leftBehind}))
        )
        SELECT ${jobReadColumns} FROM claimed${admitFilter} ORDER BY priority ASC, id ASC
      |]

-- | The @claimed@ UPDATE. Under rate limiting a deferred row moves its claim token
-- and parks, taking no attempt.
claimedCte :: ClaimAdmission -> Text -> Text -> UUID -> Query ()
claimedCte admission tbl timeout claimant
  | admitRateLimited admission =
      [sql|
        claimed AS (
          UPDATE ${tbl} job
          SET not_visible_until = CASE
                WHEN verdict._admit THEN NOW() + (${timeout} * interval '1 second')
                ELSE verdict._defer
              END,
              attempts = CASE
                WHEN verdict._admit THEN job.attempts + 1
                ELSE job.attempts
              END,
              claim_seq = job.claim_seq + 1,
              last_attempted_at = CASE
                WHEN verdict._admit THEN NOW()
                ELSE job.last_attempted_at
              END,
              updated_at = NOW(),
              throttled_until = CASE
                WHEN verdict._admit THEN NULL
                ELSE verdict._defer
              END,
              claimed_by =
                (CASE WHEN verdict._admit THEN #{claimant :: CUuid} ELSE NULL END)::uuid
          FROM decision verdict
          WHERE job.id = verdict.id
            AND ${decisionIds}
          RETURNING job.*, verdict._admit
        )
      |]
  | otherwise =
      [sql|
        claimed AS (
          UPDATE ${tbl} job
          SET not_visible_until = NOW() + (${timeout} * interval '1 second'),
              attempts = job.attempts + 1,
              claim_seq = job.claim_seq + 1,
              last_attempted_at = NOW(),
              updated_at = NOW(),
              claimed_by = #{claimant :: CUuid}::uuid
          WHERE ${admittedIds}
          RETURNING job.*
        )
      |]
  where
    decisionIds = idsIn "job" "decision"
    admittedIds = idsIn "job" "admitted"

-- | Whether the queue holds a group or an ungrouped job a claim could take, ignoring row
-- locks and admission gates.
claimableWorkSQL :: SchemaName -> TableName -> Query Bool
claimableWorkSQL schemaName tableName =
  let tbl = jobQueueTable schemaName tableName
      groupsTbl = jobQueueGroupsTable schemaName tableName
      ready = readyScan tbl "" "1"
      due = dueScan tbl "" "1"
   in [sql|
        SELECT (
          EXISTS (SELECT 1 FROM ${groupsTbl} WHERE ready_count > 0 AND in_flight_until IS NULL)
          OR EXISTS (SELECT 1 FROM ${groupsTbl} WHERE next_due <= NOW())
          OR EXISTS (${ready})
          OR EXISTS (${due})
        ) AS @{claimable :: CBool}
      |]

-- | Group candidates fetched per batch of budget, ahead of the admission filters.
groupOverfetchFactor :: Int
groupOverfetchFactor = 10

-- | Group candidates fetched per batch of budget when no gate is rendered. A group whose
-- summary or head another transaction holds is skipped before the limit. After it, only a
-- group whose lease changed or whose lapsed lease is held drops out, which leaves the
-- claim short until the next one.
ungatedOverfetchFactor :: Int
ungatedOverfetchFactor = 1

-- | The overfetch factor for the gates a claim renders.
overfetchFactor :: ClaimAdmission -> Int
overfetchFactor admission
  | admitConcurrent admission || admitRateLimited admission = groupOverfetchFactor
  | otherwise = ungatedOverfetchFactor

-- | The single-CTE batched claim, which at batch size 1 is the single-job claim. Takes
-- any unsuspended, uncancelled, visible job within its attempt budget, rollup children
-- and woken rollup parents included. Each gate's CTEs render from the 'ClaimAdmission' flags.
-- The caller attaches the row decoder.
claimJobsBatchedSQL :: SchemaName -> TableName -> ClaimAdmission -> Int -> Int -> NominalDiffTime -> UUID -> Query ()
claimJobsBatchedSQL schemaName tableName admission batchSize maxBatches timeoutSeconds =
  let tbl = jobQueueTable schemaName tableName
      groupsTbl = jobQueueGroupsTable schemaName tableName
      buckets = arbiterRateLimitsTable schemaName
      concTbl = arbiterConcurrencyTable schemaName
      concPolicies = arbiterConcurrencyPoliciesTable schemaName
      rlPolicies = arbiterRateLimitPoliciesTable schemaName
      batchLimit = intLiteral batchSize
      batchBudget = intLiteral maxBatches
      timeout = doubleLiteral (realToFrac timeoutSeconds)
      ungroupedLimit = intLiteral (maxBatches * batchSize)
      overfetch = intLiteral (maxBatches * overfetchFactor admission)
      hasRateLimit = admitRateLimited admission
      hasConcurrency = admitConcurrent admission
      jobHeadroom = concHeadroomPred concTbl concPolicies "job"
      headHeadroom = concHeadroomPred concTbl concPolicies "gated_head"
      ccGate = mwhen hasConcurrency [text|AND ${jobHeadroom}|]
      -- Admission precedes the bounded candidate window, so a full key cannot
      -- pin every poll to the same prefix of blocked groups.
      headGate = mwhen hasConcurrency ("AND " <> gatedHeadPred tbl "candidate_group.group_key" headHeadroom)
      groupCandidates = groupCandidateCtes groupsTbl tbl overfetch headGate
      ungroupedPool = ungroupedPoolCtes tbl ungroupedLimit batchLimit ccGate
      allocatedSlots = allocatedSlotCtes batchBudget
      lockedCandidates = lockedCandidateCtes tbl batchSize ungroupedLimit ccGate
      concLocked = mwhen hasConcurrency (concLockedCte concTbl concPolicies)
      rlSeed = mwhen hasRateLimit (rlSeedCte buckets rlPolicies)
      concJoin = mwhen hasConcurrency "LEFT JOIN conc_locked pool ON pool.concurrency_key = candidate.concurrency_key"
      rlJoin = mwhen hasRateLimit (rlBucketLateral buckets rlPolicies)
      judged = mwhen (hasConcurrency || hasRateLimit) (judgedCte admission rlPolicies concJoin rlJoin)
      admitted = admittedCte admission
      rlSpend = mwhen hasRateLimit (rlSpendCtes admission buckets)
      decision = decisionCte admission
      ctes =
        [text|
          ${groupCandidates},
          ${ungroupedPool},
          ${allocatedSlots},
          ${lockedCandidates},
          ${concLocked}
          ${rlSeed}
          ${judged}
          ${admitted}
          ${rlSpend}
          ${decision}
        |]
   in claimStatement admission tbl concTbl timeout ctes
