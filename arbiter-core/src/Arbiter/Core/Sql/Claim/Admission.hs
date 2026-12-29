{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}

-- | The admission stages of the claim. They judge the rows in @locked@ against the
-- rendered gates and emit @admitted@, and under rate limiting @decision@.
module Arbiter.Core.Sql.Claim.Admission
  ( gateCtes
  , admittedCtes
  , rateSpendCtes
  , unseededRows
  , missingCount
  , missingBucket
  , clampedCost
  ) where

import Data.Text (Text)
import Data.Text qualified as T
import NeatInterpolation (text)

import Arbiter.Core.Admission (effectivePolicyCol)
import Arbiter.Core.Backoff (maxRetryDelay)
import Arbiter.Core.Sql.Claim.Shape (ClaimAdmission (..), ClaimShape (..), isGated)
import Arbiter.Core.Sql.Cte (Cte, cte, materialized)
import Arbiter.Core.Sql.Query (mwhen)
import Arbiter.Core.Sql.RateLimit (defaultThrottleWaitSeconds, refillTimeExpr, refilledExpr)
import Arbiter.Core.SqlLiterals (doubleLiteral)

-- * Gates

-- | What the judging walk needs from one gate. The expressions read these rows:
--
-- * @step_row@: the row under judgment, from @judged_input@.
-- * @walk@: the totals after the rows judged before it.
-- * @seen@: the totals of the row's own keys, @conc_before@ and @rl_before@.
data Gate = Gate
  { gateSetup :: [Cte]
  -- ^ The CTEs that run before the walk.
  , gateColumns :: Text
  -- ^ Columns added to @judged_input@, each after a comma.
  , gateJoin :: Text
  -- ^ The join that supplies those columns.
  , gateKey :: Text
  -- ^ The key whose total the row counts against.
  , gateBefore :: Text
  -- ^ The key's total before this row.
  , gateRoom :: Text
  -- ^ Whether the row fits on top of that total.
  , gateCounts :: Text
  -- ^ Whether the row adds to the total when admitted.
  , gateAfter :: Text
  -- ^ The key's total after this row, as JSON.
  }

-- | A gate that this claim does not render. It admits every row and counts none. Its totals
-- keep the types that the walk's columns have.
openGate :: Text -> Text -> Gate
openGate before after =
  Gate
    { gateSetup = []
    , gateColumns = ""
    , gateJoin = ""
    , gateKey = "NULL::text"
    , gateBefore = before
    , gateRoom = "TRUE"
    , gateCounts = "FALSE"
    , gateAfter = after
    }

-- | Admits a row while its key's in-flight count is under the limit. A row that is
-- already claimed holds its place in the count, so it always fits.
--
-- Whoever holds the count row gates that key this cycle. @eff_limit@ is the override, else
-- the default. An undeclared prefix leaves it NULL and runs uncapped.
--
-- The count rows go in one pass by ascending key, the order of the maintenance triggers. The
-- pass includes the keys of the lapsed leases that the claim can void.
concurrencyGate :: ClaimShape -> Gate
concurrencyGate ClaimShape {admission, keyCounts, concPolicies}
  | not (admitConcurrent admission) = openGate "0::bigint" countAfter
  | otherwise =
      Gate
        { gateSetup =
            [ materialized
                "conc_locked"
                [text|
                  SELECT counts.concurrency_key, counts.in_flight,
                         ${effLimit} AS eff_limit
                  FROM ${keyCounts} counts
                  LEFT JOIN ${concPolicies} policy ON policy.prefix_id = counts.concurrency_prefix
                  WHERE counts.concurrency_key IN (
                    SELECT concurrency_key FROM locked WHERE concurrency_key IS NOT NULL
                    UNION
                    SELECT lapsed.concurrency_key FROM lapsed_held lapsed
                    WHERE lapsed.concurrency_key IS NOT NULL
                      AND lapsed.group_key IN (SELECT group_key FROM locked)
                  )
                  ORDER BY counts.concurrency_key ASC
                  FOR UPDATE OF counts SKIP LOCKED
                |]
            ]
        , gateColumns =
            [text|,
              (pool.concurrency_key IS NOT NULL) AS pool_held,
              pool.in_flight AS pool_in_flight,
              pool.eff_limit AS pool_limit
            |]
        , gateJoin = "LEFT JOIN conc_locked pool ON pool.concurrency_key = candidate.concurrency_key"
        , gateKey = "step_row.concurrency_key"
        , gateBefore = "COALESCE((walk.conc_used ->> step_row.concurrency_key)::bigint, 0)"
        , gateRoom =
            [text|
              step_row.concurrency_key IS NULL
              OR (step_row.pool_held
                  AND (step_row.claimed_by IS NOT NULL OR step_row.pool_limit IS NULL
                       OR step_row.pool_in_flight + seen.conc_before + 1 <= step_row.pool_limit))
            |]
        , gateCounts = "step_row.concurrency_key IS NOT NULL AND step_row.claimed_by IS NULL"
        , gateAfter = countAfter
        }
  where
    effLimit = effectivePolicyCol "policy" "limit"
    countAfter = "to_jsonb(seen.conc_before + 1)"

-- | Admits a row while its bucket holds enough tokens for its cost. A row with no key, or
-- with a key under no policy, needs no tokens.
rateLimitGate :: ClaimShape -> Gate
rateLimitGate shape@ClaimShape {admission, ratePolicies}
  | not (admitRateLimited admission) = openGate "0::float8" "'0'::jsonb"
  | otherwise =
      Gate
        { gateSetup = [materialized "buckets_locked" (lockedBuckets shape)]
        , gateColumns =
            [text|,
              (bucket.rate_limit_key IS NOT NULL) AS bucket_held,
              bucket.max_tokens, bucket.refill_amount, bucket.refill_interval, bucket.available,
              ${cost} AS clamped_cost,
              (candidate.rate_limit_key IS NULL
                OR NOT EXISTS (
                  SELECT 1 FROM ${ratePolicies} policy WHERE policy.prefix_id = candidate.rate_limit_prefix
                )) AS rl_unpoliced
            |]
        , gateJoin = "LEFT JOIN buckets_locked bucket ON bucket.rate_limit_key = candidate.rate_limit_key"
        , gateKey = "step_row.rate_limit_key"
        , gateBefore = "COALESCE((walk.rl_used ->> step_row.rate_limit_key)::float8, 0)"
        , gateRoom =
            [text|
              CASE WHEN step_row.bucket_held
                   THEN step_row.max_tokens > 0 AND seen.rl_before + step_row.clamped_cost <= step_row.available
                   ELSE step_row.rl_unpoliced
              END
            |]
        , gateCounts = "step_row.rate_limit_key IS NOT NULL AND step_row.bucket_held"
        , gateAfter = "to_jsonb(seen.rl_before + step_row.clamped_cost)"
        }
  where
    cost = clampedCost "candidate" "bucket.max_tokens"

-- | The buckets of the locked rows, refilled under their policies. Leaves out a bucket that
-- another claimer holds. They are locked after the count rows, by ascending key.
lockedBuckets :: ClaimShape -> Text
lockedBuckets ClaimShape {admission, buckets, ratePolicies} =
  let maxCol = effectivePolicyCol "policy" "max_tokens"
      refillCol = effectivePolicyCol "policy" "refill_amount"
      intervalCol = effectivePolicyCol "policy" "interval"
      availCol = refilledExpr maxCol "stored_bucket.tokens" "stored_bucket.last_refill" refillCol intervalCol
      afterCounts = mwhen (admitConcurrent admission) "CROSS JOIN (SELECT count(*) FROM conc_locked) counted"
   in [text|
        SELECT stored_bucket.rate_limit_key,
               ${maxCol} AS max_tokens, ${refillCol} AS refill_amount, ${intervalCol} AS refill_interval,
               ${availCol} AS available
        FROM ${buckets} stored_bucket
        JOIN ${ratePolicies} policy ON policy.prefix_id = stored_bucket.policy_prefix
        WHERE stored_bucket.rate_limit_key = ANY(ARRAY(
          SELECT candidate.rate_limit_key FROM locked candidate ${afterCounts}
          WHERE candidate.rate_limit_key IS NOT NULL
        ))
        ORDER BY stored_bucket.rate_limit_key ASC
        FOR UPDATE OF stored_bucket SKIP LOCKED
      |]

-- | The ids of the judged rows whose key has no count row, or has a policy but no bucket. The
-- claim refuses them and does not create the missing row. That insert waits for an open
-- transaction that inserted the same key, and the claim holds locks that the transaction can
-- wait for.
unseededRows :: ClaimShape -> Text
unseededRows shape@ClaimShape {admission} =
  let noCount = missingCount shape "judged"
      noBucket = missingBucket shape "judged"
      count = mwhen (admitConcurrent admission) [text|OR (NOT judged.pool_held AND ${noCount})|]
      bucket = mwhen (admitRateLimited admission) [text|OR (NOT judged.bucket_held AND NOT judged.rl_unpoliced AND ${noBucket})|]
   in [text|SELECT judged.id FROM judged WHERE FALSE ${count} ${bucket}|]

-- | Whether the concurrency key of the row @alias@ has no count row.
missingCount :: ClaimShape -> Text -> Text
missingCount ClaimShape {keyCounts} alias =
  [text|
    (${alias}.concurrency_key IS NOT NULL
     AND NOT EXISTS (SELECT 1 FROM ${keyCounts} counts WHERE counts.concurrency_key = ${alias}.concurrency_key))
  |]

-- | Whether the rate-limit key of the row @alias@ has no bucket.
missingBucket :: ClaimShape -> Text -> Text
missingBucket ClaimShape {buckets} alias =
  [text|
    (${alias}.rate_limit_key IS NOT NULL
     AND NOT EXISTS (SELECT 1 FROM ${buckets} bucket WHERE bucket.rate_limit_key = ${alias}.rate_limit_key))
  |]

-- | The cost of the job row @alias@, floored at 0 and capped at @maxExpr@.
clampedCost :: Text -> Text -> Text
clampedCost alias maxExpr = "LEAST(GREATEST(" <> alias <> ".rate_limit_cost, 0), " <> maxExpr <> ")"

-- * Judgment

-- | Lock what the rendered gates need, then judge every row in @locked@. Emits @judged@,
-- the locked rows with each gate's verdict in @conc_admit@ and @rl_admit@. Empty when no
-- gate is rendered.
gateCtes :: ClaimShape -> [Cte]
gateCtes shape@ClaimShape {admission} =
  gateSetup conc <> gateSetup rate <> mwhen (isGated admission) (judgeCtes admission conc rate)
  where
    conc = concurrencyGate shape
    rate = rateLimitGate shape

-- | Judge the locked rows one at a time, in slot order and then in claim order.
--
-- A row is admitted when each gate has room for it after the rows admitted before it and no
-- earlier row of its group was refused. A group's first refused row cuts the rest of the
-- group, by the gates that refused it.
judgeCtes :: ClaimAdmission -> Gate -> Gate -> [Cte]
judgeCtes admission conc rate =
  [ -- The locked rows, numbered in judging order, with what each gate knows of them.
    materialized
      "judged_input"
      [text|
        SELECT candidate.id, candidate.priority, candidate.group_key, candidate.claimed_by,
               candidate.concurrency_key, candidate.rate_limit_key, candidate.rate_limit_prefix,
               candidate.rate_limit_cost, candidate.grp_rank,
               ROW_NUMBER() OVER (ORDER BY ${judgingOrder}, candidate.id ASC) AS ord${concColumns}${rateColumns}
        FROM ${rankedCandidates}
        ${concJoin}
        ${rateJoin}
      |]
  , -- The walk, one row per step. @conc_used@ and @rl_used@ hold the total that the admitted
    -- rows took from each key. @cut_group@ is the last group with a refused row, and @cut_conc@
    -- and @cut_rl@ are the gates that refused it. One group is enough, because the rows of a
    -- group are adjacent in judging order.
    cte
      "judged_walk"
      [text|
        SELECT 0::bigint AS ord, '{}'::jsonb AS conc_used, '{}'::jsonb AS rl_used,
               NULL::text AS cut_group, FALSE AS cut_conc, FALSE AS cut_rl,
               NULL::boolean AS conc_admit, NULL::boolean AS rl_admit, NULL::boolean AS rl_room
        UNION ALL
        SELECT step_row.ord,
               CASE WHEN verdict.conc_admit AND verdict.rl_admit AND ${concCounts}
                    THEN jsonb_set(walk.conc_used, ARRAY[${concKey}], ${concAfter})
                    ELSE walk.conc_used
               END,
               CASE WHEN verdict.conc_admit AND verdict.rl_admit AND ${rateCounts}
                    THEN jsonb_set(walk.rl_used, ARRAY[${rateKey}], ${rateAfter})
                    ELSE walk.rl_used
               END,
               CASE WHEN refusal.first THEN step_row.group_key ELSE walk.cut_group END,
               CASE WHEN refusal.first THEN NOT room.conc_room ELSE walk.cut_conc END,
               CASE WHEN refusal.first THEN NOT room.rl_room ELSE walk.cut_rl END,
               verdict.conc_admit, verdict.rl_admit, room.rl_room
        FROM judged_walk walk
        INNER JOIN judged_input step_row ON step_row.ord = walk.ord + 1
        CROSS JOIN LATERAL (
          SELECT ${concBefore} AS conc_before,
                 ${rateBefore} AS rl_before,
                 COALESCE(walk.cut_group = step_row.group_key, FALSE) AS cut
        ) seen
        CROSS JOIN LATERAL (
          SELECT (${concRoom}) AS conc_room, (${rateRoom}) AS rl_room
        ) room
        CROSS JOIN LATERAL (
          SELECT room.conc_room AND NOT (seen.cut AND walk.cut_conc) AS conc_admit,
                 room.rl_room AND NOT (seen.cut AND walk.cut_rl) AS rl_admit
        ) verdict
        CROSS JOIN LATERAL (
          SELECT step_row.group_key IS NOT NULL AND NOT seen.cut
                 AND NOT (verdict.conc_admit AND verdict.rl_admit) AS first
        ) refusal
      |]
  , materialized
      "judged"
      [text|
        SELECT judged_input.*, walk.conc_admit, walk.rl_admit, walk.rl_room${keyCost}
        FROM judged_input
        INNER JOIN judged_walk walk ON walk.ord = judged_input.ord
      |]
  ]
  where
    Gate {gateColumns = concColumns, gateJoin = concJoin, gateKey = concKey, gateBefore = concBefore} = conc
    Gate {gateRoom = concRoom, gateCounts = concCounts, gateAfter = concAfter} = conc
    Gate {gateColumns = rateColumns, gateJoin = rateJoin, gateKey = rateKey, gateBefore = rateBefore} = rate
    Gate {gateRoom = rateRoom, gateCounts = rateCounts, gateAfter = rateAfter} = rate
    admit = admitExpr admission
    -- The cost each key admits, which the defer time of its denied rows starts from.
    keyCost =
      mwhen
        (admitRateLimited admission)
        [text|,
          SUM(CASE WHEN ${admit} THEN judged_input.clamped_cost ELSE 0 END)
            OVER (PARTITION BY judged_input.rate_limit_key) AS key_admitted_cost
        |]

-- | The locked rows (alias @candidate@) with the keys that 'judgingOrder' sorts by.
-- @slot_priority@ and @slot_id@ put a group at its head's place. @grp_rank@ is a grouped
-- row's rank in its group, in claim order.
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
      LEFT JOIN group_candidates slot ON slot.group_key = candidate.group_key
    ) candidate
  |]

judgingOrder :: Text
judgingOrder = "candidate.slot_priority ASC, candidate.slot_id ASC, candidate.grp_rank ASC"

-- | The conjunction of every rendered gate's verdict on a row of @judged@.
admitExpr :: ClaimAdmission -> Text
admitExpr admission =
  T.intercalate " AND " $
    ["conc_admit" | admitConcurrent admission] <> ["rl_admit" | admitRateLimited admission]

-- | The rows to claim: those that every rendered gate admits, or every locked row when no
-- gate is rendered. Emits @admitted@.
admittedCtes :: ClaimShape -> [Cte]
admittedCtes ClaimShape {admission}
  | isGated admission = [cte "admitted" ("SELECT id FROM judged WHERE " <> admitExpr admission)]
  | otherwise = [cte "admitted" ("SELECT id FROM locked" :: Text)]

-- * Rate-limit spend

-- | The share of a denied job's wait that its defer adds at most as jitter.
deferJitterShare :: Double
deferJitterShare = 0.5

-- | The most jitter a denied job's defer adds, in seconds.
maxDeferJitterSeconds :: Double
maxDeferJitterSeconds = 2.0

-- | Under the rate-limit gate, debit the buckets and give each denied row a time to try
-- again. Emits @decision@, the admitted rows and the deferred rows together.
rateSpendCtes :: ClaimShape -> [Cte]
rateSpendCtes ClaimShape {admission, buckets} =
  mwhen
    (admitRateLimited admission)
    [ cte
        "rl_spend_agg"
        [text|
          SELECT rate_limit_key, MAX(available) AS available, SUM(clamped_cost) AS admitted_cost
          FROM judged
          WHERE ${admit} AND rate_limit_key IS NOT NULL AND bucket_held
          GROUP BY rate_limit_key
        |]
    , -- The debit banks the accrued refill. A bucket with no cost to pay is not written.
      cte
        "rl_spent"
        [text|
          UPDATE ${buckets} stored_bucket
          SET tokens = spend.available - spend.admitted_cost, last_refill = ${refillTime}
          FROM rl_spend_agg spend
          WHERE stored_bucket.rate_limit_key = spend.rate_limit_key AND spend.admitted_cost > 0
          RETURNING stored_bucket.rate_limit_key
        |]
    , -- Only a row that its own bucket denied gets a defer time, while this claim holds the
      -- bucket. A defer holds the row's whole group, so only a group's first row takes one.
      cte
        "rl_deferred"
        [text|
          SELECT id,
            NOW() + ((wait + random() * LEAST(wait * ${jitterShare}, ${maxJitter}))
                     * interval '1 second') AS defer_until
          FROM (
            SELECT judged.id, LEAST(GREATEST(${tokenWait}, 0), ${maxWait}) AS wait
            FROM judged
            WHERE NOT rl_room AND bucket_held AND COALESCE(grp_rank, 1) = 1${countRowHeld}
          ) denied
        |]
    , cte
        "decision"
        [text|
          SELECT id, TRUE AS _admit, NULL::timestamptz AS _defer FROM admitted
          UNION ALL
          SELECT id, FALSE, defer_until FROM rl_deferred
        |]
    ]
  where
    admit = admitExpr admission
    jitterShare = doubleLiteral deferJitterShare
    maxJitter = doubleLiteral maxDeferJitterSeconds
    fallback = doubleLiteral defaultThrottleWaitSeconds
    maxWait = doubleLiteral (realToFrac maxRetryDelay)
    refillTime = refillTimeExpr "stored_bucket"
    -- A stale-leased job on a count row this claim does not hold stays visible for a
    -- later cycle.
    countRowHeld =
      mwhen (admitConcurrent admission) " AND (claimed_by IS NULL OR concurrency_key IS NULL OR pool_held)"
    -- Time to accrue the token deficit when the policy refills, else one
    -- interval, else the fallback. The deficit is at least one token, or the job's
    -- whole cost when that is less, so the wait is never 0.
    tokenWait =
      [text|
        CASE WHEN judged.refill_amount > 0 AND judged.refill_interval > 0 AND judged.max_tokens > 0
             THEN (judged.refill_interval / judged.refill_amount)
                  * GREATEST(LEAST(1.0, NULLIF(judged.clamped_cost, 0)), judged.clamped_cost - (judged.available - judged.key_admitted_cost))
             ELSE COALESCE(NULLIF(judged.refill_interval, 0), ${fallback})
        END
      |]
