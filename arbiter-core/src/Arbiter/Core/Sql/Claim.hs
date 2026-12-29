{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}
{-# OPTIONS_HADDOCK not-home #-}

-- | Internal to the arbiter packages. Not covered by the PVP.
--
-- The claim. One statement chooses jobs, locks them, checks them against the admission
-- gates and leases them. Each stage is a list of CTEs that reads what the stages before it
-- emit:
--
-- +------------------+----------------------------------------------------+---------------------+
-- | Stage            | Work                                               | Emits               |
-- +==================+====================================================+=====================+
-- | 'groupCtes'      | Find the groups with work and the head of each.    | @group_candidates@  |
-- +------------------+----------------------------------------------------+---------------------+
-- | 'ungroupedCtes'  | Reserve ungrouped jobs and number them in batches. | @ungrouped_@        |
-- |                  |                                                    | @candidates@        |
-- +------------------+----------------------------------------------------+---------------------+
-- | 'slotCtes'       | Share the batch budget by priority.                | @allocated_slots@   |
-- +------------------+----------------------------------------------------+---------------------+
-- | 'rowCtes'        | Resolve the slots to rows.                         | @grouped_rows@,     |
-- |                  |                                                    | @ungrouped_rows@    |
-- +------------------+----------------------------------------------------+---------------------+
-- | 'lockCtes'       | Lock the job rows, then their groups.              | @locked@,           |
-- |                  |                                                    | @lapsed_held@       |
-- +------------------+----------------------------------------------------+---------------------+
-- | 'gateCtes'       | Judge each locked row against the gates.           | @judged@            |
-- +------------------+----------------------------------------------------+---------------------+
-- | 'admittedCtes'   | Keep the rows that every gate admits.              | @admitted@          |
-- +------------------+----------------------------------------------------+---------------------+
-- | 'rateSpendCtes'  | Debit the buckets and defer the denied rows.       | @decision@          |
-- +------------------+----------------------------------------------------+---------------------+
-- | 'leaseCtes'      | Lease the admitted rows and void lapsed leases.    | @claimed@           |
-- +------------------+----------------------------------------------------+---------------------+
--
-- Only 'lockCtes' and the stages after it take locks, with @SKIP LOCKED@. The stages before it
-- reserve their candidates with advisory try-locks, which never wait, and pass over the rows
-- that another transaction holds.
-- Claim order is attempts descending, then priority, then id, and it applies inside a group. Slots go by
-- priority, then id.
module Arbiter.Core.Sql.Claim
  ( ClaimAdmission (..)
  , claimJobsBatchedSQL
  , claimableWorkSQL
  , concHeadroomPred
  , groupHeadBatch
  , rateLimitHeadroomPred
  , roomColumns
  ) where

import Data.Text (Text)
import Data.Time (NominalDiffTime)
import Data.UUID.Types (UUID)
import NeatInterpolation (text)

import Arbiter.Core.Job.Schema (SchemaName, TableName, jobQueueGroupsTable, jobQueueTable)
import Arbiter.Core.Sql.Claim.Admission
  ( admittedCtes
  , gateCtes
  , missingBucket
  , missingCount
  , rateSpendCtes
  , unseededRows
  )
import Arbiter.Core.Sql.Claim.Candidates
  ( concHeadroomPred
  , dueGroups
  , dueScan
  , groupCtes
  , groupHeadBatch
  , lockCtes
  , rateLimitHeadroomPred
  , readyGroups
  , readyScan
  , roomColumns
  , rowCtes
  , slotCtes
  , ungroupedCtes
  )
import Arbiter.Core.Sql.Claim.Shape (ClaimAdmission (..), ClaimShape (..), claimShape, idsIn, isGated)
import Arbiter.Core.Sql.Cte (Cte, cte, withCtes, withRecursiveCtes)
import Arbiter.Core.Sql.Jobs (jobReadColumns)
import Arbiter.Core.Sql.QQ (sql)
import Arbiter.Core.Sql.Query (Query, mwhen)

-- | The batched claim, which at batch size 1 is the single-job claim. Takes
-- any unsuspended, uncancelled, visible job within its attempt budget, rollup children
-- and woken rollup parents included. Each gate's CTEs render from the 'ClaimAdmission' flags.
-- The caller attaches the row decoder. Each gate adds a flag column, @unseeded_count@ or
-- @unseeded_bucket@. The flags are null on a claimed row. On a job that the claim left behind
-- they tell whether its key has no count row or no bucket.
claimJobsBatchedSQL :: SchemaName -> TableName -> ClaimAdmission -> Int -> Int -> NominalDiffTime -> UUID -> Query ()
claimJobsBatchedSQL schemaName tableName gates size maxBatches timeoutSeconds claimant =
  [sql|
    ${stages}
    SELECT ${jobReadColumns}${notUnseeded} FROM claimed${admittedOnly}
    ${unseeded}
    ORDER BY priority ASC, id ASC
  |]
  where
    shape = claimShape schemaName tableName gates size maxBatches
    admittedOnly = admittedOnlyFilter gates
    notUnseeded, unseeded :: Text
    notUnseeded =
      mwhen (admitConcurrent gates) ", NULL::boolean AS unseeded_count"
        <> mwhen (admitRateLimited gates) ", NULL::boolean AS unseeded_bucket"
    unseeded =
      mwhen (isGated gates) $
        let table = jobs shape
            ids = unseededRows shape
            count = mwhen (admitConcurrent gates) (", " <> missingCount shape "job")
            bucket = mwhen (admitRateLimited gates) (", " <> missingBucket shape "job")
         in [text|UNION ALL SELECT ${jobReadColumns}${count}${bucket} FROM ${table} job WHERE job.id = ANY(ARRAY(${ids}))|]
    -- The judging walk of a gated claim is recursive.
    with
      | isGated gates = withRecursiveCtes
      | otherwise = withCtes
    stages =
      with $
        concat
          [ groupCtes shape
          , ungroupedCtes shape
          , slotCtes shape
          , rowCtes shape
          , lockCtes shape
          , gateCtes shape
          , admittedCtes shape
          , rateSpendCtes shape
          , leaseCtes shape timeoutSeconds claimant
          ]

-- | Keeps the leased rows of @claimed@, which under rate limiting also holds the deferred rows.
admittedOnlyFilter :: ClaimAdmission -> Text
admittedOnlyFilter gates = mwhen (admitRateLimited gates) " WHERE _admit"

-- | Lease the admitted rows, then void the lapsed leases left behind in their groups.
-- Emits @claimed@.
leaseCtes :: ClaimShape -> NominalDiffTime -> UUID -> [Cte]
leaseCtes shape timeoutSeconds claimant =
  [ cte "claimed" (claimedUpdate shape timeoutSeconds claimant)
  , cte "voided" (voidedUpdate shape)
  ]

-- | Lease the rows to run. Under rate limiting a deferred row moves its claim token
-- and parks, taking no attempt.
claimedUpdate :: ClaimShape -> NominalDiffTime -> UUID -> Query ()
claimedUpdate ClaimShape {admission, jobs} timeoutSeconds claimant
  | admitRateLimited admission =
      [sql|
        UPDATE ${jobs} job
        SET not_visible_until = CASE
              WHEN verdict._admit THEN NOW() + (#{leaseSeconds :: CFloat8}::float8 * interval '1 second')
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
      |]
  | otherwise =
      [sql|
        UPDATE ${jobs} job
        SET not_visible_until = NOW() + (#{leaseSeconds :: CFloat8}::float8 * interval '1 second'),
            attempts = job.attempts + 1,
            claim_seq = job.claim_seq + 1,
            last_attempted_at = NOW(),
            updated_at = NOW(),
            claimed_by = #{claimant :: CUuid}::uuid
        WHERE ${admittedIds}
        RETURNING job.*
      |]
  where
    leaseSeconds = realToFrac timeoutSeconds
    decisionIds = idsIn "job" "decision"
    admittedIds = idsIn "job" "admitted"

-- | Move the token of every lapsed lease left behind in a claimed group, so its old holder
-- cannot renew it beside the new claim. This also clears the holder, which marks the row as
-- voided for later claims. A row keeps its holder while another transaction holds its
-- concurrency key's count row, and a later claim voids it again.
voidedUpdate :: ClaimShape -> Text
voidedUpdate ClaimShape {admission, jobs} =
  let leftBehind = lapsedLeftBehind admission
      countHeld =
        mwhen
          (admitConcurrent admission)
          "OR job.concurrency_key IN (SELECT concurrency_key FROM conc_locked)"
   in [text|
        UPDATE ${jobs} job
        SET claim_seq = job.claim_seq + 1,
            claimed_by = CASE WHEN job.concurrency_key IS NULL ${countHeld} THEN NULL ELSE job.claimed_by END,
            updated_at = NOW()
        WHERE job.id = ANY(ARRAY(${leftBehind}))
      |]

-- | The lapsed leases in the claimed groups that this claim did not lease again.
lapsedLeftBehind :: ClaimAdmission -> Text
lapsedLeftBehind admission =
  let admittedOnly = admittedOnlyFilter admission
   in [text|
        SELECT held.id FROM lapsed_held held
        WHERE held.group_key IN (SELECT group_key FROM claimed${admittedOnly})
          AND held.id NOT IN (SELECT id FROM claimed)
      |]

-- | Whether the queue holds a group or an ungrouped job a claim could take, ignoring row
-- locks and admission gates.
claimableWorkSQL :: SchemaName -> TableName -> Query Bool
claimableWorkSQL schemaName tableName =
  let tbl = jobQueueTable schemaName tableName
      groupsTbl = jobQueueGroupsTable schemaName tableName
      groupReady = readyGroups groupsTbl
      groupDue = dueGroups groupsTbl
      ready = readyScan tbl "" "1"
      due = dueScan tbl "" "1"
   in [sql|
        SELECT (
          EXISTS (${groupReady})
          OR EXISTS (${groupDue})
          OR EXISTS (${ready})
          OR EXISTS (${due})
        ) AS @{claimable :: CBool}
      |]
