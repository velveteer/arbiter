{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}

-- | How a claim avoids rows that others use, without a wait. 'busyPred' finds the rows that
-- other transactions hold. 'reservePred' keeps other claims off the rows that this claim
-- chose. Both only guide the choice. The row lock decides.
module Arbiter.Core.Sql.Claim.Reserve
  ( xidEpoch
  , busyPred
  , reservePred
  ) where

import Data.Text (Text)
import NeatInterpolation (text)

import Arbiter.Core.Sql.Cte (Cte, materialized)
import Arbiter.Core.SqlLiterals (textLiteral)

-- | The claim's snapshot, a recent full transaction id with its age, and the claim's own
-- transaction id if it has one. Rows hold only the low half of an id. 'busyPred' finds the
-- full id from the difference in age.
xidEpoch :: Cte
xidEpoch =
  materialized
    "xid_epoch"
    [text|
      SELECT pg_current_snapshot() AS snapshot,
             pg_snapshot_xmax(pg_current_snapshot())::text::bigint AS recent_xid,
             age(pg_snapshot_xmax(pg_current_snapshot())::xid) AS recent_age,
             pg_current_xact_id_if_assigned()::text::bigint AS own_xid
    |]

-- | Whether another transaction locked or updated the row, and had not finished when the
-- claim took its snapshot. Takes no lock. This is a hint that keeps busy rows out of a limit,
-- and the row lock decides. It misses a row that several transactions, or one transaction and
-- its savepoints, have locked together. A row that the claim's own transaction only locked in
-- a savepoint looks busy.
--
-- A visible row that its creator locked is not busy, because that creator committed or is the
-- claim's own transaction. This is the only sign of a savepoint's work.
--
-- A snapshot does not list savepoints, so a savepoint can look finished in it while its
-- transaction is open. @pg_xact_status@ tells. It fails for an id that is not assigned yet,
-- and an id that the snapshot sees as finished is always assigned.
--
-- The @age@ test drops the shared-lock ids that @xmax@ can also hold. It has no meaning once
-- the claim's own transaction has an id. The subquery reads @xmax@ once, because it can change
-- while the claim reads it.
busyPred :: Text -> Text
busyPred alias =
  [text|
    COALESCE(CASE WHEN ${alias}.xmax <> '0'::xid AND ${alias}.xmax <> ${alias}.xmin THEN (
      SELECT CASE WHEN marked.full_xid > 0 AND (marked.own_xid IS NOT NULL OR age(marked.xid) > 0)
                  THEN marked.full_xid IS DISTINCT FROM marked.own_xid
                       AND CASE WHEN pg_visible_in_snapshot(marked.full_xid::text::xid8, marked.snapshot)
                                THEN pg_xact_status(marked.full_xid::text::xid8) = 'in progress'
                                ELSE TRUE END
             END
      FROM (
        SELECT mark.xid, epoch.own_xid, epoch.snapshot,
               epoch.recent_xid + epoch.recent_age - age(mark.xid) AS full_xid
        FROM (SELECT ${alias}.xmax AS xid) mark
        CROSS JOIN xid_epoch epoch
      ) marked
    ) END, FALSE)
  |]

-- | Reserves a candidate for this claim until its transaction ends, or is false when another
-- claim reserved it. Claims that run together then choose different rows. It never waits, and
-- only claims take these locks, so it adds no edge to a deadlock. Two candidates with the same
-- hash exclude each other, which only delays one of them.
--
-- The claim that held the reservation before can have taken the row and committed after this
-- claim read it. So once the lock is held, the row's @xmax@ must still be the @seen_xmax@ that
-- @alias@ carries from the scan.
reservePred
  :: Text
  -> Text
  -- ^ Key column
  -> Text
  -- ^ Hash function of the key
  -> Text
  -- ^ Alias of the candidate
  -> Text
reservePred tbl key hash alias =
  let namespace = textLiteral ("arbiter_claim:" <> tbl)
   in [text|
    CASE WHEN pg_try_advisory_xact_lock(hashtext(${namespace}), ${hash}(${alias}.${key})) THEN NOT EXISTS (
      SELECT 1 FROM ${tbl} latest
      WHERE latest.${key} = ${alias}.${key} AND latest.xmax <> ${alias}.seen_xmax
      OFFSET 0
    ) ELSE FALSE END
  |]
