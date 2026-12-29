{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}
{-# OPTIONS_HADDOCK not-home #-}

-- | Internal to the arbiter packages. Not covered by the PVP.
--
-- Concurrency SQL templates.
module Arbiter.Core.Sql.Concurrency
  ( updateConcurrencyPolicyOverridesSQL
  , seedConcurrencyCountsSQL
  , lockDeadConcurrencyKeysSQL
  , pruneLockedConcurrencyKeysSQL
  , tryLockDeadConcurrencyAdvisorySQL
  , lockConcurrencyCountsSQL
  , reconcileConcurrencyCountsSQL
  , concurrencyPoliciesSQL
  , concurrencyPolicyExistsSQL
  , listConcurrencyKeysSQL
  , concurrencyHasAnyKeySQL
  , concurrencyHasAnyPolicySQL
  , concurrencyCountsStaleSQL
  ) where

import Control.Monad (join)
import Data.Int (Int32, Int64)
import Data.Maybe (isJust)
import Data.Text (Text)
import NeatInterpolation (text)

import Arbiter.Core.Admission (effectivePolicyCol)
import Arbiter.Core.Codec (concurrencyKeyViewCodec, concurrencyPolicyViewCodec)
import Arbiter.Core.Concurrency.Schema
  ( arbiterConcurrencyPoliciesTable
  , arbiterConcurrencyTable
  , concurrencyAdvisoryLockExpr
  , countSeedInsert
  )
import Arbiter.Core.Concurrency.Stats (ConcurrencyKeyView, ConcurrencyPolicyView)
import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.Sql.Jobs (unionAllOverQueueTables)
import Arbiter.Core.Sql.QQ (sql)
import Arbiter.Core.Sql.Query (Query, rows)

-- | Set a concurrency policy's operator override limit. @Nothing@ leaves it untouched.
-- @Just v@ writes @v@ (a null clears the override back to the default).
updateConcurrencyPolicyOverridesSQL :: SchemaName -> Maybe (Maybe Int32) -> Text -> Query ()
updateConcurrencyPolicyOverridesSQL schemaName mLimit prefix =
  let policies = arbiterConcurrencyPoliciesTable schemaName
      touch = isJust mLimit
      limit = join mLimit
   in [sql|
        UPDATE ${policies}
        SET override_limit = CASE WHEN #{touch :: CBool}::boolean
                               THEN #{limit :: Maybe CInt4}::int
                               ELSE override_limit END
        WHERE prefix_id = #{prefix :: CText}
      |]

-- | Create the missing count rows of the given @(key, prefix)@ pairs, in key order.
seedConcurrencyCountsSQL :: SchemaName -> [(Text, Text)] -> Query ()
seedConcurrencyCountsSQL schemaName pairs =
  let (keys, prefixes) = unzip pairs
      seed = countSeedInsert (arbiterConcurrencyTable schemaName) "seeds n"
   in [sql|
        WITH seeds (concurrency_key, concurrency_prefix) AS (
          SELECT * FROM unnest(#{keys :: [CText]}::text[], #{prefixes :: [CText]}::text[])
        )
        ${seed}
      |]

-- | Every concurrency_key held by a live job, unioned across the queue tables.
liveConcurrencyKeysUnion :: SchemaName -> [TableName] -> Text
liveConcurrencyKeysUnion schemaName tableNames =
  unionAllOverQueueTables schemaName tableNames $ \_ table ->
    [text|SELECT concurrency_key FROM ${table} WHERE concurrency_key IS NOT NULL|]

-- | Lock at most @lim@ count rows past @cursor@ with no live job, in the triggers' key
-- order. Returns the locked keys in that order.
lockDeadConcurrencyKeysSQL :: SchemaName -> [TableName] -> Maybe Text -> Int64 -> Query Text
lockDeadConcurrencyKeysSQL schemaName tableNames cursor lim =
  let concTbl = arbiterConcurrencyTable schemaName
      live = liveConcurrencyKeysUnion schemaName tableNames
      after = foldMap (\key -> [sql|AND counts.concurrency_key > #{key :: CText}|]) cursor
   in [sql|
        SELECT @{concurrency_key :: CText}
        FROM ${concTbl} counts
        WHERE NOT EXISTS (
          SELECT 1 FROM ( ${live} ) live WHERE live.concurrency_key = counts.concurrency_key
        )
        ${after}
        ORDER BY counts.concurrency_key
        LIMIT #{lim :: CInt8}
        FOR UPDATE
      |]

-- | Delete the passed locked keys that are still dead under a fresh snapshot.
pruneLockedConcurrencyKeysSQL :: SchemaName -> [TableName] -> [Text] -> Query ()
pruneLockedConcurrencyKeysSQL schemaName tableNames lockedKeys =
  let concTbl = arbiterConcurrencyTable schemaName
      live = liveConcurrencyKeysUnion schemaName tableNames
   in [sql|
        DELETE FROM ${concTbl} counts
        WHERE counts.concurrency_key = ANY(#{lockedKeys :: [CText]})
          AND NOT EXISTS (
            SELECT 1 FROM ( ${live} ) live WHERE live.concurrency_key = counts.concurrency_key
          )
      |]

-- | Try an exclusive per-key advisory lock over the dead keys, pairing the insert trigger's shared lock.
-- Never waits. Returns the keys acquired.
tryLockDeadConcurrencyAdvisorySQL :: [Text] -> Query Text
tryLockDeadConcurrencyAdvisorySQL deadKeys =
  let lockExpr = concurrencyAdvisoryLockExpr "dead_key"
   in [sql|
        SELECT dead_key AS @{concurrency_key :: CText}
        FROM unnest(#{deadKeys :: [CText]}::text[]) AS dead(dead_key)
        WHERE pg_try_advisory_xact_lock(${lockExpr})
      |]

-- | Lock every count row in key order.
lockConcurrencyCountsSQL :: SchemaName -> Query Text
lockConcurrencyCountsSQL schemaName =
  let concTbl = arbiterConcurrencyTable schemaName
   in [sql|
        SELECT @{concurrency_key :: CText} FROM ${concTbl} ORDER BY concurrency_key FOR UPDATE
      |]

-- | Recount @in_flight@ for the passed locked keys and seed a row for a live key that
-- has none. Writes the rows the caller locked and fresh inserts. Run after
-- 'lockConcurrencyCountsSQL' in one transaction. Returns the number repaired.
reconcileConcurrencyCountsSQL :: SchemaName -> [TableName] -> [Text] -> Query Int64
reconcileConcurrencyCountsSQL schemaName tableNames heldKeys =
  let concTbl = arbiterConcurrencyTable schemaName
      union = unionAllOverQueueTables schemaName tableNames $ \_ table ->
        [text|SELECT concurrency_key, claimed_by, concurrency_prefix FROM ${table} WHERE concurrency_key IS NOT NULL|]
   in [sql|
        WITH live AS (
          SELECT concurrency_key,
                 COUNT(*) FILTER (WHERE claimed_by IS NOT NULL) AS inflight,
                 MAX(concurrency_prefix) AS prefix
          FROM ( ${union} ) job
          GROUP BY concurrency_key
        ),
        held AS (
          SELECT held_key AS concurrency_key FROM unnest(#{heldKeys :: [CText]}::text[]) AS held_keys(held_key)
        ),
        fixed AS (
          UPDATE ${concTbl} counts
          SET in_flight = COALESCE(live_row.inflight, 0)
          FROM held held_row
          LEFT JOIN live live_row ON live_row.concurrency_key = held_row.concurrency_key
          WHERE counts.concurrency_key = held_row.concurrency_key
            AND counts.in_flight IS DISTINCT FROM COALESCE(live_row.inflight, 0)
          RETURNING counts.concurrency_key
        ),
        seeded AS (
          INSERT INTO ${concTbl} (concurrency_key, concurrency_prefix, in_flight)
          SELECT live_row.concurrency_key, live_row.prefix, live_row.inflight
          FROM live live_row
          WHERE NOT EXISTS (SELECT 1 FROM held WHERE held.concurrency_key = live_row.concurrency_key)
            AND NOT EXISTS (SELECT 1 FROM ${concTbl} counts WHERE counts.concurrency_key = live_row.concurrency_key)
          ORDER BY live_row.concurrency_key
          ON CONFLICT (concurrency_key) DO NOTHING
          RETURNING concurrency_key
        )
        SELECT ((SELECT COUNT(*) FROM fixed) + (SELECT COUNT(*) FROM seeded))::int8 AS @{reconciled :: CInt8}
      |]

-- | Whether a concurrency policy exists for a prefix.
concurrencyPolicyExistsSQL :: SchemaName -> Text -> Query Bool
concurrencyPolicyExistsSQL schemaName prefix =
  let tbl = arbiterConcurrencyPoliciesTable schemaName
   in [sql|SELECT EXISTS (SELECT 1 FROM ${tbl} WHERE prefix_id = #{prefix :: CText}) AS @{result :: CBool}|]

-- | The policy views, every policy or the one a prefix names.
concurrencyPoliciesSQL :: SchemaName -> Maybe Text -> Query ConcurrencyPolicyView
concurrencyPoliciesSQL schemaName mPrefix =
  let policies = arbiterConcurrencyPoliciesTable schemaName
      counts = arbiterConcurrencyTable schemaName
   in rows
        concurrencyPolicyViewCodec
        [sql|
        WITH target AS (SELECT #{mPrefix :: Maybe CText}::text AS prefix)
        SELECT policy.prefix_id, policy.default_limit, policy.override_limit,
               COALESCE(agg.key_count, 0) AS key_count,
               COALESCE(agg.total_in_flight, 0) AS total_in_flight,
               agg.max_in_flight
        FROM ${policies} policy
        LEFT JOIN (
          SELECT counts.concurrency_prefix, COUNT(*) AS key_count,
                 SUM(counts.in_flight) AS total_in_flight, MAX(counts.in_flight) AS max_in_flight
          FROM ${counts} counts
          WHERE (SELECT prefix FROM target) IS NULL OR counts.concurrency_prefix = (SELECT prefix FROM target)
          GROUP BY counts.concurrency_prefix
        ) agg ON agg.concurrency_prefix = policy.prefix_id
        WHERE (SELECT prefix FROM target) IS NULL OR policy.prefix_id = (SELECT prefix FROM target)
        ORDER BY policy.prefix_id
      |]

-- | List a prefix's keys with effective cap and in-flight fill fraction, paginated.
listConcurrencyKeysSQL :: SchemaName -> Text -> Int64 -> Int64 -> Query ConcurrencyKeyView
listConcurrencyKeysSQL schemaName prefix limit offset =
  let policies = arbiterConcurrencyPoliciesTable schemaName
      counts = arbiterConcurrencyTable schemaName
      effLimit = effectivePolicyCol "policy" "limit"
   in rows
        concurrencyKeyViewCodec
        [sql|
          SELECT concurrency_key, concurrency_prefix, in_flight, effective_limit,
                 in_flight::float8 / NULLIF(effective_limit, 0) AS fill_fraction
          FROM (
            SELECT counts.concurrency_key, counts.concurrency_prefix, counts.in_flight,
                   ${effLimit} AS effective_limit
            FROM ${counts} counts
            JOIN ${policies} policy ON policy.prefix_id = counts.concurrency_prefix
            WHERE counts.concurrency_prefix = #{prefix :: CText}
          ) keyed
          ORDER BY fill_fraction DESC NULLS LAST, concurrency_key
          LIMIT #{limit :: CInt8} OFFSET #{offset :: CInt8}
        |]

-- | Whether any concurrency key exists.
concurrencyHasAnyKeySQL :: SchemaName -> Query Bool
concurrencyHasAnyKeySQL schemaName =
  let concTbl = arbiterConcurrencyTable schemaName
   in [sql|SELECT EXISTS (SELECT 1 FROM ${concTbl}) AS @{present :: CBool}|]

-- | Whether any concurrency policy exists.
concurrencyHasAnyPolicySQL :: SchemaName -> Query Bool
concurrencyHasAnyPolicySQL schemaName =
  let policies = arbiterConcurrencyPoliciesTable schemaName
   in [sql|SELECT EXISTS (SELECT 1 FROM ${policies}) AS @{present :: CBool}|]

-- | Whether a crash truncated the count table: a live key has no count row, or its row
-- counts fewer jobs than are claimed.
concurrencyCountsStaleSQL :: SchemaName -> [TableName] -> Query Bool
concurrencyCountsStaleSQL schemaName tableNames =
  let concTbl = arbiterConcurrencyTable schemaName
      keyed = unionAllOverQueueTables schemaName tableNames $ \_ table ->
        [text|SELECT concurrency_key, claimed_by FROM ${table} WHERE concurrency_key IS NOT NULL|]
   in [sql|
        SELECT EXISTS (
          SELECT 1 FROM (
            SELECT concurrency_key, COUNT(claimed_by) AS claimed FROM ( ${keyed} ) job GROUP BY concurrency_key
          ) live_key
          LEFT JOIN ${concTbl} counts ON counts.concurrency_key = live_key.concurrency_key
          WHERE counts.concurrency_key IS NULL OR counts.in_flight < live_key.claimed
        ) AS @{stale :: CBool}
      |]
