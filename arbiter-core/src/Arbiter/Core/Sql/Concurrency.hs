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
  , lockConcurrencyCountsSQL
  , claimedOfKeysSQL
  , lockClaimedJobSQL
  , lockClaimedOfKeysSQL
  , recreateConcurrencyCountsSQL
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
  , countSeedInsert
  )
import Arbiter.Core.Concurrency.Stats (ConcurrencyKeyView, ConcurrencyPolicyView)
import Arbiter.Core.Job.Schema (SchemaName, TableName, jobQueueTable)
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

-- | Create the missing count rows of the given @(key, prefix)@ pairs, in key order. A key with a
-- claimed job in the queue is left out.
seedConcurrencyCountsSQL :: SchemaName -> TableName -> [(Text, Text)] -> Query ()
seedConcurrencyCountsSQL schemaName tableName pairs =
  let (keys, prefixes) = unzip pairs
      seed = countSeedInsert (arbiterConcurrencyTable schemaName) (jobQueueTable schemaName tableName) "seeds n"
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

-- | Lock every count row in key order.
lockConcurrencyCountsSQL :: SchemaName -> Query Text
lockConcurrencyCountsSQL schemaName =
  let concTbl = arbiterConcurrencyTable schemaName
   in [sql|
        SELECT @{concurrency_key :: CText} FROM ${concTbl} ORDER BY concurrency_key FOR UPDATE
      |]

-- | A queue's claimed jobs of the given concurrency keys, descending by id, without a lock.
claimedOfKeysSQL :: SchemaName -> TableName -> [Text] -> Query Int64
claimedOfKeysSQL schemaName tableName keys =
  let tbl = jobQueueTable schemaName tableName
   in [sql|
        SELECT @{id :: CInt8} FROM ${tbl}
        WHERE concurrency_key = ANY(#{keys :: [CText]}) AND claimed_by IS NOT NULL
        ORDER BY id DESC
      |]

-- | Lock one job if it is claimed.
lockClaimedJobSQL :: SchemaName -> TableName -> Int64 -> Query Int64
lockClaimedJobSQL schemaName tableName jobId =
  let tbl = jobQueueTable schemaName tableName
   in [sql|
        SELECT @{id :: CInt8} FROM ${tbl}
        WHERE id = #{jobId :: CInt8} AND claimed_by IS NOT NULL
        FOR UPDATE
      |]

-- | Lock a queue's claimed jobs of the given concurrency keys, descending by id.
lockClaimedOfKeysSQL :: SchemaName -> TableName -> [Text] -> Query Int64
lockClaimedOfKeysSQL schemaName tableName keys =
  let tbl = jobQueueTable schemaName tableName
   in [sql|
        SELECT @{id :: CInt8} FROM ${tbl}
        WHERE concurrency_key = ANY(#{keys :: [CText]}) AND claimed_by IS NOT NULL
        ORDER BY id DESC
        FOR UPDATE
      |]

-- | Create the missing count row of each live key, or of the one key given, at its count of
-- claimed jobs, in key order. No job of a key is claimed while the key has no row. Returns the
-- keys created.
recreateConcurrencyCountsSQL :: SchemaName -> [TableName] -> Maybe Text -> Query Text
recreateConcurrencyCountsSQL schemaName tableNames mKey =
  let concTbl = arbiterConcurrencyTable schemaName
      union = keyedJobsUnion schemaName tableNames
      only = foldMap (\key -> [sql|AND job.concurrency_key = #{key :: CText}|]) mKey
   in [sql|
        INSERT INTO ${concTbl} (concurrency_key, concurrency_prefix, in_flight)
        SELECT job.concurrency_key, MAX(job.concurrency_prefix), COUNT(job.claimed_by)
        FROM ( ${union} ) job
        WHERE NOT EXISTS (SELECT 1 FROM ${concTbl} counts WHERE counts.concurrency_key = job.concurrency_key)
          ${only}
        GROUP BY job.concurrency_key
        ORDER BY job.concurrency_key
        ON CONFLICT (concurrency_key) DO NOTHING
        RETURNING @{concurrency_key :: CText}
      |]

-- | The key, claimant and prefix of every keyed job, unioned across the queue tables.
keyedJobsUnion :: SchemaName -> [TableName] -> Text
keyedJobsUnion schemaName tableNames =
  unionAllOverQueueTables schemaName tableNames $ \_ table ->
    [text|SELECT concurrency_key, claimed_by, concurrency_prefix FROM ${table} WHERE concurrency_key IS NOT NULL|]

-- | Recount @in_flight@ for the passed locked keys. Run after 'lockConcurrencyCountsSQL' in one
-- transaction. Returns the number repaired.
reconcileConcurrencyCountsSQL :: SchemaName -> [TableName] -> [Text] -> Query Int64
reconcileConcurrencyCountsSQL schemaName tableNames heldKeys =
  let concTbl = arbiterConcurrencyTable schemaName
      union = keyedJobsUnion schemaName tableNames
   in [sql|
        WITH live AS (
          SELECT concurrency_key, COUNT(claimed_by) AS inflight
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
        )
        SELECT (SELECT COUNT(*) FROM fixed)::int8 AS @{reconciled :: CInt8}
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
