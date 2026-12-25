{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}
{-# OPTIONS_HADDOCK not-home #-}

-- | Internal to the arbiter packages. Not covered by the PVP.
--
-- DDL and SQL fragments for the rate-limit feature. No database execution here.
module Arbiter.Core.RateLimit.Schema
  ( -- * Table names
    arbiterRateLimitPoliciesTable
  , arbiterRateLimitPoliciesTableName
  , arbiterRateLimitsTable
  , arbiterRateLimitsTableName

    -- * SQL fragments
  , bucketSeedInsert

    -- * DDL
  , createRateLimitPoliciesTableSQL
  , createRateLimitsTableSQL
  , alterRateLimitsDurabilitySQL
  , upsertRateLimitPolicyRowSQL
  , addRateLimitColumnsSQL
  , addRateLimitCostColumnSQL
  , createThrottledIndexSQL
  , createRateLimitBucketTriggerFunctionsSQL
  , rateLimitBucketTriggerFunctionsVersion
  , createRateLimitBucketTriggersSQL
  , bucketTriggerBase
  ) where

import Data.Text (Text)
import Data.Text qualified as T
import NeatInterpolation (text)

import Arbiter.Core.Admission (effectivePolicyCol, policyUpsertSQL)
import Arbiter.Core.Job.Schema
  ( SchemaName
  , TableName
  , dropTriggerSQL
  , indexSQL
  , jobQueueDLQTable
  , jobQueueTable
  , maintenanceFunctionNames
  , queueIndexName
  , stampTriggerFunctionsSQL
  , statementTriggerSQL
  )
import Arbiter.Core.RateLimit.Spec (Durability (..), RateLimitPolicy (..))
import Arbiter.Core.SqlLiterals (addColumnSQL, dollarQuote, doubleLiteral, sharedTable, textLiteral)

-- | Qualified name of the app-global policies table.
arbiterRateLimitPoliciesTable :: SchemaName -> Text
arbiterRateLimitPoliciesTable schemaName = sharedTable schemaName arbiterRateLimitPoliciesTableName

-- | Bare name of the policies table, for catalog lookups by relname.
arbiterRateLimitPoliciesTableName :: Text
arbiterRateLimitPoliciesTableName = "arbiter_rate_limit_policies"

-- | Bare name of the bucket table, for catalog lookups by relname.
arbiterRateLimitsTableName :: Text
arbiterRateLimitsTableName = "arbiter_rate_limits"

-- | Qualified name of the single bucket table.
arbiterRateLimitsTable :: SchemaName -> Text
arbiterRateLimitsTable schemaName = sharedTable schemaName arbiterRateLimitsTableName

-- | DDL for the policies table. @default_*@ is migration-owned. @override_*@ is
-- management-owned. The effective params are @COALESCE(override, default)@.
createRateLimitPoliciesTableSQL :: SchemaName -> Text
createRateLimitPoliciesTableSQL schemaName =
  T.unlines
    [ "CREATE TABLE IF NOT EXISTS " <> arbiterRateLimitPoliciesTable schemaName <> " ("
    , "  prefix_id TEXT PRIMARY KEY,"
    , "  default_max_tokens DOUBLE PRECISION NOT NULL CHECK (default_max_tokens >= 0),"
    , "  default_refill_amount DOUBLE PRECISION NOT NULL CHECK (default_refill_amount >= 0),"
    , "  default_interval DOUBLE PRECISION NOT NULL CHECK (default_interval > 0),"
    , "  override_max_tokens DOUBLE PRECISION CHECK (override_max_tokens >= 0),"
    , "  override_refill_amount DOUBLE PRECISION CHECK (override_refill_amount >= 0),"
    , "  override_interval DOUBLE PRECISION CHECK (override_interval > 0)"
    , ");"
    ]

-- | DDL for the bucket table, always created @UNLOGGED@.
createRateLimitsTableSQL :: SchemaName -> Text
createRateLimitsTableSQL schemaName =
  T.unlines
    [ "CREATE UNLOGGED TABLE IF NOT EXISTS " <> arbiterRateLimitsTable schemaName <> " ("
    , "  rate_limit_key TEXT PRIMARY KEY,"
    , "  policy_prefix TEXT NOT NULL,"
    , "  tokens DOUBLE PRECISION NOT NULL,"
    , "  last_refill TIMESTAMPTZ NOT NULL"
    , ") WITH (fillfactor = 80);"
    ]

-- | Set the bucket table's WAL persistence. Rewrites the table under @ACCESS EXCLUSIVE@.
alterRateLimitsDurabilitySQL :: SchemaName -> Durability -> Text
alterRateLimitsDurabilitySQL schemaName dur =
  "ALTER TABLE " <> arbiterRateLimitsTable schemaName <> set <> ";"
  where
    set = case dur of
      Durable -> " SET LOGGED"
      Unlogged -> " SET UNLOGGED"

-- | Upsert a policy's @default_*@ params. Any operator @override_*@ is left untouched.
upsertRateLimitPolicyRowSQL :: SchemaName -> RateLimitPolicy -> Text
upsertRateLimitPolicyRowSQL schemaName policy =
  policyUpsertSQL
    (arbiterRateLimitPoliciesTable schemaName)
    (textLiteral (policyPrefix policy))
    [ ("default_max_tokens", doubleLiteral (policyMax policy))
    , ("default_refill_amount", doubleLiteral (policyRefill policy))
    , ("default_interval", doubleLiteral (realToFrac (policyInterval policy)))
    ]

-- | Migration adding the rate-limit columns to a queue's job and DLQ tables. All
-- nullable. @throttled_until@ (job table only) marks a throttle-deferred job. A
-- deferred grouped job holds its group's in-flight slot. A deferral spends no attempt.
addRateLimitColumnsSQL :: SchemaName -> TableName -> Text
addRateLimitColumnsSQL schemaName tableName =
  T.unlines
    [ addColumnSQL (jobQueueTable schemaName tableName) "rate_limit_key TEXT"
    , addColumnSQL (jobQueueTable schemaName tableName) "rate_limit_prefix TEXT"
    , addColumnSQL (jobQueueTable schemaName tableName) "throttled_until TIMESTAMPTZ"
    , addColumnSQL (jobQueueDLQTable schemaName tableName) "rate_limit_key TEXT"
    , addColumnSQL (jobQueueDLQTable schemaName tableName) "rate_limit_prefix TEXT"
    ]

-- | Add the per-job token cost column to a queue's job and DLQ tables. Defaulted to
-- a unit cost. Existing rows backfill to it. The DLQ stores it and a retried job
-- retains its cost.
addRateLimitCostColumnSQL :: SchemaName -> TableName -> Text
addRateLimitCostColumnSQL schemaName tableName =
  T.unlines
    [ addColumnSQL (jobQueueTable schemaName tableName) "rate_limit_cost DOUBLE PRECISION NOT NULL DEFAULT 1"
    , addColumnSQL (jobQueueDLQTable schemaName tableName) "rate_limit_cost DOUBLE PRECISION NOT NULL DEFAULT 1"
    ]

-- | Per-queue trigger functions that seed a full token bucket row for each
-- rate-limited job's key whose prefix has a policy. Tokens are spent at claim and
-- refill over time. There is no delete function. Key creation or a dedup-replace key
-- move seeds a row.
createRateLimitBucketTriggerFunctionsSQL :: SchemaName -> TableName -> Text
createRateLimitBucketTriggerFunctionsSQL schemaName tableName =
  let buckets = arbiterRateLimitsTable schemaName
      policies = arbiterRateLimitPoliciesTable schemaName
      baseName = bucketTriggerBase tableName
      (funcInsert, _funcDelete, funcUpdate) = maintenanceFunctionNames schemaName baseName
   in T.unlines
        [ bucketInsertFunction funcInsert buckets policies
        , bucketUpdateFunction funcUpdate buckets policies
        , stampTriggerFunctionsSQL rateLimitBucketTriggerFunctionsVersion [funcInsert, funcUpdate]
        ]

-- | The version stamped on the functions 'createRateLimitBucketTriggerFunctionsSQL' installs. Raise it with
-- any change to that SQL. The tracked migration takes its name from it.
rateLimitBucketTriggerFunctionsVersion :: Int
rateLimitBucketTriggerFunctionsVersion = 4

-- | The seed INSERT shared by the trigger functions and the claim's @rl_seed@ CTE,
-- parameterized over the source rows (aliased @n@) and key filter.
bucketSeedInsert :: Text -> Text -> Text -> Text -> Text
bucketSeedInsert buckets policies source match =
  let effMax = effectivePolicyCol "p" "max_tokens"
   in [text|
        INSERT INTO ${buckets} (rate_limit_key, policy_prefix, tokens, last_refill)
        SELECT n.rate_limit_key, MAX(n.rate_limit_prefix),
               MAX(${effMax}), NOW()
        FROM ${source}
        JOIN ${policies} p ON p.prefix_id = n.rate_limit_prefix
        WHERE ${match}
          AND NOT EXISTS (SELECT 1 FROM ${buckets} b WHERE b.rate_limit_key = n.rate_limit_key)
        GROUP BY n.rate_limit_key
        ORDER BY n.rate_limit_key
        ON CONFLICT (rate_limit_key) DO NOTHING
      |]

-- | Seed a full bucket for each fresh inserted key whose prefix has a policy. The NOT
-- EXISTS guard skips the insert for an already-present key.
bucketInsertFunction :: Text -> Text -> Text -> Text
bucketInsertFunction funcName buckets policies =
  let seed = bucketSeedInsert buckets policies "new_table n" "n.rate_limit_key IS NOT NULL"
   in [text|
    CREATE OR REPLACE FUNCTION ${funcName}()
    RETURNS TRIGGER AS ${dollarQuote}
    BEGIN
      IF NOT EXISTS (SELECT 1 FROM new_table WHERE rate_limit_key IS NOT NULL LIMIT 1) THEN
        RETURN NULL;
      END IF;

      ${seed};

      RETURN NULL;
    END;
    ${dollarQuote} LANGUAGE plpgsql;
  |]

-- | Seed a bucket for a key a dedup-replace moved onto. A claim or heartbeat
-- leaves the key unchanged and returns early.
bucketUpdateFunction :: Text -> Text -> Text -> Text
bucketUpdateFunction funcName buckets policies =
  let seed =
        bucketSeedInsert
          buckets
          policies
          "new_table n JOIN old_table o ON o.id = n.id"
          "n.rate_limit_key IS NOT NULL AND n.rate_limit_key IS DISTINCT FROM o.rate_limit_key"
   in [text|
    CREATE OR REPLACE FUNCTION ${funcName}()
    RETURNS TRIGGER AS ${dollarQuote}
    BEGIN
      IF NOT EXISTS (
        SELECT 1 FROM new_table n JOIN old_table o ON o.id = n.id
        WHERE n.rate_limit_key IS NOT NULL AND n.rate_limit_key IS DISTINCT FROM o.rate_limit_key
        LIMIT 1
      ) THEN
        RETURN NULL;
      END IF;

      ${seed};

      RETURN NULL;
    END;
    ${dollarQuote} LANGUAGE plpgsql;
  |]

-- | The statement-level AFTER INSERT and AFTER UPDATE triggers backing
-- 'createRateLimitBucketTriggerFunctionsSQL'. There is no delete trigger. Drops any
-- trigger that has its function's name, because that name sorts before the group triggers.
createRateLimitBucketTriggersSQL :: SchemaName -> TableName -> Text
createRateLimitBucketTriggersSQL schemaName tableName =
  let tbl = jobQueueTable schemaName tableName
      functionBase = bucketTriggerBase tableName
      trigger = statementTriggerSQL schemaName tbl ("maintain_" <> tableName <> "_tokens") functionBase
   in T.intercalate
        "\n\n"
        [ T.intercalate "\n" [dropTriggerSQL tbl (functionBase <> suffix) | suffix <- ["_insert", "_update"]]
        , trigger "_insert" "INSERT" "NEW TABLE AS new_table"
        , trigger "_update" "UPDATE" "OLD TABLE AS old_table NEW TABLE AS new_table"
        ]
        <> "\n"

-- | Index backing the throttle wake and per-prefix count. The
-- prefix leads and @rate_limit_key@ trails.
createThrottledIndexSQL :: SchemaName -> TableName -> Text
createThrottledIndexSQL schemaName tableName =
  indexSQL
    (queueIndexName tableName "throttled")
    (jobQueueTable schemaName tableName)
    "rate_limit_prefix, rate_limit_key"
    (Just "throttled_until IS NOT NULL")

-- | Base name of a queue's bucket-seeding trigger functions.
bucketTriggerBase :: TableName -> Text
bucketTriggerBase tableName = "ensure_" <> tableName <> "_rate_limit_buckets"
