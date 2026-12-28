{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}
{-# OPTIONS_HADDOCK not-home #-}

-- | Internal to the arbiter packages. Not covered by the PVP.
--
-- DDL for the concurrency-limit feature: the seeded per-prefix concurrency policies (with
-- the operator override), the global per-key count table, job columns, and the
-- per-queue delta triggers that maintain the count. No database execution here.
module Arbiter.Core.Concurrency.Schema
  ( -- * Table names
    arbiterConcurrencyTable
  , arbiterConcurrencyTableName
  , arbiterConcurrencyPoliciesTable
  , arbiterConcurrencyPoliciesTableName

    -- * SQL fragments
  , concurrencyAdvisoryLockExpr
  , countSeedInsert

    -- * DDL
  , createConcurrencyPoliciesTableSQL
  , createConcurrencyTableSQL
  , addConcurrencyColumnsSQL
  , createConcurrencyIndexSQL
  , createConcurrencyTriggerFunctionsSQL
  , concurrencyTriggerFunctionsVersion
  , createConcurrencyTriggersSQL
  , upsertConcurrencyPolicyRowSQL
  , concurrencyTriggerBase
  ) where

import Data.Text (Text)
import Data.Text qualified as T
import NeatInterpolation (text)

import Arbiter.Core.Admission (policyUpsertSQL)
import Arbiter.Core.Concurrency.Spec (ConcurrencyPolicy (..))
import Arbiter.Core.Job.Schema
  ( SchemaName
  , TableName
  , createMaintenanceTriggersSQL
  , dropTriggerSQL
  , indexSQL
  , jobQueueDLQTable
  , jobQueueTable
  , maintenanceFunctionNames
  , queueIndexName
  , stampTriggerFunctionsSQL
  )
import Arbiter.Core.SqlLiterals (addColumnSQL, dollarQuote, intLiteral, sharedTable, textLiteral)

-- | Qualified name of the global per-key in-flight count table.
arbiterConcurrencyTable :: SchemaName -> Text
arbiterConcurrencyTable schemaName = sharedTable schemaName arbiterConcurrencyTableName

-- | Bare name of the in-flight count table, for catalog lookups by relname.
arbiterConcurrencyTableName :: Text
arbiterConcurrencyTableName = "arbiter_concurrency"

-- | Qualified name of the app-global concurrency policies table.
arbiterConcurrencyPoliciesTable :: SchemaName -> Text
arbiterConcurrencyPoliciesTable schemaName = sharedTable schemaName arbiterConcurrencyPoliciesTableName

-- | Bare name of the concurrency policies table, for catalog lookups by relname.
arbiterConcurrencyPoliciesTableName :: Text
arbiterConcurrencyPoliciesTableName = "arbiter_concurrency_policies"

-- | The per-key advisory lock id.
concurrencyAdvisoryLockExpr :: Text -> Text
concurrencyAdvisoryLockExpr key =
  "hashtextextended('arbiter_conc:' || " <> key <> ", 0)"

-- | DDL for the concurrency policies table. @default_limit@ is migration-owned.
-- @override_limit@ is management-owned. The effective cap is @COALESCE(override, default)@.
createConcurrencyPoliciesTableSQL :: SchemaName -> Text
createConcurrencyPoliciesTableSQL schemaName =
  T.unlines
    [ "CREATE TABLE IF NOT EXISTS " <> arbiterConcurrencyPoliciesTable schemaName <> " ("
    , "  prefix_id TEXT PRIMARY KEY,"
    , "  default_limit INTEGER NOT NULL CHECK (default_limit > 0),"
    , "  override_limit INTEGER CHECK (override_limit >= 0)"
    , ");"
    ]

-- | The global per-key @UNLOGGED@ count table, maintained by the delta triggers.
createConcurrencyTableSQL :: SchemaName -> Text
createConcurrencyTableSQL schemaName =
  T.unlines
    [ "CREATE UNLOGGED TABLE IF NOT EXISTS " <> arbiterConcurrencyTable schemaName <> " ("
    , "  concurrency_key TEXT PRIMARY KEY,"
    , "  concurrency_prefix TEXT NOT NULL,"
    , "  in_flight INTEGER NOT NULL DEFAULT 0"
    , ") WITH (fillfactor = 80);"
    ]

-- | Migration adding the concurrency columns to a queue's job and DLQ tables. The
-- key is @prefix:suffix@. @concurrency_prefix@ holds the policy prefix.
addConcurrencyColumnsSQL :: SchemaName -> TableName -> Text
addConcurrencyColumnsSQL schemaName tableName =
  T.unlines
    [ addColumnSQL (jobQueueTable schemaName tableName) "concurrency_key TEXT"
    , addColumnSQL (jobQueueTable schemaName tableName) "concurrency_prefix TEXT"
    , addColumnSQL (jobQueueDLQTable schemaName tableName) "concurrency_key TEXT"
    , addColumnSQL (jobQueueDLQTable schemaName tableName) "concurrency_prefix TEXT"
    ]

-- | Partial index on @concurrency_key@ over keyed jobs, for the recount and the prune.
createConcurrencyIndexSQL :: SchemaName -> TableName -> Text
createConcurrencyIndexSQL schemaName tableName =
  indexSQL
    (queueIndexName tableName "concurrency")
    (jobQueueTable schemaName tableName)
    "concurrency_key"
    (Just "concurrency_key IS NOT NULL")

-- | Per-queue trigger functions maintaining each key's @in_flight@.
createConcurrencyTriggerFunctionsSQL :: SchemaName -> TableName -> Text
createConcurrencyTriggerFunctionsSQL schemaName tableName =
  let concTbl = arbiterConcurrencyTable schemaName
      baseName = concurrencyTriggerBase tableName
      (funcInsert, funcDelete, funcUpdate) = maintenanceFunctionNames schemaName baseName
   in T.unlines
        [ concurrencyInsertFunction funcInsert concTbl
        , concurrencyDeleteFunction funcDelete concTbl
        , concurrencyUpdateFunction funcUpdate concTbl
        , stampTriggerFunctionsSQL concurrencyTriggerFunctionsVersion [funcInsert, funcDelete, funcUpdate]
        ]

-- | The version stamped on the functions 'createConcurrencyTriggerFunctionsSQL' installs. Raise it with
-- any change to that SQL. The tracked migration takes its name from it.
concurrencyTriggerFunctionsVersion :: Int
concurrencyTriggerFunctionsVersion = 4

-- | Insert the missing count rows of the source rows (aliased @n@), in key order.
countSeedInsert :: Text -> Text -> Text
countSeedInsert concTbl source =
  [text|
    INSERT INTO ${concTbl} (concurrency_key, concurrency_prefix)
    SELECT n.concurrency_key, MAX(n.concurrency_prefix)
    FROM ${source}
    WHERE n.concurrency_key IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM ${concTbl} c WHERE c.concurrency_key = n.concurrency_key)
    GROUP BY n.concurrency_key
    ORDER BY n.concurrency_key
    ON CONFLICT (concurrency_key) DO NOTHING
  |]

-- | Seed a count row for a fresh key. A per-key shared advisory lock makes a
-- concurrent prune skip the key.
concurrencyInsertFunction :: Text -> Text -> Text
concurrencyInsertFunction funcName concTbl =
  let lockExpr = concurrencyAdvisoryLockExpr "t.k"
      seed = countSeedInsert concTbl "new_table n"
   in [text|
    CREATE OR REPLACE FUNCTION ${funcName}()
    RETURNS TRIGGER AS ${dollarQuote}
    BEGIN
      IF NOT EXISTS (SELECT 1 FROM new_table WHERE concurrency_key IS NOT NULL LIMIT 1) THEN
        RETURN NULL;
      END IF;

      PERFORM pg_advisory_xact_lock_shared(${lockExpr})
      FROM (SELECT DISTINCT concurrency_key AS k FROM new_table WHERE concurrency_key IS NOT NULL) t;

      ${seed};

      RETURN NULL;
    END;
    ${dollarQuote} LANGUAGE plpgsql;
  |]

concurrencyDeleteFunction :: Text -> Text -> Text
concurrencyDeleteFunction funcName concTbl =
  [text|
    CREATE OR REPLACE FUNCTION ${funcName}()
    RETURNS TRIGGER AS ${dollarQuote}
    BEGIN
      IF NOT EXISTS (SELECT 1 FROM old_table WHERE concurrency_key IS NOT NULL AND claimed_by IS NOT NULL LIMIT 1) THEN
        RETURN NULL;
      END IF;

      -- Lock affected count rows in key order to avoid deadlock with concurrent triggers.
      -- Only claimed rows shift in_flight, so unclaimed deletions touch no count row.
      PERFORM 1 FROM ${concTbl} a
      WHERE a.concurrency_key IN (SELECT concurrency_key FROM old_table WHERE concurrency_key IS NOT NULL AND claimed_by IS NOT NULL)
      ORDER BY a.concurrency_key
      FOR UPDATE;

      WITH deltas AS (
        SELECT concurrency_key AS key,
               COUNT(*) AS inflight_delta
        FROM old_table
        WHERE concurrency_key IS NOT NULL AND claimed_by IS NOT NULL
        GROUP BY concurrency_key
      )
      UPDATE ${concTbl} a
      SET in_flight = GREATEST(0, a.in_flight - d.inflight_delta)
      FROM deltas d
      WHERE a.concurrency_key = d.key;

      RETURN NULL;
    END;
    ${dollarQuote} LANGUAGE plpgsql;
  |]

concurrencyUpdateFunction :: Text -> Text -> Text
concurrencyUpdateFunction funcName concTbl =
  [text|
    CREATE OR REPLACE FUNCTION ${funcName}()
    RETURNS TRIGGER AS ${dollarQuote}
    BEGIN
      -- Only a claimed_by flip (shifts in_flight) or a concurrency_key move (a dedup
      -- replace, shifts in_flight between keys) touches in_flight. A heartbeat or other
      -- update leaves it unchanged, so skip it before locking.
      IF NOT EXISTS (
        SELECT 1 FROM new_table n JOIN old_table o ON o.id = n.id
        WHERE (n.concurrency_key IS NOT NULL OR o.concurrency_key IS NOT NULL)
          AND (n.claimed_by IS DISTINCT FROM o.claimed_by
               OR n.concurrency_key IS DISTINCT FROM o.concurrency_key)
        LIMIT 1
      ) THEN
        RETURN NULL;
      END IF;

      -- Lock old and new keys' count rows in key order to avoid deadlock, but only
      -- for rows that shift in_flight. An updated row with no claimed_by flip or key
      -- move (a claim's throttle deferral) may reference a key another claimer holds,
      -- and blocking on it here would invert the claim's lock order.
      PERFORM 1 FROM ${concTbl} a
      WHERE a.concurrency_key IN (
        SELECT o.concurrency_key FROM new_table n JOIN old_table o ON o.id = n.id
        WHERE o.concurrency_key IS NOT NULL
          AND (n.claimed_by IS DISTINCT FROM o.claimed_by
               OR n.concurrency_key IS DISTINCT FROM o.concurrency_key)
        UNION
        SELECT n.concurrency_key FROM new_table n JOIN old_table o ON o.id = n.id
        WHERE n.concurrency_key IS NOT NULL
          AND (n.claimed_by IS DISTINCT FROM o.claimed_by
               OR n.concurrency_key IS DISTINCT FROM o.concurrency_key)
      )
      ORDER BY a.concurrency_key
      FOR UPDATE;

      -- Same key: only in_flight shifts by the claimed_by delta.
      WITH deltas AS (
        SELECT n.concurrency_key AS key,
               SUM((n.claimed_by IS NOT NULL)::int - (o.claimed_by IS NOT NULL)::int) AS inflight_delta
        FROM new_table n JOIN old_table o ON o.id = n.id
        WHERE n.concurrency_key IS NOT NULL
          AND n.concurrency_key IS NOT DISTINCT FROM o.concurrency_key
        GROUP BY n.concurrency_key
      )
      UPDATE ${concTbl} a
      SET in_flight = GREATEST(0, a.in_flight + d.inflight_delta)
      FROM deltas d
      WHERE a.concurrency_key = d.key AND d.inflight_delta <> 0;

      -- Skip both key-move branches when no key changed.
      IF EXISTS (
        SELECT 1 FROM new_table n JOIN old_table o ON o.id = n.id
        WHERE n.concurrency_key IS DISTINCT FROM o.concurrency_key
          AND (n.concurrency_key IS NOT NULL OR o.concurrency_key IS NOT NULL)
        LIMIT 1
      ) THEN
        -- Key move: remove the row's in_flight from the old key.
        WITH deltas AS (
          SELECT o.concurrency_key AS key,
                 SUM((o.claimed_by IS NOT NULL)::int) AS inflight_delta
          FROM old_table o JOIN new_table n ON o.id = n.id
          WHERE o.concurrency_key IS NOT NULL
            AND o.concurrency_key IS DISTINCT FROM n.concurrency_key
          GROUP BY o.concurrency_key
        )
        UPDATE ${concTbl} a
        SET in_flight = GREATEST(0, a.in_flight - d.inflight_delta)
        FROM deltas d
        WHERE a.concurrency_key = d.key;

        -- Key move: add the row's in_flight to the new key, creating its row if absent.
        INSERT INTO ${concTbl} (concurrency_key, concurrency_prefix, in_flight)
        SELECT n.concurrency_key,
               MAX(n.concurrency_prefix),
               SUM((n.claimed_by IS NOT NULL)::int)
        FROM new_table n JOIN old_table o ON o.id = n.id
        WHERE n.concurrency_key IS NOT NULL
          AND n.concurrency_key IS DISTINCT FROM o.concurrency_key
        GROUP BY n.concurrency_key
        ORDER BY n.concurrency_key
        ON CONFLICT (concurrency_key) DO UPDATE SET
          in_flight = ${concTbl}.in_flight + EXCLUDED.in_flight;
      END IF;

      RETURN NULL;
    END;
    ${dollarQuote} LANGUAGE plpgsql;
  |]

-- | The three statement-level AFTER triggers on a queue's job table. Drops any trigger that
-- has its function's name, because that name sorts before the group triggers.
createConcurrencyTriggersSQL :: SchemaName -> TableName -> Text
createConcurrencyTriggersSQL schemaName tableName =
  T.unlines [dropTriggerSQL tbl (functionBase <> suffix) | suffix <- ["_insert", "_delete", "_update"]]
    <> "\n"
    <> createMaintenanceTriggersSQL schemaName tbl ("maintain_" <> tableName <> "_in_flight") functionBase
  where
    tbl = jobQueueTable schemaName tableName
    functionBase = concurrencyTriggerBase tableName

-- | Upsert a policy's @default_limit@. Any operator @override_limit@ is left untouched.
upsertConcurrencyPolicyRowSQL :: SchemaName -> ConcurrencyPolicy -> Text
upsertConcurrencyPolicyRowSQL schemaName policy =
  policyUpsertSQL
    (arbiterConcurrencyPoliciesTable schemaName)
    (textLiteral (cpPrefix policy))
    [("default_limit", intLiteral (cpLimit policy))]

-- | Base name of a queue's concurrency trigger functions.
concurrencyTriggerBase :: TableName -> Text
concurrencyTriggerBase tableName = "maintain_" <> tableName <> "_concurrency"
