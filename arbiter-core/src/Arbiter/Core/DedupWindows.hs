{-# LANGUAGE OverloadedStrings #-}
{-# OPTIONS_HADDOCK not-home #-}

-- | Internal to the arbiter packages. Not covered by the PVP.
--
-- DDL for the @arbiter_dedup_windows@ table. One row per queue and dedup key inserted
-- with a window. The row outlives its job, so the key stays taken after the job is gone.
module Arbiter.Core.DedupWindows
  ( arbiterDedupWindowsTable
  , arbiterDedupWindowsTableName
  , createDedupWindowsTableSQL
  ) where

import Data.Text (Text)
import Data.Text qualified as T

import Arbiter.Core.Job.Schema (SchemaName)
import Arbiter.Core.SqlLiterals (sharedTable)

-- | Qualified name of the dedup windows table.
arbiterDedupWindowsTable :: SchemaName -> Text
arbiterDedupWindowsTable schemaName = sharedTable schemaName arbiterDedupWindowsTableName

-- | Bare name of the dedup windows table, for catalog lookups by relname.
arbiterDedupWindowsTableName :: Text
arbiterDedupWindowsTableName = "arbiter_dedup_windows"

-- | DDL for the @arbiter_dedup_windows@ table and its expiry index.
createDedupWindowsTableSQL :: SchemaName -> Text
createDedupWindowsTableSQL schemaName =
  T.unlines
    [ "CREATE TABLE IF NOT EXISTS " <> arbiterDedupWindowsTable schemaName <> " ("
    , "  queue_name TEXT NOT NULL,"
    , "  dedup_key TEXT NOT NULL,"
    , "  expires_at TIMESTAMPTZ NOT NULL,"
    , "  PRIMARY KEY (queue_name, dedup_key)"
    , ");"
    , "CREATE INDEX IF NOT EXISTS idx_arbiter_dedup_windows_expires_at ON "
        <> arbiterDedupWindowsTable schemaName
        <> " (expires_at);"
    ]
