{-# LANGUAGE DeriveAnyClass #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE OverloadedStrings #-}
{-# OPTIONS_HADDOCK not-home #-}

-- | Internal to the arbiter packages. Not covered by the PVP.
--
-- Types and DDL for the @cron_schedules@ table.
--
-- Code-defined defaults and user overrides sit in separate columns. Each migration
-- run upserts the defaults. An override survives every deploy.
module Arbiter.Core.CronSchedule
  ( -- * Types
    CronScheduleRow (..)
  , CronScheduleUpdate (..)
  , unchangedCronSchedule
  , cronScheduleUpdateOptions

    -- * Overlap policy
  , OverlapPolicy (..)
  , overlapPolicyName
  , overlapPolicyToText
  , overlapPolicyFromText

    -- * Effective values
  , effectiveExpression
  , effectiveOverlap
  , effectiveTimezone

    -- * DDL
  , cronSchedulesTable
  , cronSchedulesTableName
  , createCronSchedulesTableSQL
  , addTimezoneColumnSQL
  , addQueueNameColumnSQL
  , addRunRequestedColumnSQL
  , addLastManualRunColumnSQL
  , reconcileCronSchedulesSQL

    -- * Declarations
  , CronDeclaration (..)
  ) where

import Control.Applicative ((<|>))
import Data.Aeson
  ( FromJSON (..)
  , Options (fieldLabelModifier)
  , ToJSON (..)
  , genericToEncoding
  , genericToJSON
  , withObject
  , (.:!)
  , (.:?)
  )
import Data.Maybe (fromMaybe)
import Data.Text (Text)
import Data.Text qualified as T
import Data.Time (UTCTime)
import GHC.Generics (Generic)

import Arbiter.Core.Cron.Spec
  ( CronDeclaration (..)
  , OverlapPolicy (..)
  , overlapPolicyFromText
  , overlapPolicyName
  , overlapPolicyToText
  )
import Arbiter.Core.Job.Schema (SchemaName)
import Arbiter.Core.Json (patchOptions)
import Arbiter.Core.SqlLiterals (addColumnSQL, sharedTable, textLiteral)

-- | A row from the @cron_schedules@ table.
data CronScheduleRow = CronScheduleRow
  { name :: Text
  -- ^ Schedule name, unique in the schema.
  , queueName :: Text
  -- ^ The queue the schedule inserts into.
  , defaultExpression :: Text
  -- ^ Code-defined cron expression.
  , defaultOverlap :: OverlapPolicy
  -- ^ Code-defined overlap policy.
  , defaultTimezone :: Maybe Text
  -- ^ Code-defined IANA tz name. 'Nothing' means UTC.
  , overrideExpression :: Maybe Text
  -- ^ User override. 'Nothing' uses the default.
  , overrideOverlap :: Maybe OverlapPolicy
  -- ^ User override. 'Nothing' uses the default.
  , overrideTimezone :: Maybe Text
  -- ^ User override. 'Nothing' uses the default. To force UTC when the default is
  -- not UTC, set to @\"UTC\"@.
  , enabled :: Bool
  -- ^ A disabled schedule fires no jobs.
  , lastFiredAt :: Maybe UTCTime
  -- ^ The minute of the last tick that fired. 'Nothing' when it never fired.
  , lastCheckedAt :: Maybe UTCTime
  -- ^ How far the scheduler has checked for ticks. 'Nothing' when it never checked.
  , runRequestedAt :: Maybe UTCTime
  -- ^ Manual run awaiting a worker pool. 'Nothing' when none is pending.
  , lastManualRunAt :: Maybe UTCTime
  -- ^ When a manual run last fired a job. 'Nothing' when it never fired.
  , createdAt :: UTCTime
  -- ^ When the row was created.
  , updatedAt :: UTCTime
  -- ^ When the row last changed.
  }
  deriving stock (Eq, Generic, Show)
  deriving anyclass (FromJSON, ToJSON)

-- | The override expression if set, else the default.
effectiveExpression :: CronScheduleRow -> Text
effectiveExpression CronScheduleRow {defaultExpression = def, overrideExpression = mOvr} = fromMaybe def mOvr

-- | The override overlap policy if set, else the default.
effectiveOverlap :: CronScheduleRow -> OverlapPolicy
effectiveOverlap CronScheduleRow {defaultOverlap = def, overrideOverlap = mOvr} = fromMaybe def mOvr

-- | The override timezone if set, else the default. 'Nothing' means UTC.
effectiveTimezone :: CronScheduleRow -> Maybe Text
effectiveTimezone CronScheduleRow {defaultTimezone = mDef, overrideTimezone = mOvr} = mOvr <|> mDef

-- | A patch over a cron schedule's overrides. 'Nothing' leaves a field unchanged,
-- @Just Nothing@ clears the override back to the default, @Just (Just v)@ sets it.
-- Build one by record update of 'unchangedCronSchedule'.
data CronScheduleUpdate = CronScheduleUpdate
  { patchExpression :: Maybe (Maybe Text)
  -- ^ The cron expression override.
  , patchOverlap :: Maybe (Maybe OverlapPolicy)
  -- ^ The overlap policy override.
  , patchTimezone :: Maybe (Maybe Text)
  -- ^ The timezone override.
  , patchEnabled :: Maybe Bool
  -- ^ The enabled flag. @Just@ sets it.
  }
  deriving stock (Eq, Generic, Show)

-- | The patch that changes nothing.
unchangedCronSchedule :: CronScheduleUpdate
unchangedCronSchedule =
  CronScheduleUpdate
    { patchExpression = Nothing
    , patchOverlap = Nothing
    , patchTimezone = Nothing
    , patchEnabled = Nothing
    }

-- | The JSON encoding of 'CronScheduleUpdate'. Its keys match those of 'CronScheduleRow'.
cronScheduleUpdateOptions :: Options
cronScheduleUpdateOptions = patchOptions {fieldLabelModifier = rowKey}
  where
    rowKey "patchEnabled" = "enabled"
    rowKey field = "override" <> drop (length ("patch" :: String)) field

instance ToJSON CronScheduleUpdate where
  toJSON = genericToJSON cronScheduleUpdateOptions
  toEncoding = genericToEncoding cronScheduleUpdateOptions

-- Plain @.:?@ collapses missing and null for @Maybe (Maybe a)@. @.:!@ keeps them apart.
instance FromJSON CronScheduleUpdate where
  parseJSON = withObject "CronScheduleUpdate" $ \obj -> do
    expression <- obj .:! "overrideExpression"
    overlap <- obj .:! "overrideOverlap"
    timezone <- obj .:! "overrideTimezone"
    enabledPatch <- obj .:? "enabled"
    pure
      CronScheduleUpdate
        { patchExpression = expression
        , patchOverlap = overlap
        , patchTimezone = timezone
        , patchEnabled = enabledPatch
        }

-- | Qualified table name for the @cron_schedules@ table.
cronSchedulesTable :: SchemaName -> Text
cronSchedulesTable schemaName = sharedTable schemaName cronSchedulesTableName

-- | Bare name of the cron table, for catalog lookups by relname.
cronSchedulesTableName :: Text
cronSchedulesTableName = "cron_schedules"

-- | DDL for the @cron_schedules@ table. Later migrations add columns.
createCronSchedulesTableSQL :: SchemaName -> Text
createCronSchedulesTableSQL schemaName =
  T.unlines
    [ "CREATE TABLE IF NOT EXISTS " <> cronSchedulesTable schemaName <> " ("
    , "  name TEXT PRIMARY KEY,"
    , "  default_expression TEXT NOT NULL,"
    , "  default_overlap TEXT NOT NULL CHECK (default_overlap IN ('SkipOverlap', 'AllowOverlap')),"
    , "  override_expression TEXT,"
    , "  override_overlap TEXT CHECK (override_overlap IS NULL OR override_overlap IN ('SkipOverlap', 'AllowOverlap')),"
    , "  enabled BOOLEAN NOT NULL DEFAULT TRUE,"
    , "  last_fired_at TIMESTAMPTZ,"
    , "  last_checked_at TIMESTAMPTZ,"
    , "  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),"
    , "  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()"
    , ");"
    ]

-- | Idempotent migration adding the timezone columns to an existing table.
addTimezoneColumnSQL :: SchemaName -> Text
addTimezoneColumnSQL schemaName =
  T.unlines
    [ addColumnSQL (cronSchedulesTable schemaName) "default_timezone TEXT"
    , addColumnSQL (cronSchedulesTable schemaName) "override_timezone TEXT"
    ]

-- | Idempotent migration adding the queue name column to an existing table.
addQueueNameColumnSQL :: SchemaName -> Text
addQueueNameColumnSQL schemaName =
  addColumnSQL (cronSchedulesTable schemaName) "queue_name TEXT NOT NULL DEFAULT 'pre-migration'"

-- | Idempotent migration adding the manual run-request column to an existing table.
addRunRequestedColumnSQL :: SchemaName -> Text
addRunRequestedColumnSQL schemaName =
  addColumnSQL (cronSchedulesTable schemaName) "run_requested_at TIMESTAMPTZ"

-- | Idempotent migration adding the manual last-run column to an existing table.
addLastManualRunColumnSQL :: SchemaName -> Text
addLastManualRunColumnSQL schemaName =
  addColumnSQL (cronSchedulesTable schemaName) "last_manual_run_at TIMESTAMPTZ"

-- | Write each declared schedule's defaults and queue into its row. With removal on,
-- then delete the rows of undeclared schedules. A kept row keeps its overrides and
-- enabled state. 'Nothing' when there is nothing to write.
reconcileCronSchedulesSQL
  :: SchemaName
  -> Bool
  -- ^ Delete the rows of undeclared schedules
  -> [(Text, CronDeclaration)]
  -- ^ Each declared schedule with its queue
  -> Maybe Text
reconcileCronSchedulesSQL schemaName removeUndeclared declared =
  case upsert <> if removeUndeclared then delete else "" of
    "" -> Nothing
    statements -> Just statements
  where
    delete = "DELETE FROM " <> tbl <> " WHERE name <> ALL (ARRAY[" <> T.intercalate ", " names <> "]::text[]);"
    tbl = cronSchedulesTable schemaName
    names = map (textLiteral . declaredName . snd) declared
    upsert
      | null declared = ""
      | otherwise =
          "INSERT INTO "
            <> tbl
            <> " (name, queue_name, default_expression, default_overlap, default_timezone, enabled) VALUES "
            <> T.intercalate ", " (map row declared)
            <> " ON CONFLICT (name) DO UPDATE SET queue_name = EXCLUDED.queue_name,"
            <> " default_expression = EXCLUDED.default_expression, default_overlap = EXCLUDED.default_overlap,"
            <> " default_timezone = EXCLUDED.default_timezone, updated_at = NOW()"
            <> " WHERE ("
            <> tbl
            <> ".queue_name, "
            <> tbl
            <> ".default_expression, "
            <> tbl
            <> ".default_overlap, "
            <> tbl
            <> ".default_timezone) IS DISTINCT FROM (EXCLUDED.queue_name, EXCLUDED.default_expression,"
            <> " EXCLUDED.default_overlap, EXCLUDED.default_timezone); "
    row (queue, decl) =
      "("
        <> T.intercalate
          ", "
          [ textLiteral (declaredName decl)
          , textLiteral queue
          , textLiteral (declaredExpression decl)
          , textLiteral (overlapPolicyToText (declaredOverlap decl))
          , maybe "NULL" textLiteral (declaredTimezone decl)
          , if declaredEnabled decl then "TRUE" else "FALSE"
          ]
        <> ")"
