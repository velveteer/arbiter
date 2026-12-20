{-# LANGUAGE OverloadedStrings #-}

-- | A queue's cron schedule as the registry declares it, and its overlap policy.
module Arbiter.Core.Cron.Spec
  ( OverlapPolicy (..)
  , overlapPolicyName
  , overlapPolicyToText
  , overlapPolicyFromText
  , CronDeclaration (..)
  ) where

import Data.Aeson (FromJSON (..), ToJSON (..), withText)
import Data.Text (Text)
import Data.Text qualified as T
import GHC.Generics (Generic)
import Numeric.Natural (Natural)

import Arbiter.Core.Enum (enumFromText)

-- | Cron tick overlap policy.
data OverlapPolicy
  = -- | At most one pending or running job per schedule.
    SkipOverlap
  | -- | One job per tick. Concurrent execution of prior ticks is allowed.
    AllowOverlap
  deriving stock (Bounded, Enum, Eq, Generic, Show)

-- | The JSON name of an 'OverlapPolicy'.
overlapPolicyName :: OverlapPolicy -> Text
overlapPolicyName = \case
  SkipOverlap -> "skip"
  AllowOverlap -> "allow"

instance ToJSON OverlapPolicy where
  toJSON = toJSON . overlapPolicyName

instance FromJSON OverlapPolicy where
  parseJSON = withText "OverlapPolicy" $ either (fail . T.unpack) pure . enumFromText "overlap policy" overlapPolicyName

-- | The text the @cron_schedules@ table stores for an 'OverlapPolicy'.
overlapPolicyToText :: OverlapPolicy -> Text
overlapPolicyToText = \case
  SkipOverlap -> "SkipOverlap"
  AllowOverlap -> "AllowOverlap"

-- | Decode the text the @cron_schedules@ table stores.
overlapPolicyFromText :: Text -> Either Text OverlapPolicy
overlapPolicyFromText = enumFromText "overlap policy" overlapPolicyToText

-- | A cron schedule a registry declares.
data CronDeclaration = CronDeclaration
  { declaredName :: Text
  -- ^ Schedule name, unique in the registry.
  , declaredExpression :: Text
  -- ^ Cron expression.
  , declaredOverlap :: OverlapPolicy
  -- ^ Overlap policy.
  , declaredTimezone :: Maybe Text
  -- ^ IANA tz name. 'Nothing' means UTC.
  , declaredBackfillSeconds :: Maybe Natural
  -- ^ Window of missed ticks to replay. 'Nothing' replays none.
  , declaredEnabled :: Bool
  -- ^ Enabled state of a row the reconcile creates.
  }
  deriving stock (Eq, Show)
