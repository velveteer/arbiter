{-# LANGUAGE DeriveAnyClass #-}
{-# LANGUAGE DerivingVia #-}

module Test.Arbiter.Worker.Fixtures
  ( TaskPayload (..)
  , mkTime
  ) where

import Arbiter.Core.Concurrency.Spec (HasConcurrency)
import Arbiter.Core.Cron (HasCron)
import Arbiter.Core.Defaults (Defaults (..))
import Arbiter.Core.Job.Kind (HasKind)
import Arbiter.Core.RateLimit.Spec (HasRateLimit)
import Data.Aeson (FromJSON, ToJSON)
import Data.Text (Text)
import Data.Time (TimeOfDay (..), UTCTime (..), fromGregorian, timeOfDayToTime)
import GHC.Generics (Generic, Generically (..))

-- | A one-constructor payload for the worker unit tests.
newtype TaskPayload = SimpleTask Text
  deriving stock (Eq, Generic, Show)
  deriving anyclass (FromJSON, ToJSON)
  deriving (HasConcurrency, HasCron, HasRateLimit) via (Defaults TaskPayload)
  deriving (HasKind) via (Generically TaskPayload)

-- | A UTCTime from calendar and clock components.
mkTime :: Integer -> Int -> Int -> Int -> Int -> Int -> UTCTime
mkTime year month day hour minute second =
  UTCTime
    { utctDay = fromGregorian year month day
    , utctDayTime = timeOfDayToTime TimeOfDay {todHour = hour, todMin = minute, todSec = fromIntegral second}
    }
