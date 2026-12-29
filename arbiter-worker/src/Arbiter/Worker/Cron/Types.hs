{-# LANGUAGE OverloadedStrings #-}

-- | Schedule validation and timezone calculations.
module Arbiter.Worker.Cron.Types
  ( OverlapPolicy (..)
  , Tick (..)
  , TickKind (..)
  , cronName
  , validateCronScheduleUpdate
  , updateCronScheduleChecked
  , resolveTZ
  , matchesInTimezone
  , nextRunInTimezone
  , nextRunFromExpression
  , truncateToMinute
  , formatMinute
  , enumMinutes
  , oneMinute
  ) where

import Arbiter.Core.Admin qualified as Admin
import Arbiter.Core.Cron (Cron, CronDeclaration (..), Tick (..), TickKind (..), cronDeclaration)
import Arbiter.Core.CronSchedule (OverlapPolicy (..))
import Arbiter.Core.CronSchedule qualified as CS
import Arbiter.Core.MonadArbiter (MonadArbiter)
import Control.Applicative ((<|>))
import Control.Monad (join, unless)
import Data.Either (isRight)
import Data.Int (Int64)
import Data.List (find, unfoldr)
import Data.Maybe (isJust)
import Data.Text (Text)
import Data.Text qualified as T
import Data.Text.Encoding (encodeUtf8)
import Data.Time
  ( LocalTime
  , NominalDiffTime
  , UTCTime (..)
  , addUTCTime
  , defaultTimeLocale
  , formatTime
  , localTimeToUTC
  , secondsToDiffTime
  , utc
  , utcToLocalTime
  )
import Data.Time.Zones (LocalToUTCResult (..), TZ, localTimeToUTCFull, utcToLocalTimeTZ)
import Data.Time.Zones.All (fromTZName, tzByLabel)
import System.Cron (CronSchedule, nextMatch, parseCronSchedule, scheduleMatches)
import System.Cron.Types qualified as Cron

-- | A schedule's name, unique in the schema.
cronName :: Cron payload -> Text
cronName = declaredName . cronDeclaration

-- | Check a cron patch before it is written. At tick time a bad override stops firing.
validateCronScheduleUpdate :: CS.CronScheduleUpdate -> Either Text ()
validateCronScheduleUpdate
  CS.CronScheduleUpdate {CS.patchExpression = mExpr, CS.patchTimezone = mTz} = do
    check mExpr (isRight . parseCronSchedule) "Invalid cron expression"
    check mTz (isJust . resolveTZ) "Invalid timezone: must be an IANA tz name (e.g. America/New_York)"
    where
      check field ok message = unless (all ok (join field)) (Left message)

-- | 'Arbiter.Core.Admin.updateCronScheduleUnchecked' behind
-- 'validateCronScheduleUpdate'. Returns rows affected, 0 for an unknown name or an
-- empty patch.
updateCronScheduleChecked
  :: (MonadArbiter m)
  => Text
  -- ^ Schedule name
  -> CS.CronScheduleUpdate
  -> m (Either Text Int64)
updateCronScheduleChecked scheduleName upd =
  traverse (const (Admin.updateCronScheduleUnchecked scheduleName upd)) (validateCronScheduleUpdate upd)

-- | Look up an IANA tz name in the bundled @tzdata@ database.
resolveTZ :: Text -> Maybe TZ
resolveTZ name = fmap tzByLabel (fromTZName (encodeUtf8 name))

-- | Match a cron schedule against a UTC tick in the given timezone.
-- 'Nothing' means UTC. An unknown tz name returns 'False'. A fixed-time schedule
-- skips the second reading of a repeated local hour. A wildcard one runs through both.
matchesInTimezone :: Maybe Text -> CronSchedule -> UTCTime -> Bool
matchesInTimezone Nothing sched tick = scheduleMatches sched tick
matchesInTimezone (Just tzName) sched tick =
  case resolveTZ tzName of
    Nothing -> False
    Just zone ->
      let local = utcToLocalTimeTZ zone tick
       in scheduleMatches sched (localTimeToUTC utc local) && (wildcard sched || not (secondReading zone local tick))

-- | A schedule whose minute or hour field starts with @*@, as Vixie cron classifies it.
wildcard :: CronSchedule -> Bool
wildcard sched = any startsWithStar [Cron.minuteSpec (Cron.minute sched), Cron.hourSpec (Cron.hour sched)]
  where
    startsWithStar (Cron.Field Cron.Star) = True
    startsWithStar (Cron.StepField' step) = Cron.sfField step == Cron.Star
    startsWithStar _ = False

-- | Whether @tick@ is the second reading of an ambiguous @local@.
secondReading :: TZ -> LocalTime -> UTCTime -> Bool
secondReading zone local tick = case localTimeToUTCFull zone local of
  LTUAmbiguous _ second _ _ -> tick >= second
  _ -> False

-- | The first tick after @now@ that @sched@ matches in the given timezone.
-- 'Nothing' means UTC. An unknown tz name returns 'Nothing'.
nextRunInTimezone :: Maybe Text -> CronSchedule -> UTCTime -> Maybe UTCTime
nextRunInTimezone Nothing sched now = nextMatch sched now
nextRunInTimezone (Just tzName) sched now = do
  zone <- resolveTZ tzName
  replayed zone <|> seek zone (localTimeToUTC utc (utcToLocalTimeTZ zone now))
  where
    -- A replayed minute runs ahead of @now@ in UTC while reading behind it locally.
    replayed zone = do
      endsAt <- replayEnd zone now
      find (matchesInTimezone (Just tzName) sched) (enumMinutes (addUTCTime oneMinute (truncateToMinute now)) endsAt)
    seek zone from = do
      localMinute <- nextMatch sched from
      find
        (\tick -> tick > now && matchesInTimezone (Just tzName) sched tick)
        (ticksWearing zone (utcToLocalTime utc localMinute))
        <|> seek zone localMinute

-- | When @tick@ is in the first pass of a repeated local hour, when that hour reads again.
replayEnd :: TZ -> UTCTime -> Maybe UTCTime
replayEnd zone tick = case localTimeToUTCFull zone (utcToLocalTimeTZ zone tick) of
  LTUAmbiguous _ second _ _ | tick < second -> Just second
  _ -> Nothing

-- | Every UTC tick whose local clock in @zone@ reads @local@, earliest first.
ticksWearing :: TZ -> LocalTime -> [UTCTime]
ticksWearing zone local = case localTimeToUTCFull zone local of
  LTUUnique tick _ -> [tick]
  LTUAmbiguous first second _ _ -> [first, second]
  LTUNone _ _ -> []

-- | 'nextRunInTimezone' over an unparsed expression. A bad one returns 'Nothing'.
nextRunFromExpression :: Maybe Text -> Text -> UTCTime -> Maybe UTCTime
nextRunFromExpression tzName expr now =
  either (const Nothing) (\sched -> nextRunInTimezone tzName sched now) (parseCronSchedule expr)

-- | Truncate a 'UTCTime' to the current minute (zero out seconds).
truncateToMinute :: UTCTime -> UTCTime
truncateToMinute tick =
  let secs = utctDayTime tick
      truncated = secondsToDiffTime (floor secs `div` secondsPerMinute * secondsPerMinute)
   in tick {utctDayTime = truncated}

-- | Seconds in one minute.
secondsPerMinute :: Integer
secondsPerMinute = 60

-- | One minute, the cron tick step.
oneMinute :: NominalDiffTime
oneMinute = fromInteger secondsPerMinute

-- | Format a 'UTCTime' as @YYYY-MM-DDTHH:MM@ for dedup key buckets.
formatMinute :: UTCTime -> Text
formatMinute = T.pack . formatTime defaultTimeLocale "%Y-%m-%dT%H:%M"

-- | Enumerate all minute-boundary times from @start@ through @end@ (inclusive).
-- Both @start@ and @end@ should be truncated to minute boundaries.
enumMinutes :: UTCTime -> UTCTime -> [UTCTime]
enumMinutes start end =
  unfoldr
    (\minute -> if minute > end then Nothing else Just (minute, addUTCTime oneMinute minute))
    start
