{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE UndecidableInstances #-}

-- | Cron builders, the schedules a worker reads from the registry, validation, and
-- timezone calculations.
module Arbiter.Worker.Cron.Types
  ( CronBuilder (..)
  , QueueCron
  , queueCronJobs
  , validateCronJobs
  , CronJob (name, cronExpression, overlap, backfill, timezone, initiallyEnabled, builder)
  , OverlapPolicy (..)
  , BackfillPolicy (..)
  , TickKind (..)
  , cronJob
  , cronJobInTimezone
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

import Arbiter.Core.CronSchedule (OverlapPolicy (..))
import Arbiter.Core.CronSchedule qualified as CS
import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.Types (JobWrite)
import Arbiter.Core.MonadArbiter (MonadArbiter (..))
import Arbiter.Core.QueueRegistry (CronDeclaration (..), CronSpec, KnownSchedule (..), ScheduleName, SchedulesFor)
import Control.Applicative ((<|>))
import Control.Monad (join, unless)
import Data.Either (isRight)
import Data.Foldable (toList, traverse_)
import Data.Int (Int64)
import Data.List (find, unfoldr)
import Data.Maybe (isJust)
import Data.Proxy (Proxy (..))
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
import GHC.Generics (Generic)
import GHC.TypeLits (Symbol)
import System.Cron (CronSchedule, nextMatch, parseCronSchedule, scheduleMatches)
import System.Cron.Types qualified as Cron

-- | Bound on replay of missed ticks. Applies at startup and mid-flight.
data BackfillPolicy
  = -- | Drop missed minutes silently. Default.
    NoBackfill
  | -- | Replay minutes missed in the last given number of seconds. A 'SkipOverlap'
    -- schedule replays only the earliest one.
    Backfill NominalDiffTime
  deriving stock (Eq, Generic, Show)

-- | Whether a tick is for the current minute or a replay of a past minute.
data TickKind
  = -- | The current scheduler minute.
    Live
  | -- | A past minute, replayed at startup or in mid-flight catch-up.
    Replay
  deriving stock (Eq, Generic, Show)

-- | Check a cron patch before it is written. At tick time a bad override stops firing.
validateCronScheduleUpdate :: CS.CronScheduleUpdate -> Either Text ()
validateCronScheduleUpdate
  CS.CronScheduleUpdate {CS.overrideExpression = mExpr, CS.overrideTimezone = mTz} = do
    check mExpr (isRight . parseCronSchedule) "Invalid cron expression"
    check mTz (isJust . resolveTZ) "Invalid timezone: must be an IANA tz name (e.g. America/New_York)"
    where
      check field ok message = unless (all ok (join field)) (Left message)

-- | 'Arbiter.Core.HighLevel.updateCronScheduleUnchecked' behind
-- 'validateCronScheduleUpdate'. Returns rows affected, 0 for an unknown name or an
-- empty patch.
updateCronScheduleChecked
  :: (MonadArbiter m)
  => Text
  -- ^ Schedule name
  -> CS.CronScheduleUpdate
  -> m (Either Text Int64)
updateCronScheduleChecked scheduleName upd =
  traverse (const (HL.updateCronScheduleUnchecked scheduleName upd)) (validateCronScheduleUpdate upd)

-- | The job a registry schedule inserts on each tick. Write one instance for each
-- schedule, keyed by the queue's payload type and the schedule name. A schedule with
-- no instance is a compile error where its queue's worker runs.
--
-- @
-- instance CronBuilder ReportPayload "nightly-report" where
--   buildCron _kind tick = defaultJob (GenerateReport (utctDay tick))
-- @
class CronBuilder payload (name :: Symbol) where
  -- | Build the job for a tick. Receives the tick kind and the tick time.
  buildCron :: TickKind -> UTCTime -> JobWrite payload

-- | A builder for every schedule in a list.
class CronBuilders payload (schedules :: [CronSpec]) where
  cronJobsFor :: Proxy schedules -> [CronJob payload]

instance CronBuilders payload '[] where
  cronJobsFor _ = []

instance
  (CronBuilder payload (ScheduleName spec), CronBuilders payload rest, KnownSchedule spec)
  => CronBuilders payload (spec ': rest)
  where
  cronJobsFor _ =
    declaredCronJob (scheduleDeclaration (Proxy @spec)) (buildCron @payload @(ScheduleName spec))
      : cronJobsFor (Proxy @rest)

-- | A builder for every schedule the registry gives a payload type's queue.
type QueueCron m payload = CronBuilders payload (SchedulesFor payload (RegistryOf m))

-- | The schedules the registry gives a payload type's queue, with their builders.
queueCronJobs :: forall payload m. (QueueCron m payload) => [CronJob payload]
queueCronJobs = cronJobsFor (Proxy @(SchedulesFor payload (RegistryOf m)))

-- | A declared schedule with its builder.
declaredCronJob :: CronDeclaration -> (TickKind -> UTCTime -> JobWrite payload) -> CronJob payload
declaredCronJob decl build =
  CronJob
    { name = declaredName decl
    , cronExpression = declaredExpression decl
    , overlap = declaredOverlap decl
    , backfill = maybe NoBackfill (Backfill . fromIntegral) (declaredBackfillSeconds decl)
    , timezone = declaredTimezone decl
    , initiallyEnabled = declaredEnabled decl
    , builder = build
    }

-- | Check that each schedule's expression parses and its timezone is known.
validateCronJobs :: [CronJob payload] -> Either Text ()
validateCronJobs = traverse_ check
  where
    check cron = do
      unless (isRight (parseCronSchedule (cronExpression cron))) $
        Left ("Cron schedule " <> name cron <> " has an invalid expression: " <> cronExpression cron)
      unless (all (isJust . resolveTZ) (timezone cron)) $
        Left ("Cron schedule " <> name cron <> " has an unknown timezone: " <> T.concat (toList (timezone cron)))

-- | A cron schedule at runtime. The registry declares it and a 'CronBuilder' builds its
-- jobs. 'cronJob' and 'cronJobInTimezone' build one directly for tests.
data CronJob payload = CronJob
  { name :: Text
  -- ^ Name for logs and dedup keys, unique in the registry.
  , cronExpression :: Text
  -- ^ The cron expression the schedule row stores.
  , overlap :: OverlapPolicy
  -- ^ How to handle overlapping ticks.
  , backfill :: BackfillPolicy
  -- ^ How to replay missed ticks, at startup and mid-flight. Default: 'NoBackfill'.
  , timezone :: Maybe Text
  -- ^ IANA tz name (e.g. @\"America\/New_York\"@). 'Nothing' means UTC.
  -- The @override_timezone@ DB column wins if set.
  , initiallyEnabled :: Bool
  -- ^ Default: 'True'. 'False' registers the schedule disabled.
  , builder :: TickKind -> UTCTime -> JobWrite payload
  -- ^ Build a job for the given tick time and 'TickKind'.
  }
  deriving stock (Generic)

-- | Build a 'CronJob' evaluated in UTC. A bad expression returns @Left@.
-- 'cronJobInTimezone' is the local-time form. Set 'backfill' and 'initiallyEnabled' by
-- record update.
--
-- @
-- cronJob "nightly-report" "0 3 * * *" SkipOverlap
--   (\\_kind _tick -> defaultJob (GenerateReport "nightly"))
-- @
cronJob
  :: Text
  -- ^ Schedule name (used in dedup keys and logging)
  -> Text
  -- ^ Cron expression (5-field: minute hour day-of-month month day-of-week)
  -> OverlapPolicy
  -- ^ Overlap policy
  -> (TickKind -> UTCTime -> JobWrite payload)
  -- ^ Job builder. Receives the tick kind and the tick time.
  -> Either String (CronJob payload)
cronJob cronName expr overlapPolicy build =
  CronJob
    { name = cronName
    , cronExpression = expr
    , overlap = overlapPolicy
    , backfill = NoBackfill
    , timezone = Nothing
    , initiallyEnabled = True
    , builder = build
    }
    <$ parseCronSchedule expr

-- | Like 'cronJob' but evaluated in a specific timezone. The tz name is
-- validated eagerly against the bundled @tzdata@ database.
cronJobInTimezone
  :: Text
  -- ^ Schedule name
  -> Text
  -- ^ IANA tz name (e.g. @\"America\/New_York\"@)
  -> Text
  -- ^ Cron expression (5-field)
  -> OverlapPolicy
  -- ^ Overlap policy
  -> (TickKind -> UTCTime -> JobWrite payload)
  -- ^ Job builder
  -> Either String (CronJob payload)
cronJobInTimezone cronName tzName expr overlapPolicy build =
  case resolveTZ tzName of
    Nothing -> Left $ "Unknown timezone: " <> T.unpack tzName
    Just _ -> fmap (\job -> job {timezone = Just tzName}) (cronJob cronName expr overlapPolicy build)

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
