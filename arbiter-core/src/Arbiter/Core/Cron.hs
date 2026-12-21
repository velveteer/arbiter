{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE DefaultSignatures #-}
{-# LANGUAGE RequiredTypeArguments #-}
{-# LANGUAGE TypeFamilies #-}
{-# LANGUAGE UndecidableInstances #-}

-- | Cron schedules. A payload type declares its queue's schedules with a 'HasCron'
-- instance. Migrations write the schedule rows, and a worker for the queue runs them.
--
-- @
-- instance HasCron ReportPayload where
--   cronSchedules =
--     [ schedule "nightly-report" "0 3 * * *" (\_kind tick -> defaultJob (GenerateReport tick))
--     , schedule "market-open" "30 9 * * 1-5" (\_kind tick -> defaultJob (OpeningBell tick))
--         & setTimezone America__New_York
--     ]
-- @
module Arbiter.Core.Cron
  ( -- * Schedules
    HasCron (..)
  , Cron
  , cronDeclaration
  , cronBuilder
  , schedule
  , CronExpression
  , TickKind (..)

    -- * Settings
  , setOverlap
  , setTimezone
  , setBackfill
  , startDisabled
  , OverlapPolicy (..)

    -- * Registry
  , RegistryCronSchedules (..)
  , CronDeclaration (..)
  ) where

import Cronic (IsValidCron, ValidCron)
import Data.Kind (Constraint)
import Data.Proxy (Proxy (..))
import Data.Text (Text)
import Data.Text qualified as T
import Data.Text.Encoding (decodeUtf8With)
import Data.Text.Encoding.Error (lenientDecode)
import Data.Time (NominalDiffTime, UTCTime)
import Data.Time.Zones.All (TZLabel, toTZName)
import Data.Type.Bool (If)
import GHC.Generics (Generic)
import GHC.TypeError (ErrorMessage (..), Unsatisfiable, unsatisfiable)
import GHC.TypeLits (KnownSymbol, Symbol, symbolVal)

import Arbiter.Core.Cron.Spec (CronDeclaration (..), OverlapPolicy (..))
import Arbiter.Core.Defaults (Defaults)
import Arbiter.Core.Job.Types (JobWrite)
import Arbiter.Core.QueueRegistry (JobPayloadRegistry, SpecName, SpecPayload)

-- | Whether a tick is for the current minute or a replay of a past minute.
data TickKind
  = -- | The current scheduler minute.
    OnSchedule
  | -- | A past minute, replayed at startup or in mid-flight catch-up.
    Replayed
  deriving stock (Eq, Generic, Show)

-- | A schedule and the job it inserts on each tick. Build one with 'schedule'.
data Cron payload = Cron
  { cronDeclaration :: CronDeclaration
  -- ^ The name, expression and settings. The migration writes all of them except the
  -- backfill window, which the worker reads from here.
  , cronBuilder :: TickKind -> UTCTime -> JobWrite payload
  -- ^ The job for a tick. Receives the tick kind and the tick time.
  }

-- | A schedule in UTC that skips a tick while the last job is pending or running,
-- replays no missed tick, and starts enabled. The expression is checked at compile time.
-- Under 'SkipOverlap' the scheduler replaces the job's dedup key with its own. Under
-- 'AllowOverlap' it keeps a key the builder sets.
schedule
  :: forall payload
   . Text
  -- ^ Schedule name, unique in the schema
  -> forall (expression :: Symbol)
  ->(CronExpression expression)
  => (TickKind -> UTCTime -> JobWrite payload)
  -- ^ The job for a tick
  -> Cron payload
schedule name expression build =
  Cron
    { cronDeclaration =
        CronDeclaration
          { declaredName = name
          , declaredExpression = T.pack (symbolVal (Proxy @expression))
          , declaredOverlap = SkipOverlap
          , declaredTimezone = Nothing
          , declaredBackfillSeconds = Nothing
          , declaredEnabled = True
          }
    , cronBuilder = build
    }

-- | A cron expression that cronic accepts at compile time. An invalid one is a type
-- error naming the fault. Use it to wrap 'schedule'. The wrapper's module needs
-- @RequiredTypeArguments@.
--
-- @
-- daily :: forall expression -> (CronExpression expression) => Text -> Cron ReportPayload
-- daily expression name = schedule name expression (\_kind tick -> defaultJob (Report tick))
-- @
type family CronExpression (expression :: Symbol) :: Constraint where
  CronExpression expression =
    (If (IsValidCron expression) (() :: Constraint) (ValidCron expression), KnownSymbol expression)

-- | Set the overlap policy.
setOverlap :: OverlapPolicy -> Cron payload -> Cron payload
setOverlap overlap = declare (\decl -> decl {declaredOverlap = overlap})

-- | Run the schedule in an IANA time zone, such as 'America__Chicago'.
setTimezone :: TZLabel -> Cron payload -> Cron payload
setTimezone zone = declare (\decl -> decl {declaredTimezone = Just (decodeUtf8With lenientDecode (toTZName zone))})

-- | Replay the ticks missed in this window, after downtime. Rounded up to whole seconds.
setBackfill :: NominalDiffTime -> Cron payload -> Cron payload
setBackfill window = declare (\decl -> decl {declaredBackfillSeconds = Just (ceiling (max 0 window))})

-- | Create the schedule's row disabled. An existing row keeps its enabled state.
startDisabled :: Cron payload -> Cron payload
startDisabled = declare (\decl -> decl {declaredEnabled = False})

declare :: (CronDeclaration -> CronDeclaration) -> Cron payload -> Cron payload
declare change cron = cron {cronDeclaration = change (cronDeclaration cron)}

-- | A payload type's cron schedules. Every registry payload needs an instance. Write
-- it in the payload type's module, or derive one with no schedules through
-- 'Arbiter.Core.Defaults.Defaults'.
class HasCron payload where
  -- | The schedules a worker for the payload's queue runs.
  cronSchedules :: [Cron payload]
  default cronSchedules
    :: (Unsatisfiable ('Text "Write cronSchedules or derive HasCron through Defaults")) => [Cron payload]
  cronSchedules = unsatisfiable

instance HasCron (Defaults payload) where
  cronSchedules = []

-- | Every cron schedule a registry's payloads declare, with its queue.
class RegistryCronSchedules (registry :: JobPayloadRegistry) where
  -- | Each schedule's queue and declaration, in registry order.
  registryCronSchedules :: [(Text, CronDeclaration)]

instance RegistryCronSchedules '[] where
  registryCronSchedules = []

instance
  (HasCron (SpecPayload spec), KnownSymbol (SpecName spec), RegistryCronSchedules rest)
  => RegistryCronSchedules (spec ': rest)
  where
  registryCronSchedules =
    [(T.pack (symbolVal (Proxy @(SpecName spec))), cronDeclaration cron) | cron <- cronSchedules @(SpecPayload spec)]
      <> registryCronSchedules @rest
