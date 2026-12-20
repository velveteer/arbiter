{-# LANGUAGE TypeData #-}
{-# LANGUAGE TypeFamilies #-}
{-# LANGUAGE UndecidableInstances #-}
{-# LANGUAGE UndecidableSuperClasses #-}

-- | The type-level registry and the lookups over it. The lookups resolve a payload's
-- queue name, handler result type and cron schedules at compile time. Queue names,
-- payload types and cron schedule names must be unique. 'SpecForPayload' checks the
-- entry it resolves against the whole registry. 'AllQueuesUnique' checks the registry
-- up front.
module Arbiter.Core.QueueRegistry
  ( -- * Registry type
    JobPayloadRegistry
  , QueueSpec (..)
  , Queue

    -- * Cron schedules
  , CronSpec (..)
  , OverlapPolicy (..)

    -- * Registry lookups
  , TableForPayload
  , ResultFor
  , SpecForPayload
  , SpecName
  , SpecPayload
  , SpecResult
  , SpecSchedules
  , SchedulesFor
  , ScheduleName
  , Resolved

    -- * Registry validation
  , AllQueuesUnique

    -- * Runtime utilities
  , RegistryTables (..)
  , KnownSchedules (..)
  , KnownSchedule (..)
  , CronDeclaration (..)
  ) where

import Cronic (IsValidCron, ValidCron)
import Data.Kind (Constraint, Type)
import Data.Proxy (Proxy (..))
import Data.Text (Text)
import Data.Text qualified as T
import Data.Type.Bool (If)
import GHC.TypeLits (ErrorMessage (..), KnownNat, KnownSymbol, Nat, Symbol, TypeError, natVal, symbolVal)

import Arbiter.Core.Cron.Spec (CronDeclaration (..), OverlapPolicy (..))
import Arbiter.Core.Job.Kind (HasKind (..))

-- | A queue's table name, payload type and handler result type, with any cron schedules
-- it fires. @type data@ constructors. They take no promotion tick.
type data QueueSpec
  = -- | A queue whose handlers store a result of the given type.
    QueueWithResult Symbol Type Type
  | -- | A queue with cron schedules. A worker for the queue fires them, and each one
    -- needs a @CronBuilder@ instance for the payload type and the schedule name.
    WithCron QueueSpec [CronSpec]

-- | A queue whose handlers store no result. A module with its own @Queue@ type
-- needs @import Arbiter.Core hiding (Queue)@ or a qualified import.
type Queue (table :: Symbol) (payload :: Type) = QueueWithResult table payload ()

-- | A cron schedule. Schedule names are unique in the registry.
--
-- @
-- type AppRegistry =
--   '[ Queue "reports" ReportPayload
--        `WithCron` '[ Schedule "nightly-report" "0 3 * * *" SkipOverlap
--                    , Schedule "weekly-digest" "0 7 * * 1" AllowOverlap `InTimezone` "America/Chicago"
--                    ]
--    ]
-- @
type data CronSpec
  = -- | A schedule's name, five-field expression and overlap policy. It runs in UTC,
    -- replays no missed tick, and its first deploy creates it enabled.
    Schedule Symbol Symbol OverlapPolicy
  | -- | Evaluate a schedule in an IANA timezone, such as @\"America\/New_York\"@.
    InTimezone CronSpec Symbol
  | -- | Replay the ticks a schedule missed in the given number of seconds, at startup
    -- and mid-flight. A 'SkipOverlap' schedule replays only the earliest one.
    BackfillSeconds CronSpec Nat
  | -- | Create the schedule's row disabled. An existing row keeps its enabled state.
    StartDisabled CronSpec

-- | A type-level registry mapping table names to payload and result types.
--
-- Example:
--
-- @
-- type MyAppRegistry =
--   '[ Queue "email_jobs" EmailPayload
--    , QueueWithResult "image_jobs" ImagePayload Score
--    ]
-- @
type JobPayloadRegistry = [QueueSpec]

-- | A queue's table name.
type family SpecName (spec :: QueueSpec) :: Symbol where
  SpecName (QueueWithResult table _ _) = table
  SpecName (WithCron spec _) = SpecName spec

-- | A queue's payload type.
type family SpecPayload (spec :: QueueSpec) :: Type where
  SpecPayload (QueueWithResult _ payload _) = payload
  SpecPayload (WithCron spec _) = SpecPayload spec

-- | A queue's result type. A 'Queue' entry produces @()@.
type family SpecResult (spec :: QueueSpec) :: Type where
  SpecResult (QueueWithResult _ _ result) = result
  SpecResult (WithCron spec _) = SpecResult spec

-- | A queue's cron schedules.
type family SpecSchedules (spec :: QueueSpec) :: [CronSpec] where
  SpecSchedules (QueueWithResult _ _ _) = '[]
  SpecSchedules (WithCron spec schedules) = AppendSchedules (SpecSchedules spec) schedules

-- | Schedule list concatenation.
type family AppendSchedules (xs :: [CronSpec]) (ys :: [CronSpec]) :: [CronSpec] where
  AppendSchedules '[] ys = ys
  AppendSchedules (x ': xs) ys = x ': AppendSchedules xs ys

-- | A schedule's name.
type family ScheduleName (spec :: CronSpec) :: Symbol where
  ScheduleName (Schedule name _ _) = name
  ScheduleName (InTimezone spec _) = ScheduleName spec
  ScheduleName (BackfillSeconds spec _) = ScheduleName spec
  ScheduleName (StartDisabled spec) = ScheduleName spec

-- | Look up a payload type's registry entry.
type family SpecForPayload (payload :: Type) (registry :: JobPayloadRegistry) :: QueueSpec where
  SpecForPayload payload registry =
    Inferred (TypeError AmbiguousPayloadMsg) payload (MatchIn payload '[] registry)

-- | @spec@ once GHC knows @payload@. While @payload@ is an unsolved type variable the
-- equations can't be chosen, and GHC reports @err@ in place of the lookup's internals.
type family Inferred (err :: Type) (payload :: Type) (spec :: QueueSpec) :: QueueSpec where
  Inferred _ Unresolved _ = QueueWithResult "" Unresolved ()
  Inferred _ _ spec = spec

-- | Holds once GHC knows @registry@. While @registry@ is stuck, GHC reports @err@ in
-- place of the registry lookup's internals.
type Resolved (err :: Bool) (registry :: JobPayloadRegistry) = IsResolved (ResolvedFlag err registry)

-- | @'True@ once GHC knows @registry@. While @registry@ is stuck, the equations can't be
-- chosen.
type family ResolvedFlag (err :: Bool) (registry :: JobPayloadRegistry) :: Bool where
  ResolvedFlag _ '[QueueWithResult "" Unresolved ()] = 'False
  ResolvedFlag _ _ = 'True

-- | Holds for every registry GHC knows. GHC 9.10 treats a stuck constraint family in a
-- given as a possible equality. A class constraint is not one.
class IsResolved (resolved :: Bool)

instance IsResolved 'True

-- | A type no user code names. Matching against it keeps 'Inferred' and 'ResolvedFlag'
-- stuck while their argument is.
data Unresolved

type AmbiguousPayloadMsg =
  'Text "Can't tell which queue this call targets."
    ':$$: 'Text "Name its payload type with a type application, such as @EmailPayload."

-- | Walk to the entry for @payload@. Carries the entries already passed over
-- and compares the match with all other entries.
type family
  MatchIn (payload :: Type) (seen :: JobPayloadRegistry) (rest :: JobPayloadRegistry)
    :: QueueSpec
  where
  MatchIn payload seen (spec ': rest) = MatchStep payload seen spec (SpecPayload spec) rest
  MatchIn payload _ '[] = PayloadNotRegistered payload

-- | 'MatchIn' at one entry: the entry when its payload type is @payload@, else the walk on.
type family
  MatchStep
    (payload :: Type)
    (seen :: JobPayloadRegistry)
    (spec :: QueueSpec)
    (entryPayload :: Type)
    (rest :: JobPayloadRegistry)
    :: QueueSpec
  where
  MatchStep payload seen spec payload rest = OnlyMatch payload spec (AppendSpecs seen rest)
  MatchStep payload seen spec _ rest = MatchIn payload (spec ': seen) rest

-- | Registry concatenation.
type family
  AppendSpecs (xs :: JobPayloadRegistry) (ys :: JobPayloadRegistry)
    :: JobPayloadRegistry
  where
  AppendSpecs '[] ys = ys
  AppendSpecs (x ': xs) ys = x ': AppendSpecs xs ys

-- | The match, unless another entry reuses its payload type or table name.
type family
  OnlyMatch (payload :: Type) (spec :: QueueSpec) (others :: JobPayloadRegistry)
    :: QueueSpec
  where
  OnlyMatch _ spec '[] = spec
  OnlyMatch payload spec (other ': rest) =
    OnlyMatchStep payload spec (SpecPayload other) (SpecName spec) (SpecName other) rest

-- | 'OnlyMatch' at one other entry, given its payload type and both table names.
type family
  OnlyMatchStep
    (payload :: Type)
    (spec :: QueueSpec)
    (otherPayload :: Type)
    (table :: Symbol)
    (otherTable :: Symbol)
    (rest :: JobPayloadRegistry)
    :: QueueSpec
  where
  OnlyMatchStep payload _ payload _ _ _ = TypeError (DuplicatePayloadMsg payload)
  OnlyMatchStep _ _ _ table table _ = TypeError (DuplicateTableMsg table)
  OnlyMatchStep payload spec _ _ _ rest = OnlyMatch payload spec rest

type DuplicatePayloadMsg (payload :: Type) =
  'Text "Duplicate payload type in registry: " ':<>: 'ShowType payload

type DuplicateTableMsg (table :: Symbol) =
  'Text "Duplicate table name in registry: " ':<>: 'ShowType table

type family PayloadNotRegistered (payload :: Type) :: QueueSpec where
  PayloadNotRegistered payload =
    TypeError
      ( 'Text "Payload type "
          ':<>: 'ShowType payload
          ':<>: 'Text " not found in registry"
          ':$$: 'Text "Add a Queue entry, or QueueWithResult to store a result."
      )

-- | Look up the table name for a payload type. Compile-time error if not registered.
type family TableForPayload (payload :: Type) (registry :: JobPayloadRegistry) :: Symbol where
  TableForPayload payload registry = SpecName (SpecForPayload payload registry)

-- | The result type a queue's handlers produce.
type family ResultFor (payload :: Type) (registry :: JobPayloadRegistry) :: Type where
  ResultFor payload registry = SpecResult (SpecForPayload payload registry)

-- | The cron schedules of a payload type's queue.
type family SchedulesFor (payload :: Type) (registry :: JobPayloadRegistry) :: [CronSpec] where
  SchedulesFor payload registry = SpecSchedules (SpecForPayload payload registry)

-- | Compile-time check that no two entries share a queue name or a payload type, and
-- no two schedules share a name.
type family AllQueuesUnique (registry :: JobPayloadRegistry) :: Constraint where
  AllQueuesUnique '[] = ()
  AllQueuesUnique (spec ': rest) =
    ( NotInTables (SpecName spec) rest
    , NotInPayloads (SpecPayload spec) rest
    , SchedulesNotIn (ScheduleNames (SpecSchedules spec)) (RegistryScheduleNames rest)
    , AllQueuesUnique rest
    )

-- | Check that a table name doesn't appear in the rest of the registry.
type family NotInTables (table :: Symbol) (registry :: JobPayloadRegistry) :: Constraint where
  NotInTables _ '[] = ()
  NotInTables table (spec ': rest) = (DistinctTable table (SpecName spec), NotInTables table rest)

-- | Check that two table names differ.
type family DistinctTable (table :: Symbol) (other :: Symbol) :: Constraint where
  DistinctTable table table = TypeError (DuplicateTableMsg table)
  DistinctTable _ _ = ()

-- | Check that a payload type doesn't appear in the rest of the registry.
type family NotInPayloads (payload :: Type) (registry :: JobPayloadRegistry) :: Constraint where
  NotInPayloads _ '[] = ()
  NotInPayloads payload (spec ': rest) = (DistinctPayload payload (SpecPayload spec), NotInPayloads payload rest)

-- | Check that two payload types differ.
type family DistinctPayload (payload :: Type) (other :: Type) :: Constraint where
  DistinctPayload payload payload = TypeError (DuplicatePayloadMsg payload)
  DistinctPayload _ _ = ()

-- | The names of a list of schedules.
type family ScheduleNames (schedules :: [CronSpec]) :: [Symbol] where
  ScheduleNames '[] = '[]
  ScheduleNames (spec ': rest) = ScheduleName spec ': ScheduleNames rest

-- | The schedule names of every queue in a registry.
type family RegistryScheduleNames (registry :: JobPayloadRegistry) :: [Symbol] where
  RegistryScheduleNames '[] = '[]
  RegistryScheduleNames (spec ': rest) = AppendNames (ScheduleNames (SpecSchedules spec)) (RegistryScheduleNames rest)

-- | Name list concatenation.
type family AppendNames (xs :: [Symbol]) (ys :: [Symbol]) :: [Symbol] where
  AppendNames '[] ys = ys
  AppendNames (x ': xs) ys = x ': AppendNames xs ys

-- | Check that each name appears once in @names@ and not in @others@.
type family SchedulesNotIn (names :: [Symbol]) (others :: [Symbol]) :: Constraint where
  SchedulesNotIn '[] _ = ()
  SchedulesNotIn (name ': names) others =
    (NotInNames name names, NotInNames name others, SchedulesNotIn names others)

-- | @schedules@, or a type error when one of their names repeats or appears in @others@.
type family CheckedSchedules (schedules :: [CronSpec]) (others :: [Symbol]) :: [CronSpec] where
  CheckedSchedules schedules others = Checked (RepeatedName (ScheduleNames schedules) others) schedules

-- | The first name that repeats in @names@ or appears in @others@.
type family RepeatedName (names :: [Symbol]) (others :: [Symbol]) :: Maybe Symbol where
  RepeatedName '[] _ = 'Nothing
  RepeatedName (name ': names) others = OrElse (Elem name (AppendNames names others)) name (RepeatedName names others)

-- | Whether a name is in a list.
type family Elem (name :: Symbol) (names :: [Symbol]) :: Bool where
  Elem _ '[] = 'False
  Elem name (name ': _) = 'True
  Elem name (_ ': rest) = Elem name rest

-- | @'Just name@ when the flag is set, else the fallback.
type family OrElse (found :: Bool) (name :: Symbol) (fallback :: Maybe Symbol) :: Maybe Symbol where
  OrElse 'True name _ = 'Just name
  OrElse 'False _ fallback = fallback

-- | The schedules, or a type error naming the repeated one.
type family Checked (repeated :: Maybe Symbol) (schedules :: [CronSpec]) :: [CronSpec] where
  Checked 'Nothing schedules = schedules
  Checked ('Just name) _ = TypeError (DuplicateScheduleMsg name)

type DuplicateScheduleMsg (name :: Symbol) =
  'Text "Duplicate cron schedule name in registry: " ':<>: 'ShowType name

-- | Check that a schedule name doesn't appear in a name list.
type family NotInNames (name :: Symbol) (names :: [Symbol]) :: Constraint where
  NotInNames _ '[] = ()
  NotInNames name (name ': _) = TypeError (DuplicateScheduleMsg name)
  NotInNames name (_ ': rest) = NotInNames name rest

-- | A type-level registry's queue names and labels, read at runtime.
class (AllQueuesUnique registry) => RegistryTables (registry :: JobPayloadRegistry) where
  -- | Every queue's table name, in registry order.
  registryTableNames :: Proxy registry -> [Text]

  -- | Each queue with the labels its payload declares.
  registryQueueKinds :: Proxy registry -> [(Text, [Text])]

  -- | Every cron schedule with its queue's table name, in registry order.
  registryCronSchedules :: Proxy registry -> [(Text, CronDeclaration)]

instance RegistryTables '[] where
  registryTableNames _ = []
  registryQueueKinds _ = []
  registryCronSchedules _ = []

instance
  ( HasKind (SpecPayload spec)
  , KnownSchedules (CheckedSchedules (SpecSchedules spec) (RegistryScheduleNames rest))
  , KnownSymbol (SpecName spec)
  , NotInPayloads (SpecPayload spec) rest
  , NotInTables (SpecName spec) rest
  , RegistryTables rest
  , SchedulesNotIn (ScheduleNames (SpecSchedules spec)) (RegistryScheduleNames rest)
  )
  => RegistryTables (spec ': rest)
  where
  registryTableNames _ = table : registryTableNames (Proxy @rest)
    where
      table = T.pack (symbolVal (Proxy @(SpecName spec)))
  registryQueueKinds _ =
    (T.pack (symbolVal (Proxy @(SpecName spec))), kindsFor @(SpecPayload spec))
      : registryQueueKinds (Proxy @rest)
  registryCronSchedules _ =
    map (table,) (scheduleDeclarations (Proxy @(CheckedSchedules (SpecSchedules spec) (RegistryScheduleNames rest))))
      <> registryCronSchedules (Proxy @rest)
    where
      table = T.pack (symbolVal (Proxy @(SpecName spec)))

-- | A list of schedules, read at runtime.
class KnownSchedules (schedules :: [CronSpec]) where
  -- | Each schedule's declaration, in list order.
  scheduleDeclarations :: Proxy schedules -> [CronDeclaration]

instance KnownSchedules '[] where
  scheduleDeclarations _ = []

instance (KnownSchedule spec, KnownSchedules rest) => KnownSchedules (spec ': rest) where
  scheduleDeclarations _ = scheduleDeclaration (Proxy @spec) : scheduleDeclarations (Proxy @rest)

-- | A schedule, read at runtime.
class KnownSchedule (spec :: CronSpec) where
  -- | The schedule's declaration.
  scheduleDeclaration :: Proxy spec -> CronDeclaration

instance
  (CheckedExpression expression, KnownOverlap overlap, KnownSymbol expression, KnownSymbol name)
  => KnownSchedule (Schedule name expression overlap)
  where
  scheduleDeclaration _ =
    CronDeclaration
      { declaredName = T.pack (symbolVal (Proxy @name))
      , declaredExpression = T.pack (symbolVal (Proxy @expression))
      , declaredOverlap = overlapVal (Proxy @overlap)
      , declaredTimezone = Nothing
      , declaredBackfillSeconds = Nothing
      , declaredEnabled = True
      }

instance (KnownSchedule spec, KnownSymbol zone) => KnownSchedule (InTimezone spec zone) where
  scheduleDeclaration _ =
    (scheduleDeclaration (Proxy @spec)) {declaredTimezone = Just (T.pack (symbolVal (Proxy @zone)))}

instance (KnownNat seconds, KnownSchedule spec) => KnownSchedule (BackfillSeconds spec seconds) where
  scheduleDeclaration _ =
    (scheduleDeclaration (Proxy @spec)) {declaredBackfillSeconds = Just (fromInteger (natVal (Proxy @seconds)))}

instance (KnownSchedule spec) => KnownSchedule (StartDisabled spec) where
  scheduleDeclaration _ = (scheduleDeclaration (Proxy @spec)) {declaredEnabled = False}

-- | Nothing for a valid cron expression, or cronic's type error naming the fault.
type family CheckedExpression (expression :: Symbol) :: Constraint where
  CheckedExpression expression = If (IsValidCron expression) (() :: Constraint) (ValidCron expression)

class KnownOverlap (overlap :: OverlapPolicy) where
  overlapVal :: Proxy overlap -> OverlapPolicy

instance KnownOverlap 'SkipOverlap where
  overlapVal _ = SkipOverlap

instance KnownOverlap 'AllowOverlap where
  overlapVal _ = AllowOverlap
