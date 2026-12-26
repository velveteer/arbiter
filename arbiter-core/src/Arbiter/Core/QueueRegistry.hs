{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE RequiredTypeArguments #-}
{-# LANGUAGE TypeData #-}
{-# LANGUAGE TypeFamilies #-}
{-# LANGUAGE UndecidableInstances #-}
{-# LANGUAGE UndecidableSuperClasses #-}

-- | The type-level registry and the lookups over it. The lookups resolve a payload's
-- queue name and handler result type at compile time. Queue names and payload types
-- must be unique. 'SpecForPayload' checks the entry it resolves against the whole
-- registry. 'AllQueuesUnique' checks the registry up front.
module Arbiter.Core.QueueRegistry
  ( -- * Registry type
    JobPayloadRegistry (..)
  , QueueSpec (..)
  , Queue

    -- * Registry lookups
  , RegistrySchema
  , RegistryQueues
  , TableForPayload
  , ResultFor
  , SpecForPayload
  , SpecName
  , SpecPayload
  , SpecResult
  , Resolved

    -- * Registry validation
  , AllQueuesUnique

    -- * Runtime utilities
  , RegistryTables
  , registrySchema
  , registryTableNames
  , registryPayloads
  , registryQueueKinds
  ) where

import Data.Kind (Constraint, Type)
import Data.Proxy (Proxy (..))
import Data.Text (Text)
import Data.Text qualified as T
import GHC.TypeLits (ErrorMessage (..), KnownSymbol, Symbol, TypeError, symbolVal)

import Arbiter.Core.QueuePayload (QueuePayload, kindsFor)

-- | A queue's table name, payload type, and handler result type. A @type data@
-- constructor. It takes no promotion tick.
type data QueueSpec = QueueWithResult Symbol Type Type

-- | A queue whose handlers store no result. A module with its own @Queue@ type
-- needs @import Arbiter.Core hiding (Queue)@ or a qualified import.
type Queue (table :: Symbol) (payload :: Type) = QueueWithResult table payload ()

-- | A type-level registry: the schema of the arbiter tables and the queues in it.
--
-- Example:
--
-- @
-- type MyAppRegistry =
--   Registry "arbiter"
--     '[ Queue "email_jobs" EmailPayload
--      , QueueWithResult "image_jobs" ImagePayload Score
--      ]
-- @
type data JobPayloadRegistry = Registry Symbol [QueueSpec]

-- | A registry's schema name.
type family RegistrySchema (registry :: JobPayloadRegistry) :: Symbol where
  RegistrySchema (Registry schema _) = schema

-- | A registry's queues.
type family RegistryQueues (registry :: JobPayloadRegistry) :: [QueueSpec] where
  RegistryQueues (Registry _ queues) = queues

-- | A queue's table name.
type family SpecName (spec :: QueueSpec) :: Symbol where
  SpecName (QueueWithResult table _ _) = table

-- | A queue's payload type.
type family SpecPayload (spec :: QueueSpec) :: Type where
  SpecPayload (QueueWithResult _ payload _) = payload

-- | A queue's result type. A 'Queue' entry produces @()@.
type family SpecResult (spec :: QueueSpec) :: Type where
  SpecResult (QueueWithResult _ _ result) = result

-- | Look up a payload type's registry entry.
type family SpecForPayload (payload :: Type) (registry :: JobPayloadRegistry) :: QueueSpec where
  SpecForPayload payload registry =
    Inferred (TypeError AmbiguousPayloadMsg) payload (MatchIn payload '[] (RegistryQueues registry))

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
  ResolvedFlag _ (Registry _ '[QueueWithResult "" Unresolved ()]) = 'False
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
  MatchIn (payload :: Type) (seen :: [QueueSpec]) (rest :: [QueueSpec])
    :: QueueSpec
  where
  MatchIn payload seen (QueueWithResult table payload result ': rest) =
    OnlyMatch payload (QueueWithResult table payload result) (AppendSpecs seen rest)
  MatchIn payload seen (spec ': rest) = MatchIn payload (spec ': seen) rest
  MatchIn payload _ '[] = PayloadNotRegistered payload

-- | Queue list concatenation.
type family
  AppendSpecs (xs :: [QueueSpec]) (ys :: [QueueSpec])
    :: [QueueSpec]
  where
  AppendSpecs '[] ys = ys
  AppendSpecs (x ': xs) ys = x ': AppendSpecs xs ys

-- | The match, unless another entry reuses its payload type or table name.
type family
  OnlyMatch (payload :: Type) (spec :: QueueSpec) (others :: [QueueSpec])
    :: QueueSpec
  where
  OnlyMatch _ spec '[] = spec
  OnlyMatch payload _ (QueueWithResult _ payload _ ': _) = TypeError (DuplicatePayloadMsg payload)
  OnlyMatch _ (QueueWithResult table _ _) (QueueWithResult table _ _ ': _) =
    TypeError (DuplicateTableMsg table)
  OnlyMatch payload spec (_ ': rest) = OnlyMatch payload spec rest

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

-- | Compile-time check that no two entries share a queue name or a payload type.
type AllQueuesUnique (registry :: JobPayloadRegistry) = UniqueQueues (RegistryQueues registry)

type family UniqueQueues (queues :: [QueueSpec]) :: Constraint where
  UniqueQueues '[] = ()
  UniqueQueues (spec ': rest) =
    ( NotInTables (SpecName spec) rest
    , NotInPayloads (SpecPayload spec) rest
    , UniqueQueues rest
    )

-- | Check that a table name doesn't appear in the other queues.
type family NotInTables (table :: Symbol) (queues :: [QueueSpec]) :: Constraint where
  NotInTables _ '[] = ()
  NotInTables table (QueueWithResult table _ _ ': _) = TypeError (DuplicateTableMsg table)
  NotInTables table (_ ': rest) = NotInTables table rest

-- | Check that a payload type doesn't appear in the other queues.
type family NotInPayloads (payload :: Type) (queues :: [QueueSpec]) :: Constraint where
  NotInPayloads _ '[] = ()
  NotInPayloads payload (QueueWithResult _ payload _ ': _) = TypeError (DuplicatePayloadMsg payload)
  NotInPayloads payload (_ ': rest) = NotInPayloads payload rest

-- | A registry whose schema, queue names and payload types can be read at runtime.
class
  (AllQueuesUnique registry, KnownSymbol (RegistrySchema registry), QueueTables (RegistryQueues registry)) =>
  RegistryTables (registry :: JobPayloadRegistry)

instance
  (AllQueuesUnique registry, KnownSymbol (RegistrySchema registry), QueueTables (RegistryQueues registry))
  => RegistryTables registry

class QueueTables (queues :: [QueueSpec]) where
  tableNames :: [Text]
  payloads :: (forall (payload :: Type) -> (QueuePayload payload) => a) -> [(Text, a)]

instance QueueTables '[] where
  tableNames = []
  payloads _ = []

instance
  ( KnownSymbol (SpecName spec)
  , QueuePayload (SpecPayload spec)
  , QueueTables rest
  )
  => QueueTables (spec ': rest)
  where
  tableNames = T.pack (symbolVal (Proxy @(SpecName spec))) : tableNames @rest
  payloads readPayload =
    (T.pack (symbolVal (Proxy @(SpecName spec))), readPayload (SpecPayload spec))
      : payloads @rest readPayload

-- | The registry's schema name.
registrySchema :: forall registry -> (KnownSymbol (RegistrySchema registry)) => Text
registrySchema registry = T.pack (symbolVal (Proxy @(RegistrySchema registry)))

-- | Every queue's table name, in registry order.
registryTableNames :: forall registry -> (RegistryTables registry) => [Text]
registryTableNames registry = tableNames @(RegistryQueues registry)

-- | Each queue with a value read from its payload type, in registry order.
registryPayloads
  :: forall registry
  ->(RegistryTables registry)
  => (forall (payload :: Type) -> (QueuePayload payload) => a)
  -> [(Text, a)]
registryPayloads registry readPayload = payloads @(RegistryQueues registry) readPayload

-- | Each queue with the labels its payload declares.
registryQueueKinds :: forall registry -> (RegistryTables registry) => [(Text, [Text])]
registryQueueKinds registry = registryPayloads registry kindsFor
