{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE RequiredTypeArguments #-}

-- | The schema and table an operation runs against.
module Arbiter.Core.QueueScope
  ( QueueOperation
  , JobOperation
  , queueTable
  , onQueue
  , onSchema
  , onRegistry
  , onJob
  , onJobs
  ) where

import Data.Proxy (Proxy (..))
import Data.Text (Text)
import Data.Text qualified as T
import GHC.TypeLits (ErrorMessage (..), KnownSymbol, TypeError, symbolVal)

import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.Job.Types (JobRead, QueuePayload)
import Arbiter.Core.Job.Types qualified as Job
import Arbiter.Core.MonadArbiter (MonadArbiter (..), getSchema)
import Arbiter.Core.QueueRegistry (RegistryTables, Resolved, TableForPayload, registryTableNames)

-- | Constraints for queue operations (requires table name lookup from registry).
type QueueOperation m payload =
  ( QueuePayload payload
  , Resolved (TypeError (NotArbiterMonad m)) (RegistryOf m)
  , KnownSymbol (TableForPayload payload (RegistryOf m))
  , MonadArbiter m
  )

type NotArbiterMonad m =
  'Text "Can't run an arbiter operation in "
    ':<>: 'ShowType m
    ':<>: 'Text "."
    ':$$: 'Text "Run it in a backend's monad, through runSimpleDb, runHasqlDb, runOrvilleDb or inTransaction."

-- | Constraints for job operations (table name stored in job).
type JobOperation m payload = (MonadArbiter m, QueuePayload payload)

-- | The table name @payload@'s entry in this monad's registry declares.
queueTable :: forall payload m -> (KnownSymbol (TableForPayload payload (RegistryOf m))) => Text
queueTable payload m = T.pack $ symbolVal (Proxy @(TableForPayload payload (RegistryOf m)))

-- | Run an operation against the schema and the table @payload@'s registry entry names.
onQueue
  :: forall payload m a
   . (KnownSymbol (TableForPayload payload (RegistryOf m)), MonadArbiter m)
  => (SchemaName -> TableName -> m a)
  -> m a
onQueue operation = getSchema >>= \schemaName -> operation schemaName (queueTable payload m)

-- | Run an operation against the schema.
onSchema :: (MonadArbiter m) => (SchemaName -> m a) -> m a
onSchema = (getSchema >>=)

-- | Run an operation against the schema and every table the registry names.
onRegistry
  :: forall m a
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => (SchemaName -> [TableName] -> m a)
  -> m a
onRegistry operation = getSchema >>= \schemaName -> operation schemaName (registryTableNames (RegistryOf m))

-- | Run an operation against the schema and the table a job came from.
onJob :: (MonadArbiter m) => JobRead payload -> (SchemaName -> TableName -> m a) -> m a
onJob job operation = getSchema >>= \schemaName -> operation schemaName (Job.queueName job)

-- | 'onJob' keyed by a batch's first job, or @none@ for an empty batch.
onJobs :: (MonadArbiter m) => (item -> JobRead payload) -> a -> [item] -> (SchemaName -> TableName -> m a) -> m a
onJobs _ none [] _ = pure none
onJobs jobOf _ (item : _) operation = onJob (jobOf item) operation
