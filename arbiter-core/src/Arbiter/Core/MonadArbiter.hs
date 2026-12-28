{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE RequiredTypeArguments #-}
{-# LANGUAGE TypeFamilies #-}
{-# LANGUAGE UndecidableSuperClasses #-}

-- | The database primitives every backend implements.
module Arbiter.Core.MonadArbiter
  ( MonadArbiter (..)
  , JobHandler
  , HasRegistry
  , getSchema
  , ResultOf

    -- * Instance kit
  , Query (..)
  , Piece (..)
  , mkQuery
  , Params
  , SomeParam (..)
  , ParamType (..)
  , RowCodec
  , Col (..)
  , NullCol (..)
  , runCodec
  , Stored (..)
  , storedBytes

    -- * Internal

    -- | Internal to the arbiter packages. Not covered by the PVP.
  , countOr0
  , countOr0Prepared
  , queryMaybe
  , queryAny
  , refuseNul
  ) where

import Data.Int (Int64)
import Data.Kind (Type)
import Data.Maybe (listToMaybe)
import GHC.TypeLits (ErrorMessage (..), KnownSymbol, TypeError)
import UnliftIO (MonadUnliftIO)

import Arbiter.Core.Codec
  ( Col (..)
  , NullCol (..)
  , ParamType (..)
  , Params
  , RowCodec
  , SomeParam (..)
  , refuseNul
  , runCodec
  )
import Arbiter.Core.Job.Schema (SchemaName)
import Arbiter.Core.Job.Types (JobRead)
import Arbiter.Core.Job.Types.Internal (Stored (..), storedBytes)
import Arbiter.Core.Listen (Listener)
import Arbiter.Core.QueueRegistry (JobPayloadRegistry, RegistrySchema, ResultFor, registrySchema)
import Arbiter.Core.Sql.Query (Piece (..), Query (..), mkQuery)

-- | Database abstraction for job queue operations. Each backend (postgresql-simple,
-- hasql, Orville) provides an instance that maps queries to its native driver.
--
-- The instance also names the monad's registry. The high-level API resolves the schema,
-- table names and result types from it.
class (KnownSymbol (RegistrySchema (RegistryOf m)), MonadUnliftIO m) => MonadArbiter m where
  -- | This monad's registry. The default reports an instance that omits it.
  type RegistryOf m :: JobPayloadRegistry

  type
    RegistryOf m =
      TypeError
        ( 'Text "No registry declared for "
            ':<>: 'ShowType m
            ':$$: 'Text "Its MonadArbiter instance is missing the RegistryOf definition."
            ':$$: 'Text "Add to the instance:  type RegistryOf "
            ':<>: 'ShowType m
            ':<>: 'Text " = YourRegistry"
        )

  -- | Backend-specific handler shape (for example @Connection -> job -> m result@).
  -- 'JobHandler' instantiates it at one queue's job and result types.
  type Handler m job result :: Type

  -- | Run a query and decode the result rows. The text, its parameters, and the
  -- decoder travel together in the 'Query'.
  executeQuery :: Query a -> m [a]

  -- | 'executeQuery' for a hot statement whose text is stable across calls. A
  -- backend may prepare it once per connection.
  executeQueryPrepared :: Query a -> m [a]
  executeQueryPrepared = executeQuery

  -- | Run a statement, returning the number of affected rows. The 'Query'
  -- decoder is ignored.
  executeStatement :: Query a -> m Int64

  -- | Run an action in a transaction. Nesting creates savepoints. It fails when the action
  -- caught the error of a statement that aborted the transaction. The transaction must be
  -- @READ COMMITTED@, whatever the session's default. At a stricter level, two acks that run
  -- together can both miss the other and leave their parent job suspended.
  withDbTransaction :: m a -> m a

  -- | Run an action on one connection, with no transaction of its own. Every statement in
  -- the action uses that connection. Inside a transaction, it is the transaction's
  -- connection.
  withHeldConnection :: m a -> m a

  -- | Run a job handler in the backend's handler shape.
  runHandlerWithConnection
    :: JobHandler m payload (ResultOf m payload)
    -> JobRead payload
    -> m (ResultOf m payload)

  -- | The env's shared LISTEN\/NOTIFY listener, or 'Nothing' for poll-only.
  getListener :: m (Maybe Listener)

-- | The schema name for this monad's arbiter tables.
getSchema :: forall m. (MonadArbiter m) => m SchemaName
getSchema = pure (registrySchema (RegistryOf m))

-- | A handler for @payload@'s queue. @result@ is what its registry entry declares.
type JobHandler m (payload :: Type) result = Handler m (JobRead payload) result

-- | 'MonadArbiter' with the registry named, for signatures that mention it.
type HasRegistry m (registry :: JobPayloadRegistry) =
  (MonadArbiter m, RegistryOf m ~ registry)

-- | The result type declared by @payload@'s registry entry. It is not injective.
-- A signature naming it needs another argument to determine @payload@.
type ResultOf m (payload :: Type) = ResultFor payload (RegistryOf m)

-- | Run a single-row count 'Query', returning 0 on an empty or unexpected result.
countOr0 :: (MonadArbiter m) => Query Int64 -> m Int64
countOr0 = fmap singleCount . executeQuery

-- | 'countOr0' over a prepared statement.
countOr0Prepared :: (MonadArbiter m) => Query Int64 -> m Int64
countOr0Prepared = fmap singleCount . executeQueryPrepared

-- | Run a 'Query' and keep its first row.
queryMaybe :: (MonadArbiter m) => Query a -> m (Maybe a)
queryMaybe = fmap listToMaybe . executeQuery

-- | Run a boolean 'Query'. The result is true when a row is true.
queryAny :: (MonadArbiter m) => Query Bool -> m Bool
queryAny = fmap or . executeQuery

singleCount :: [Int64] -> Int64
singleCount [count] = count
singleCount _ = 0
