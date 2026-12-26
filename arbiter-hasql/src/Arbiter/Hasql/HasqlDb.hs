{-# LANGUAGE DeriveAnyClass #-}
{-# LANGUAGE TypeFamilies #-}

-- | The hasql database monad with a built-in 'MonadArbiter' instance:
--
-- @
-- import Arbiter.Core qualified as Arb
-- import Arbiter.Hasql qualified as ArbH
-- import Control.Monad (void)
--
-- myFunction :: ArbH.HasqlDb MyRegistry IO ()
-- myFunction = void $ Arb.insertJob (Arb.defaultJob myPayload)
-- @
module Arbiter.Hasql.HasqlDb
  ( -- * Database monad
    HasqlDb (..)
  , HasqlEnv
  , Db
  , Env (..)
  , HasqlConfig
  , PoolState (..)
  , HasPoolState (..)
  , runHasqlDb
  , inTransaction
  , inTransactionWith
  , withConn

    -- * Environment creation
  , HasqlConnect
  , toHasqlConnect
  , withoutPreparedStatements
  , acquireConnect
  , createHasqlEnv
  , createHasqlEnvWithConfig
  , createHasqlEnvWithPool
  , destroyHasqlEnv
  , withHasqlDb
  , disableListener
  , useDedicatedListener
  , setPreparedStatements

    -- * Hasql settings
  , HasqlSettings
  , hasqlSettings

    -- * Exceptions
  , HasqlConnectionError (..)
  , HasqlError (sqlState, sqlMessage)
  , orThrowHasql
  ) where

import Arbiter.Core.Backend
  ( Db (..)
  , Driver (..)
  , Env (..)
  , HasPoolState (..)
  , PoolState (..)
  , createEnvWithConfig
  , createEnvWithPool
  , destroyEnv
  , disableListener
  , runDb
  , withConn
  )
import Arbiter.Core.Backend qualified as Backend
import Arbiter.Core.Job.Schema (SchemaName)
import Arbiter.Core.MonadArbiter (MonadArbiter (..))
import Arbiter.Core.PoolConfig (PoolConfig)
import Arbiter.Core.PoolConfig qualified as PC
import Arbiter.Core.QueueRegistry (JobPayloadRegistry)
import Control.Exception (Exception, throwIO)
import Control.Monad.Catch (MonadCatch, MonadMask, MonadThrow)
import Control.Monad.IO.Class (MonadIO)
import Control.Monad.Reader (MonadReader, asks)
import Control.Monad.Trans.Class (MonadTrans (..))
import Data.Pool (Pool)
import Data.Proxy (Proxy (..))
import Hasql.Connection qualified as Hasql
import UnliftIO (MonadUnliftIO)

import Arbiter.Hasql.Compat
  ( HasqlConnect
  , HasqlSettings
  , acquireConnect
  , hasqlSettings
  , toHasqlConnect
  , withDedicatedListenConn
  , withHasqlListenConn
  , withoutPreparedStatements
  )
import Arbiter.Hasql.Connect (connectPrepares)
import Arbiter.Hasql.Error (HasqlError (..), orThrowHasql)
import Arbiter.Hasql.MonadArbiter
  ( hasqlExecuteQuery
  , hasqlExecuteQueryPrepared
  , hasqlExecuteStatement
  , hasqlRunHandlerWithConnection
  , hasqlWithDbTransaction
  )

-- | Thrown when a new hasql connection cannot be opened.
newtype HasqlConnectionError = HasqlConnectionError String
  deriving stock (Show)
  deriving anyclass (Exception)

-- | The 'Env' for 'HasqlDb'.
type HasqlEnv = Env Hasql.Connection HasqlConfig

-- | Driver settings for 'HasqlDb'.
newtype HasqlConfig = HasqlConfig
  { preparedStatements :: Bool
  -- ^ Prepare hot statements once per connection. Set with 'setPreparedStatements'. Default: 'True'.
  }

hasqlDriver :: Driver Hasql.Connection HasqlConfig
hasqlDriver = Driver {withListenConn = withHasqlListenConn, initialConfig = HasqlConfig {preparedStatements = True}}

-- | The hasql database monad.
newtype HasqlDb (registry :: JobPayloadRegistry) m a = HasqlDb
  { unHasqlDb :: Db Hasql.Connection HasqlConfig registry m a
  }
  deriving newtype
    ( Applicative
    , Functor
    , HasPoolState Hasql.Connection
    , Monad
    , MonadCatch
    , MonadFail
    , MonadIO
    , MonadMask
    , MonadReader (HasqlEnv registry)
    , MonadThrow
    , MonadUnliftIO
    )

instance MonadTrans (HasqlDb registry) where
  lift = HasqlDb . Db . lift

instance (MonadUnliftIO m) => MonadArbiter (HasqlDb registry m) where
  type RegistryOf (HasqlDb registry m) = registry
  type Handler (HasqlDb registry m) job result = Hasql.Connection -> job -> HasqlDb registry m result
  getSchema = asks schema
  executeQuery = hasqlExecuteQuery
  executeQueryPrepared query = asks (preparedStatements . driverConfig) >>= (`hasqlExecuteQueryPrepared` query)
  executeStatement = hasqlExecuteStatement
  withDbTransaction = hasqlWithDbTransaction
  runHandlerWithConnection = hasqlRunHandlerWithConnection
  getListener = asks listener

-- | Close the idle connections in the env's pool. Connections in use stay open and go
-- back to the pool. The pool stays usable.
destroyHasqlEnv :: (MonadIO m) => HasqlEnv registry -> m ()
destroyHasqlEnv = destroyEnv

-- | Run a 'HasqlDb' action in its env.
runHasqlDb :: HasqlEnv registry -> HasqlDb registry m a -> m a
runHasqlDb env = runDb env . unHasqlDb

-- | Run a 'HasqlDb' action on one connection pinned as the caller's open transaction.
-- The transaction must be @READ COMMITTED@, the PostgreSQL default.
--
-- @
-- import Arbiter.Core qualified as Arb
-- import Arbiter.Hasql qualified as ArbH
--
-- _ <- Hasql.use conn (Session.script \"BEGIN\")
-- ArbH.inTransaction \@MyRegistry conn \"arbiter\" $ do
--   Arb.insertJob (Arb.defaultJob myPayload)
-- _ <- Hasql.use conn (Session.script \"COMMIT\")
-- @
inTransaction
  :: forall registry m a
   . Hasql.Connection
  -- ^ Connection with an open transaction
  -> SchemaName
  -> HasqlDb registry m a
  -> m a
inTransaction = inTransactionWith id

-- | 'inTransaction' with adjusted settings, such as @'setPreparedStatements' False@.
inTransactionWith
  :: forall registry m a
   . (HasqlEnv registry -> HasqlEnv registry)
  -- ^ Settings adjustment
  -> Hasql.Connection
  -- ^ Connection with an open transaction
  -> SchemaName
  -> HasqlDb registry m a
  -> m a
inTransactionWith adjust conn schemaName =
  runDb (adjust (Backend.pinnedEnv hasqlDriver conn schemaName)) . unHasqlDb

-- | Create a 'HasqlEnv' with 'Arbiter.Core.PoolConfig.defaultPoolConfig'. Run worker pools
-- with 'withHasqlDb' and @Arbiter.Worker.runWorkerPoolsIn@, which size the pool.
-- While anything listens, the listener holds one pool slot. Close it with
-- 'destroyHasqlEnv'.
createHasqlEnv
  :: forall registry m
   . (MonadIO m)
  => Proxy registry
  -- ^ Type-level job payload registry
  -> HasqlConnect
  -- ^ Connection settings
  -> SchemaName
  -> m (HasqlEnv registry)
createHasqlEnv proxy connect schemaName = createHasqlEnvWithConfig proxy connect schemaName PC.defaultPoolConfig

-- | Create a 'HasqlEnv' with custom pool settings. While anything listens, the listener holds
-- one pool slot.
--
-- @
-- let config = defaultPoolConfig
--       { poolSize = 50
--       , poolIdleTimeout = 120
--       , poolStripes = Just 4
--       }
-- env <- createHasqlEnvWithConfig (Proxy \@MyRegistry) (toHasqlConnect Ffi.adapter connStr) "arbiter" config
-- @
createHasqlEnvWithConfig
  :: forall registry m
   . (MonadIO m)
  => Proxy registry
  -- ^ Type-level job payload registry
  -> HasqlConnect
  -- ^ Connection settings
  -> SchemaName
  -> PoolConfig
  -- ^ Pool configuration
  -> m (HasqlEnv registry)
createHasqlEnvWithConfig _proxy connect schemaName config =
  connectSettings connect <$> createEnvWithConfig hasqlDriver (acquireOrThrow connect) Hasql.release schemaName config

-- | Give the env a dedicated LISTEN connection that takes no pool slot.
useDedicatedListener :: (MonadIO m) => HasqlConnect -> HasqlEnv registry -> m (HasqlEnv registry)
useDedicatedListener = Backend.useDedicatedListener . withDedicatedListenConn

connectSettings :: HasqlConnect -> HasqlEnv registry -> HasqlEnv registry
connectSettings = setPreparedStatements . connectPrepares

acquireOrThrow :: HasqlConnect -> IO Hasql.Connection
acquireOrThrow connect = acquireConnect connect >>= either (throwIO . HasqlConnectionError) pure

-- | Run the body with a function that runs 'HasqlDb' actions over a new pool, then
-- close the pool's idle connections. While anything listens, the listener holds one pool
-- slot.
withHasqlDb
  :: forall registry m b
   . (MonadUnliftIO m)
  => Proxy registry
  -- ^ Type-level job payload registry
  -> HasqlConnect
  -- ^ Connection settings
  -> SchemaName
  -> PoolConfig
  -- ^ Pool configuration
  -> ((forall a. HasqlDb registry m a -> m a) -> m b)
  -> m b
withHasqlDb _proxy connect schemaName config use =
  Backend.withEnvWithConfig
    hasqlDriver
    (acquireOrThrow connect)
    Hasql.release
    schemaName
    config
    (\env -> use (runHasqlDb (connectSettings connect env)))

-- | Create a 'HasqlEnv' over a caller's own connection pool. Size it for workers with
-- @Arbiter.Worker.poolConfigForWorkers@. While anything listens, the
-- listener holds one pool slot.
createHasqlEnvWithPool
  :: forall registry m
   . (MonadIO m)
  => Proxy registry
  -- ^ Type-level job payload registry
  -> Pool Hasql.Connection
  -- ^ Caller's connection pool
  -> SchemaName
  -> m (HasqlEnv registry)
createHasqlEnvWithPool _proxy = createEnvWithPool hasqlDriver

-- | Enable or disable prepared statements on the hot path, for an env made over a
-- caller's pool or connection. Envs made from a 'HasqlConnect' take the setting from
-- 'withoutPreparedStatements'.
setPreparedStatements :: Bool -> HasqlEnv registry -> HasqlEnv registry
setPreparedStatements flag env = env {driverConfig = HasqlConfig {preparedStatements = flag}}
