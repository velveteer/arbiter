{-# LANGUAGE RequiredTypeArguments #-}
{-# LANGUAGE TypeFamilies #-}
{-# LANGUAGE UndecidableInstances #-}

-- | The postgresql-simple database monad with a built-in 'MonadArbiter' instance:
--
-- @
-- import Arbiter.Core qualified as Arb
-- import Arbiter.Simple qualified as ArbS
-- import Control.Monad (void)
--
-- myFunction :: ArbS.SimpleDb MyRegistry IO ()
-- myFunction = void $ Arb.insertJob (Arb.defaultJob myPayload)
-- @
module Arbiter.Simple.SimpleDb
  ( -- * Database monad
    SimpleDb (..)
  , SimpleEnv
  , Db
  , Env (..)
  , PoolState (..)
  , HasPoolState (..)
  , runSimpleDb
  , inTransaction
  , withConn

    -- * Environment creation
  , createSimpleEnv
  , createSimpleEnvWithConfig
  , createSimpleEnvWithPool
  , destroySimpleEnv
  , withSimpleDb
  , disableListener
  , useDedicatedListener
  , useDedicatedListenerWithConfig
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
import Arbiter.Core.Listen (ListenConfig, defaultListenConfig)
import Arbiter.Core.MonadArbiter (MonadArbiter (..))
import Arbiter.Core.PoolConfig (PoolConfig)
import Arbiter.Core.PoolConfig qualified as PC
import Arbiter.Core.QueueRegistry (JobPayloadRegistry, RegistrySchema)
import Arbiter.LibPQ (libPQListenConn, withLibPQListenConn)
import Control.Monad.Catch (MonadCatch, MonadMask, MonadThrow)
import Control.Monad.IO.Class (MonadIO)
import Control.Monad.Reader (MonadReader, asks)
import Control.Monad.Trans.Class (MonadTrans (..))
import Data.ByteString (ByteString)
import Data.Pool (Pool)
import Database.PostgreSQL.Simple (Connection, close, connectPostgreSQL)
import Database.PostgreSQL.Simple.Internal (withConnection)
import GHC.TypeLits (KnownSymbol)
import UnliftIO (MonadUnliftIO)

import Arbiter.Simple.MonadArbiter
  ( simpleExecuteQuery
  , simpleExecuteStatement
  , simpleRunHandlerWithConnection
  , simpleWithDbTransaction
  , simpleWithHeldConnection
  )

-- | The 'Env' for 'SimpleDb'.
type SimpleEnv = Env Connection ()

simpleDriver :: Driver Connection ()
simpleDriver = Driver {withListenConn = \conn action -> withConnection conn (action . libPQListenConn), initialConfig = ()}

-- | The postgresql-simple database monad.
newtype SimpleDb (registry :: JobPayloadRegistry) m a = SimpleDb
  { unSimpleDb :: Db Connection () registry m a
  }
  deriving newtype
    ( Applicative
    , Functor
    , HasPoolState Connection
    , Monad
    , MonadCatch
    , MonadFail
    , MonadIO
    , MonadMask
    , MonadReader (SimpleEnv registry)
    , MonadThrow
    , MonadUnliftIO
    )

instance MonadTrans (SimpleDb registry) where
  lift = SimpleDb . Db . lift

instance (KnownSymbol (RegistrySchema registry), MonadUnliftIO m) => MonadArbiter (SimpleDb registry m) where
  type RegistryOf (SimpleDb registry m) = registry
  type Handler (SimpleDb registry m) job result = Connection -> job -> SimpleDb registry m result
  executeQuery = simpleExecuteQuery
  executeStatement = simpleExecuteStatement
  withDbTransaction = simpleWithDbTransaction
  withHeldConnection = simpleWithHeldConnection
  runHandlerWithConnection = simpleRunHandlerWithConnection
  getListener = asks listener

-- | Close the idle connections in the env's pool. Connections in use stay open and go
-- back to the pool. The pool stays usable.
destroySimpleEnv :: (MonadIO m) => SimpleEnv registry -> m ()
destroySimpleEnv = destroyEnv

-- | Run a 'SimpleDb' action in its env.
runSimpleDb :: SimpleEnv registry -> SimpleDb registry m a -> m a
runSimpleDb env = runDb env . unSimpleDb

-- | Run a 'SimpleDb' action on one connection pinned as the caller's open transaction.
-- The transaction must be @READ COMMITTED@, the PostgreSQL default.
--
-- @
-- import Arbiter.Core qualified as Arb
-- import Arbiter.Simple qualified as ArbS
--
-- PG.withTransaction conn $ do
--   PG.execute conn \"INSERT INTO orders ...\" params
--   ArbS.inTransaction MyRegistry conn $
--     Arb.insertJob (Arb.defaultJob (ProcessOrder orderId))
-- @
inTransaction
  :: forall registry
  ->forall m a
   . Connection
  -- ^ Connection with an open transaction
  -> SimpleDb registry m a
  -> m a
inTransaction _registry conn = Backend.inTransaction simpleDriver conn . unSimpleDb

-- | Create a 'SimpleEnv' with 'Arbiter.Core.PoolConfig.defaultPoolConfig'. Run worker pools
-- with 'withSimpleDb' and @Arbiter.Worker.runWorkerPoolsIn@, which size the pool.
-- While anything listens, the listener holds one pool slot. Close it with
-- 'destroySimpleEnv'.
createSimpleEnv
  :: forall registry
  ->forall m
   . (MonadIO m)
  => ByteString
  -- ^ PostgreSQL connection string
  -> m (SimpleEnv registry)
createSimpleEnv registry connStr =
  createSimpleEnvWithConfig registry connStr PC.defaultPoolConfig

-- | Create a 'SimpleEnv' with custom pool settings. While anything listens, the listener holds
-- one pool slot.
--
-- @
-- let config = defaultPoolConfig
--       { poolSize = 50
--       , poolIdleTimeout = 120
--       , poolStripes = Just 4
--       }
-- env <- createSimpleEnvWithConfig MyRegistry "host=localhost dbname=mydb" config
-- @
createSimpleEnvWithConfig
  :: forall registry
  ->forall m
   . (MonadIO m)
  => ByteString
  -- ^ PostgreSQL connection string
  -> PoolConfig
  -- ^ Pool configuration
  -> m (SimpleEnv registry)
createSimpleEnvWithConfig _registry connStr = createEnvWithConfig simpleDriver (connectPostgreSQL connStr) close

-- | Run the body with a function that runs 'SimpleDb' actions over a new pool, then
-- close the pool's idle connections. While anything listens, the listener holds one pool
-- slot.
--
-- @
-- ArbS.withSimpleDb MyRegistry connStr Arb.defaultPoolConfig $ \\runDb ->
--   runDb $ void $ Arb.insertJob (Arb.defaultJob myPayload)
-- @
withSimpleDb
  :: forall registry
  ->forall m b
   . (MonadUnliftIO m)
  => ByteString
  -- ^ PostgreSQL connection string
  -> PoolConfig
  -- ^ Pool configuration
  -> ((forall a. SimpleDb registry m a -> m a) -> m b)
  -> m b
withSimpleDb _registry connStr config use =
  Backend.withEnvWithConfig
    simpleDriver
    (connectPostgreSQL connStr)
    close
    config
    (\env -> use (runSimpleDb env))

-- | Create a 'SimpleEnv' over a caller's own connection pool. Size it for workers with
-- @Arbiter.Worker.poolConfigForWorkers@. While anything listens, the
-- listener holds one pool slot.
createSimpleEnvWithPool
  :: forall registry
  ->forall m
   . (MonadIO m)
  => Pool Connection
  -- ^ Caller's connection pool
  -> m (SimpleEnv registry)
createSimpleEnvWithPool _registry = createEnvWithPool simpleDriver

-- | Give the env a dedicated LISTEN connection that takes no pool slot.
useDedicatedListener :: (MonadIO m) => ByteString -> SimpleEnv registry -> m (SimpleEnv registry)
useDedicatedListener = useDedicatedListenerWithConfig defaultListenConfig

-- | 'useDedicatedListener' with custom connect settings.
useDedicatedListenerWithConfig
  :: (MonadIO m) => ListenConfig -> ByteString -> SimpleEnv registry -> m (SimpleEnv registry)
useDedicatedListenerWithConfig config connStr = Backend.useDedicatedListener (withLibPQListenConn config connStr)
