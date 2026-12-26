module Test.Arbiter.Orville.TestHelpers
  ( setupOrvilleTest
  , createOrvilleTestEnv
  , orvillePoolSize
  , destroyOrvilleTestEnv
  , disableOrvilleListener
  , cleanupOrvilleTest
  , runOrvilleTest
  , orvilleTestHandler
  , OrvilleTestEnv (..)
  , TestOrville
  ) where

import Arbiter.Core.Listen (Listener)
import Arbiter.Core.PoolConfig (PoolConfig (..), defaultPoolConfig)
import Arbiter.Core.QueueRegistry (JobPayloadRegistry, RegistrySchema, registrySchema)
import Arbiter.LibPQ (newLibPQListener)
import Arbiter.Test.Setup qualified as TestSetup
import Control.Monad.Trans.Reader (ReaderT, runReaderT)
import Data.ByteString (ByteString)
import Data.Text (Text)
import GHC.TypeLits (KnownSymbol)
import Orville.PostgreSQL qualified as O
import Orville.PostgreSQL.Raw.Connection (destroyIdleConnections)

import Arbiter.Orville.OrvilleDb (OrvilleDb, OrvilleEnv (..), runOrvilleDb, toOrvilleConnectionOptions, toOrvilleEnv)

-- | The Orville backend environment for one test schema.
data OrvilleTestEnv (registry :: JobPayloadRegistry) = OrvilleTestEnv
  { testSchema :: Text
  , testTableName :: Text
  , testConnStr :: ByteString
  , testOrvilleState :: O.OrvilleState
  , testPool :: O.ConnectionPool
  , testListen :: Maybe Listener
  }

-- | 'OrvilleDb' over a reader of the env's 'O.OrvilleState'
type TestOrville registry = OrvilleDb registry (ReaderT O.OrvilleState IO)

setupOrvilleTest
  :: forall registry. (KnownSymbol (RegistrySchema registry)) => ByteString -> Text -> Int -> IO (OrvilleTestEnv registry)
setupOrvilleTest connStr tableName maxConns = do
  TestSetup.setupOnce connStr (registrySchema registry) tableName False
  createOrvilleTestEnv connStr tableName maxConns

-- | Build an env (Orville pool plus a dedicated LISTEN connection) against a
-- schema whose tables already exist. The DDL is the caller's responsibility.
createOrvilleTestEnv
  :: forall registry. (KnownSymbol (RegistrySchema registry)) => ByteString -> Text -> Int -> IO (OrvilleTestEnv registry)
createOrvilleTestEnv connStr tableName maxConns = do
  orvillePool <-
    O.createConnectionPool $
      toOrvilleConnectionOptions
        connStr
        defaultPoolConfig {poolSize = maxConns, poolIdleTimeout = poolIdleSeconds}
  let orvilleState = O.newOrvilleState O.defaultErrorDetailLevel orvillePool
  listen <- newLibPQListener connStr

  pure $
    OrvilleTestEnv
      { testSchema = registrySchema registry
      , testTableName = tableName
      , testConnStr = connStr
      , testOrvilleState = orvilleState
      , testPool = orvillePool
      , testListen = Just listen
      }

-- | Pool size for the worker suites.
orvillePoolSize :: Int
orvillePoolSize = 10

-- | Seconds an idle pooled connection lingers before it closes.
poolIdleSeconds :: Int
poolIdleSeconds = 60

-- | Release the env's Orville connection pool, closing its idle connections.
destroyOrvilleTestEnv :: OrvilleTestEnv registry -> IO ()
destroyOrvilleTestEnv = destroyIdleConnections . testPool

-- | Drop the env's listener, leaving it poll-only.
disableOrvilleListener :: OrvilleTestEnv registry -> OrvilleTestEnv registry
disableOrvilleListener env = env {testListen = Nothing}

cleanupOrvilleTest :: OrvilleTestEnv registry -> IO ()
cleanupOrvilleTest env = TestSetup.cleanupOnce (testConnStr env) (testSchema env) (testTableName env)

-- | Run a TestOrville action with the test environment
runOrvilleTest :: OrvilleTestEnv registry -> TestOrville registry a -> IO a
runOrvilleTest env = flip runReaderT (testOrvilleState env) . runOrvilleDb (arbiterEnv env)

-- | A handler written in 'TestOrville', run in its base monad
orvilleTestHandler
  :: forall registry job result. (job -> TestOrville registry result) -> job -> ReaderT O.OrvilleState IO result
orvilleTestHandler handler = runOrvilleDb (toOrvilleEnv registry) . handler

arbiterEnv :: forall registry. OrvilleTestEnv registry -> OrvilleEnv registry
arbiterEnv env = (toOrvilleEnv registry) {listener = testListen env}
