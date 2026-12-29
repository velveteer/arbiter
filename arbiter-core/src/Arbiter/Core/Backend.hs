{-# LANGUAGE FunctionalDependencies #-}
{-# LANGUAGE OverloadedStrings #-}

-- | The env, monad, pool state, and savepoint ladder shared by the pooled backends.
--
-- This is the API for backend authors.
module Arbiter.Core.Backend
  ( -- * Database monad
    Db (..)
  , Env (..)
  , Driver (..)
  , runDb
  , pinnedEnv
  , inTransaction

    -- * Environment creation
  , createEnvWithConfig
  , createEnvWithPool
  , withEnvWithConfig
  , destroyEnv
  , disableListener
  , useDedicatedListener
  , poolListener

    -- * Pool state
  , PoolState (..)
  , HasPoolState (..)
  , withConn
  , pinConnection
  , withSavepointTransaction
  , TransactionState (..)
  , awaitCommit
  , awaitCommitWithin
  ) where

import Control.Exception qualified as Exception
import Control.Monad.Catch (MonadCatch, MonadMask, MonadThrow)
import Control.Monad.IO.Class (MonadIO, liftIO)
import Control.Monad.Reader (MonadReader, ReaderT (..), asks, local, runReaderT)
import Data.ByteString (ByteString)
import Data.ByteString.Char8 qualified as BSC
import Data.Either (fromRight)
import Data.Foldable (traverse_)
import Data.Pool
  ( Pool
  , defaultPoolConfig
  , destroyAllResources
  , destroyResource
  , newPool
  , putResource
  , setNumStripes
  , takeResource
  , withResource
  )
import Data.Text (Text)
import Data.Time (NominalDiffTime)
import System.Timeout (timeout)
import UnliftIO (MonadUnliftIO, bracket, mask, mask_, onException, throwIO, tryAny, uninterruptibleMask_, withRunInIO)
import UnliftIO.Async (asyncWithUnmask, wait)

import Arbiter.Core.Enum (showText)
import Arbiter.Core.Exceptions (CommitUnanswered (..), refuseAborted, throwInternal)
import Arbiter.Core.Listen (ListenConn, Listener, newListener)
import Arbiter.Core.PoolConfig (PoolConfig (..))
import Arbiter.Core.QueueRegistry (JobPayloadRegistry)
import Arbiter.Core.Threads (micros)

-- | Pool and the pinned connection with its transaction depth.
data PoolState conn = PoolState
  { connectionPool :: Maybe (Pool conn)
  -- ^ The pool to check connections out of. 'Nothing' for a pinned-only env.
  , pinned :: Maybe (conn, Int)
  -- ^ The pinned connection and its transaction depth. Depth 0 means no open transaction.
  , reusable :: conn -> IO Bool
  -- ^ Whether a connection can go back to the pool.
  }

-- | Ambient access to the pool state.
class (Monad m) => HasPoolState conn m | m -> conn where
  -- | The current pool state.
  getPoolState :: m (PoolState conn)

  -- | Run an action under an adjusted pool state.
  localPoolState :: (PoolState conn -> PoolState conn) -> m a -> m a

-- | What a connection type contributes to its env.
data Driver conn cfg = Driver
  { withListenConn :: conn -> (ListenConn -> IO ()) -> IO ()
  -- ^ Run the listener loop on a connection's driver handle.
  , isIdle :: conn -> IO Bool
  -- ^ Whether a connection is open, with no statement in progress and no open transaction.
  , initialConfig :: cfg
  -- ^ The driver state a new env starts with.
  }

-- | Pool state, listener, and the driver's own state.
data Env conn cfg (registry :: JobPayloadRegistry) = Env
  { poolState :: PoolState conn
  -- ^ The pool and the pinned connection.
  , listener :: Maybe Listener
  -- ^ Resolved LISTEN source. 'Nothing' runs poll-only.
  , driverConfig :: cfg
  -- ^ The driver's own state.
  }

-- | A pooled backend's database monad.
newtype Db conn cfg (registry :: JobPayloadRegistry) m a = Db
  { unDb :: ReaderT (Env conn cfg registry) m a
  -- ^ The action as a reader over its env.
  }
  deriving newtype
    ( Applicative
    , Functor
    , Monad
    , MonadCatch
    , MonadFail
    , MonadIO
    , MonadMask
    , MonadReader (Env conn cfg registry)
    , MonadThrow
    , MonadUnliftIO
    )

instance (Monad m) => HasPoolState conn (Db conn cfg registry m) where
  getPoolState = asks poolState
  localPoolState adjust = local (\env -> env {poolState = adjust (poolState env)})

-- | Run a 'Db' action in its env.
runDb :: Env conn cfg registry -> Db conn cfg registry m a -> m a
runDb env action = runReaderT (unDb action) env

-- | An env with no pool and no listener, on one connection pinned as the caller's open
-- transaction.
pinnedEnv :: Driver conn cfg -> conn -> Env conn cfg registry
pinnedEnv drv conn =
  Env
    { poolState = PoolState {connectionPool = Nothing, pinned = Just (conn, outermostDepth), reusable = isIdle drv}
    , listener = Nothing
    , driverConfig = initialConfig drv
    }

-- | Run a 'Db' action on one connection pinned as the caller's open transaction.
inTransaction :: Driver conn cfg -> conn -> Db conn cfg registry m a -> m a
inTransaction drv conn = runDb (pinnedEnv drv conn)

-- | Close the idle connections in the env's pool. Connections in use stay open and go
-- back to the pool. The pool stays usable.
destroyEnv :: (MonadIO m) => Env conn cfg registry -> m ()
destroyEnv env = liftIO $ traverse_ destroyAllResources (connectionPool (poolState env))

-- | Turn off the shared LISTEN listener for an env, running poll-only.
disableListener :: Env conn cfg registry -> Env conn cfg registry
disableListener env = env {listener = Nothing}

-- | Give the env a LISTEN connection of its own from a connection runner.
useDedicatedListener
  :: (MonadIO m) => ((ListenConn -> IO ()) -> IO ()) -> Env conn cfg registry -> m (Env conn cfg registry)
useDedicatedListener withDedicated env = liftIO $ do
  lstn <- newListener withDedicated
  pure env {listener = Just lstn}

-- | A listener that borrows one pool connection for the hub's lifetime.
poolListener :: Driver conn cfg -> Pool conn -> IO Listener
poolListener drv pool = newListener (\action -> withResource pool (\conn -> withListenConn drv conn action))

-- | Create an env over a new pool opened with the connect and release actions. While
-- anything listens, the listener holds one pool slot.
createEnvWithConfig
  :: (MonadIO m)
  => Driver conn cfg
  -> IO conn
  -> (conn -> IO ())
  -> PoolConfig
  -> m (Env conn cfg registry)
createEnvWithConfig drv connect release config = liftIO $ do
  connPool <-
    newPool
      $ setNumStripes (poolStripes config)
      $ defaultPoolConfig connect release (fromIntegral $ poolIdleTimeout config) (poolSize config)
  createEnvWithPool drv connPool

-- | Run the body with an env over a new pool, then close the pool's idle connections.
withEnvWithConfig
  :: (MonadUnliftIO m)
  => Driver conn cfg
  -> IO conn
  -> (conn -> IO ())
  -> PoolConfig
  -> (Env conn cfg registry -> m a)
  -> m a
withEnvWithConfig drv connect release config =
  bracket (createEnvWithConfig drv connect release config) destroyEnv

-- | Create an env over a caller's own connection pool. While anything listens, the
-- listener holds one pool slot.
createEnvWithPool :: (MonadIO m) => Driver conn cfg -> Pool conn -> m (Env conn cfg registry)
createEnvWithPool drv connPool = liftIO $ do
  lstn <- poolListener drv connPool
  pure
    Env
      { poolState = PoolState {connectionPool = Just connPool, pinned = Nothing, reusable = isIdle drv}
      , listener = Just lstn
      , driverConfig = initialConfig drv
      }

-- | Run an action on the open transaction's connection, or on one checked out of the pool
-- when no connection is pinned. The pool drops a connection that comes back with a statement
-- in progress or an open transaction.
withConn :: (HasPoolState conn m, MonadUnliftIO m) => (conn -> m a) -> m a
withConn action = do
  pool <- getPoolState
  case (fst <$> pinned pool, connectionPool pool) of
    (Just conn, _) -> action conn
    (Nothing, Just connPool) -> withRunInIO $ \run -> withReusable (reusable pool) connPool (run . action)
    (Nothing, Nothing) -> throwInternal noConnection

-- | 'withResource' that destroys a connection that fails the check.
withReusable :: (conn -> IO Bool) -> Pool conn -> (conn -> IO a) -> IO a
withReusable check connPool action = mask $ \restore -> do
  (conn, stripe) <- takeResource connPool
  let destroy = destroyResource connPool stripe conn
  (result, passed) <- ((,) <$> restore (action conn) <*> passes conn) `onException` destroy
  if passed then putResource stripe conn else destroy
  pure result
  where
    passes conn = fromRight False <$> tryAny (check conn)

-- | Run an action with one connection pinned, outside a transaction. A connection that is
-- already pinned stays, with its transaction.
pinConnection :: (HasPoolState conn m, MonadUnliftIO m) => m a -> m a
pinConnection action = do
  st <- getPoolState
  case pinned st of
    Just _ -> action
    Nothing -> withConn $ \conn -> localPoolState (\s -> s {pinned = Just (conn, noTransactionDepth)}) action

-- | Where a connection's transaction stands when its action returns.
data TransactionState
  = -- | It can commit. A lost connection counts as open, because its commit reports the loss.
    TransactionOpen
  | -- | A failed statement aborted it.
    TransactionAborted
  | -- | The action committed it or rolled it back.
    TransactionEnded
  deriving stock (Eq, Show)

-- | Transaction bracket over the backend's own statement runner, transaction state and
-- bracket. The bracket commits through 'awaitCommit'. Nests via savepoints. Fails when the
-- action caught the error of a statement that aborted the transaction. Throws
-- 'CommitUnanswered' when the action ended the transaction itself.
withSavepointTransaction
  :: (HasPoolState conn m, MonadUnliftIO m)
  => (conn -> ByteString -> IO ())
  -> (conn -> IO TransactionState)
  -> (conn -> IO a -> IO a)
  -> m a
  -> m a
withSavepointTransaction runSql transactionState transaction action = do
  st <- getPoolState
  case pinned st of
    Just (conn, depth) | depth > noTransactionDepth -> withRunInIO $ \run -> mask $ \restore -> do
      let spName = "arbiter_sp_" <> BSC.pack (show depth)
      runSql conn ("SAVEPOINT " <> spName)
      -- Base onException. UnliftIO's masks the handler uninterruptibly.
      result <-
        restore (run (runAt conn (depth + 1)))
          `Exception.onException` tryAny (runSql conn ("ROLLBACK TO SAVEPOINT " <> spName) *> release conn spName)
      release conn spName
      pure result
    _ -> withConn $ \conn -> withRunInIO $ \run -> transaction conn (run (runAt conn outermostDepth))
  where
    release conn spName = runSql conn ("RELEASE SAVEPOINT " <> spName)
    runAt conn depth = do
      result <- localPoolState (\s -> s {pinned = Just (conn, depth)}) action
      liftIO (transactionState conn) >>= \case
        TransactionOpen -> pure result
        TransactionAborted -> result <$ refuseAborted True
        TransactionEnded -> throwIO endedEarly
    endedEarly = CommitUnanswered "the action ended its own transaction"

-- | 'awaitCommitWithin' the default limit.
awaitCommit :: IO a -> IO a
awaitCommit = awaitCommitWithin commitLimit

-- | Run a commit and wait for its answer. An asynchronous exception waits until the commit
-- ends, because an interrupted commit can still land. Past the limit, interrupt the commit
-- and throw 'CommitUnanswered'. The commit must be interruptible for the limit to apply.
awaitCommitWithin :: NominalDiffTime -> IO a -> IO a
awaitCommitWithin limit commit = mask_ $ do
  committing <- asyncWithUnmask (\unmask -> unmask (timeout (micros limit) commit))
  uninterruptibleMask_ (wait committing) >>= maybe (throwIO unanswered) pure
  where
    unanswered = CommitUnanswered ("the commit got no answer within " <> showText limit)

-- | How long a commit may wait for its answer.
commitLimit :: NominalDiffTime
commitLimit = 30

-- | The transaction depth of a pinned connection outside any transaction.
noTransactionDepth :: Int
noTransactionDepth = 0

-- | The transaction depth of a pinned connection inside its outermost transaction.
outermostDepth :: Int
outermostDepth = 1

noConnection :: Text
noConnection = "No active connection and no connection pool available"
