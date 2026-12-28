-- | The backend record the worker suites run over, and a recorder for their hooks.
module Arbiter.Test.Worker.Backend
  ( TestBackend (..)
  , pushRef
  ) where

import Control.Monad.IO.Class (MonadIO, liftIO)
import Data.ByteString (ByteString)
import Data.IORef (IORef, atomicModifyIORef')
import Data.Text (Text)

-- | A backend's payloads, envs, and runner for the generic worker suites.
data TestBackend payload m env = TestBackend
  { schema :: Text
  , table :: Text
  -- ^ The queue table under test.
  , connStr :: ByteString
  -- ^ For raw side connections.
  , mkSimple :: Text -> payload
  -- ^ A payload told apart by its text.
  , mkFailing :: Int -> payload
  -- ^ A payload tagged by an @Int@, for jobs a suite's handler fails.
  , mkEnv :: IO env
  -- ^ The suite's shared env over an emptied queue table.
  , pollOnly :: env -> env
  -- ^ The env with its listener removed.
  , mkFreshEnv :: IO env
  -- ^ An env over a pool of its own and an emptied queue table.
  , destroyEnv :: env -> IO ()
  -- ^ Release a fresh env's pool.
  , runCommand :: Text -> m ()
  -- ^ Run one SQL command, such as @COMMIT@, on the monad's current connection.
  , runM :: forall a. env -> m a -> IO a
  -- ^ Run a backend action in 'IO'.
  }

-- | Put an entry at the front of a list that several threads record in.
pushRef :: (MonadIO m) => IORef [a] -> a -> m ()
pushRef ref entry = liftIO $ atomicModifyIORef' ref (\entries -> (entry : entries, ()))
