{-# LANGUAGE OverloadedStrings #-}

module Test.Arbiter.Hasql.TestHelpers
  ( createHasqlPool
  , createHasqlPoolWith
  , runHasqlCommand
  , testConnect
  , nativeConnect
  , refusingCancelConnect
  , stalledExecConnect
  , stalledRollbackConnect
  , coalescedNotifyConnect
  ) where

import Arbiter.Core.Backend (withConn)
import Arbiter.Test.Setup (createPoolWith)
import Control.Concurrent (threadDelay)
import Control.Exception (uninterruptibleMask_)
import Control.Monad (when)
import Control.Monad.IO.Class (liftIO)
import Data.ByteString (ByteString)
import Data.ByteString.Char8 qualified as BS8
import Data.IORef (atomicModifyIORef', newIORef)
import Data.Pool (Pool)
import Data.Text (Text)
import Data.Text.Encoding qualified as TE
import Hasql.Connection qualified as Hasql
import Pqi qualified as PQ
import Pqi.Ffi qualified as Ffi
import Pqi.Native qualified as Native

import Arbiter.Hasql.Compat (acquireConnect, runSQL)
import Arbiter.Hasql.HasqlDb (HasqlConnect, HasqlDb, toHasqlConnect)

-- | The test connect. On hasql 2 it uses the libpq adapter.
testConnect :: ByteString -> HasqlConnect
testConnect = toHasqlConnect Ffi.adapter

-- | The pure Haskell transport, which rejects @connect_timeout@.
nativeConnect :: ByteString -> HasqlConnect
nativeConnect = nativeConnectWith Native.adapter

nativeConnectWith :: PQ.Adapter -> ByteString -> HasqlConnect
nativeConnectWith adapter = toHasqlConnect adapter . withoutConnectTimeout
  where
    withoutConnectTimeout = BS8.unwords . filter (not . BS8.isPrefixOf "connect_timeout=") . BS8.words

-- | The libpq adapter whose connections refuse to cancel, so a session interrupted mid-flight
-- fails its cleanup.
refusingCancelConnect :: ByteString -> HasqlConnect
refusingCancelConnect = toHasqlConnect refusingCancelAdapter
  where
    refusingCancelAdapter =
      Ffi.adapter
        { PQ.connectdb = fmap refuseCancel . PQ.connectdb Ffi.adapter
        , PQ.connectStart = fmap refuseCancel . PQ.connectStart Ffi.adapter
        }
    refuseCancel conn = conn {PQ.getCancel = pure (Just PQ.Cancel {PQ.cancel = pure (Left "cancel refused")})}

-- | The libpq adapter whose blocking exec never returns and cannot be interrupted.
stalledExecConnect :: ByteString -> HasqlConnect
stalledExecConnect = toHasqlConnect Ffi.adapter {PQ.connectStart = fmap stallExec . PQ.connectStart Ffi.adapter}
  where
    stallExec conn = conn {PQ.exec = \_ -> uninterruptibleMask_ (threadDelay stallMicros) >> pure Nothing}

-- | Wrap each connection that an adapter opens.
wrapConnections :: (PQ.Connection -> PQ.Connection) -> PQ.Adapter -> PQ.Adapter
wrapConnections wrap adapter =
  adapter
    { PQ.connectdb = fmap wrap . PQ.connectdb adapter
    , PQ.connectStart = fmap wrap . PQ.connectStart adapter
    }

-- | The libpq adapter whose @ROLLBACK@ gets no answer. An interrupt ends the wait.
stalledRollbackConnect :: ByteString -> HasqlConnect
stalledRollbackConnect = toHasqlConnect (wrapConnections stallRollback Ffi.adapter)
  where
    stallRollback conn = conn {PQ.sendQuery = \sql -> when (sql == "ROLLBACK") (threadDelay stallMicros) >> PQ.sendQuery conn sql}

-- | The pure Haskell transport, where the action runs between the server's answer to the first
-- empty query and the read of that answer. One read then takes the answer and what follows it.
coalescedNotifyConnect :: IO () -> ByteString -> IO HasqlConnect
coalescedNotifyConnect notify connStr = do
  pending <- newIORef True
  let coalesce conn = conn {PQ.sendQuery = \sql -> PQ.sendQuery conn sql <* when (BS8.null sql) (once pending)}
  pure (nativeConnectWith (wrapConnections coalesce Native.adapter) connStr)
  where
    once pending = do
      first <- atomicModifyIORef' pending (False,)
      when first (threadDelay settleMicros >> notify >> threadDelay settleMicros)

-- | Time for the server's bytes to reach the socket.
settleMicros :: Int
settleMicros = 200_000

-- | How long a stalled call holds its thread.
stallMicros :: Int
stallMicros = 8_000_000

createHasqlPool :: Int -> ByteString -> IO (Pool Hasql.Connection)
createHasqlPool = createHasqlPoolWith testConnect

-- | A pool over a connect of the caller's choice.
createHasqlPoolWith :: (ByteString -> HasqlConnect) -> Int -> ByteString -> IO (Pool Hasql.Connection)
createHasqlPoolWith connect numConnections connStr =
  createPoolWith numConnections acquire Hasql.release
  where
    acquire = acquireConnect (connect connStr) >>= either (fail . ("hasql test: connection failed: " <>)) pure

-- | Run a command as a bare script on the monad's current connection.
runHasqlCommand :: Text -> HasqlDb registry IO ()
runHasqlCommand sql = withConn $ \conn -> liftIO (runSQL conn (TE.encodeUtf8 sql))
