-- | LISTEN\/NOTIFY connections and listeners over libpq.
module Arbiter.LibPQ
  ( libPQListenConn
  , withLibPQListenConn
  , newLibPQListener
  , newLibPQListenerWithConfig
  ) where

import Arbiter.Core.Listen
  ( ListenConfig
  , ListenConn (..)
  , Listener
  , Notification (..)
  , defaultListenConfig
  , newListener
  )
import Arbiter.Core.Listen.Driver
  ( ConnStatus (..)
  , ConnectDriver (..)
  , Polling (..)
  , QueryDriver (..)
  , execOutcome
  , interruptibleExec
  , withDriverListenConn
  )
import Control.Monad.IO.Class (MonadIO, liftIO)
import Data.ByteString (ByteString)
import Database.PostgreSQL.LibPQ qualified as PQ

connectDriver :: ConnectDriver PQ.Connection
connectDriver =
  ConnectDriver
    { connectStart = PQ.connectStart
    , connectPoll = fmap polling . PQ.connectPoll
    , connectStatus = fmap connStatus . PQ.status
    , connectFinish = PQ.finish
    , connectErrorMessage = PQ.errorMessage
    }
  where
    polling PQ.PollingReading = PollReading
    polling PQ.PollingWriting = PollWriting
    polling _ = PollDone
    connStatus PQ.ConnectionOk = ConnOk
    connStatus PQ.ConnectionBad = ConnBad
    connStatus _ = ConnPending

queryDriver :: QueryDriver PQ.Connection PQ.Result
queryDriver =
  QueryDriver
    { querySend = PQ.sendQuery
    , queryConsumeInput = PQ.consumeInput
    , queryIsBusy = PQ.isBusy
    , queryGetResult = PQ.getResult
    , querySocket = PQ.socket
    , queryErrorMessage = PQ.errorMessage
    }

-- | A 'ListenConn' over a libpq connection.
libPQListenConn :: PQ.Connection -> ListenConn
libPQListenConn conn =
  ListenConn
    { listenNotifies = fmap (Notification <$> PQ.notifyRelname <*> PQ.notifyExtra) <$> PQ.notifies conn
    , listenSocket = PQ.socket conn
    , listenConsumeInput = PQ.consumeInput conn
    , listenExec = interruptibleExec queryDriver (execOutcome PQ.CommandOk PQ.resultStatus) conn
    , listenEscapeIdentifier = PQ.escapeIdentifier conn
    }

-- | Run an action on a libpq connection of its own, opened from a connection string.
withLibPQListenConn :: ListenConfig -> ByteString -> (ListenConn -> IO a) -> IO a
withLibPQListenConn config = withDriverListenConn config connectDriver libPQListenConn

-- | A 'Listener' over its own libpq connection, opened from a connection string.
newLibPQListener :: (MonadIO m) => ByteString -> m Listener
newLibPQListener = newLibPQListenerWithConfig defaultListenConfig

-- | 'newLibPQListener' with custom connect settings.
newLibPQListenerWithConfig :: (MonadIO m) => ListenConfig -> ByteString -> m Listener
newLibPQListenerWithConfig config connStr = liftIO (newListener (withLibPQListenConn config connStr))
