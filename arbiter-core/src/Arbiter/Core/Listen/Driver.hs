{-# LANGUAGE OverloadedStrings #-}

-- | A 'ListenConn' and an interruptible connect over any libpq-shaped driver.
--
-- This is the API for backend authors.
module Arbiter.Core.Listen.Driver
  ( ConnectDriver (..)
  , ConnStatus (..)
  , Polling (..)
  , execOutcome
  , QueryDriver (..)
  , interruptibleExec
  , withDriverListenConn
  ) where

import Control.Concurrent (threadWaitRead, threadWaitWrite)
import Control.Exception (bracket, onException)
import Control.Monad (forever, unless, void, (<=<))
import Control.Monad.Except (runExceptT, throwError)
import Control.Monad.Trans (lift)
import Data.ByteString (ByteString)
import Data.ByteString.Char8 qualified as BSC
import Data.Foldable (traverse_)
import Data.IORef (newIORef, readIORef, writeIORef)
import Data.Text (Text)
import Data.Text qualified as T
import Data.Time (NominalDiffTime)
import System.Posix.Types (Fd)
import System.Timeout (timeout)

import Arbiter.Core.Enum (showText)
import Arbiter.Core.Exceptions (throwInternal)
import Arbiter.Core.Listen (ListenConfig (..), ListenConn (..))
import Arbiter.Core.Threads (micros)

-- | Where an asynchronous connect stands.
data ConnStatus
  = -- | The connection is open.
    ConnOk
  | -- | The connect failed.
    ConnBad
  | -- | The connect is still in progress.
    ConnPending
  deriving stock (Eq, Show)

-- | Wait target from a connection poll.
data Polling
  = -- | Wait until the socket is readable.
    PollReading
  | -- | Wait until the socket is writable.
    PollWriting
  | -- | The connect has finished.
    PollDone
  deriving stock (Eq, Show)

-- | The driver calls that open, inspect and close a connection.
data ConnectDriver conn = ConnectDriver
  { connectStart :: ByteString -> IO conn
  -- ^ Start an asynchronous connect from a connection string.
  , connectPoll :: conn -> IO Polling
  -- ^ Advance the connect. Tells what to wait for next.
  , connectStatus :: conn -> IO ConnStatus
  -- ^ Where the connection stands.
  , connectFinish :: conn -> IO ()
  -- ^ Close the connection.
  , connectErrorMessage :: conn -> IO (Maybe ByteString)
  -- ^ The driver's last error message, if any.
  }

-- | Check command status against the driver's success status. A missing result is 'Left'.
execOutcome :: (Eq status, Show status) => status -> (result -> IO status) -> Maybe result -> IO (Either Text ())
execOutcome okStatus resultStatus = maybe (pure (Left "returned no result")) (fmap judge . resultStatus)
  where
    judge st
      | st == okStatus = Right ()
      | otherwise = Left ("failed with " <> showText st)

-- | The driver calls that send a command and read its results without blocking.
data QueryDriver conn result = QueryDriver
  { querySend :: conn -> ByteString -> IO Bool
  -- ^ Send a command. 'False' when the send failed.
  , queryConsumeInput :: conn -> IO Bool
  -- ^ Read input from the socket. 'False' when the read failed.
  , queryIsBusy :: conn -> IO Bool
  -- ^ Whether reading the next result would block.
  , queryGetResult :: conn -> IO (Maybe result)
  -- ^ The next result. 'Nothing' once the command is done.
  , querySocket :: conn -> IO (Maybe Fd)
  -- ^ The connection's socket.
  , queryErrorMessage :: conn -> IO (Maybe ByteString)
  -- ^ The driver's last error message, if any.
  }

-- | Run a command, waiting on the socket between reads. An asynchronous exception
-- interrupts the wait. The command's last result decides the outcome.
interruptibleExec
  :: QueryDriver conn result
  -> (Maybe result -> IO (Either Text a))
  -> conn
  -> ByteString
  -> IO (Either Text a)
interruptibleExec driver outcome conn sql = do
  sent <- querySend driver conn sql
  if sent
    then lastResult >>= outcome
    else Left . maybe "send failed" (T.pack . BSC.unpack) <$> queryErrorMessage driver conn
  where
    lastResult = do
      latest <- newIORef Nothing
      void . runExceptT . forever $ do
        next <- lift (awaitResult >> queryGetResult driver conn)
        maybe (throwError ()) (lift . writeIORef latest . Just) next
      readIORef latest
    awaitResult = void . runExceptT . forever $ do
      busy <- lift (queryIsBusy driver conn)
      unless busy (throwError ())
      lift $ do
        querySocket driver conn >>= maybe (throwInternal "connection has no socket") threadWaitRead
        consumed <- queryConsumeInput driver conn
        unless consumed (throwInternal "consumeInput failed")

-- | Run an action on a connection of its own, opened from a connection string.
withDriverListenConn
  :: ListenConfig
  -> ConnectDriver conn
  -> (conn -> ListenConn)
  -> ByteString
  -> (ListenConn -> IO a)
  -> IO a
withDriverListenConn config connector toConn connStr action =
  bracket (interruptibleConnect config connector (listenSocket . toConn) connStr) (connectFinish connector) $ \conn -> do
    st <- connectStatus connector conn
    if st == ConnOk
      then action (toConn conn)
      else do
        merr <- connectErrorMessage connector conn
        throwInternal $ "connect failed" <> foldMap ((": " <>) . T.pack . BSC.unpack) merr

-- | Open a connection asynchronously. A teardown cancel interrupts the connect.
interruptibleConnect :: ListenConfig -> ConnectDriver conn -> (conn -> IO (Maybe Fd)) -> ByteString -> IO conn
interruptibleConnect config connector socketOf connStr = do
  -- A driver can do the full connect in this one call.
  conn <- awaitServer (connectStart connector connStr)
  st <- connectStatus connector conn
  case st of
    ConnBad -> pure conn
    ConnOk -> finishing conn (poll conn)
    -- libpq starts as if the last poll asked for a write.
    ConnPending -> finishing conn (waitSocket conn (awaitServer . threadWaitWrite) >> poll conn)
  where
    finishing conn steps = (steps >> pure conn) `onException` connectFinish connector conn
    poll conn = connectPoll connector conn >>= traverse_ (\wait -> waitSocket conn wait >> poll conn) . waitFor
    waitFor PollReading = Just (awaitServer . threadWaitRead)
    waitFor PollWriting = Just (awaitServer . threadWaitWrite)
    waitFor PollDone = Nothing
    awaitServer :: IO b -> IO b
    awaitServer = maybe id awaitWithin (listenReplyTimeout config)
    awaitWithin :: NominalDiffTime -> IO b -> IO b
    awaitWithin limit =
      maybe (throwInternal "server did not answer the connect") pure <=< timeout (micros (max 0 limit))
    waitSocket conn wait =
      socketOf conn >>= \case
        Just socketFd -> wait socketFd
        Nothing -> throwInternal "connection has no socket during connect"
