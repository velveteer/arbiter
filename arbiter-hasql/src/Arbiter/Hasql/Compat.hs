{-# LANGUAGE OverloadedStrings #-}
{-# OPTIONS_HADDOCK not-home #-}

-- | Internal to the arbiter packages. Not covered by the PVP, except for the names
-- that "Arbiter.Hasql.HasqlDb" re-exports.
--
-- The hasql and pqi calls arbiter-hasql depends on.
module Arbiter.Hasql.Compat
  ( runSQL
  , commitSQL
  , connectionIdle
  , connectionInTransaction
  , connectionTransactionState
  , withHasqlListenConn
  , hasqlSettings
  , HasqlSettings
  , HasqlConnect
  , toHasqlConnect
  , withoutPreparedStatements
  , acquireConnect
  , withDedicatedListenConn
  ) where

import Arbiter.Core.Backend (TransactionState (..))
import Arbiter.Core.Exceptions (throwInternal)
import Arbiter.Core.Listen (ListenConfig, ListenConn (..), Notification (..))
import Arbiter.Core.Listen.Driver
  ( ConnStatus (..)
  , ConnectDriver (..)
  , Polling (..)
  , QueryDriver (..)
  , execOutcome
  , interruptibleExec
  , withDriverListenConn
  )
import Control.Exception (mask_, throwIO)
import Control.Monad (void)
import Data.Bifunctor (first)
import Data.ByteString (ByteString)
import Data.Either (fromRight, isRight)
import Data.Text (Text)
import Data.Text.Encoding qualified as TE
import Data.Text.Encoding.Error qualified as TE
import Hasql.Connection qualified as Hasql
import Hasql.Connection.Settings qualified as Settings
import Hasql.Session qualified as Session
import Pqi qualified as PQ
import System.Timeout (timeout)

import Arbiter.Hasql.Connect (HasqlConnect (..), toHasqlConnect, withoutPreparedStatements)
import Arbiter.Hasql.Error (HasqlError (..), orThrowHasql)

-- | Run a bare SQL command, such as @BEGIN@ or @COMMIT@.
runSQL :: Hasql.Connection -> ByteString -> IO ()
runSQL conn sql =
  Hasql.use conn (Session.script (lenientText sql))
    >>= orThrowHasql

-- | Commit the transaction. An asynchronous exception interrupts the wait on either
-- transport and closes the connection.
commitSQL :: Hasql.Connection -> IO ()
commitSQL conn =
  Hasql.use conn (Session.onLibpqConnection (\libpq -> (,libpq) . Right <$> commitOn libpq))
    >>= orThrowHasql
    >>= either (throwIO . HasqlError Nothing) pure
    >>= either throwIO pure
  where
    commitOn libpq = interruptibleExec pqiQueryDriver (maybe (pure (Left "returned no result")) judge) libpq "COMMIT"
    judge result =
      PQ.resultStatus result >>= \case
        PQ.CommandOk -> pure (Right (Right ()))
        _ -> Right . Left <$> serverError result
    serverError result =
      HasqlError
        <$> (fmap lenientText <$> PQ.resultErrorField result PQ.DiagSqlstate)
        <*> (maybe "commit failed" lenientText <$> PQ.resultErrorField result PQ.DiagMessagePrimary)

-- | Decode UTF-8, replacing invalid bytes.
lenientText :: ByteString -> Text
lenientText = TE.decodeUtf8With TE.lenientDecode

-- | Open a connection. A failure comes back as its description.
acquireConnect :: HasqlConnect -> IO (Either String Hasql.Connection)
acquireConnect (HasqlConnect adapter connStr _) = first show <$> Hasql.acquire adapter (hasqlSettings connStr)

-- | Run the listener loop on a driver connection of its own.
withDedicatedListenConn :: ListenConfig -> HasqlConnect -> (ListenConn -> IO a) -> IO a
withDedicatedListenConn config (HasqlConnect adapter connStr _) = withDriverListenConn config (pqiConnectDriver adapter) toListenConn connStr

-- | Whether the connection is in a transaction block, valid or aborted.
connectionInTransaction :: Hasql.Connection -> IO Bool
connectionInTransaction = checkStatus txStatusNeedsRollback

-- | Where the connection's transaction stands. Open when the connection is lost.
connectionTransactionState :: Hasql.Connection -> IO TransactionState
connectionTransactionState = withStatus TransactionOpen $ \case
  PQ.TransInError -> TransactionAborted
  PQ.TransIdle -> TransactionEnded
  _ -> TransactionOpen

-- | Whether the connection is open and idle, outside a transaction block.
connectionIdle :: Hasql.Connection -> IO Bool
connectionIdle = checkStatus (== PQ.TransIdle)

-- | Test the transaction status. False when the connection is lost.
checkStatus :: (PQ.TransactionStatus -> Bool) -> Hasql.Connection -> IO Bool
checkStatus = withStatus False

-- | Judge the transaction status. The first argument stands for a lost connection.
withStatus :: a -> (PQ.TransactionStatus -> a) -> Hasql.Connection -> IO a
withStatus lost judge conn =
  fromRight lost
    <$> Hasql.use
      conn
      ( Session.onLibpqConnection $ \libpq -> do
          status <- PQ.transactionStatus libpq
          pure (Right (judge status), libpq)
      )

-- | Run the listener loop on the connection's driver handle. The loop runs outside the
-- session.
withHasqlListenConn :: Hasql.Connection -> (ListenConn -> IO a) -> IO a
withHasqlListenConn conn action = do
  result <- Hasql.use conn $ Session.onLibpqConnection $ \libpq -> pure (Right libpq, libpq)
  either (const (throwInternal "connection lost")) (action . toListenConn) result

-- | A 'ListenConn' over a pqi connection. The native transport reads the socket only
-- inside a query, so an empty query drains it. The read can take a notification that follows
-- the query's answer, which 'drainBuffered' then queues.
toListenConn :: PQ.Connection -> ListenConn
toListenConn conn =
  ListenConn
    { listenNotifies = fmap (Notification <$> PQ.notifyRelname <*> PQ.notifyExtra) <$> nextNotify
    , listenSocket = PQ.socket conn
    , listenConsumeInput = isRight <$> run PQ.EmptyQuery ""
    , listenExec = run PQ.CommandOk
    , listenEscapeIdentifier = PQ.escapeIdentifier conn
    }
  where
    run expected = interruptibleExec pqiQueryDriver (execOutcome expected PQ.resultStatus) conn
    nextNotify = PQ.notifies conn >>= maybe (drainBuffered conn >> PQ.notifies conn) (pure . Just)

-- | Queue the notifications that the native transport holds in its read buffer. Outside a copy,
-- its copy read parses each buffered message, then waits for more until the timeout. The mask
-- lets the timeout interrupt only that wait. The libpq transport refuses the read at once.
drainBuffered :: PQ.Connection -> IO ()
drainBuffered conn = void . mask_ $ timeout drainWaitMicros (PQ.getCopyData conn True)

-- | How long 'drainBuffered' waits on an empty buffer, in microseconds.
drainWaitMicros :: Int
drainWaitMicros = 1_000

pqiQueryDriver :: QueryDriver PQ.Connection PQ.Result
pqiQueryDriver =
  QueryDriver
    { querySend = PQ.sendQuery
    , queryConsumeInput = PQ.consumeInput
    , queryIsBusy = PQ.isBusy
    , queryGetResult = PQ.getResult
    , querySocket = PQ.socket
    , queryErrorMessage = PQ.errorMessage
    }

pqiConnectDriver :: PQ.Adapter -> ConnectDriver PQ.Connection
pqiConnectDriver adapter =
  ConnectDriver
    { connectStart = PQ.connectStart adapter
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

-- | @TransInTrans@ and @TransInError@ accept a @ROLLBACK@ without warning.
txStatusNeedsRollback :: PQ.TransactionStatus -> Bool
txStatusNeedsRollback PQ.TransInTrans = True
txStatusNeedsRollback PQ.TransInError = True
txStatusNeedsRollback _ = False

-- | hasql connection settings.
type HasqlSettings = Settings.Settings

-- | Convert a connection string ByteString to hasql settings.
hasqlSettings :: ByteString -> HasqlSettings
hasqlSettings = Settings.connectionString . lenientText
