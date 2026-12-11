{-# LANGUAGE OverloadedStrings #-}
{-# OPTIONS_HADDOCK not-home #-}

-- | Internal to the arbiter packages. Not covered by the PVP, except for the names
-- that "Arbiter.Hasql.HasqlDb" re-exports.
--
-- The hasql and pqi calls arbiter-hasql depends on.
module Arbiter.Hasql.Compat
  ( runSQL
  , connectionInTransaction
  , withHasqlListenConn
  , hasqlSettings
  , HasqlSettings
  , HasqlConnect
  , toHasqlConnect
  , withoutPreparedStatements
  , connectPrepares
  , acquireConnect
  , withDedicatedListenConn
  ) where

import Arbiter.Core.Enum (showText)
import Arbiter.Core.Exceptions (orThrowInternal, throwInternal)
import Arbiter.Core.Listen (ListenConn (..))
import Data.Bifunctor (first)
import Data.ByteString (ByteString)
import Data.Either (fromRight)
import Data.Text (Text)
import Data.Text.Encoding qualified as TE
import Data.Text.Encoding.Error qualified as TE
import Hasql.Connection qualified as Hasql
import Hasql.Connection.Settings qualified as Settings
import Hasql.Session qualified as Session

import Arbiter.Core.Listen (Notification (..))
import Arbiter.Core.Listen.Driver
  ( ConnStatus (..)
  , ConnectDriver (..)
  , Polling (..)
  , QueryDriver (..)
  , execOutcome
  , interruptibleExec
  , withDriverListenConn
  )
import Data.Either (isRight)
import Pqi qualified as PQ

-- | Run a bare SQL command, such as @BEGIN@ or @COMMIT@.
runSQL :: Hasql.Connection -> ByteString -> IO ()
runSQL conn sql =
  Hasql.use conn (Session.script (lenientText sql))
    >>= orThrowInternal (("hasql runSQL error: " <>) . showText)

-- | Decode UTF-8, replacing invalid bytes.
lenientText :: ByteString -> Text
lenientText = TE.decodeUtf8With TE.lenientDecode

-- | Connection settings: transport adapter (for example @Pqi.Ffi.adapter@), connection
-- string, and whether hot statements are prepared.
data HasqlConnect = HasqlConnect PQ.Adapter ByteString Bool

-- | Connection settings from a pqi adapter and a connection string, with prepared
-- statements on.
toHasqlConnect :: PQ.Adapter -> ByteString -> HasqlConnect
toHasqlConnect adapter connStr = HasqlConnect adapter connStr True

-- | Turn prepared statements off, for a pooler that does not support them, such as
-- PgBouncer in transaction mode.
withoutPreparedStatements :: HasqlConnect -> HasqlConnect
withoutPreparedStatements (HasqlConnect adapter connStr _) = HasqlConnect adapter connStr False

-- | Whether an env opened with these settings prepares hot statements.
connectPrepares :: HasqlConnect -> Bool
connectPrepares (HasqlConnect _ _ prepares) = prepares

-- | Open a connection. A failure comes back as its description.
acquireConnect :: HasqlConnect -> IO (Either String Hasql.Connection)
acquireConnect (HasqlConnect adapter connStr _) = first show <$> Hasql.acquire adapter (hasqlSettings connStr)

-- | Run the listener loop on a driver connection of its own.
withDedicatedListenConn :: HasqlConnect -> (ListenConn -> IO a) -> IO a
withDedicatedListenConn (HasqlConnect adapter connStr _) = withDriverListenConn (pqiConnectDriver adapter) toListenConn connStr

-- | Whether the connection is in a transaction block, valid or aborted.
connectionInTransaction :: Hasql.Connection -> IO Bool
connectionInTransaction conn =
  fromRight False
    <$> Hasql.use
      conn
      ( Session.onLibpqConnection $ \libpq -> do
          status <- PQ.transactionStatus libpq
          pure (Right (txStatusNeedsRollback status), libpq)
      )

-- | Run the listener loop on the connection's driver handle. The loop runs outside the
-- session.
withHasqlListenConn :: Hasql.Connection -> (ListenConn -> IO a) -> IO a
withHasqlListenConn conn action = do
  result <- Hasql.use conn $ Session.onLibpqConnection $ \libpq -> pure (Right libpq, libpq)
  either (const (throwInternal "connection lost")) (action . toListenConn) result

-- | A 'ListenConn' over a pqi connection. The native transport reads the socket only
-- inside a query, so an empty query drains it.
toListenConn :: PQ.Connection -> ListenConn
toListenConn conn =
  ListenConn
    { listenNotifies = fmap (Notification <$> PQ.notifyRelname <*> PQ.notifyExtra) <$> PQ.notifies conn
    , listenSocket = PQ.socket conn
    , listenConsumeInput = PQ.exec conn "" >>= fmap isRight . execOutcome PQ.EmptyQuery PQ.resultStatus
    , listenExec = interruptibleExec pqiQueryDriver (execOutcome PQ.CommandOk PQ.resultStatus) conn
    , listenEscapeIdentifier = PQ.escapeIdentifier conn
    }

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
