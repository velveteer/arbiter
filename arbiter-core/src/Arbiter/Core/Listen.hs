{-# LANGUAGE OverloadedStrings #-}

-- | Backend-agnostic LISTEN\/NOTIFY hub over one connection per env.
module Arbiter.Core.Listen
  ( Notification (..)
  , ListenConn (..)
  , Listener
  , ListenConfig (listenReplyTimeout)
  , defaultListenConfig
  , HubLog (..)
  , withChannels
  , newListener
  ) where

import Control.Concurrent (threadDelay)
import Control.Concurrent.MVar
  ( MVar
  , modifyMVar
  , newEmptyMVar
  , newMVar
  , putMVar
  , readMVar
  )
import Control.Concurrent.STM
  ( STM
  , TVar
  , atomically
  , check
  , modifyTVar'
  , newTVarIO
  , orElse
  , readTVar
  , readTVarIO
  , writeTVar
  )
import Control.Exception (SomeException, bracket, throwIO, try, uninterruptibleMask_)
import Control.Monad (unless, void, when)
import Data.ByteString (ByteString)
import Data.ByteString.Char8 qualified as BSC
import Data.Foldable (for_, traverse_)
import Data.IORef (newIORef, readIORef, writeIORef)
import Data.List.NonEmpty qualified as NE
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Maybe (fromMaybe)
import Data.Set (Set)
import Data.Set qualified as Set
import Data.Text (Text)
import Data.Text.Encoding qualified as TE
import Data.Time (NominalDiffTime)
import GHC.Clock (getMonotonicTime)
import GHC.Conc (registerDelay, threadWaitReadSTM)
import System.Posix.Types (Fd)
import System.Timeout (timeout)
import UnliftIO (MonadUnliftIO, withRunInIO)
import UnliftIO.Async qualified as Async
import UnliftIO.Exception (isAsyncException)

import Arbiter.Core.Exceptions (displayEx, throwInternal)
import Arbiter.Core.FailureGate
  ( clearFailure
  , defaultFailureRepeatInterval
  , holdFailure
  , newFailureGate
  )
import Arbiter.Core.SqlLiterals (quoteIdentifier)
import Arbiter.Core.Threads (labelArbiterThread, microsPerSecond)

-- | A received notification. The channel it arrived on and its payload.
data Notification = Notification
  { notificationChannel :: ByteString
  -- ^ The channel name.
  , notificationData :: ByteString
  -- ^ The payload. Empty when the sender gave none.
  }
  deriving stock (Eq, Show)

-- | Hub event reporting preferences for a registrant.
data HubLog = HubLog
  { hubRecovered :: Text -> IO ()
  -- ^ The hub's connection came back.
  , hubWarn :: Text -> IO ()
  -- ^ This registrant's own channel handler raised.
  , hubError :: Text -> IO ()
  -- ^ The hub's connection failed.
  , hubRepeatInterval :: NominalDiffTime
  -- ^ Repeat interval for a persistent connection failure.
  }

-- | Handle to an environment's shared, refcounted LISTEN hub slot.
data Listener = Listener
  { listenerSlot :: MVar (Maybe RunningHub)
  -- ^ Rendezvous, lazily started and refcounted. Shared across an env's pools.
  , listenerWithConn :: (ListenConn -> IO ()) -> IO ()
  -- ^ Run the loop with a connection, for the connection's lifetime.
  }

-- | How a listener opens a dedicated connection. The @connect_timeout@ of a connection
-- string does not apply to it.
newtype ListenConfig = ListenConfig
  { listenReplyTimeout :: Maybe NominalDiffTime
  -- ^ How long the server may take over each reply during a connect. Accepting the TCP
  -- connection counts as one. After that the connect fails, and the hub tries again.
  -- 'Nothing' waits forever. With @pqi-native@ the limit covers the full connect.
  }
  deriving stock (Eq, Show)

-- | 10 seconds for each reply.
defaultListenConfig :: ListenConfig
defaultListenConfig = ListenConfig {listenReplyTimeout = Just 10}

-- | The connection operations the hub loop needs.
data ListenConn = ListenConn
  { listenNotifies :: IO (Maybe Notification)
  -- ^ The next pending notification. 'Nothing' when none is pending.
  , listenSocket :: IO (Maybe Fd)
  -- ^ The connection's socket. 'Nothing' fails the connection, and the hub reconnects.
  , listenConsumeInput :: IO Bool
  -- ^ Read input from the socket. 'False' fails the connection, and the hub reconnects. An
  -- asynchronous exception must be able to interrupt it.
  , listenExec :: ByteString -> IO (Either Text ())
  -- ^ Run a command. A failure comes back as its reason.
  , listenEscapeIdentifier :: ByteString -> IO (Maybe ByteString)
  -- ^ Quote a channel name. 'Nothing' falls back to 'Arbiter.Core.SqlLiterals.quoteIdentifier'.
  }

-- | A 'Listener' with a fresh hub slot over a connection runner.
newListener :: ((ListenConn -> IO ()) -> IO ()) -> IO Listener
newListener withConn = do
  slot <- newMVar Nothing
  pure Listener {listenerSlot = slot, listenerWithConn = withConn}

-- | Mutable hub state behind the slot. Opaque to callers.
data RunningHub = RunningHub
  { hubHandlers :: TVar (Map ByteString [(Int, HubLog, Notification -> IO ())])
  , hubRefs :: TVar Int
  , hubNextId :: TVar Int
  , hubSubscribed :: TVar (Set ByteString)
  , hubThread :: MVar (Async.Async ())
  }

-- | Register the caller's channels on the env's shared hub for the duration of
-- the body. The 'STM' action reports 'True' while they are all subscribed. A reconnect
-- resets it.
withChannels
  :: (MonadUnliftIO m)
  => Listener
  -> HubLog
  -> [(ByteString, Notification -> m ())]
  -> (STM Bool -> m a)
  -> m a
withChannels listener logger handlers body =
  withRunInIO $ \runInIO -> do
    let ioHandlers = [(chan, runInIO . handler) | (chan, handler) <- handlers]
    bracket
      (registerHub listener logger ioHandlers)
      (\(regId, _) -> deregisterHub listener regId)
      (\(_, ready) -> runInIO (body ready))

registerHub
  :: Listener
  -> HubLog
  -> [(ByteString, Notification -> IO ())]
  -> IO (Int, STM Bool)
registerHub listener logger ioHandlers =
  modifyMVar (listenerSlot listener) $ \mhub ->
    -- Keep this section non-blocking.
    uninterruptibleMask_ $ do
      hub <- maybe (startHub listener) pure mhub
      res <- atomically $ do
        regId <- readTVar (hubNextId hub)
        writeTVar (hubNextId hub) $! regId + 1
        modifyTVar' (hubHandlers hub) $ \handlerMap ->
          foldl' (\acc (chan, handler) -> Map.insertWith (++) chan [(regId, logger, handler)] acc) handlerMap ioHandlers
        modifyTVar' (hubRefs hub) (+ 1)
        let myChans = map fst ioHandlers
            ready = do
              subd <- readTVar (hubSubscribed hub)
              pure (all (`Set.member` subd) myChans)
        pure (regId, ready)
      pure (Just hub, res)

-- | Drop a registration, tearing the hub down when the last one leaves. The
-- 'Async.cancel' runs after the slot lock is released and waits for the hub to stop.
deregisterHub :: Listener -> Int -> IO ()
deregisterHub listener regId = do
  mthread <- modifyMVar (listenerSlot listener) $ \mhub -> case mhub of
    Nothing -> pure (Nothing, Nothing)
    Just hub -> do
      remaining <- atomically $ do
        modifyTVar' (hubHandlers hub) (dropReg regId)
        modifyTVar' (hubRefs hub) (subtract 1)
        readTVar (hubRefs hub)
      if remaining <= 0
        then do
          thread <- readMVar (hubThread hub)
          pure (Nothing, Just thread)
        else pure (Just hub, Nothing)
  traverse_ Async.cancel mthread
  where
    dropReg rid =
      Map.mapMaybe $ \registrations ->
        case filter (\(candidateId, _, _) -> candidateId /= rid) registrations of
          [] -> Nothing
          kept -> Just kept

startHub :: Listener -> IO RunningHub
startHub listener = do
  handlersV <- newTVarIO Map.empty
  refsV <- newTVarIO 0
  nextV <- newTVarIO 0
  subV <- newTVarIO Set.empty
  threadVar <- newEmptyMVar
  let hub =
        RunningHub
          { hubHandlers = handlersV
          , hubRefs = refsV
          , hubNextId = nextV
          , hubSubscribed = subV
          , hubThread = threadVar
          }
  thread <- Async.asyncWithUnmask $ \unmask -> unmask (labelArbiterThread "listener" Nothing >> hubLoop listener hub)
  putMVar threadVar thread
  pure hub

-- | Reconnect backoff bounds, in microseconds.
baseBackoff, maxBackoff :: Int
baseBackoff = 1 * microsPerSecond
maxBackoff = 30 * microsPerSecond

-- | The factor that each failed reconnect applies to the backoff.
backoffFactor :: Int
backoffFactor = 2

-- | Uptime past which a failure restarts backoff at the base.
stableSeconds :: Double
stableSeconds = 30

hubLoop :: Listener -> RunningHub -> IO ()
hubLoop listener hub = newFailureGate >>= go baseBackoff
  where
    go backoff gate = do
      -- Set once the channels are subscribed.
      readyAt <- newIORef Nothing
      result <-
        tryHub hub $
          listenerWithConn listener $ \conn ->
            connectionLoop hub conn $ do
              getMonotonicTime >>= writeIORef readyAt . Just
              recovered <- clearFailure gate
              when recovered . void $ logHub hubRecovered hub "arbiter listener: reconnected"
      -- A lost connection has no subscriptions.
      atomically $ writeTVar (hubSubscribed hub) Set.empty
      let msg = "arbiter listener: " <> either displayEx (const "connection loop exited unexpectedly") result
      mStart <- readIORef readyAt
      ended <- getMonotonicTime
      let uptime = maybe 0 (ended -) mStart
      repeatAfter <- hubRepeatAfter hub
      worth <- holdFailure gate repeatAfter msg
      when worth $ reportFailure gate msg
      threadDelay backoff
      go (if uptime >= stableSeconds then baseBackoff else min maxBackoff (backoff * backoffFactor)) gate
    -- Not held when it reached no one.
    reportFailure gate msg =
      logHub hubError hub msg >>= \sent -> unless sent (void (clearFailure gate))

-- | The tightest repeat cadence the registrants ask for.
hubRepeatAfter :: RunningHub -> IO NominalDiffTime
hubRepeatAfter hub =
  maybe defaultFailureRepeatInterval minimum . NE.nonEmpty . map hubRepeatInterval <$> hubLoggers hub

-- | Reconcile on the first iteration and whenever the desired channel set changes.
-- @onReady@ runs once the first reconcile has subscribed.
connectionLoop :: RunningHub -> ListenConn -> IO () -> IO ()
connectionLoop hub conn onReady = do
  desired <- reconcile hub conn
  onReady
  lastActive <- getMonotonicTime >>= newIORef
  registerDelay pingIdleMicros >>= loop lastActive desired
  where
    loop lastActive desired idle = do
      mNotify <- listenNotifies conn
      case mNotify of
        Just notification -> dispatch hub notification >> loop lastActive desired idle
        Nothing -> do
          socketFd <- listenSocket conn >>= maybe (throwInternal "connection has no socket") pure
          wake <-
            bracket (threadWaitReadSTM socketFd) snd $ \(waitRead, _) ->
              atomically $
                (Readable <$ waitRead)
                  `orElse` (Changed <$ (readTVar (hubHandlers hub) >>= check . (/= desired) . Map.keysSet))
                  `orElse` (Idle <$ (readTVar idle >>= check))
          case wake of
            Idle -> nextIdle lastActive >>= loop lastActive desired
            Readable -> consume lastActive >> loop lastActive desired idle
            -- The socket has no input, and a driver can block in a read of it.
            Changed -> do
              changed <- reconcile hub conn
              getMonotonicTime >>= writeIORef lastActive
              loop lastActive changed idle
    consume lastActive = do
      consumed <- timeout replyTimeoutMicros (listenConsumeInput conn)
      unless (or consumed) . throwInternal $ maybe "read timed out" (const "consumeInput failed") consumed
      getMonotonicTime >>= writeIORef lastActive
    nextIdle lastActive = do
      quiet <- (-) <$> getMonotonicTime <*> readIORef lastActive
      let remaining = pingIdleMicros - floor (quiet * microsPerSecond)
      if remaining > 0
        then registerDelay remaining
        else ping conn >> getMonotonicTime >>= writeIORef lastActive >> registerDelay pingIdleMicros

-- | What ended the hub's wait on its connection.
data Wake = Readable | Changed | Idle

-- | Quiet time after which the hub pings its connection, in microseconds.
pingIdleMicros :: Int
pingIdleMicros = 30 * microsPerSecond

-- | How long a command or a read may run before the hub drops the connection, in microseconds.
replyTimeoutMicros :: Int
replyTimeoutMicros = 10 * microsPerSecond

-- | Run a command that changes none of the hub's subscriptions. A failure or a
-- timeout fails the connection, and the hub reconnects.
ping :: ListenConn -> IO ()
ping conn =
  execWithin conn "ping" "UNLISTEN arbiter_listener_ping"

-- | Run a command. A failure or a timeout throws, under the command's label.
execWithin :: ListenConn -> Text -> ByteString -> IO ()
execWithin conn label command =
  timeout replyTimeoutMicros (listenExec conn command)
    >>= maybe (throwInternal (label <> " timed out")) (either (throwInternal . ((label <> " ") <>)) pure)

-- | Synchronize wire subscriptions with registered channels.
reconcile :: RunningHub -> ListenConn -> IO (Set ByteString)
reconcile hub conn = do
  (desired, subd) <-
    atomically $
      (,)
        <$> (Map.keysSet <$> readTVar (hubHandlers hub))
        <*> readTVar (hubSubscribed hub)
  issue "LISTEN" (Set.toList (Set.difference desired subd))
  issue "UNLISTEN" (Set.toList (Set.difference subd desired))
  atomically $ writeTVar (hubSubscribed hub) desired
  pure desired
  where
    issue _ [] = pure ()
    issue verb chans = do
      escaped <- traverse escapeChannel chans
      execWithin conn (TE.decodeUtf8 verb) (BSC.intercalate "; " [verb <> " " <> ident | ident <- escaped])
    escapeChannel chan =
      fromMaybe (quoteChannel chan) <$> listenEscapeIdentifier conn chan

dispatch :: RunningHub -> Notification -> IO ()
dispatch hub notification = do
  handlers <- Map.findWithDefault [] (notificationChannel notification) <$> readTVarIO (hubHandlers hub)
  for_ handlers $ \(_, logger, handler) ->
    tryHub hub (handler notification)
      >>= either (void . tryHub hub . hubWarn logger . ("channel handler exception: " <>) . displayEx) pure

-- | Run an action of the hub thread, and return what it throws. An async exception that it
-- throws is a failure too. The hub's own cancel passes through. It comes only after the last
-- registrant leaves.
tryHub :: RunningHub -> IO a -> IO (Either SomeException a)
tryHub hub action =
  try action >>= \case
    Left exception | isAsyncException exception -> do
      refs <- readTVarIO (hubRefs hub)
      if refs > 0 then pure (Left exception) else throwIO exception
    result -> pure result

-- | Report a hub event through the first registrant whose logger takes it. False
-- when it reached no one.
logHub :: (HubLog -> Text -> IO ()) -> RunningHub -> Text -> IO Bool
logHub channel hub msg = hubLoggers hub >>= emitFirst
  where
    emitFirst [] = pure False
    emitFirst (logger : rest) =
      tryHub hub (channel logger msg) >>= either (const (emitFirst rest)) (const (pure True))

-- | One logger per registration.
hubLoggers :: RunningHub -> IO [HubLog]
hubLoggers hub = registrants <$> readTVarIO (hubHandlers hub)
  where
    registrants handlers =
      Map.elems (Map.fromList [(regId, logger) | registrations <- Map.elems handlers, (regId, logger, _) <- registrations])

-- | Quote a channel name as a SQL identifier, doubling embedded quotes.
quoteChannel :: ByteString -> ByteString
quoteChannel = TE.encodeUtf8 . quoteIdentifier . TE.decodeUtf8
