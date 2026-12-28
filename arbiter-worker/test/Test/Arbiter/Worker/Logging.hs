{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TupleSections #-}

module Test.Arbiter.Worker.Logging (spec) where

import Arbiter.Core.Listen (HubLog (..), ListenConn (..))
import Arbiter.Core.Listen qualified as Listen
import Arbiter.Core.Listen.Driver (ConnStatus (..), ConnectDriver (..), Polling (..), withDriverListenConn)
import Control.Concurrent (newEmptyMVar, putMVar, readMVar, threadDelay, threadWaitRead)
import Control.Exception (ErrorCall (..), throwIO)
import Control.Monad (void, when)
import Data.Either (isLeft)
import Data.Foldable (for_, traverse_)
import Data.IORef (IORef, atomicModifyIORef', newIORef, readIORef)
import Data.Maybe (isNothing)
import Data.Text (Text)
import System.Posix.IO (FdOption (NonBlockingRead), createPipe, fdWrite, setFdOption)
import System.Timeout (timeout)
import Test.Hspec
import UnliftIO.Exception (tryAny)
import UnliftIO.STM (atomically, checkSTM, modifyTVar', newTVarIO, readTVar, readTVarIO)

import Arbiter.Worker.Logger
  ( LogConfig (..)
  , LogDestination (LogCallback)
  , LogLevel (..)
  , defaultLogConfig
  , newFailureGate
  , newFailureGates
  , toHubLog
  , tryReported
  , tryReportedOn
  , (.=)
  )

spec :: Spec
spec = do
  listenerSpec
  gateSpec

-- | How long a hub failure has to reach a registrant.
reportWaitMicros :: Int
reportWaitMicros = 5_000_000

-- | Longer than the hub waits for an answer to a command.
replyWaitMicros :: Int
replyWaitMicros = 15_000_000

-- | How long a test watches a connect to a silent server.
silentConnectMicros :: Int
silentConnectMicros = 1_000_000

listenerSpec :: Spec
listenerSpec = describe "Listener" $ do
  it "reports a connection failure once for all registrants" $ do
    listener <- Listen.newListener (const (throwIO (ErrorCall "connect failed")))
    first <- newTVarIO ([] :: [Text])
    second <- newTVarIO ([] :: [Text])
    Listen.withChannels listener (reportingTo first) [("arbiter_logging_test_a", const (pure ()))] $ \_ ->
      Listen.withChannels listener (reportingTo second) [("arbiter_logging_test_b", const (pure ()))] $ \_ -> do
        heard first
        readTVarIO second `shouldReturn` []

  it "is not ready between a lost connection and the next attempt" $ do
    dropped <- newEmptyMVar
    connected <- newIORef False
    listener <- Listen.newListener $ \run -> do
      again <- atomicModifyIORef' connected (True,)
      when again (threadDelay reportWaitMicros)
      run idleConn {listenNotifies = Nothing <$ readMVar dropped, listenSocket = pure Nothing}
    seen <- newTVarIO []
    Listen.withChannels listener (reportingTo seen) [("arbiter_logging_test_c", const (pure ()))] $ \ready -> do
      timeout reportWaitMicros (atomically (ready >>= checkSTM)) `shouldReturn` Just ()
      putMVar dropped ()
      timeout reportWaitMicros (atomically (readTVar seen >>= checkSTM . not . null)) `shouldReturn` Just ()
      atomically ready `shouldReturn` False

  it "subscribes a new channel without reading the socket" $ do
    -- The read end of a pipe that no one writes to.
    (silent, _) <- createPipe
    listener <-
      Listen.newListener ($ idleConn {listenSocket = pure (Just silent), listenConsumeInput = False <$ threadDelay maxBound})
    let quiet = HubLog {hubRecovered = const (pure ()), hubWarn = const (pure ()), hubError = const (pure ()), hubRepeatInterval = 0}
        subscribed ready = timeout reportWaitMicros (atomically (ready >>= checkSTM)) `shouldReturn` Just ()
    Listen.withChannels listener quiet [("arbiter_logging_test_d", const (pure ()))] $ \first -> do
      subscribed first
      Listen.withChannels listener quiet [("arbiter_logging_test_e", const (pure ()))] subscribed

  it "gives up on a subscribe that gets no answer" $ do
    listener <- Listen.newListener ($ idleConn {listenExec = const (threadDelay maxBound >> pure (Right ()))})
    seen <- newTVarIO []
    Listen.withChannels listener (reportingTo seen) [("arbiter_logging_test_f", const (pure ()))] $ \ready -> do
      timeout replyWaitMicros (atomically (readTVar seen >>= checkSTM . not . null)) `shouldReturn` Just ()
      readTVarIO seen `shouldReturn` ["arbiter listener: LISTEN timed out"]
      atomically ready `shouldReturn` False

  it "gives up on a silent server after the reply timeout" $
    connectToSilence (const (pure ())) (Just 0.2) >>= (`shouldSatisfy` maybe False isLeft)

  it "gives up on a silent server when the driver connects in one call" $
    connectToSilence (void . threadWaitRead) (Just 0.2) >>= (`shouldSatisfy` maybe False isLeft)

  for_ [("first", pure PollReading), ("later", pure PollWriting)] $ \(step, polled) ->
    it ("gives up after the reply timeout when the " <> step <> " write to the server waits") $ do
      (_, full) <- createPipe
      fillPipe full
      (_, writable) <- createPipe
      opened <- newIORef (step == "first")
      let nextWait = atomicModifyIORef' opened (\again -> (True, if again then full else writable))
      connectWaiting (pure ()) polled nextWait (Just 0.2) >>= (`shouldSatisfy` maybe False isLeft)

  it "waits for a silent server when the reply timeout is off" $
    connectToSilence (const (pure ())) Nothing >>= (`shouldSatisfy` isNothing)
  where
    -- Connect to a server that never answers. The start step gets the silent socket.
    -- Nothing when the connect still waits.
    connectToSilence start limit = do
      -- The connect waits to write first, then to read.
      (silent, writable) <- createPipe
      opened <- newIORef False
      let nextWait = atomicModifyIORef' opened (\again -> (True, if again then silent else writable))
      connectWaiting (start silent) (pure PollReading) nextWait limit
    -- Connect over the sockets that each wait takes in turn.
    connectWaiting start polled nextWait limit = do
      let connector =
            ConnectDriver
              { connectStart = const start
              , connectPoll = const polled
              , connectStatus = const (pure ConnPending)
              , connectFinish = const (pure ())
              , connectErrorMessage = const (pure Nothing)
              }
          config = Listen.defaultListenConfig {Listen.listenReplyTimeout = limit}
          connect = withDriverListenConn config connector (const idleConn {listenSocket = Just <$> nextWait}) "" (const (pure ()))
      timeout silentConnectMicros (tryAny connect)
    -- Write until the pipe takes no more.
    fillPipe fd = do
      setFdOption fd NonBlockingRead True
      let fill = tryAny (fdWrite fd (replicate 4096 'x')) >>= either (const (pure ())) (const fill)
      fill
    -- A connection with nothing to deliver.
    idleConn =
      ListenConn
        { listenNotifies = pure Nothing
        , listenSocket = pure Nothing
        , listenConsumeInput = pure True
        , listenExec = const (pure (Right ()))
        , listenEscapeIdentifier = pure . Just
        }
    -- Every attempt reports. A registrant that hears the hub hears repeats.
    heard seen =
      timeout reportWaitMicros (atomically (readTVar seen >>= checkSTM . (>= 2) . length))
        `shouldNotReturn` Nothing
    reportingTo seen =
      HubLog
        { hubRecovered = const (pure ())
        , hubWarn = const (pure ())
        , hubError = \msg -> atomically (modifyTVar' seen (msg :))
        , hubRepeatInterval = 0
        }

gateSpec :: Spec
gateSpec = describe "Failure gates" $ do
  it "logs the first failure and stays quiet while it persists" $ do
    (cfg, readLines) <- capturingConfig
    gate <- newFailureGate
    traverse_ (const (attempt cfg gate (throwIO (ErrorCall "boom")))) [1 :: Int .. 5]
    readLines `shouldReturn` [(Error, "Claim failed: boom")]

  it "logs the recovery, then re-arms for the next outage" $ do
    (cfg, readLines) <- capturingConfig
    gate <- newFailureGate
    attempt cfg gate (throwIO (ErrorCall "boom"))
    attempt cfg gate (pure ())
    attempt cfg gate (pure ())
    attempt cfg gate (throwIO (ErrorCall "again"))
    readLines
      `shouldReturn` [ (Error, "Claim failed: boom")
                     , (Info, "Claim recovered")
                     , (Error, "Claim failed: again")
                     ]

  it "reports the recovery to a log that only takes warnings" $ do
    (cfg, readLines) <- capturingConfig
    gate <- newFailureGate
    let quiet = cfg {minLogLevel = Warning}
    attempt quiet gate (throwIO (ErrorCall "boom"))
    attempt quiet gate (pure ())
    readLines
      `shouldReturn` [ (Error, "Claim failed: boom")
                     , (Warning, "Claim recovered")
                     ]

  it "logs a failure that reads differently from the one it holds" $ do
    (cfg, readLines) <- capturingConfig
    gate <- newFailureGate
    attempt cfg gate (throwIO (ErrorCall "boom"))
    attempt cfg gate (throwIO (ErrorCall "boom"))
    attempt cfg gate (throwIO (ErrorCall "bang"))
    attempt cfg gate (throwIO (ErrorCall "bang"))
    attempt cfg gate (pure ())
    readLines
      `shouldReturn` [ (Error, "Claim failed: boom")
                     , (Error, "Claim failed: bang")
                     , (Info, "Claim recovered")
                     ]

  it "says nothing while the action keeps succeeding" $ do
    (cfg, readLines) <- capturingConfig
    gate <- newFailureGate
    traverse_ (const (attempt cfg gate (pure ()))) [1 :: Int .. 3]
    readLines `shouldReturn` []
  it "says so again once the repeat interval has passed" $ do
    (cfg, readLines) <- capturingConfig
    gate <- newFailureGate
    let insistent = cfg {failureRepeatInterval = 0}
    traverse_ (const (attempt insistent gate (throwIO (ErrorCall "boom")))) [1 :: Int .. 3]
    attempt insistent gate (pure ())
    readLines
      `shouldReturn` [ (Error, "Claim failed: boom")
                     , (Error, "Claim failed: boom")
                     , (Error, "Claim failed: boom")
                     , (Info, "Claim recovered")
                     ]

  it "drops the pool's context on hub-wide messages and keeps it on the pool's own" $ do
    ref <- newIORef []
    let cfg =
          defaultLogConfig
            { minLogLevel = Debug
            , logDestination = LogCallback $ \_ _ ctx -> append ref (map fst ctx)
            , additionalContext = pure ["service" .= ("checkout" :: Text)]
            , identityContext = ["pool" .= ("email_queue" :: Text)]
            }
        hubLog = toHubLog cfg
    hubError hubLog "arbiter listener: connect failed"
    hubRecovered hubLog "arbiter listener: reconnected"
    hubWarn hubLog "channel handler exception: boom"
    (reverse <$> readIORef ref)
      `shouldReturn` [["service"], ["service"], ["pool", "service"]]

  it "takes the hub's repeat cadence from the pool's own setting" $
    hubRepeatInterval (toHubLog defaultLogConfig {failureRepeatInterval = 300})
      `shouldBe` 300

  it "gates each subject on its own" $ do
    (cfg, readLines) <- capturingConfig
    gates <- newFailureGates
    let try_ subject action = void (tryReportedOn cfg Error gates subject action)
    try_ "Scan" (throwIO (ErrorCall "boom"))
    try_ "Scan" (throwIO (ErrorCall "boom"))
    try_ "Tick" (throwIO (ErrorCall "bang"))
    try_ "Scan" (pure ())
    readLines
      `shouldReturn` [ (Error, "Scan failed: boom")
                     , (Error, "Tick failed: bang")
                     , (Info, "Scan recovered")
                     ]
  where
    attempt cfg gate action = void (tryReported cfg Error gate "Claim" action)

-- | A config that appends every emitted line to a list, and the reader for it.
capturingConfig :: IO (LogConfig, IO [(LogLevel, Text)])
capturingConfig = do
  ref <- newIORef []
  let cfg =
        defaultLogConfig
          { minLogLevel = Debug
          , logDestination = LogCallback $ \level msg _ -> append ref (level, msg)
          }
  pure (cfg, reverse <$> readIORef ref)

append :: IORef [a] -> a -> IO ()
append ref item = atomicModifyIORef' ref $ \items -> (item : items, ())
