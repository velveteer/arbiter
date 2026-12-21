{-# LANGUAGE OverloadedStrings #-}

-- | The worker's own structured JSON logging: its level, its destination, and the
-- context every message carries. Application-level job logging belongs on
-- 'Arbiter.Core.Job.Types.ObservabilityHooks'.
module Arbiter.Worker.Logger
  ( -- * Log configuration
    LogConfig
      ( minLogLevel
      , logDestination
      , additionalContext
      , identityContext
      , failureRepeatInterval
      )
  , LogDestination (..)
  , defaultLogConfig
  , silentLogConfig

    -- * Log levels
  , LogLevel (..)

    -- * Failure gates
  , FailureGates
  , newFailureGates

    -- * Re-exports for structured context
  , Pair
  , (.=)

    -- * Internal

    -- | Emitting and repeat suppression for the arbiter packages. Not covered by
    -- the PVP.
  , tryLog
  , warnEx
  , withIdentity
  , toHubLog
  , FailureGate
  , newFailureGate
  , reportOutcome
  , tryReported
  , tryReportedOn
  ) where

import Arbiter.Core.Exceptions (displayEx)
import Arbiter.Core.FailureGate
  ( FailureGate
  , clearFailure
  , defaultFailureRepeatInterval
  , holdFailure
  , newFailureGate
  )
import Arbiter.Core.Listen (HubLog (..))
import Control.Exception (finally)
import Control.Monad (void, when)
import Control.Monad.IO.Class (MonadIO, liftIO)
import Control.Monad.Logger qualified as ML
import Control.Monad.Logger.Aeson ((.=))
import Control.Monad.Logger.Aeson qualified as MLA
import Data.Aeson.KeyMap qualified as KM
import Data.Aeson.Types (Pair)
import Data.IORef (IORef, atomicModifyIORef', newIORef, readIORef)
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Text (Text)
import Data.Time (NominalDiffTime)
import System.Log.FastLogger (LoggerSet)
import UnliftIO (MonadUnliftIO, SomeException, tryAny)

-- | Log severity levels.
data LogLevel
  = -- | Detail for diagnosis.
    Debug
  | -- | Normal events.
    Info
  | -- | Problems that do not stop work.
    Warning
  | -- | Failed operations.
    Error
  deriving stock (Bounded, Enum, Eq, Ord, Read, Show)

-- | Where Arbiter writes log output.
data LogDestination
  = -- | Log to stdout. The default.
    LogStdout
  | -- | Log to stderr.
    LogStderr
  | -- | Log to a custom fast-logger 'LoggerSet'.
    LogFastLogger LoggerSet
  | -- | Log to a user-provided callback. The callback receives the 'LogLevel',
    -- the plain message 'Text', and all structured context as @['Pair']@
    -- such as job information and additional context.
    --
    -- @
    -- let cb level msg ctx = myLogger level msg ctx
    -- in defaultLogConfig { logDestination = LogCallback cb }
    -- @
    LogCallback (LogLevel -> Text -> [Pair] -> IO ())
  | -- | Emit every message to both destinations, the first one before the second.
    LogTee LogDestination LogDestination
  | -- | Discard all logs.
    LogDiscard

-- | Worker log level, destination, and context.
data LogConfig = LogConfig
  { minLogLevel :: LogLevel
  -- ^ Minimum severity to emit. Messages below this level are dropped.
  -- Default: 'Info'.
  , logDestination :: LogDestination
  -- ^ Where to write logs. Default: 'LogStdout'.
  , additionalContext :: IO [Pair]
  -- ^ Context merged into every message, read at log time. Default: @pure []@.
  , identityContext :: [Pair]
  -- ^ The library's pool and worker pairs. 'additionalContext' wins on a collision,
  -- except that a 'LogCallback' gets every pair, duplicates included. Default: @[]@.
  , failureRepeatInterval :: NominalDiffTime
  -- ^ Repeat interval in seconds for a persistent failure. Default: @60@.
  }

-- | Default log configuration: Info level to stdout, no additional context.
defaultLogConfig :: LogConfig
defaultLogConfig =
  LogConfig
    { minLogLevel = Info
    , logDestination = LogStdout
    , additionalContext = pure []
    , identityContext = []
    , failureRepeatInterval = defaultFailureRepeatInterval
    }

-- | Silent log configuration: discards all logs.
silentLogConfig :: LogConfig
silentLogConfig = defaultLogConfig {logDestination = LogDiscard}

-- | Log a message, swallowing any exceptions from the logging infrastructure.
tryLog :: (MonadUnliftIO m) => LogConfig -> LogLevel -> Text -> m ()
tryLog cfg level msg = void . tryAny . liftIO $ logMessage cfg level msg

-- | 'tryLog' an exception at 'Warning' under @label@.
warnEx :: (MonadUnliftIO m) => LogConfig -> Text -> SomeException -> m ()
warnEx logCfg label exception = tryLog logCfg Warning $ label <> ": " <> displayEx exception

-- | Log an attempt only when it changes the gate. @subject@ reads with both
-- failed and recovered.
reportOutcome
  :: (MonadUnliftIO m)
  => LogConfig
  -> LogLevel
  -> FailureGate
  -> Text
  -> Either SomeException a
  -> m ()
reportOutcome cfg level gate subject = \case
  Left exception ->
    let failure = displayEx exception
     in holdFailure gate (failureRepeatInterval cfg) failure
          >>= \worth -> when worth (tryLog cfg level (subject <> " failed: " <> failure))
  Right _ ->
    clearFailure gate
      >>= \recovered -> when recovered (tryLog cfg (recoveryLevel cfg level) (subject <> " recovered"))

-- | Hub loggers over @cfg@. The hub's own events drop the 'identityContext'.
toHubLog :: LogConfig -> HubLog
toHubLog cfg =
  HubLog
    { hubRecovered = tryLog shared (recoveryLevel cfg Error)
    , hubWarn = tryLog cfg Warning
    , hubError = tryLog shared Error
    , hubRepeatInterval = failureRepeatInterval cfg
    }
  where
    shared = cfg {identityContext = []}

-- | Add an identity field to every message.
withIdentity :: Pair -> LogConfig -> LogConfig
withIdentity field cfg = cfg {identityContext = identityContext cfg <> [field]}

-- | Recovery log level visible at the failure's logging threshold.
recoveryLevel :: LogConfig -> LogLevel -> LogLevel
recoveryLevel cfg level = min level (max Info (minLogLevel cfg))

-- | Gates addressed by subject. Every subject holds its gate for the life of the store.
newtype FailureGates = FailureGates (IORef (Map Text FailureGate))

-- | An empty gate store.
newFailureGates :: (MonadIO m) => m FailureGates
newFailureGates = FailureGates <$> liftIO (newIORef Map.empty)

-- | 'tryReported' against the gate @subject@ names, created on first use.
tryReportedOn
  :: (MonadUnliftIO m)
  => LogConfig
  -> LogLevel
  -> FailureGates
  -> Text
  -> m a
  -> m (Either SomeException a)
tryReportedOn cfg level gates subject action = do
  gate <- gateFor gates subject
  tryReported cfg level gate subject action

-- | The gate @subject@ names, adding one when it is new.
gateFor :: (MonadIO m) => FailureGates -> Text -> m FailureGate
gateFor (FailureGates ref) subject =
  liftIO (Map.lookup subject <$> readIORef ref) >>= maybe add pure
  where
    add = do
      gate <- newFailureGate
      liftIO . atomicModifyIORef' ref $ \gates ->
        maybe (Map.insert subject gate gates, gate) ((,) gates) (Map.lookup subject gates)

-- | 'reportOutcome' over a run of @action@.
tryReported
  :: (MonadUnliftIO m)
  => LogConfig
  -> LogLevel
  -> FailureGate
  -> Text
  -> m a
  -> m (Either SomeException a)
tryReported cfg level gate subject action = do
  result <- tryAny action
  result <$ reportOutcome cfg level gate subject result

logMessage :: LogConfig -> LogLevel -> Text -> IO ()
logMessage config level msg = when (level >= minLogLevel config) $ do
  extraCtx <- additionalContext config
  runWithDestination (logDestination config) (identityContext config <> extraCtx) level msg

runWithDestination :: LogDestination -> [Pair] -> LogLevel -> Text -> IO ()
runWithDestination dest ctx level msg = case dest of
  LogStdout -> MLA.runStdoutLoggingT emit
  LogStderr -> MLA.runStderrLoggingT emit
  LogFastLogger loggerSet -> MLA.runFastLoggingT loggerSet emit
  LogCallback callback -> do
    threadCtx <- KM.toList <$> MLA.myThreadContext
    callback level msg (threadCtx <> ctx)
  LogTee base extra ->
    runWithDestination base ctx level msg `finally` runWithDestination extra ctx level msg
  LogDiscard -> pure ()
  where
    emit = MLA.withThreadContext ctx (logAt level msg)
    logAt :: (ML.MonadLogger m) => LogLevel -> Text -> m ()
    logAt Debug = ML.logDebugN
    logAt Info = ML.logInfoN
    logAt Warning = ML.logWarnN
    logAt Error = ML.logErrorN
