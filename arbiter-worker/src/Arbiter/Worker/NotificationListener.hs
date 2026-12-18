-- | Pause-aware consumer loop the dispatcher drives off the shared listener.
module Arbiter.Worker.NotificationListener
  ( runNotificationConsumer
  ) where

import Arbiter.Core.Listen (Notification)
import Arbiter.Core.Threads (micros)
import Control.Monad (when)
import Data.Time (NominalDiffTime)
import UnliftIO (MonadUnliftIO)
import UnliftIO.STM qualified as STM

import Arbiter.Worker.WorkerState (WorkerState (..))

-- | Loop until 'ShuttingDown'. Per iteration wait on notification, poll timer,
-- wake trigger, or state change. @pollDelay@ is read afresh for each wait. Fires @action Nothing@ once at startup if the
-- state is 'Running'.
runNotificationConsumer
  :: (MonadUnliftIO m)
  => STM.STM WorkerState
  -> STM.STM NominalDiffTime
  -> STM.TVar (Maybe Notification)
  -> STM.STM ()
  -> (Maybe Notification -> m ())
  -> m ()
runNotificationConsumer readState pollDelay notifVar wakeTrigger action = do
  state <- STM.atomically readState
  when (state == Running) (action Nothing)
  loop
  where
    loop = nextCommand >>= step

    step = \case
      Halt -> pure ()
      PauseRecv -> awaitUnpause >>= step
      NotificationRecv notification -> action (Just notification) *> loop
      TimerExpired -> action Nothing *> loop

    nextCommand = do
      delay <- STM.atomically pollDelay
      delayVar <- STM.registerDelay (micros delay)
      STM.atomically $ do
        status <- readState
        case status of
          ShuttingDown -> pure Halt
          Paused -> pure PauseRecv
          Running ->
            consumeNotification
              `STM.orElse` timerExpired delayVar
              `STM.orElse` (TimerExpired <$ wakeTrigger)

    awaitUnpause =
      STM.atomically $ do
        state <- readState
        case state of
          Paused -> STM.retrySTM
          ShuttingDown -> pure Halt
          Running -> pure TimerExpired

    consumeNotification = do
      notification <- STM.readTVar notifVar >>= maybe STM.retrySTM pure
      STM.writeTVar notifVar Nothing
      pure (NotificationRecv notification)

    timerExpired delayVar =
      TimerExpired <$ (STM.readTVar delayVar >>= STM.checkSTM)

data Command
  = Halt
  | PauseRecv
  | NotificationRecv Notification
  | TimerExpired
