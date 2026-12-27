{-# OPTIONS_HADDOCK not-home #-}

-- | Internal to the arbiter packages. Not covered by the PVP.
--
-- The hook event records with their constructors.
module Arbiter.Core.Job.Event.Internal
  ( ClaimEvent (..)
  , SuccessEvent (..)
  , FailureEvent (..)
  , RetryEvent (..)
  , DeadLetterEvent (..)
  , CancelEvent (..)
  , UnavailableEvent (..)
  , HeartbeatEvent (..)
  ) where

import Data.Text (Text)
import Data.Time (NominalDiffTime, UTCTime)

-- | What 'Arbiter.Core.Job.Types.onJobClaimed' reports.
newtype ClaimEvent = ClaimEvent
  { claimStartedAt :: UTCTime
  -- ^ When the worker thread received the job's batch.
  }
  deriving stock (Eq, Show)

-- | What 'Arbiter.Core.Job.Types.onJobSuccess' reports.
data SuccessEvent = SuccessEvent
  { successStartedAt :: UTCTime
  -- ^ When the worker thread received the job's batch.
  , successFinishedAt :: UTCTime
  -- ^ When the ack committed.
  }
  deriving stock (Eq, Show)

-- | What 'Arbiter.Core.Job.Types.onJobFailure' reports.
data FailureEvent = FailureEvent
  { failureError :: Text
  , failureStartedAt :: UTCTime
  -- ^ When the worker thread received the job's batch.
  , failureFinishedAt :: UTCTime
  -- ^ When the handler failed the job.
  }
  deriving stock (Eq, Show)

-- | What 'Arbiter.Core.Job.Types.onJobRetry' reports.
newtype RetryEvent = RetryEvent
  { retryDelay :: NominalDiffTime
  -- ^ How long the job waits before the next attempt.
  }
  deriving stock (Eq, Show)

-- | What 'Arbiter.Core.Job.Types.onJobFailedAndMovedToDLQ' reports.
newtype DeadLetterEvent = DeadLetterEvent
  { deadLetterError :: Text
  }
  deriving stock (Eq, Show)

-- | What 'Arbiter.Core.Job.Types.onJobCancelled' reports.
newtype CancelEvent = CancelEvent
  { cancelReason :: Text
  }
  deriving stock (Eq, Show)

-- | What 'Arbiter.Core.Job.Types.onJobUnavailable' reports.
newtype UnavailableEvent = UnavailableEvent
  { unavailableReason :: Text
  }
  deriving stock (Eq, Show)

-- | What 'Arbiter.Core.Job.Types.onJobHeartbeat' reports.
data HeartbeatEvent = HeartbeatEvent
  { heartbeatStartedAt :: UTCTime
  -- ^ When the worker thread received the job's batch.
  , heartbeatExtendedAt :: UTCTime
  -- ^ The worker's clock reading after the extend landed.
  }
  deriving stock (Eq, Show)
