{-# LANGUAGE OverloadedStrings #-}

-- | Exceptions thrown by job handlers and by the worker engine.
--
-- 'JobException' selects retry, DLQ, or tree\/branch cancellation.
-- 'JobNackException' requests reprocessing without a recorded failure.
-- Engine signals use separate exception types.
module Arbiter.Core.Exceptions
  ( -- * User-facing job decisions
    JobException (..)
  , JobRetryableException (..)
  , JobPermanentException (..)
  , TreeCancelException (..)
  , BranchCancelException (..)
  , JobNackException (..)

    -- * Engine-internal signals
  , ParsingException (..)
  , InternalException (..)
  , JobGoneException (..)
  , JobScopedFailure (..)
  , JobForceCancelled (..)
  , JobDeadlineExceeded (..)

    -- * Helpers
  , throwRetryable
  , throwRetryableAfter
  , throwPermanent
  , throwTreeCancel
  , throwBranchCancel
  , throwNack
  , throwNackAfter

    -- * Internal

    -- | Internal to the arbiter packages. Not covered by the PVP.
  , throwParsing
  , orThrowParsing
  , throwInternal
  , orThrowInternal
  , throwJobGone
  , throwJobGoneIds
  , throwScopedFailure
  , namedJobIds
  , displayEx
  ) where

import Control.Exception (Exception (..), SomeException (..), asyncExceptionFromException, asyncExceptionToException)
import Control.Monad.IO.Class (MonadIO)
import Data.Int (Int64)
import Data.Text (Text)
import Data.Text qualified as T
import Data.Time (NominalDiffTime)
import GHC.Generics (Generic)
import UnliftIO.Exception qualified as UE

import Arbiter.Core.Enum (showText)

-- | Decisions a handler can signal by throwing. The worker catches it and retries,
-- dead-letters or cancels the job.
data JobException
  = -- | Retries the job after its delay, or with backoff.
    Retryable JobRetryableException
  | -- | Moves the job to the DLQ.
    Permanent JobPermanentException
  | -- | Deletes the entire job tree from root to leaves.
    TreeCancel TreeCancelException
  | -- | Cancels the parent and every descendant. A job with no parent cancels only
    -- itself and its descendants.
    BranchCancel BranchCancelException
  deriving stock (Show)

instance Exception JobException where
  backtraceDesired _ = False
  displayException = \case
    Retryable inner -> displayException inner
    Permanent inner -> displayException inner
    TreeCancel inner -> displayException inner
    BranchCancel inner -> displayException inner

-- | Transient failure. The job is retried after the delay in seconds, or with the
-- job's backoff when there is none.
data JobRetryableException = JobRetryableException Text (Maybe NominalDiffTime)
  deriving stock (Eq, Generic, Show)

instance Exception JobRetryableException where
  displayException (JobRetryableException msg _) = T.unpack msg

-- | Permanent failure. The job goes straight to the DLQ.
newtype JobPermanentException = JobPermanentException Text
  deriving stock (Eq, Generic, Show)

instance Exception JobPermanentException where
  displayException (JobPermanentException msg) = T.unpack msg

-- | Cancel the whole job tree, root to leaves.
newtype TreeCancelException = TreeCancelException Text
  deriving stock (Eq, Generic, Show)

instance Exception TreeCancelException where
  displayException (TreeCancelException msg) = T.unpack msg

-- | Cancel the parent and every descendant. A job with no parent cancels only itself
-- and its descendants. A grandparent above is resumed.
newtype BranchCancelException = BranchCancelException Text
  deriving stock (Eq, Generic, Show)

instance Exception BranchCancelException where
  displayException (BranchCancelException msg) = T.unpack msg

-- | Reprocess the job later without recording a failure (a soft nack). The
-- worker skips retry\/DLQ, hands back the attempt the claim consumed, and leaves
-- the job to become visible again after the delay in seconds, or when its lease
-- lapses when there is none.
newtype JobNackException = JobNackException (Maybe NominalDiffTime)
  deriving stock (Eq, Generic, Show)

instance Exception JobNackException where
  backtraceDesired _ = False
  displayException (JobNackException _) = "job nacked for reprocessing"

-- | Row decoding failure (engine-internal). Classified as a permanent failure
-- by the worker.
newtype ParsingException = ParsingException Text
  deriving stock (Eq, Generic, Show)

instance Exception ParsingException where
  displayException (ParsingException msg) = T.unpack msg

-- | Generic engine-internal failure, such as a missing connection or bad parameters.
newtype InternalException = InternalException Text
  deriving stock (Eq, Generic, Show)

instance Exception InternalException where
  displayException (InternalException msg) = T.unpack msg

-- | Job was deleted or reclaimed between claim and ack. The worker recognizes this
-- signal and skips retry\/DLQ. The message is the reason reported to
-- 'Arbiter.Core.Job.Types.onJobUnavailable'. The ids are the jobs that are gone.
-- Empty when the thrower did not name them.
data JobGoneException = JobGoneException Text [Int64]
  deriving stock (Eq, Generic, Show)

instance Exception JobGoneException where
  backtraceDesired _ = False
  displayException (JobGoneException msg ids) = T.unpack (msg <> namedJobIds ids)

-- | A failure that settles the jobs it names and no others.
data JobScopedFailure = JobScopedFailure JobException [Int64]
  deriving stock (Show)

instance Exception JobScopedFailure where
  backtraceDesired _ = False
  displayException (JobScopedFailure inner ids) = displayException inner <> T.unpack (namedJobIds ids)

-- | Async exception for an operator force-cancel. Names the cancelled jobs, then the
-- jobs the same check found reclaimed or gone.
data JobForceCancelled = JobForceCancelled [Int64] [Int64]
  deriving stock (Show)

instance Exception JobForceCancelled where
  backtraceDesired _ = False
  toException = asyncExceptionToException
  fromException = asyncExceptionFromException
  displayException (JobForceCancelled cancelled gone) =
    T.unpack ("job force-cancelled" <> namedJobIds cancelled <> goneNamed)
    where
      goneNamed
        | null gone = ""
        | otherwise = " (reclaimed or gone" <> namedJobIds gone <> ")"

-- | A batch's claim hooks and handler ran past the pool's maximum job duration. Classified as a retryable failure.
newtype JobDeadlineExceeded = JobDeadlineExceeded Text
  deriving stock (Eq, Generic, Show)

instance Exception JobDeadlineExceeded where
  backtraceDesired _ = False
  displayException (JobDeadlineExceeded msg) = T.unpack msg

-- | Fail the job and let it retry.
throwRetryable :: (MonadIO m) => Text -> m a
throwRetryable msg = UE.throwIO (Retryable (JobRetryableException msg Nothing))

-- | Fail the job and retry it after a delay in seconds, in place of the job's backoff.
-- The failure uses an attempt.
throwRetryableAfter :: (MonadIO m) => NominalDiffTime -> Text -> m a
throwRetryableAfter delay msg = UE.throwIO (Retryable (JobRetryableException msg (Just delay)))

-- | Fail the job straight to the DLQ.
throwPermanent :: (MonadIO m) => Text -> m a
throwPermanent msg = UE.throwIO (Permanent (JobPermanentException msg))

-- | Cancel the whole job tree.
throwTreeCancel :: (MonadIO m) => Text -> m a
throwTreeCancel msg = UE.throwIO (TreeCancel (TreeCancelException msg))

-- | Cancel the parent and every descendant. A job with no parent cancels only itself
-- and its descendants.
throwBranchCancel :: (MonadIO m) => Text -> m a
throwBranchCancel msg = UE.throwIO (BranchCancel (BranchCancelException msg))

-- | Return the job to the queue without consuming an attempt.
throwNack :: (MonadIO m) => m a
throwNack = UE.throwIO (JobNackException Nothing)

-- | Return the job to the queue without consuming an attempt, visible again after a
-- delay in seconds. With no failed attempt, the job does not hold its group while it waits.
-- 'throwRetryableAfter' holds the group.
throwNackAfter :: (MonadIO m) => NominalDiffTime -> m a
throwNackAfter delay = UE.throwIO (JobNackException (Just delay))

-- | Fail on an undecodable payload.
throwParsing :: (MonadIO m) => Text -> m a
throwParsing msg = UE.throwIO (ParsingException msg)

-- | The 'Right' value, or 'throwParsing' on the 'Left' message.
orThrowParsing :: (MonadIO m) => Either Text a -> m a
orThrowParsing = either throwParsing pure

-- | Fail on an arbiter-internal error.
throwInternal :: (MonadIO m) => Text -> m a
throwInternal msg = UE.throwIO (InternalException msg)

-- | The 'Right' value, or 'throwInternal' on the rendered 'Left'.
orThrowInternal :: (MonadIO m) => (e -> Text) -> Either e a -> m a
orThrowInternal render = either (throwInternal . render) pure

-- | Throw 'JobGoneException' naming the jobs that went away.
throwJobGoneIds :: (MonadIO m) => Text -> [Int64] -> m a
throwJobGoneIds msg ids = UE.throwIO (JobGoneException msg ids)

-- | Signal that the claim is no longer valid, naming no ids.
throwJobGone :: (MonadIO m) => Text -> m a
throwJobGone msg = throwJobGoneIds msg []

-- | Fail only the jobs named, leaving the rest of the batch its attempt.
throwScopedFailure :: (MonadIO m) => JobException -> [Int64] -> m a
throwScopedFailure inner ids = UE.throwIO (JobScopedFailure inner ids)

-- | The ids a signal names, appended to its message. Empty when it names none.
namedJobIds :: [Int64] -> Text
namedJobIds [] = ""
namedJobIds ids = ": " <> T.intercalate ", " (map showText ids)

-- | An exception's inner message. It carries no backtrace.
displayEx :: SomeException -> Text
displayEx (SomeException inner) = T.pack (displayException inner)
