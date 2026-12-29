{-# LANGUAGE OverloadedStrings #-}

-- | Exceptions thrown by job handlers and by the worker engine.
--
-- 'JobException' selects retry, DLQ, or tree\/branch cancellation.
-- 'JobReleaseException' requests reprocessing without a recorded failure.
-- Engine signals use separate exception types.
module Arbiter.Core.Exceptions
  ( -- * User-facing job decisions
    JobException (..)
  , JobRetryException (..)
  , JobDeadLetterException (..)
  , JobCancelTreeException (..)
  , JobCancelBranchException (..)
  , JobReleaseException (..)

    -- * Engine-internal signals
  , ParsingException (..)
  , InternalException (..)
  , JobGoneException (..)
  , JobScopedFailure (..)
  , JobForceCancelled (..)
  , JobDeadlineExceeded (..)
  , CommitUnanswered (..)

    -- * Helpers
  , throwRetry
  , throwRetryAfter
  , throwDeadLetter
  , throwCancelTree
  , throwCancelBranch
  , throwReleaseAfterLease
  , throwReleaseAfter

    -- * Internal

    -- | Internal to the arbiter packages. Not covered by the PVP.
  , throwParsing
  , orThrowParsing
  , throwInternal
  , orThrowInternal
  , refuseAborted
  , throwJobGone
  , throwJobGoneIds
  , throwScopedFailure
  , namedJobIds
  , displayEx
  ) where

import Control.Exception (Exception (..), SomeException (..), asyncExceptionFromException, asyncExceptionToException)
import Control.Monad (when)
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
    JobRetry JobRetryException
  | -- | Moves the job to the DLQ.
    JobDeadLetter JobDeadLetterException
  | -- | Deletes the entire job tree from root to leaves.
    JobCancelTree JobCancelTreeException
  | -- | Cancels the parent and every descendant. A job with no parent cancels only
    -- itself and its descendants.
    JobCancelBranch JobCancelBranchException
  deriving stock (Show)

instance Exception JobException where
  backtraceDesired _ = False
  displayException = \case
    JobRetry inner -> displayException inner
    JobDeadLetter inner -> displayException inner
    JobCancelTree inner -> displayException inner
    JobCancelBranch inner -> displayException inner

-- | Transient failure. The job is retried after the delay in seconds, or with the
-- job's backoff when there is none.
data JobRetryException = JobRetryException Text (Maybe NominalDiffTime)
  deriving stock (Eq, Generic, Show)

instance Exception JobRetryException where
  displayException (JobRetryException msg _) = T.unpack msg

-- | Permanent failure. The job goes straight to the DLQ.
newtype JobDeadLetterException = JobDeadLetterException Text
  deriving stock (Eq, Generic, Show)

instance Exception JobDeadLetterException where
  displayException (JobDeadLetterException msg) = T.unpack msg

-- | Cancel the whole job tree, root to leaves.
newtype JobCancelTreeException = JobCancelTreeException Text
  deriving stock (Eq, Generic, Show)

instance Exception JobCancelTreeException where
  displayException (JobCancelTreeException msg) = T.unpack msg

-- | Cancel the parent and every descendant. A job with no parent cancels only itself
-- and its descendants. A grandparent above is resumed.
newtype JobCancelBranchException = JobCancelBranchException Text
  deriving stock (Eq, Generic, Show)

instance Exception JobCancelBranchException where
  displayException (JobCancelBranchException msg) = T.unpack msg

-- | Reprocess the job later without recording a failure. The
-- worker skips retry\/DLQ, hands back the attempt the claim consumed, and leaves
-- the job to become visible again after the delay in seconds, or when its lease
-- lapses when there is none.
newtype JobReleaseException = JobReleaseException (Maybe NominalDiffTime)
  deriving stock (Eq, Generic, Show)

instance Exception JobReleaseException where
  backtraceDesired _ = False
  displayException (JobReleaseException _) = "job released for reprocessing"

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

-- | A commit got no answer in time, or the action had already ended the transaction. The
-- writes may have committed.
newtype CommitUnanswered = CommitUnanswered Text
  deriving stock (Eq, Generic, Show)

instance Exception CommitUnanswered where
  displayException (CommitUnanswered msg) = T.unpack msg

-- | Fail the job and let it retry.
throwRetry :: (MonadIO m) => Text -> m a
throwRetry msg = UE.throwIO (JobRetry (JobRetryException msg Nothing))

-- | Fail the job and retry it after a delay in seconds, in place of the job's backoff.
-- The delay is at most one year. The failure uses an attempt.
throwRetryAfter :: (MonadIO m) => NominalDiffTime -> Text -> m a
throwRetryAfter delay msg = UE.throwIO (JobRetry (JobRetryException msg (Just delay)))

-- | Fail the job straight to the DLQ.
throwDeadLetter :: (MonadIO m) => Text -> m a
throwDeadLetter msg = UE.throwIO (JobDeadLetter (JobDeadLetterException msg))

-- | Cancel the whole job tree.
throwCancelTree :: (MonadIO m) => Text -> m a
throwCancelTree msg = UE.throwIO (JobCancelTree (JobCancelTreeException msg))

-- | Cancel the parent and every descendant. A job with no parent cancels only itself
-- and its descendants.
throwCancelBranch :: (MonadIO m) => Text -> m a
throwCancelBranch msg = UE.throwIO (JobCancelBranch (JobCancelBranchException msg))

-- | Return the job to the queue without consuming an attempt.
throwReleaseAfterLease :: (MonadIO m) => m a
throwReleaseAfterLease = UE.throwIO (JobReleaseException Nothing)

-- | Return the job to the queue without consuming an attempt, visible again after a
-- delay in seconds, at most one year. With no failed attempt, the job does not hold its
-- group while it waits. 'throwRetryAfter' holds the group.
throwReleaseAfter :: (MonadIO m) => NominalDiffTime -> m a
throwReleaseAfter delay = UE.throwIO (JobReleaseException (Just delay))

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

-- | Fail when the transaction is aborted. A commit would roll it back with no error.
refuseAborted :: (MonadIO m) => Bool -> m ()
refuseAborted aborted =
  when aborted $ throwInternal "the transaction was aborted by a failed statement, so it cannot commit"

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
