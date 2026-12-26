{-# LANGUAGE OverloadedStrings #-}

-- | W3C trace context carried on enqueued jobs, and the producer and consumer spans
-- around them. The OpenTelemetry API is inert until an SDK installs a provider.
module Arbiter.Core.Trace
  ( -- * Job trace context
    TraceContext (..)

    -- * Producer
  , currentTraceContext
  , withPublishSpan

    -- * Consumer
  , withJobParent

    -- * Span enrichment
    -- $enrichment
  , markSpanError
  , recordJobFailure
  , recordJobCancelled

    -- * Internal

    -- | Internal to the arbiter packages. Not covered by the PVP.
  , Tracer
  , instrumentationScope
  , ConsumeSpan
  , ConsumeShape (..)
  , toConsumeShape
  , consumeSpanFor
  , withConsumeSpan
  , resolveTracer
  , capturingContext
  , capturingContextIO
  , stampTraceContext
  ) where

import Control.Applicative ((<|>))
import Control.Exception (fromException)
import Control.Monad (guard)
import Control.Monad.IO.Class (MonadIO, liftIO)
import Data.ByteString qualified as BS
import Data.HashMap.Strict qualified as HM
import Data.List.NonEmpty (NonEmpty ((:|)))
import Data.List.NonEmpty qualified as NE
import Data.Maybe (mapMaybe, maybeToList)
import Data.Text (Text)
import Data.Text.Encoding (decodeUtf8, encodeUtf8)
import Data.Text.Lazy (toStrict)
import Data.Text.Lazy.Builder (toLazyText)
import Data.Text.Lazy.Builder.Int (decimal)
import OpenTelemetry.Attributes (Attribute, toAttribute)
import OpenTelemetry.Attributes.Map (AttributeMap)
import OpenTelemetry.Context (Context, insertSpan, lookupSpan)
import OpenTelemetry.Context.ThreadLocal (attachContext, detachContext, getContext)
import OpenTelemetry.Propagator.W3CTraceContext (decodeSpanContext, encodeSpanContext)
import OpenTelemetry.Trace.Core
  ( ExceptionClassification (..)
  , ExceptionHandler
  , ExceptionResponse (..)
  , InstrumentationLibrary
  , NewEvent (..)
  , NewLink (..)
  , SpanArguments (..)
  , SpanContext
  , SpanKind (..)
  , SpanStatus (..)
  , Tracer
  , TracerOptions (..)
  , addEvent
  , defaultSpanArguments
  , getActiveSpan
  , getGlobalTracerProvider
  , getSpanContext
  , inSpan''
  , isValid
  , makeTracer
  , setStatus
  , tracerIsEnabled
  , tracerOptions
  , withActiveSpan
  , wrapSpanContext
  )
import UnliftIO (MonadUnliftIO, UnliftIO (..), askUnliftIO, bracket)
import UnliftIO.Async (AsyncCancelled (..))

import Arbiter.Core.Exceptions
  ( JobForceCancelled (..)
  , JobGoneException (..)
  , JobReleaseException (..)
  )
import Arbiter.Core.Job.Schema (TableName)
import Arbiter.Core.Job.Types (Job, JobRead, JobWrite, QueuePayload, TraceContext (..), kindOf)
import Arbiter.Core.Job.Types qualified as JT

-- $enrichment
-- Reach for @hs-opentelemetry-api@ directly for custom spans and attributes.

-- | Fill a job's trace context. A job that carries one of its own keeps it.
stampTraceContext :: Maybe TraceContext -> JobWrite payload -> JobWrite payload
stampTraceContext Nothing job = job
stampTraceContext ctx job = JT.setTraceContext (JT.traceContext job <|> ctx) job

-- | The ambient span's trace context, or 'Nothing' when no span is active or its span
-- context is invalid. Read from the thread-local context of the enqueuing thread.
currentTraceContext :: IO (Maybe TraceContext)
currentTraceContext = maybe (pure Nothing) encoded =<< getActiveSpan
  where
    encoded activeSpan = do
      valid <- isValid <$> getSpanContext activeSpan
      if not valid
        then pure Nothing
        else do
          (parent, state) <- encodeSpanContext activeSpan
          pure
            ( Just
                TraceContext
                  { traceparent = decodeUtf8 parent
                  , tracestate = decodeUtf8 state <$ guard (not (BS.null state))
                  }
            )

-- | Resolve the arbiter tracer, or 'Nothing' when nothing is collecting.
resolveTracer :: (MonadIO m) => m (Maybe Tracer)
resolveTracer = do
  provider <- getGlobalTracerProvider
  let tracer = makeTracer provider instrumentationScope arbiterTracerOptions
  pure (if tracerIsEnabled tracer then Just tracer else Nothing)

-- | Instrumentation scope for arbiter's tracer, meter and logger.
instrumentationScope :: InstrumentationLibrary
instrumentationScope = "arbiter"

arbiterTracerOptions :: TracerOptions
arbiterTracerOptions = tracerOptions {tracerExceptionHandlerOptions = [routineControlFlow]}

-- | Record control-flow exceptions for releases, reclaims, and job cancellations
-- without an error status. Ignore worker cancellation exceptions.
routineControlFlow :: ExceptionHandler
routineControlFlow exception
  | Just (JobReleaseException _) <- fromException exception = recorded
  | Just (JobGoneException _ _) <- fromException exception = recorded
  | Just (JobForceCancelled _ _) <- fromException exception = recorded
  | Just AsyncCancelled <- fromException exception = Just (ExceptionResponse IgnoredException mempty)
  | otherwise = Nothing
  where
    recorded = Just (ExceptionResponse RecordedException mempty)

-- | Run an action inside a named span, unwrapped when no tracer was resolved.
spanning :: (MonadUnliftIO m) => Maybe Tracer -> Text -> SpanArguments -> m a -> m a
spanning mTracer name args action =
  maybe action (\tracer -> inSpan'' tracer name args (const action)) mTracer

-- | Run an action inside a @publish \<queue\>@ producer span over the given jobs.
withPublishSpan :: (MonadUnliftIO m, QueuePayload payload) => TableName -> [JobWrite payload] -> m a -> m a
withPublishSpan queue jobs action =
  resolveTracer >>= \tracer -> spanning tracer ("publish " <> queue) (producerArgs queue jobs) action

-- | Mark the currently active span failed. A no-op when none is active.
markSpanError :: (MonadIO m) => Text -> m ()
markSpanError msg = withActiveSpan (\activeSpan -> setStatus activeSpan (Error msg))

-- | Record one job's failure as an event on the active span. A no-op when none is active.
-- The span status is left alone.
recordJobFailure :: (MonadIO m) => JobRead payload -> Text -> m ()
recordJobFailure = jobEvent "job.failed" "arbiter.job.failure_reason"

-- | Record one job's cancellation as an event on the active span. A no-op when none is
-- active.
recordJobCancelled :: (MonadIO m) => JobRead payload -> Text -> m ()
recordJobCancelled = jobEvent "job.cancelled" "arbiter.job.cancel_reason"

jobEvent :: (MonadIO m) => Text -> Text -> JobRead payload -> Text -> m ()
jobEvent name reasonKey job msg = withActiveSpan (`addEvent` event)
  where
    event =
      NewEvent
        { newEventName = name
        , newEventAttributes =
            HM.fromList
              [ ("messaging.message.id", messageId job)
              , (reasonKey, toAttribute msg)
              ]
        , newEventTimestamp = Nothing
        }

-- | Queue attributes for consumer spans. Resolve them one time for each pool
-- and reuse them for claimed jobs.
data ConsumeSpan = ConsumeSpan
  { consumeName :: Text
  , consumeAttrs :: AttributeMap
  , consumeShape :: ConsumeShape
  }

-- | What one consumer span covers.
data ConsumeShape
  = -- | One span for one job.
    PerJob
  | -- | One span for a batch of jobs.
    PerBatch
  deriving stock (Eq, Show)

-- | The shape over this many jobs. One job narrows the span to that job.
toConsumeShape :: Int -> ConsumeShape
toConsumeShape n = if n > 1 then PerBatch else PerJob

-- | A queue's consumer-span name and attributes, under the given shape.
consumeSpanFor :: TableName -> ConsumeShape -> ConsumeSpan
consumeSpanFor queue shape =
  ConsumeSpan
    { consumeName = "process " <> queue
    , consumeAttrs = messagingAttrs queue "process" "process"
    , consumeShape = shape
    }

-- | Run a job handler inside a @process \<queue\>@ consumer span linked to its producer.
-- A batch span links each job's producer, up to a fixed cap.
withConsumeSpan
  :: (MonadUnliftIO m) => Maybe Tracer -> ConsumeSpan -> NonEmpty (JobRead payload) -> m a -> m a
withConsumeSpan mTracer consumeSpan jobs =
  spanning mTracer (consumeName consumeSpan) args
  where
    (firstJob :| _) = jobs
    args = case consumeShape consumeSpan of
      PerBatch -> batchConsumerArgs consumeSpan jobs
      PerJob -> consumerArgs consumeSpan firstJob

-- | Capture the caller context for an action on a child thread. Return the
-- unchanged action if the context has no span.
capturingContext :: (MonadUnliftIO m) => m (m a -> m a)
capturingContext = (\ctx -> maybe id (const (withContext ctx)) (lookupSpan ctx)) <$> getContext

-- | 'capturingContext' for an action run from IO.
capturingContextIO :: (MonadUnliftIO m) => m (IO a -> IO a)
capturingContextIO = do
  inherit <- capturingContext
  UnliftIO run <- askUnliftIO
  pure (run . inherit . liftIO)

-- | Run an action under @ctx@, restoring the caller's own afterwards.
withContext :: (MonadUnliftIO m) => Context -> m a -> m a
withContext ctx action = bracket (attachContext ctx) detachContext (const action)

-- | Run an action with the job's stored trace context as the ambient parent.
withJobParent :: (MonadUnliftIO m) => JobRead payload -> m a -> m a
withJobParent job action = maybe action attached (spanContextForJob job)
  where
    attached spanContext = flip withContext action . insertSpan (wrapSpanContext spanContext) =<< getContext

-- | A span link reconstructed from a job's stored W3C trace context.
spanLinkForJob :: JobRead payload -> Maybe NewLink
spanLinkForJob job =
  (\spanContext -> NewLink {linkContext = spanContext, linkAttributes = mempty}) <$> spanContextForJob job

spanContextForJob :: JobRead payload -> Maybe SpanContext
spanContextForJob job = do
  ctx <- JT.traceContext job
  decodeSpanContext (Just (encodeUtf8 (traceparent ctx))) (encodeUtf8 <$> tracestate ctx)

-- | A lone job contributes its own attributes. A batch reports its size, per the
-- messaging conventions.
producerArgs :: (QueuePayload payload) => TableName -> [JobWrite payload] -> SpanArguments
producerArgs queue jobs =
  defaultSpanArguments {kind = Producer, attributes = messagingAttrs queue "send" "publish" <> published}
  where
    published = case jobs of
      [job] -> writeAttrs job
      _ -> HM.fromList [("messaging.batch.message_count", toAttribute (length jobs))]

-- | What a job carries whichever end of the queue reads it.
jobShapeAttrs :: Job payload key q ins adm -> [(Text, Attribute)]
jobShapeAttrs job =
  ("arbiter.job.priority", toAttribute (fromIntegral (JT.priority job) :: Int))
    : foldMap (\group -> [("arbiter.job.group_key", toAttribute group)]) (JT.groupKey job)

writeAttrs :: (QueuePayload payload) => JobWrite payload -> AttributeMap
writeAttrs job = HM.fromList (kindAttr (kindOf (JT.payload job)) <> jobShapeAttrs job)

-- | The payload's variant label, absent for a payload that declares none.
kindAttr :: Maybe Text -> [(Text, Attribute)]
kindAttr label = [("arbiter.job.kind", toAttribute value) | value <- maybeToList label]

consumerArgs :: ConsumeSpan -> JobRead payload -> SpanArguments
consumerArgs consumeSpan job =
  defaultSpanArguments
    { kind = Consumer
    , links = maybeToList (spanLinkForJob job)
    , attributes = consumeAttrs consumeSpan <> jobAttrs job
    }

batchConsumerArgs :: ConsumeSpan -> NonEmpty (JobRead payload) -> SpanArguments
batchConsumerArgs consumeSpan jobs =
  defaultSpanArguments
    { kind = Consumer
    , links = kept
    , attributes = consumeAttrs consumeSpan <> HM.fromList (count : droppedAttr)
    }
  where
    (kept, over) = splitAt maxSpanLinks (mapMaybe spanLinkForJob (NE.toList jobs))
    count = ("messaging.batch.message_count", toAttribute (length jobs :: Int))
    droppedAttr = [("arbiter.batch.links_dropped", toAttribute (length over :: Int)) | not (null over)]

-- | The link count a span keeps under the SDK's default limits.
maxSpanLinks :: Int
maxSpanLinks = 128

-- | The operation type is one of the messaging semantic conventions' values. The name is arbiter's.
messagingAttrs :: Text -> Text -> Text -> AttributeMap
messagingAttrs queue operationType operationName =
  HM.fromList
    [ ("messaging.system", toAttribute ("arbiter" :: Text))
    , ("messaging.destination.name", toAttribute queue)
    , ("messaging.operation.type", toAttribute operationType)
    , ("messaging.operation.name", toAttribute operationName)
    ]

-- | Textual, per the messaging semantic conventions.
messageId :: JobRead payload -> Attribute
messageId = toAttribute . toStrict . toLazyText . decimal . JT.unJobId . JT.primaryKey

jobAttrs :: JobRead payload -> AttributeMap
jobAttrs job =
  HM.fromList $
    [ ("messaging.message.id", messageId job)
    , ("messaging.message.retry.count", toAttribute (max 0 (fromIntegral (JT.attempts job) - 1) :: Int))
    ]
      <> kindAttr (JT.jobKind (JT.payloadKeys job))
      <> jobShapeAttrs job
