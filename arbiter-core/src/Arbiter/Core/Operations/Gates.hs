{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}

-- | Cross-pool gates for coordinated maintenance and shared query results.
module Arbiter.Core.Operations.Gates
  ( runGated
  , runGatedBounded
  , runAfterGate
  , runGatedShared
  , runGatedState
  , runGatedStateBounded
  , setLocalStatementTimeout
  , gateNameFor
  , Shared (..)
  ) where

import Control.Exception qualified as E
import Control.Monad (void)
import Data.Aeson (FromJSON, ToJSON, Value, parseJSON, toJSON)
import Data.Aeson.Types (parseEither, parseMaybe)
import Data.Bifunctor (second)
import Data.Int (Int32)
import Data.List (sort)
import Data.Maybe (fromMaybe)
import Data.Text (Text)
import Data.Text qualified as T
import Data.Time (NominalDiffTime, UTCTime)
import UnliftIO (tryAny, withRunInIO)
import UnliftIO qualified as UIO

import Arbiter.Core.Job.Schema (SchemaName)
import Arbiter.Core.MonadArbiter (MonadArbiter, withDbTransaction)
import Arbiter.Core.MonadArbiter qualified as MA
import Arbiter.Core.Sql.Gates qualified as Sql
import Arbiter.Core.Sql.QQ qualified as QQ
import Arbiter.Core.SqlLiterals (intLiteral)
import Arbiter.Core.Threads (micros, millisPerSecond)

-- ---------------------------------------------------------------------------
-- Global Gate Operations
-- ---------------------------------------------------------------------------

-- | Set a wall-clock limit for statements in the current transaction. The
-- database aborts a statement that exceeds the limit. The longest limit is about 24 days.
setLocalStatementTimeout :: (MonadArbiter m) => NominalDiffTime -> m ()
setLocalStatementTimeout limit =
  let millis = min (fromIntegral (maxBound :: Int32)) (ceiling (limit * millisPerSecond)) :: Int
      millisText = intLiteral millis
   in void $
        MA.executeQuery
          [QQ.sql|SELECT set_config('statement_timeout', '${millisText}', true) AS @{set_config :: CText}|]

-- | 'runGated' with each statement of @work@ bounded by @limit@. The bound is
-- transaction-local.
runGatedBounded :: (MonadArbiter m) => SchemaName -> Text -> NominalDiffTime -> NominalDiffTime -> m a -> m (Maybe a)
runGatedBounded schemaName task interval limit work =
  runGated schemaName task interval (setLocalStatementTimeout limit >> work)

-- | Run @work@ at most once per @interval@ across the schema's pools, keyed by @task@.
-- Claims the watermark row in @arbiter_gates@ with @SELECT FOR UPDATE SKIP LOCKED@.
-- 'Nothing' when the gate ran too recently or another pool holds the task.
runGated
  :: (MonadArbiter m)
  => SchemaName
  -> Text
  -- ^ Task identifier (used as the gate row key).
  -> NominalDiffTime
  -- ^ Minimum interval between runs, in seconds.
  -> m a
  -- ^ Work to perform when this caller wins the gate.
  -> m (Maybe a)
runGated schemaName task interval work =
  runGatedInner schemaName task interval (const ((,Nothing) <$> work))

-- | 'runGated' where the task resumes from the state its last run left in the gate row,
-- read under the claim and written with the watermark. A payload that no longer parses
-- reads as no state.
runGatedState
  :: (FromJSON s, MonadArbiter m, ToJSON s)
  => SchemaName
  -> Text
  -> NominalDiffTime
  -> (Maybe s -> m (a, s))
  -> m (Maybe a)
runGatedState schemaName task interval work =
  runGatedInner schemaName task interval (fmap (second (Just . toJSON)) . work . (>>= parseMaybe parseJSON))

-- | 'runGatedState' with each statement of @work@ bounded by @limit@.
runGatedStateBounded
  :: (FromJSON s, MonadArbiter m, ToJSON s)
  => SchemaName
  -> Text
  -> NominalDiffTime
  -> NominalDiffTime
  -> (Maybe s -> m (a, s))
  -> m (Maybe a)
runGatedStateBounded schemaName task interval limit work =
  runGatedState schemaName task interval (\state -> setLocalStatementTimeout limit >> work state)

-- | 'runGated' that commits the gate before @work@ starts. The work then holds its locks only for
-- its own transactions. Runs can overlap when one takes longer than @interval@. A failed run
-- restores the watermark, so the next caller runs the work again.
runAfterGate :: (MonadArbiter m) => SchemaName -> Text -> NominalDiffTime -> m a -> m (Maybe a)
runAfterGate schemaName task interval work =
  MA.queryMaybe (Sql.claimOrReadGateSQL schemaName task (realToFrac interval) 0) >>= \case
    Just (Just claimedAt, Just previous, _, _) ->
      Just <$> reopeningOnFailure schemaName task interval claimedAt previous work
    _ -> pure Nothing

-- | Put a claim's watermark back when @work@ fails. The restore is bounded by @interval@.
reopeningOnFailure
  :: (MonadArbiter m) => SchemaName -> Text -> NominalDiffTime -> UTCTime -> UTCTime -> m a -> m a
reopeningOnFailure schemaName task interval claimedAt previous work =
  -- Base onException. UnliftIO's masks the handler uninterruptibly.
  withRunInIO $ \run -> run work `E.onException` run reopen
  where
    reopen =
      void
        (tryAny (UIO.timeout (micros interval) (MA.executeStatement (Sql.releaseGateSQL schemaName task claimedAt previous))))

-- | The gate body both forms share. 'Nothing' back from @work@ leaves the row's state
-- as it was.
runGatedInner
  :: (MonadArbiter m)
  => SchemaName
  -> Text
  -> NominalDiffTime
  -> (Maybe Value -> m (a, Maybe Value))
  -> m (Maybe a)
runGatedInner schemaName task interval work = do
  void $ MA.executeStatement (Sql.ensureGateRowSQL schemaName task)
  gateOpen <- checkGateOuter
  if gateOpen
    then withDbTransaction $ tryClaimGate >>= traverse ran
    else pure Nothing
  where
    intervalSecs = realToFrac interval :: Double

    checkGateOuter = and <$> MA.executeQuery (Sql.checkGateSQL schemaName task intervalSecs)

    tryClaimGate = MA.queryMaybe (Sql.tryClaimGateSQL schemaName task intervalSecs)

    ran state = do
      (result, next) <- work state
      result <$ MA.executeStatement (maybe (Sql.bumpGateSQL schemaName task) (Sql.bumpGateStateSQL schemaName task) next)

-- | A gate name for a list of parts. The sorted list, duplicates kept, while it fits the
-- gate's key, an md5 digest of it beyond that.
gateNameFor :: (MonadArbiter m) => Text -> [Text] -> m Text
gateNameFor prefix parts
  | T.length joined <= maxGateNameLength = pure (prefix <> ":" <> joined)
  | otherwise = (\digest -> prefix <> ":#" <> fromMaybe joined digest) <$> MA.queryMaybe (Sql.gateNameDigestSQL joined)
  where
    joined = T.intercalate "," (sort parts)

-- | The longest gate name kept as plain text.
maxGateNameLength :: Int
maxGateNameLength = 200

-- | Where a shared result came from.
data Shared a
  = -- | Result from work run by this caller.
    Ran a
  | -- | Result read from the gate, with its age in seconds from the claim that produced it.
    Published Double a
  | -- | A published result this caller could not decode, with the parse error.
    Unreadable Text
  deriving stock (Eq, Functor, Show)

-- | Run gated work, or read a result another caller published within @maxAge@ of its
-- claim. 'Nothing' when there is no such result. The work runs after the gate transaction
-- commits. The exclusion interval starts at publication. A failed run or publication
-- restores the watermark. The restore is bounded by @interval@.
runGatedShared
  :: (FromJSON a, MonadArbiter m, ToJSON a)
  => SchemaName
  -> Text
  -> NominalDiffTime
  -- ^ Minimum interval between runs.
  -> NominalDiffTime
  -- ^ How long a published result stands.
  -> m a
  -> m (Maybe (Shared a))
runGatedShared schemaName task interval maxAge work =
  MA.queryMaybe claimOrRead >>= maybe (pure Nothing) shared
  where
    claimOrRead =
      Sql.claimOrReadGateSQL schemaName task (realToFrac interval) (realToFrac maxAge)
    shared (mClaimedAt, mPrevious, mPayload, mAge) = case (mClaimedAt, mPrevious) of
      (Just claimedAt, Just previous) -> Just . Ran <$> publish claimedAt previous
      _ -> pure (decoded <$> mPayload <*> mAge)
    publish claimedAt previous = reopeningOnFailure schemaName task interval claimedAt previous $ do
      result <- work
      result <$ MA.executeStatement (Sql.setGateMetadataSQL schemaName task (toJSON result) claimedAt)
    decoded value age = either (Unreadable . (\err -> task <> " gate payload: " <> T.pack err)) (Published age) (parseEither parseJSON value)
