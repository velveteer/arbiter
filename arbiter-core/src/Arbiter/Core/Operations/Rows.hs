{-# LANGUAGE OverloadedStrings #-}

-- | Row decoding and payload columns shared by the operation modules.
module Arbiter.Core.Operations.Rows
  ( decodeRow
  , typedRow
  , typedDLQRow
  , typedArchiveRow
  , queryOne
  , payloadWrite
  , payloadEdit
  ) where

import Data.Aeson (FromJSON (..), ToJSON (..), Value)
import Data.Text (Text)

import Arbiter.Core.Codec (payloadWriteCodec)
import Arbiter.Core.Concurrency.Spec (ConcurrencyKey (..), HasConcurrency, concurrencyFor, concurrencyKeyText)
import Arbiter.Core.Exceptions (orThrowParsing, throwParsing)
import Arbiter.Core.Job.Archive qualified as Archive
import Arbiter.Core.Job.DLQ qualified as DLQ
import Arbiter.Core.Job.Kind (HasKind, kindOf)
import Arbiter.Core.Job.Types (JobPayload, JobRead, PayloadColumns (..), Stored, decodeStored, payload)
import Arbiter.Core.Job.Types.Internal (JobRecord (..))
import Arbiter.Core.MonadArbiter (MonadArbiter)
import Arbiter.Core.MonadArbiter qualified as MA
import Arbiter.Core.RateLimit.Spec (HasRateLimit, RateLimitKey (..), rateLimitCost, rateLimitFor, rateLimitKeyText)
import Arbiter.Core.Selector (runSelector)
import Arbiter.Core.Sql.Insert (RowEdit, rowEdit)
import Arbiter.Core.Sql.Query qualified as Q

-- | Decode a row's stored payload, or the reason the type rejects it.
decodeRow :: (FromJSON payload) => JobRead (Stored payload) -> Either Text (JobRead payload)
decodeRow row = (\typed -> row {payload = typed}) <$> decodeStored (payload row)

-- | 'decodeRow', throwing 'Arbiter.Core.Exceptions.ParsingException' for a payload the type rejects.
typedRow :: (FromJSON payload, MonadArbiter m) => JobRead (Stored payload) -> m (JobRead payload)
typedRow = orThrowParsing . decodeRow

-- | 'typedRow' over a DLQ entry's job snapshot.
typedDLQRow :: (FromJSON payload, MonadArbiter m) => DLQ.DLQJob (Stored payload) -> m (DLQ.DLQJob payload)
typedDLQRow entry = (\snapshot -> entry {DLQ.jobSnapshot = snapshot}) <$> typedRow (DLQ.jobSnapshot entry)

-- | 'typedRow' over an archive entry's job snapshot.
typedArchiveRow
  :: (FromJSON payload, MonadArbiter m) => Archive.ArchiveJob (Stored payload) -> m (Archive.ArchiveJob payload)
typedArchiveRow entry = (\snapshot -> entry {Archive.jobSnapshot = snapshot}) <$> typedRow (Archive.jobSnapshot entry)

-- | Run a single-row @Query@, throwing a parse error on any other result.
queryOne :: (MonadArbiter m) => Text -> Q.Query a -> m a
queryOne label query = do
  rows <- MA.executeQuery query
  case rows of
    [row] -> pure row
    _ -> throwParsing $ label <> ": unexpected result"

-- | The columns a job derives from its payload.
payloadColumns
  :: forall payload
   . (HasConcurrency payload, HasKind payload, HasRateLimit payload)
  => payload
  -> PayloadColumns
payloadColumns payloadValue =
  let rlKey = runSelector payloadValue (rateLimitFor @payload)
      ccKey = runSelector payloadValue (concurrencyFor @payload)
   in PayloadColumns
        { pcKind = kindOf payloadValue
        , pcRateLimitKey = rateLimitKeyText <$> rlKey
        , pcRateLimitPrefix = rlkPrefix <$> rlKey
        , pcRateLimitCost = rateLimitCost payloadValue
        , pcConcurrencyKey = concurrencyKeyText <$> ccKey
        , pcConcurrencyPrefix = ckPrefix <$> ccKey
        }

-- | A payload's stored encoding and the columns derived from it, as every job write
-- stores them.
payloadWrite :: (JobPayload payload) => payload -> (Value, PayloadColumns)
payloadWrite value = (toJSON value, payloadColumns value)

-- | The edit that writes a payload and every column derived from it, as an insert does.
payloadEdit :: (JobPayload payload) => payload -> RowEdit
payloadEdit = rowEdit payloadWriteCodec . payloadWrite
