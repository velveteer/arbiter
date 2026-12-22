{-# LANGUAGE MultiWayIf #-}
{-# LANGUAGE OverloadedStrings #-}

-- | Deduplication strategy carried by a job at enqueue.
module Arbiter.Core.Job.Dedup
  ( DedupKey (..)

    -- * Internal

    -- | Internal to the arbiter packages. Not covered by the PVP.
  , dedupParts
  , dedupFromParts
  , isReplaceDuplicate
  , dedupKeyText
  , dedupWindow
  , maxWindowSeconds
  ) where

import Data.Aeson (FromJSON (..), ToJSON (..), object, withObject, (.:), (.=))
import Data.Aeson.Types (Parser)
import Data.Int (Int64)
import Data.Text (Text)
import Data.Text qualified as T
import Data.Text.Read (decimal)
import Data.Time (NominalDiffTime)
import GHC.Generics (Generic)

-- | Deduplication strategy, checked on INSERT via @ON CONFLICT@ on the dedup key.
data DedupKey
  = -- | Skip if the main queue table holds a job with this key (@DO NOTHING@).
    -- DLQ and archive rows do not conflict.
    IgnoreDuplicate Text
  | -- | Replace the main queue table's job with this key (@DO UPDATE@), unless it is
    -- in flight (claimed under a live lease), force-cancel-flagged, has a different
    -- parent, has children, or is a suspended finalizer. Children in the DLQ count.
    ReplaceDuplicate Text
  | -- | Skip if the main queue table holds a job with this key, or if a job with this key
    -- was inserted with a window that is still open. The window starts at the insert and
    -- stays open when the job completes, fails or is cancelled. It is rounded up to whole
    -- seconds, from 1 second to 100 years. The other strategies do not read it, so use one
    -- strategy for a key.
    IgnoreWithin NominalDiffTime Text
  deriving stock (Eq, Generic, Show)

instance ToJSON DedupKey where
  toJSON dedup = object $ case dedup of
    IgnoreDuplicate key -> ["key" .= key, "strategy" .= ignoreStrategy]
    ReplaceDuplicate key -> ["key" .= key, "strategy" .= replaceStrategy]
    IgnoreWithin window key ->
      ["key" .= key, "strategy" .= withinStrategy, "windowSeconds" .= windowSeconds window]

instance FromJSON DedupKey where
  parseJSON = withObject "DedupKey" $ \obj -> do
    key <- obj .: "key"
    strategy <- obj .: "strategy" :: Parser Text
    if
      | strategy == ignoreStrategy -> pure (IgnoreDuplicate key)
      | strategy == replaceStrategy -> pure (ReplaceDuplicate key)
      | strategy == withinStrategy -> do
          secs <- obj .: "windowSeconds"
          if secs >= 1 && secs <= maxWindowSeconds
            then pure (IgnoreWithin (fromIntegral secs) key)
            else fail ("windowSeconds must be between 1 and " <> show maxWindowSeconds)
      | otherwise -> fail $ "Unknown dedup strategy: " <> show strategy

ignoreStrategy, replaceStrategy, withinStrategy :: Text
ignoreStrategy = "ignore"
replaceStrategy = "replace"
withinStrategy = "within"

-- | A window in whole seconds, rounded up and limited to 1 to 'maxWindowSeconds'.
windowSeconds :: NominalDiffTime -> Int64
windowSeconds = fromInteger . max 1 . min (toInteger maxWindowSeconds) . ceiling

-- | 100 years of 365 days, which a timestamp can hold.
maxWindowSeconds :: Int64
maxWindowSeconds = 100 * 365 * 86_400

-- | Whether a job's dedup key replaces a duplicate.
isReplaceDuplicate :: Maybe DedupKey -> Bool
isReplaceDuplicate (Just ReplaceDuplicate {}) = True
isReplaceDuplicate _ = False

-- | The key itself, whatever its strategy.
dedupKeyText :: DedupKey -> Text
dedupKeyText dedup = case dedup of
  IgnoreDuplicate key -> key
  ReplaceDuplicate key -> key
  IgnoreWithin _ key -> key

-- | The key and its window in whole seconds, for a strategy that has one.
dedupWindow :: DedupKey -> Maybe (Text, Int64)
dedupWindow (IgnoreWithin window key) = Just (key, windowSeconds window)
dedupWindow _ = Nothing

-- | The @dedup_key@ and @dedup_strategy@ column values for a 'DedupKey'. A window is
-- stored in the strategy, as @within:86400@.
dedupParts :: Maybe DedupKey -> (Maybe Text, Maybe Text)
dedupParts Nothing = (Nothing, Nothing)
dedupParts (Just dedup) = case dedup of
  IgnoreDuplicate key -> (Just key, Just ignoreStrategy)
  ReplaceDuplicate key -> (Just key, Just replaceStrategy)
  IgnoreWithin window key ->
    (Just key, Just (withinStrategy <> ":" <> T.pack (show (windowSeconds window))))

-- | The inverse of 'dedupParts'. An unknown or absent strategy reads as ignore.
dedupFromParts :: Maybe Text -> Maybe Text -> Maybe DedupKey
dedupFromParts key strategy = maybe IgnoreDuplicate fromStrategy strategy <$> key
  where
    fromStrategy stored
      | stored == replaceStrategy = ReplaceDuplicate
      | Just (secs, "") <- parsedWindow stored = IgnoreWithin (fromInteger secs)
      | otherwise = IgnoreDuplicate
    parsedWindow stored = T.stripPrefix (withinStrategy <> ":") stored >>= either (const Nothing) Just . decimal
