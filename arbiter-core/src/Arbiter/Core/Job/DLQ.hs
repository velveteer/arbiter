{-# LANGUAGE OverloadedStrings #-}

-- | Dead-letter queue types. Arbiter moves jobs here after a permanent failure or the last retry.
-- Recover a job with 'Arbiter.Core.Admin.retryFromDLQ' or delete it with
-- 'Arbiter.Core.Admin.deleteDLQJob'.
module Arbiter.Core.Job.DLQ
  ( DLQJob (..)
  , DLQId (..)
  ) where

import Data.Aeson (FromJSON (..), KeyValue (..), ToJSON (..), object, pairs, withObject, (.:))
import Data.Time (UTCTime)
import GHC.Generics (Generic)

import Arbiter.Core.Job.Id (DLQId (..))
import Arbiter.Core.Job.Types (StoredJob)

-- | A job in the dead-letter queue.
data DLQJob payload = DLQJob
  { dlqPrimaryKey :: DLQId payload
  -- ^ DLQ table primary key. The snapshot keeps its own job id.
  , failedAt :: UTCTime
  -- ^ When the job was moved to the DLQ.
  , jobSnapshot :: StoredJob payload
  -- ^ Full job state at time of failure. The payload is as stored, because the DLQ also
  -- holds payloads that failed to decode. Decode one with 'Arbiter.Core.Job.Types.decodeStored'.
  -- 'Arbiter.Core.Job.Types.lastError' holds the final error. For a rollup finalizer,
  -- 'Arbiter.Core.Job.Types.parentState' holds the child results from before its descendants
  -- moved to the DLQ.
  }
  deriving stock (Eq, Generic, Show)

instance ToJSON (DLQJob payload) where
  toJSON = object . dlqJobFields
  toEncoding = pairs . mconcat . dlqJobFields

dlqJobFields :: (KeyValue e kv) => DLQJob payload -> [kv]
dlqJobFields dlq =
  [ "dlqPrimaryKey" .= dlqPrimaryKey dlq
  , "failedAt" .= failedAt dlq
  , "jobSnapshot" .= jobSnapshot dlq
  ]

instance FromJSON (DLQJob payload) where
  parseJSON = withObject "DLQJob" $ \obj ->
    DLQJob <$> obj .: "dlqPrimaryKey" <*> obj .: "failedAt" <*> obj .: "jobSnapshot"
