-- | The ids of a job as the row statements take them.
module Arbiter.Test.Ids
  ( jobKey
  , parentKey
  , storedPayload
  ) where

import Arbiter.Core.Job.Types (Job, JobId (..), Stored, decodeStored, parentId, payload, primaryKey)
import Data.Aeson (FromJSON)
import Data.Int (Int64)
import Data.Text qualified as T
import GHC.Stack (HasCallStack)

-- | The number of a job's id.
jobKey :: Job payload (JobId queue) queueName insertedAt keys -> Int64
jobKey = unJobId . primaryKey

-- | The number of the id of a job's parent.
parentKey :: Job payload (JobId queue) queueName insertedAt keys -> Maybe Int64
parentKey = fmap unJobId . parentId

-- | The decoded payload of a stored job. A payload that its type rejects is an error.
storedPayload :: (FromJSON payload, HasCallStack) => Job (Stored payload) key queueName insertedAt keys -> payload
storedPayload = either (error . T.unpack) id . decodeStored . payload
