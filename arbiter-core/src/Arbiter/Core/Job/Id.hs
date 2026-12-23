-- | Row ids that carry the payload type of their queue. Each queue numbers its own rows, so
-- a bare number does not say which queue it is from.
--
-- @
-- Arb.cancelJob (Arb.primaryKey job)
--
-- -- From a plain number. Nothing checks that it is from this queue.
-- Arb.cancelJob (Arb.JobId 42 :: Arb.JobId EmailPayload)
-- @
module Arbiter.Core.Job.Id
  ( JobId (..)
  , DLQId (..)
  , ArchiveId (..)
  ) where

import Data.Aeson (FromJSON, FromJSONKey, ToJSON, ToJSONKey)
import Data.Int (Int64)
import Data.Kind (Type)

-- | A job's id in the queue of this payload. It shows and encodes as its number.
newtype JobId (payload :: Type) = JobId {unJobId :: Int64}
  deriving newtype (Eq, FromJSON, FromJSONKey, Ord, Show, ToJSON, ToJSONKey)

-- | A DLQ entry's id. It is not the id of the job in the entry.
newtype DLQId (payload :: Type) = DLQId {unDLQId :: Int64}
  deriving newtype (Eq, FromJSON, FromJSONKey, Ord, Show, ToJSON, ToJSONKey)

-- | An archive entry's id. It is not the id of the job in the entry.
newtype ArchiveId (payload :: Type) = ArchiveId {unArchiveId :: Int64}
  deriving newtype (Eq, FromJSON, FromJSONKey, Ord, Show, ToJSON, ToJSONKey)
