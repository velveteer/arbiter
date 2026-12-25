{-# LANGUAGE AllowAmbiguousTypes #-}

-- | The class every registry payload has an instance of.
module Arbiter.Core.QueuePayload
  ( QueuePayload (..)
  , kindOf
  , kindsFor
  ) where

import Data.Aeson (FromJSON, ToJSON)
import Data.Text (Text)

import Arbiter.Core.Concurrency.Spec (ConcurrencyFor, noConcurrency)
import Arbiter.Core.Cron (Cron)
import Arbiter.Core.Job.Kind (Kinds (..), noKinds)
import Arbiter.Core.RateLimit.Spec (RateLimitFor, defaultRateLimitCost, noLimit)

-- | A queue's payload type. JSON is the stored form. Every method has a default, and an
-- empty instance takes them all:
--
-- @
-- instance QueuePayload ImagePayload
--
-- instance QueuePayload EmailPayload where
--   jobKinds = constructorKinds
--   rateLimitFor = limitBy standard recipientDomain
-- @
--
-- @deriving newtype QueuePayload@ keeps the methods of the wrapped payload. An empty
-- instance or @deriving anyclass@ on the wrapper takes the defaults.
class (FromJSON payload, ToJSON payload) => QueuePayload payload where
  -- | The label of each job, for filters and metrics. Defaults to 'noKinds'.
  jobKinds :: Kinds payload
  jobKinds = noKinds

  -- | The selector deciding which policy (if any) limits a given job. Defaults to 'noLimit'.
  --
  -- A job stores its key when it is written. The migration writes each policy's row, and a
  -- policy with no row limits nothing.
  rateLimitFor :: RateLimitFor payload
  rateLimitFor = noLimit

  -- | How many tokens this job spends, clamped to the bucket's range. Defaults to 1.
  -- A job stores its cost when it is written.
  rateLimitCost :: payload -> Double
  rateLimitCost _ = defaultRateLimitCost

  -- | The selector deciding which policy (if any) caps a given job. Defaults to
  -- 'noConcurrency'.
  --
  -- A job stores its key when it is written. The migration writes each policy's row, and a
  -- policy with no row caps nothing.
  concurrencyFor :: ConcurrencyFor payload
  concurrencyFor = noConcurrency

  -- | The schedules a worker for the payload's queue runs. Defaults to none. The migration
  -- writes each schedule's row, and a schedule with no row does not fire.
  cronSchedules :: [Cron payload]
  cronSchedules = []

-- | The label stored for a job.
kindOf :: (QueuePayload payload) => payload -> Maybe Text
kindOf = kindLabel jobKinds

-- | Every label 'kindOf' can return. Empty when the set is not known.
kindsFor :: forall payload. (QueuePayload payload) => [Text]
kindsFor = kindLabels (jobKinds @payload)
