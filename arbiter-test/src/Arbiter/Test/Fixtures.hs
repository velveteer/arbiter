{-# LANGUAGE DeriveAnyClass #-}
{-# LANGUAGE DerivingVia #-}

-- | Shared payload types for the arbiter test suites.
module Arbiter.Test.Fixtures
  ( TestPayload (..)
  , WorkerTestPayload (..)
  , QueueAPayload (..)
  , QueueBPayload (..)
  ) where

import Arbiter.Core.Concurrency.Spec (HasConcurrency)
import Arbiter.Core.Cron (HasCron)
import Arbiter.Core.Defaults (Defaults (..))
import Arbiter.Core.Job.Kind (HasKind)
import Arbiter.Core.RateLimit.Spec (HasRateLimit)
import Data.Aeson (FromJSON, ToJSON)
import Data.Text (Text)
import GHC.Generics (Generic, Generically (..))

-- | A payload for the core operation suites.
newtype TestPayload = TestMessage Text
  deriving stock (Eq, Generic, Show)
  deriving anyclass (FromJSON, ToJSON)
  deriving (HasConcurrency, HasCron, HasRateLimit) via (Defaults TestPayload)
  deriving (HasKind) via (Generically TestPayload)

-- | A payload for the worker pool suites, with a failing variant.
data WorkerTestPayload
  = SimpleTask Text
  | FailingTask Int
  deriving stock (Eq, Generic, Show)
  deriving anyclass (FromJSON, ToJSON)
  deriving (HasConcurrency, HasCron, HasRateLimit) via (Defaults WorkerTestPayload)
  deriving (HasKind) via (Generically WorkerTestPayload)

-- | The first queue's payload in the multi-queue listener suites.
newtype QueueAPayload = QueueAPayload Text
  deriving stock (Eq, Generic, Show)
  deriving anyclass (FromJSON, ToJSON)
  deriving (HasConcurrency, HasCron, HasKind, HasRateLimit) via (Defaults QueueAPayload)

-- | The second queue's payload in the multi-queue listener suites.
newtype QueueBPayload = QueueBPayload Text
  deriving stock (Eq, Generic, Show)
  deriving anyclass (FromJSON, ToJSON)
  deriving (HasConcurrency, HasCron, HasKind, HasRateLimit) via (Defaults QueueBPayload)
