{-# LANGUAGE RequiredTypeArguments #-}
{-# LANGUAGE TypeFamilies #-}

-- | The shared engine suites on the orville backend.
module Test.Arbiter.Orville.Suites (spec) where

import Arbiter.Core.QueueRegistry (JobPayloadRegistry (..), Queue, RegistrySchema, registrySchema)
import Arbiter.Test.ConcurrencyLimit (CLReg)
import Arbiter.Test.Fixtures (TestPayload)
import Arbiter.Test.RateLimit (RLReg)
import Arbiter.Test.StateMachine (SMPayload)
import Arbiter.Test.Suites
  ( SuiteBackend (..)
  , concurrencyLimitSuite
  , concurrencySuite
  , rateLimitSuite
  , stateMachineSuite
  )
import Data.ByteString (ByteString)
import GHC.TypeLits (KnownSymbol)
import Test.Hspec (Spec, describe)

import Test.Arbiter.Orville.TestHelpers (OrvilleTestEnv, TestOrville, createOrvilleTestEnv, runOrvilleTest)

type ConcurrencyRegistry =
  Registry "arbiter_orville_concurrency_test" '[Queue "arbiter_orville_concurrency_test" TestPayload]

type StateMachineRegistry =
  Registry "arbiter_orville_sm_test" '[Queue "arbiter_orville_sm_test" SMPayload]

suiteBackend
  :: forall registry
  ->(KnownSymbol (RegistrySchema registry))
  => SuiteBackend (TestOrville registry) (OrvilleTestEnv registry)
suiteBackend registry =
  SuiteBackend
    { suiteSchema = registrySchema registry
    , openEnv = \size connStr -> createOrvilleTestEnv connStr (registrySchema registry) size
    , runSuite = runOrvilleTest
    }

spec :: ByteString -> Spec
spec connStr = do
  describe "Arbiter.Orville.Concurrency" $
    concurrencySuite (suiteBackend ConcurrencyRegistry) connStr
  describe "Arbiter.Orville.StateMachine" $
    stateMachineSuite (suiteBackend StateMachineRegistry) connStr
  describe "Arbiter.Orville.RateLimit" $
    rateLimitSuite (suiteBackend (RLReg "arbiter_orville_ratelimit_test")) connStr
  describe "Arbiter.Orville.ConcurrencyLimit" $
    concurrencyLimitSuite (suiteBackend (CLReg "arbiter_orville_concurrency_limit_test")) connStr
