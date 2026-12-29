{-# LANGUAGE RequiredTypeArguments #-}
{-# LANGUAGE TypeFamilies #-}

-- | The shared engine suites on the simple backend.
module Test.Arbiter.Simple.Suites (spec) where

import Arbiter.Core.QueueRegistry (JobPayloadRegistry (..), Queue, RegistrySchema, registrySchema)
import Arbiter.Test.ConcurrencyLimit (CLReg)
import Arbiter.Test.Fixtures (TestPayload)
import Arbiter.Test.RateLimit (RLReg)
import Arbiter.Test.Setup (createPoolOf)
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

import Arbiter.Simple (SimpleDb, SimpleEnv, createSimpleEnvWithPool, runSimpleDb)
import Test.Arbiter.Simple.Concurrency qualified as Concurrency
import Test.Arbiter.Simple.ConcurrencyLimit qualified as ConcurrencyLimit

type ConcurrencyRegistry =
  Registry "arbiter_simple_concurrency_test" '[Queue "arbiter_simple_concurrency_test" TestPayload]

type StateMachineRegistry =
  Registry "arbiter_simple_sm_test" '[Queue "arbiter_simple_sm_test" SMPayload]

suiteBackend
  :: forall registry
  ->(KnownSymbol (RegistrySchema registry))
  => SuiteBackend (SimpleDb registry IO) (SimpleEnv registry)
suiteBackend registry =
  SuiteBackend
    { suiteSchema = registrySchema registry
    , openEnv = \size connStr -> createSimpleEnvWithPool registry =<< createPoolOf size connStr
    , runSuite = runSimpleDb
    }

spec :: ByteString -> Spec
spec connStr = do
  describe "Arbiter.Simple.Concurrency" $ do
    concurrencySuite (suiteBackend ConcurrencyRegistry) connStr
    Concurrency.spec connStr
  describe "Arbiter.Simple.StateMachine" $
    stateMachineSuite (suiteBackend StateMachineRegistry) connStr
  describe "Arbiter.Simple.RateLimit" $
    rateLimitSuite (suiteBackend (RLReg "arbiter_simple_ratelimit_test")) connStr
  describe "Arbiter.Simple.ConcurrencyLimit" $ do
    concurrencyLimitSuite (suiteBackend (CLReg "arbiter_simple_concurrency_limit_test")) connStr
    ConcurrencyLimit.spec connStr
