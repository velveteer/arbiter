{-# LANGUAGE RequiredTypeArguments #-}
{-# LANGUAGE TypeFamilies #-}

-- | The shared engine suites on the hasql backend.
module Test.Arbiter.Hasql.Suites (spec) where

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

import Arbiter.Hasql.HasqlDb (HasqlDb, HasqlEnv, createHasqlEnvWithPool, runHasqlDb)
import Test.Arbiter.Hasql.TestHelpers (createHasqlPool)

type ConcurrencyRegistry =
  Registry "arbiter_hasql_concurrency_test" '[Queue "arbiter_hasql_concurrency_test" TestPayload]

type StateMachineRegistry =
  Registry "arbiter_hasql_sm_test" '[Queue "arbiter_hasql_sm_test" SMPayload]

suiteBackend
  :: forall registry
  ->(KnownSymbol (RegistrySchema registry))
  => SuiteBackend (HasqlDb registry IO) (HasqlEnv registry)
suiteBackend registry =
  SuiteBackend
    { suiteSchema = registrySchema registry
    , openEnv = \size connStr -> createHasqlEnvWithPool registry =<< createHasqlPool size connStr
    , runSuite = runHasqlDb
    }

spec :: ByteString -> Spec
spec connStr = do
  describe "Arbiter.Hasql.Concurrency" $
    concurrencySuite (suiteBackend ConcurrencyRegistry) connStr
  describe "Arbiter.Hasql.StateMachine" $
    stateMachineSuite (suiteBackend StateMachineRegistry) connStr
  describe "Arbiter.Hasql.RateLimit" $
    rateLimitSuite (suiteBackend (RLReg "arbiter_hasql_ratelimit_test")) connStr
  describe "Arbiter.Hasql.ConcurrencyLimit" $
    concurrencyLimitSuite (suiteBackend (CLReg "arbiter_hasql_concurrency_limit_test")) connStr
