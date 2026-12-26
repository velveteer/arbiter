module Test.Arbiter.Simple.RateLimit (spec) where

import Arbiter.Core.QueueRegistry (registrySchema)
import Arbiter.Test.RateLimit (RLReg, rateLimitSpec, rateLimitTable, setupRateLimitPolicy)
import Arbiter.Test.Setup (cleanupData, createSharedPool, setupOnce)
import Data.ByteString (ByteString)
import Data.Pool (withResource)
import Data.Text (Text)
import Test.Hspec

import Arbiter.Simple.SimpleDb (createSimpleEnvWithPool, runSimpleDb)

type LimitRegistry = RLReg "arbiter_simple_ratelimit_test"

testSchema :: Text
testSchema = registrySchema LimitRegistry

spec :: ByteString -> Spec
spec connStr =
  beforeAll (setupOnce connStr testSchema rateLimitTable False >> setupRateLimitPolicy connStr testSchema) $ do
    sharedPool <- runIO (createSharedPool connStr)
    mkEnv <- runIO (createSimpleEnvWithPool LimitRegistry sharedPool)
    around (\action -> withResource sharedPool (cleanupData testSchema rateLimitTable) >> action mkEnv) $
      rateLimitSpec runSimpleDb
