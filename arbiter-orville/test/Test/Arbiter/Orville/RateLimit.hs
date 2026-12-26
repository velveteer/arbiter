module Test.Arbiter.Orville.RateLimit (spec) where

import Arbiter.Core.QueueRegistry (registrySchema)
import Arbiter.Test.RateLimit (RLReg, rateLimitSpec, rateLimitTable, setupRateLimitPolicy)
import Arbiter.Test.Setup (setupOnce, sharedPoolSize)
import Data.ByteString (ByteString)
import Data.Text (Text)
import Test.Hspec

import Test.Arbiter.Orville.TestHelpers (cleanupOrvilleTest, createOrvilleTestEnv, runOrvilleTest)

type LimitRegistry = RLReg "arbiter_orville_ratelimit_test"

testSchema :: Text
testSchema = registrySchema LimitRegistry

spec :: ByteString -> Spec
spec connStr =
  beforeAll (setupOnce connStr testSchema rateLimitTable False >> setupRateLimitPolicy connStr testSchema) $ do
    env <- runIO (createOrvilleTestEnv @LimitRegistry connStr rateLimitTable sharedPoolSize)
    before (cleanupOrvilleTest env >> pure env) $
      rateLimitSpec (runOrvilleTest @LimitRegistry)
