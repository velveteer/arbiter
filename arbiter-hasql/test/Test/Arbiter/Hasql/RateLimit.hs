module Test.Arbiter.Hasql.RateLimit (spec) where

import Arbiter.Core.QueueRegistry (registrySchema)
import Arbiter.Test.RateLimit (RLReg, rateLimitSpec, rateLimitTable, setupRateLimitPolicy)
import Arbiter.Test.Setup (cleanupOnce, setupOnce, sharedPoolSize)
import Data.ByteString (ByteString)
import Data.Text (Text)
import Test.Hspec

import Arbiter.Hasql.HasqlDb (createHasqlEnvWithPool, runHasqlDb)
import Test.Arbiter.Hasql.TestHelpers (createHasqlPool)

type LimitRegistry = RLReg "arbiter_hasql_ratelimit_test"

testSchema :: Text
testSchema = registrySchema LimitRegistry

spec :: ByteString -> Spec
spec connStr =
  beforeAll (setupOnce connStr testSchema rateLimitTable False >> setupRateLimitPolicy connStr testSchema) $ do
    sharedPool <- runIO (createHasqlPool sharedPoolSize connStr)
    mkEnv <- runIO (createHasqlEnvWithPool LimitRegistry sharedPool)
    around (\action -> cleanupOnce connStr testSchema rateLimitTable >> action mkEnv) $
      rateLimitSpec runHasqlDb
