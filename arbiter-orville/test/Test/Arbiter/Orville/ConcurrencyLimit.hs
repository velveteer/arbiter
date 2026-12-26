module Test.Arbiter.Orville.ConcurrencyLimit (spec) where

import Arbiter.Core.QueueRegistry (registrySchema)
import Arbiter.Test.ConcurrencyLimit (CLReg, concurrencyLimitSpec, concurrencyTable)
import Arbiter.Test.ConcurrencyModel (concurrencyModelSpec)
import Arbiter.Test.Setup (createSharedPool, setupOnce, sharedPoolSize)
import Data.ByteString (ByteString)
import Data.Pool (withResource)
import Data.Text (Text)
import Database.PostgreSQL.Simple qualified as PG
import Test.Hspec

import Test.Arbiter.Orville.TestHelpers (TestOrville, cleanupOrvilleTest, createOrvilleTestEnv, runOrvilleTest)

type LimitRegistry = CLReg "arbiter_orville_concurrency_limit_test"

testSchema :: Text
testSchema = registrySchema LimitRegistry

spec :: ByteString -> Spec
spec connStr =
  beforeAll (setupOnce connStr testSchema concurrencyTable False) $ do
    env <- runIO (createOrvilleTestEnv @LimitRegistry connStr concurrencyTable sharedPoolSize)
    pgPool <- runIO (createSharedPool connStr)
    let run :: forall a. TestOrville LimitRegistry a -> IO a
        run = runOrvilleTest env
        withConn :: forall a. (PG.Connection -> IO a) -> IO a
        withConn = withResource pgPool
    before (cleanupOrvilleTest env >> pure env) $
      concurrencyLimitSpec (runOrvilleTest @LimitRegistry)
    concurrencyModelSpec run testSchema withConn
