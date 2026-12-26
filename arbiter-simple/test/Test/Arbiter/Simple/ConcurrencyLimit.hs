module Test.Arbiter.Simple.ConcurrencyLimit (spec) where

import Arbiter.Core.QueueRegistry (registrySchema)
import Arbiter.Test.ConcurrencyLimit (CLReg, concurrencyLimitSpec, concurrencyTable)
import Arbiter.Test.ConcurrencyModel (concurrencyModelSpec)
import Arbiter.Test.Setup (cleanupData, createSharedPool, setupOnce)
import Data.ByteString (ByteString)
import Data.Pool (withResource)
import Data.Text (Text)
import Database.PostgreSQL.Simple qualified as PG
import Test.Hspec

import Arbiter.Simple.SimpleDb (SimpleDb, createSimpleEnvWithPool, runSimpleDb)

type LimitRegistry = CLReg "arbiter_simple_concurrency_limit_test"

testSchema :: Text
testSchema = registrySchema LimitRegistry

spec :: ByteString -> Spec
spec connStr =
  beforeAll (setupOnce connStr testSchema concurrencyTable False) $ do
    sharedPool <- runIO (createSharedPool connStr)
    mkEnv <- runIO (createSimpleEnvWithPool LimitRegistry sharedPool)
    let run :: forall a. SimpleDb LimitRegistry IO a -> IO a
        run = runSimpleDb mkEnv
        withConn :: forall a. (PG.Connection -> IO a) -> IO a
        withConn = withResource sharedPool
    around (\action -> withConn (cleanupData testSchema concurrencyTable) >> action mkEnv) $
      concurrencyLimitSpec runSimpleDb
    concurrencyModelSpec run testSchema withConn
