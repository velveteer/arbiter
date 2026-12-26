module Test.Arbiter.Hasql.ConcurrencyLimit (spec) where

import Arbiter.Core.QueueRegistry (registrySchema)
import Arbiter.Test.ConcurrencyLimit (CLReg, concurrencyLimitSpec, concurrencyTable)
import Arbiter.Test.ConcurrencyModel (concurrencyModelSpec)
import Arbiter.Test.Setup (cleanupOnce, createSharedPool, setupOnce, sharedPoolSize)
import Data.ByteString (ByteString)
import Data.Pool (withResource)
import Data.Text (Text)
import Database.PostgreSQL.Simple qualified as PG
import Test.Hspec

import Arbiter.Hasql.HasqlDb (HasqlDb, createHasqlEnvWithPool, runHasqlDb)
import Test.Arbiter.Hasql.TestHelpers (createHasqlPool)

type LimitRegistry = CLReg "arbiter_hasql_concurrency_limit_test"

testSchema :: Text
testSchema = registrySchema LimitRegistry

spec :: ByteString -> Spec
spec connStr =
  beforeAll (setupOnce connStr testSchema concurrencyTable False) $ do
    sharedPool <- runIO (createHasqlPool sharedPoolSize connStr)
    pgPool <- runIO (createSharedPool connStr)
    mkEnv <- runIO (createHasqlEnvWithPool LimitRegistry sharedPool)
    let run :: forall a. HasqlDb LimitRegistry IO a -> IO a
        run = runHasqlDb mkEnv
        withConn :: forall a. (PG.Connection -> IO a) -> IO a
        withConn = withResource pgPool
    around (\action -> cleanupOnce connStr testSchema concurrencyTable >> action mkEnv) $
      concurrencyLimitSpec runHasqlDb
    concurrencyModelSpec run testSchema withConn
