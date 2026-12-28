{-# LANGUAGE OverloadedStrings #-}

module Test.Arbiter.Simple.ConcurrencyLimit (spec) where

import Arbiter.Core.Admin qualified as Admin
import Arbiter.Core.Concurrency.Stats (inFlight)
import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.Types (defaultJob)
import Arbiter.Core.QueueRegistry (JobPayloadRegistry (..), Queue, registrySchema)
import Arbiter.Test.ConcurrencyLimit (CLPayload (..), CLReg, concurrencyLimitSpec, concurrencyTable)
import Arbiter.Test.ConcurrencyModel (concurrencyModelSpec)
import Arbiter.Test.Fixtures (QueueAPayload)
import Arbiter.Test.Setup
  ( addQueueTable
  , cleanupData
  , createSharedPool
  , execStatement
  , seedConcurrencyPolicySQL
  , setupOnce
  )
import Control.Monad (void)
import Data.ByteString (ByteString)
import Data.Foldable (traverse_)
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
    foreignQueueSpec connStr

-- | A schema where the second queue is missing from a caller's registry.
type FullRegistry =
  Registry "arbiter_simple_concurrency_foreign_test" '[Queue "cl_own" QueueAPayload, Queue "cl_foreign" CLPayload]

type OwnRegistry = Registry "arbiter_simple_concurrency_foreign_test" '[Queue "cl_own" QueueAPayload]

foreignQueueSpec :: ByteString -> Spec
foreignQueueSpec connStr =
  describe "a queue outside the caller's registry" $
    it "keeps its concurrency counts through a reconcile and a prune" $ do
      let schema = registrySchema FullRegistry
      setupOnce connStr schema "cl_own" False
      addQueueTable connStr schema "cl_foreign" False
      pool <- createSharedPool connStr
      full <- createSimpleEnvWithPool FullRegistry pool
      own <- createSimpleEnvWithPool OwnRegistry pool
      let counts = runSimpleDb full (Admin.listConcurrencyKeys "declpolicy" 10 0)
      runSimpleDb full $ do
        traverse_ (void . (`execStatement` [])) (seedConcurrencyPolicySQL schema "declpolicy" 2)
        Admin.setQueueDLQRetention (type CLPayload) Nothing
        void (HL.insertJobsBatch (map (defaultJob . CLPayload) ["held", "waiting"]))
        void (HL.claimNextVisibleJobs (type CLPayload) 1 60)
      before' <- counts
      map inFlight before' `shouldMatchList` [1, 0]
      void (runSimpleDb own Admin.reconcileConcurrencyCounts)
      counts `shouldReturn` before'
      void (runSimpleDb own Admin.pruneConcurrencyKeys)
      counts `shouldReturn` before'
      void (runSimpleDb own Admin.reconcileAndPruneConcurrency)
      counts `shouldReturn` before'
