{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeFamilies #-}

-- | Orville backend wrapper for the shared state-machine property suite.
module Test.Arbiter.Orville.StateMachine (spec) where

import Arbiter.Core.QueueRegistry (JobPayloadRegistry (..), Queue, registrySchema)
import Arbiter.Test.Setup (createSharedPool, setupOnce, stateMachinePoolSize)
import Arbiter.Test.StateMachine (SMPayload, stateMachineSpec)
import Data.ByteString (ByteString)
import Data.Pool (withResource)
import Data.Text (Text)
import Database.PostgreSQL.Simple qualified as PG
import Test.Hspec

import Test.Arbiter.Orville.TestHelpers
  ( TestOrville
  , cleanupOrvilleTest
  , createOrvilleTestEnv
  , runOrvilleTest
  )

testSchema :: Text
testSchema = registrySchema SMRegistry

testTable :: Text
testTable = "arbiter_orville_sm_test"

type SMRegistry =
  Registry
    "arbiter_orville_sm_test"
    '[Queue "arbiter_orville_sm_test" SMPayload]

spec :: ByteString -> Spec
spec connStr = beforeAll (setupOnce connStr testSchema testTable False) $ do
  env <- runIO (createOrvilleTestEnv connStr testTable stateMachinePoolSize)
  pgPool <- runIO (createSharedPool connStr)
  let run :: forall a. TestOrville SMRegistry a -> IO a
      run = runOrvilleTest env
      withConn :: forall a. (PG.Connection -> IO a) -> IO a
      withConn = withResource pgPool
      reset = cleanupOrvilleTest env
  stateMachineSpec @(TestOrville SMRegistry)
    run
    testSchema
    testTable
    withConn
    reset
