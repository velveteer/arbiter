{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeFamilies #-}

module Test.Arbiter.Simple.Concurrency (spec) where

import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.Insert (InsertResult (..))
import Arbiter.Core.Job.Types
import Arbiter.Core.QueueRegistry (JobPayloadRegistry (..), Queue, registrySchema)
import Arbiter.Test.Concurrency (drainAll)
import Arbiter.Test.Fixtures (TestPayload (..))
import Arbiter.Test.Poll (bumpRef)
import Arbiter.Test.Setup (concurrencyPoolSize, createPoolOf, setupOnce, withConn)
import Control.Monad (replicateM_, void, when)
import Data.ByteString (ByteString)
import Data.Foldable (for_)
import Data.IORef (newIORef, readIORef)
import Data.Text (Text)
import Database.PostgreSQL.Simple qualified as PG
import Test.Hspec
import UnliftIO.Async (mapConcurrently)

import Arbiter.Simple.SimpleDb (createSimpleEnvWithPool, inTransaction, runSimpleDb)

testSchema :: Text
testSchema = registrySchema SimpleConcurrencyTestRegistry

type SimpleConcurrencyTestRegistry =
  Registry
    "arbiter_simple_concurrency_test"
    '[Queue "arbiter_simple_concurrency_test" TestPayload]

testTable :: Text
testTable = "arbiter_simple_concurrency_test"

-- | Rounds of the group serialization race.
groupSerializationRounds :: Int
groupSerializationRounds = 500

-- | Concurrent claims racing each group serialization round.
raceClaimerCount :: Int
raceClaimerCount = 10

spec :: ByteString -> Spec
spec connStr = beforeAll (setupOnce connStr testSchema testTable False) $ do
  pool <- runIO (createPoolOf concurrencyPoolSize connStr)
  env <- runIO (createSimpleEnvWithPool SimpleConcurrencyTestRegistry pool)
  describe "Group Serialization Race (inTransaction)" $
    it "groups trigger serializes concurrent inserts within a group" $ do
      violationsRef <- newIORef (0 :: Int)

      replicateM_ groupSerializationRounds $ withConn connStr $ \connSlow -> do
        _ <- PG.execute_ connSlow "BEGIN"

        -- Pod 1 inserts inside the slow transaction. The groups trigger holds the row lock.
        Inserted jobA <-
          inTransaction SimpleConcurrencyTestRegistry connSlow $
            HL.insertJob (setGroupKey (Just "serialize") $ defaultJob (TestMessage "SlowPod"))

        -- Pod 2 insert, concurrent claims, and Pod 1 commit run at the same time.
        results <-
          mapConcurrently
            id
            $ replicate raceClaimerCount (runSimpleDb env (HL.claimNextVisibleJobs TestPayload 1 60) :: IO [JobRead TestPayload])
              <> [ do
                     void
                       $ runSimpleDb env
                       $ HL.insertJob (setGroupKey (Just "serialize") $ defaultJob (TestMessage "FastPod"))
                     pure []
                 , do
                     _ <- PG.execute_ connSlow "COMMIT"
                     pure []
                 ]

        let allClaimed = concat results
        -- Any claimed job from this group must be Pod 1's job, which has the lower id.
        for_ allClaimed $ \job ->
          when (groupKey job == Just "serialize" && primaryKey job /= primaryKey jobA) $
            bumpRef violationsRef

        for_ allClaimed $ \job -> void $ runSimpleDb env (HL.ackJob job)
        drainAll
          (runSimpleDb env (HL.claimNextVisibleJobs TestPayload 100 60) :: IO [JobRead TestPayload])
          (void . runSimpleDb env . HL.ackJob)

      violations <- readIORef violationsRef
      violations `shouldBe` 0
