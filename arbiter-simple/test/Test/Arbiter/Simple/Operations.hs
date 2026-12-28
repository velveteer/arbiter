{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}
{-# LANGUAGE TypeFamilies #-}

module Test.Arbiter.Simple.Operations (spec) where

import Arbiter.Core.Codec (Col (..), col, pval)
import Arbiter.Core.DedupWindows (arbiterDedupWindowsTable)
import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.Insert (InsertResult (..), SkipReason (..))
import Arbiter.Core.Job.Types
import Arbiter.Core.MonadArbiter (executeQuery, executeStatement)
import Arbiter.Core.QueueRegistry (JobPayloadRegistry (..), QueueWithResult, registrySchema)
import Arbiter.Core.Sql.QQ (sql)
import Arbiter.Core.Sql.Query (Query)
import Arbiter.Core.Sql.Query qualified as Query
import Arbiter.Test.Fixtures (TestPayload (..))
import Arbiter.Test.Operations (operationsSpec)
import Arbiter.Test.Setup (cleanupData, createSharedPool, execute_, setupOnce, withConn)
import Control.Concurrent (threadDelay)
import Control.Exception (SomeException, catch, displayException, throwIO, try)
import Control.Monad (void)
import Data.ByteString (ByteString)
import Data.Foldable (for_)
import Data.Pool (withResource)
import Data.Text (Text)
import Database.PostgreSQL.Simple qualified as PG
import Test.Hspec
import UnliftIO.Async (async, wait)

import Arbiter.Simple.SimpleDb (createSimpleEnvWithPool, inTransaction, runSimpleDb)

-- | A pause for the second transaction to start and block.
blockMicros :: Int
blockMicros = 100_000

testSchema :: Text
testSchema = registrySchema SimpleOpsTestRegistry

type SimpleOpsTestRegistry =
  Registry
    "arbiter_simple_test"
    '[QueueWithResult "arbiter_simple_test" TestPayload [Text]]

testTable :: Text
testTable = "arbiter_simple_test"

-- | An insert that breaks a check constraint. The server's DETAIL line holds the row.
failingInsert :: Text -> Query ()
failingInsert secret =
  [sql|INSERT INTO arbiter_simple_test.arbiter_queues (queue_name, dlq_retention_secs) VALUES (#{secret :: CText}, -1)|]

spec :: ByteString -> Spec
spec connStr = beforeAll (setupOnce connStr testSchema testTable False) $ do
  sharedPool <- runIO (createSharedPool connStr)
  sharedEnv <- runIO (createSimpleEnvWithPool SimpleOpsTestRegistry sharedPool)
  around (\action -> withResource sharedPool (cleanupData testSchema testTable) >> action sharedEnv) $ do
    operationsSpec @TestPayload connStr TestMessage pure runSimpleDb

    it "refuses a key without reading the window table for IgnoreDuplicate and ReplaceDuplicate" $ \env -> do
      let keyed dedup label = setDedupKey (Just (dedup "plain-key")) (defaultJob (TestMessage label))
          rename from to = "ALTER TABLE " <> from <> " RENAME TO " <> to
          inTx conn = inTransaction SimpleOpsTestRegistry conn
      Inserted holder <- runSimpleDb env $ HL.insertJob (keyed IgnoreDuplicate "holder")
      void (runSimpleDb env (HL.claimNextVisibleJobs TestPayload 1 60) :: IO [JobRead TestPayload])
      results <- withResource sharedPool $ \conn -> PG.withTransaction conn $ do
        execute_ conn (rename (arbiterDedupWindowsTable testSchema) "dedup_windows_aside")
        single <- traverse (\dedup -> inTx conn (HL.insertJob (keyed dedup "refused"))) [IgnoreDuplicate, ReplaceDuplicate]
        batch <- inTx conn (HL.insertJobsBatch [keyed IgnoreDuplicate "refused"])
        execute_ conn (rename (testSchema <> ".dedup_windows_aside") "arbiter_dedup_windows")
        pure (single <> batch)
      results `shouldBe` replicate 3 (Skipped (HeldByJob (primaryKey holder)))

    describe "Parameters" $ do
      it "keeps a literal question mark beside a parameter" $ \env -> do
        let same = Query.rows (col "same" CBool) (Query.raw "SELECT '?' = " <> Query.param (pval CText "?") <> Query.raw " AS same")
        runSimpleDb env (executeQuery same) `shouldReturn` [True]

    describe "Statement errors" $ do
      it "leaves the row and the SQL out of a failed statement's text" $ \env -> do
        Left (failure :: SomeException) <- try . runSimpleDb env $ executeStatement (failingInsert "secret-payload")
        for_ [show failure, displayException failure] $ \rendered -> do
          rendered `shouldNotContain` "secret-payload"
          rendered `shouldNotContain` "INSERT"
          rendered `shouldContain` "violates check constraint"
          rendered `shouldContain` "23514"

    describe "Transaction Participation (inTransaction)" $ do
      it "commits job insertion within user transaction" $ \env -> do
        let job = setGroupKey (Just "g1") $ defaultJob (TestMessage "InTx")

        withResource sharedPool $ \conn ->
          PG.withTransaction conn $ do
            Inserted _inserted <- inTransaction SimpleOpsTestRegistry conn $ HL.insertJob job
            pure ()

        claimed <- runSimpleDb env (HL.claimNextVisibleJobs TestPayload 1 60)
        map payload claimed `shouldBe` [TestMessage "InTx"]

      it "rolls back job insertion when user transaction fails" $ \env -> do
        let job = setGroupKey (Just "g1") $ defaultJob (TestMessage "RollbackTest")

        result <-
          ( withResource sharedPool $ \conn ->
              PG.withTransaction conn $ do
                Inserted _inserted <- inTransaction SimpleOpsTestRegistry conn $ HL.insertJob job
                throwIO (userError "Intentional rollback")
          )
            `catch` \(exception :: SomeException) -> pure (show exception)

        result `shouldContain` "Intentional rollback"

        claimed <- runSimpleDb env (HL.claimNextVisibleJobs TestPayload 1 60)
        claimed `shouldSatisfy` null

      it "shares transaction with user's database operations" $ \env -> do
        let job = setGroupKey (Just "g1") $ defaultJob (TestMessage "SharedTx")

        withResource sharedPool $ \conn -> do
          execute_ conn "CREATE TEMP TABLE test_tx_table (value TEXT)"

          PG.withTransaction conn $ do
            execute_ conn "INSERT INTO test_tx_table VALUES ('test-value')"
            Inserted _inserted <- inTransaction SimpleOpsTestRegistry conn $ HL.insertJob job
            pure ()

          result <- PG.query_ conn "SELECT value FROM test_tx_table" :: IO [[Text]]
          result `shouldBe` [["test-value"]]

        claimed <- runSimpleDb env (HL.claimNextVisibleJobs TestPayload 1 60)
        map payload claimed `shouldBe` [TestMessage "SharedTx"]

      it "rolls back both user operations and job when transaction fails" $ \env -> do
        let job = setGroupKey (Just "g1") $ defaultJob (TestMessage "BothRollback")

        withResource sharedPool $ \conn -> do
          execute_ conn "CREATE TEMP TABLE test_rollback_table (value TEXT)"

          result <-
            ( PG.withTransaction conn $ do
                execute_ conn "INSERT INTO test_rollback_table VALUES ('should-rollback')"
                Inserted _inserted <- inTransaction SimpleOpsTestRegistry conn $ HL.insertJob job
                throwIO (userError "Force rollback")
            )
              `catch` \(exception :: SomeException) -> pure (show exception)

          result `shouldContain` "Force rollback"

          rows <- PG.query_ conn "SELECT value FROM test_rollback_table" :: IO [[Text]]
          rows `shouldBe` []

        claimed <- runSimpleDb env (HL.claimNextVisibleJobs TestPayload 1 60)
        claimed `shouldSatisfy` null

    describe "Insertion Ordering" $ do
      it "insertJob: grouped inserts serialize via groups table upsert" $ \env -> do
        withConn connStr $ \connA -> withConn connStr $ \connB -> do
          _ <- PG.execute_ connA "BEGIN"
          Inserted _ <-
            inTransaction SimpleOpsTestRegistry connA
              $ HL.insertJob
              $ setGroupKey (Just "g1")
              $ defaultJob (TestMessage "JobA")

          -- B blocks on the same-group upsert until A commits.
          asyncB <- async $ do
            _ <- PG.execute_ connB "BEGIN"
            Inserted job <-
              inTransaction SimpleOpsTestRegistry connB
                $ HL.insertJob
                $ setGroupKey (Just "g1")
                $ defaultJob (TestMessage "JobB")
            _ <- PG.execute_ connB "COMMIT"
            pure job

          threadDelay blockMicros
          _ <- PG.execute_ connA "COMMIT"
          void (wait asyncB)

        [first] <- runSimpleDb env (HL.claimNextVisibleJobs TestPayload 1 60)
        payload first `shouldBe` TestMessage "JobA"
        _ <- runSimpleDb env (HL.ackJob first)

        [second] <- runSimpleDb env (HL.claimNextVisibleJobs TestPayload 1 60)
        payload second `shouldBe` TestMessage "JobB"
