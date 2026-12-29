{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeFamilies #-}

module Test.Arbiter.Simple.Operations (spec) where

import Arbiter.Core.Codec (Col (..), col, pval)
import Arbiter.Core.DedupWindows (arbiterDedupWindowsTable)
import Arbiter.Core.Exceptions (CommitUnanswered (..))
import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.Insert (InsertResult (..), SkipReason (..))
import Arbiter.Core.Job.Types
import Arbiter.Core.MonadArbiter (executeQuery, withDbTransaction)
import Arbiter.Core.QueueRegistry (JobPayloadRegistry (..), QueueWithResult, registrySchema)
import Arbiter.Core.Sql.Query qualified as Query
import Arbiter.Test.Fixtures (TestPayload (..))
import Arbiter.Test.Operations (operationsSpec)
import Arbiter.Test.Setup (cleanupData, createSharedPool, execute_, setupOnce)
import Control.Exception (SomeException, catch)
import Control.Monad (void)
import Control.Monad.IO.Class (liftIO)
import Data.ByteString (ByteString)
import Data.Either (isLeft)
import Data.Pool (withResource)
import Data.Text (Text)
import Database.PostgreSQL.Simple qualified as PG
import Test.Hspec
import UnliftIO.Exception (throwIO, tryAny)

import Arbiter.Simple.SimpleDb (createSimpleEnvWithPool, inTransaction, runSimpleDb, withConn)

testSchema :: Text
testSchema = registrySchema SimpleOpsTestRegistry

type SimpleOpsTestRegistry =
  Registry
    "arbiter_simple_test"
    '[QueueWithResult "arbiter_simple_test" TestPayload [Text]]

testTable :: Text
testTable = "arbiter_simple_test"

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

    describe "Transaction Participation (inTransaction)" $ do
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

      it "rolls back a nested transaction after an inner inTransaction on its connection fails" $ \env -> do
        let failing = withDbTransaction $ do
              void (HL.insertJob (defaultJob (TestMessage "inner")))
              throwIO (userError "inner")
            joined conn = inTransaction SimpleOpsTestRegistry conn
            failed = isLeft :: Either SomeException () -> Bool

        withResource sharedPool $ \conn -> PG.withTransaction conn $ do
          outer <- tryAny . joined conn . withDbTransaction $ do
            void (HL.insertJob (defaultJob (TestMessage "outer")))
            inner <- tryAny (liftIO (joined conn failing))
            liftIO (inner `shouldSatisfy` failed)
            throwIO (userError "outer")
          outer `shouldSatisfy` failed

        claimed <- runSimpleDb env (HL.claimNextVisibleJobs TestPayload 10 60)
        map payload claimed `shouldBe` []

      it "reports a transaction that its action already committed" $ \env -> do
        let ending = withDbTransaction (withConn (\conn -> liftIO (PG.withTransaction conn (pure ()))))
        runSimpleDb env ending `shouldThrow` \(CommitUnanswered _) -> True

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
