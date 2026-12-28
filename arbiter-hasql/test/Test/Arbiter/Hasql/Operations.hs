{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}
{-# LANGUAGE TypeFamilies #-}

module Test.Arbiter.Hasql.Operations (spec) where

import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.Types
import Arbiter.Core.MonadArbiter (executeQuery, withDbTransaction)
import Arbiter.Core.PoolConfig (PoolConfig (..), defaultPoolConfig)
import Arbiter.Core.QueueRegistry (JobPayloadRegistry (..), QueueWithResult, registrySchema)
import Arbiter.Core.Sql.QQ (sql)
import Arbiter.Core.Sql.Query (Query)
import Arbiter.Test.Fixtures (TestPayload (..))
import Arbiter.Test.Operations (operationsSpec)
import Arbiter.Test.Setup (cleanupOnce, setupOnce, sharedPoolSize)
import Control.Exception (SomeException, bracket, catch, displayException, throwIO, try)
import Control.Monad (void)
import Control.Monad.IO.Class (liftIO)
import Data.ByteString (ByteString)
import Data.Foldable (for_, traverse_)
import Data.Int (Int64)
import Data.Pool (withResource)
import Data.Text (Text)
import Data.Text.Encoding qualified as TE
import GHC.Clock (getMonotonicTime)
import Hasql.Connection qualified as Hasql
import System.Timeout (timeout)
import Test.Hspec

import Arbiter.Hasql.Compat qualified as Compat
import Arbiter.Hasql.HasqlDb
  ( HasqlDb
  , HasqlError (sqlMessage, sqlState)
  , createHasqlEnvWithPool
  , inTransaction
  , inTransactionWith
  , runHasqlDb
  , setPreparedStatements
  , withHasqlDb
  , withoutPreparedStatements
  )
import Test.Arbiter.Hasql.TestHelpers (createHasqlPool, nativeConnect, testConnect)

testSchema :: Text
testSchema = registrySchema HasqlOpsTestRegistry

type HasqlOpsTestRegistry =
  Registry
    "arbiter_hasql_ops_test"
    '[QueueWithResult "arbiter_hasql_ops_test" TestPayload [Text]]

testTable :: Text
testTable = "arbiter_hasql_ops_test"

type HasqlOpsDb = HasqlDb HasqlOpsTestRegistry IO

preparedCountSQL :: Query Int64
preparedCountSQL = [sql|SELECT @{n :: CInt8} FROM (SELECT count(*) AS n FROM pg_prepared_statements) counted|]

failingSQL :: Text -> Query Int64
failingSQL secret = [sql|SELECT @{n :: CInt8} FROM (SELECT (1 / 0)::bigint AS n WHERE #{secret :: CText} IS NOT NULL) failing|]

spec :: ByteString -> Spec
spec connStr = beforeAll (setupOnce connStr testSchema testTable False) $ do
  sharedPool <- runIO (createHasqlPool sharedPoolSize connStr)
  mkEnv <- runIO (createHasqlEnvWithPool HasqlOpsTestRegistry sharedPool)
  around (\action -> cleanupOnce connStr testSchema testTable >> action mkEnv) $ do
    operationsSpec @TestPayload connStr TestMessage pure runHasqlDb

    describe "Statement errors" $ do
      it "leaves the parameters and the SQL out of a failed statement's text" $ \env -> do
        let secret = "secret-payload" :: Text
        Left (failure :: SomeException) <- try . runHasqlDb env $ executeQuery (failingSQL secret)
        for_ [show failure, displayException failure] $ \rendered -> do
          rendered `shouldNotContain` "secret-payload"
          rendered `shouldNotContain` "SELECT"
          rendered `shouldContain` "division by zero"

    describe "Commit" $ do
      for_ [("libpq", testConnect), ("native", nativeConnect)] $ \(transport, connect) -> do
        let withDeferred :: Text -> (Hasql.Connection -> IO a) -> IO a
            withDeferred body action =
              bracket (Compat.acquireConnect (connect connStr) >>= either fail pure) Hasql.release $ \conn -> do
                traverse_
                  (Compat.runSQL conn . TE.encodeUtf8)
                  [ "CREATE TEMP TABLE slow_commit (id INT)"
                  , "CREATE FUNCTION pg_temp.slow_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN " <> body <> "; RETURN NULL; END $$"
                  , "CREATE CONSTRAINT TRIGGER slow_commit AFTER INSERT ON slow_commit DEFERRABLE INITIALLY DEFERRED"
                      <> " FOR EACH ROW EXECUTE FUNCTION pg_temp.slow_commit()"
                  , "BEGIN"
                  , "INSERT INTO slow_commit VALUES (1)"
                  ]
                action conn

        it ("stops waiting for a commit when interrupted over the " <> transport <> " transport") $ \_ ->
          withDeferred "PERFORM pg_sleep(3)" $ \conn -> do
            start <- getMonotonicTime
            timeout 200_000 (Compat.commitSQL conn) `shouldReturn` Nothing
            finish <- getMonotonicTime
            finish - start `shouldSatisfy` (< 2)

        it ("carries the server's error from a failed commit over the " <> transport <> " transport") $ \_ ->
          withDeferred "RAISE EXCEPTION 'refused' USING ERRCODE = '23503'" $ \conn -> do
            Compat.commitSQL conn `shouldThrow` \err -> (sqlState err, sqlMessage err) == (Just "23503", "refused")
            Compat.connectionIdle conn `shouldReturn` True

    describe "Transaction Participation (inTransaction)" $ do
      it "commits job insertion within user transaction" $ \env -> do
        let job = defaultJob (TestMessage "InTx")

        withResource sharedPool $ \conn -> do
          Compat.runSQL conn "BEGIN"
          inTransaction HasqlOpsTestRegistry conn (void (HL.insertJob job))
          Compat.runSQL conn "COMMIT"

        claimed <- runHasqlDb env (HL.claimNextVisibleJobs TestPayload 1 60)
        map payload claimed `shouldBe` [TestMessage "InTx"]

      it "prepares no statement when the config disables prepared statements" $ \_ -> do
        bracket (Compat.acquireConnect (testConnect connStr) >>= either fail pure) Hasql.release $ \conn -> do
          Compat.runSQL conn "BEGIN"
          prepared <- inTransactionWith HasqlOpsTestRegistry (setPreparedStatements False) conn $ do
            _ <- HL.claimNextVisibleJobs TestPayload 1 60 :: HasqlOpsDb [JobRead TestPayload]
            executeQuery preparedCountSQL
          Compat.runSQL conn "ROLLBACK"
          prepared `shouldBe` [0]

      it "prepares no statement in withHasqlDb when the connect settings disable them" $ \_ -> do
        let connect = withoutPreparedStatements (testConnect connStr)
        prepared <- withHasqlDb HasqlOpsTestRegistry connect defaultPoolConfig {poolSize = 1} $ \run ->
          run . withDbTransaction $ do
            _ <- HL.claimNextVisibleJobs TestPayload 1 60 :: HasqlOpsDb [JobRead TestPayload]
            executeQuery preparedCountSQL
        prepared `shouldBe` [0]

      it "prepares one claim for every visibility timeout" $ \_ -> do
        let connect = testConnect connStr
        prepared <- withHasqlDb HasqlOpsTestRegistry connect defaultPoolConfig {poolSize = 1} $ \run ->
          run . withDbTransaction $ do
            for_ [10, 20, 30] $ \lease -> HL.claimNextVisibleJobs TestPayload 1 lease :: HasqlOpsDb [JobRead TestPayload]
            executeQuery preparedCountSQL
        prepared `shouldBe` [1]

      it "rolls back job insertion when user transaction fails" $ \env -> do
        let job = defaultJob (TestMessage "RollbackTest")

        withResource sharedPool $ \conn -> do
          Compat.runSQL conn "BEGIN"
          inTransaction HasqlOpsTestRegistry conn (void (HL.insertJob job))
          Compat.runSQL conn "ROLLBACK"

        claimed <- runHasqlDb env (HL.claimNextVisibleJobs TestPayload 1 60)
        claimed `shouldSatisfy` null

      it "commits two job inserts in one transaction" $ \env -> do
        let job1 = setGroupKey (Just "g1") $ defaultJob (TestMessage "SharedTx")
        let job2 = setGroupKey (Just "g2") $ defaultJob (TestMessage "SharedTx2")

        runHasqlDb env (withDbTransaction (traverse_ HL.insertJob [job1, job2]))

        claimed <- runHasqlDb env (HL.claimNextVisibleJobs TestPayload 2 60)
        map payload claimed `shouldMatchList` [TestMessage "SharedTx", TestMessage "SharedTx2"]

      it "rolls back both job inserts when the transaction fails" $ \env -> do
        let job1 = setGroupKey (Just "g1") $ defaultJob (TestMessage "FirstJob")
        let job2 = setGroupKey (Just "g2") $ defaultJob (TestMessage "SecondJob")

        result <-
          ( runHasqlDb env $ do
              withDbTransaction $ do
                traverse_ HL.insertJob [job1, job2]
                liftIO $ throwIO (userError "Force rollback")
          )
            `catch` \(exception :: SomeException) -> pure (show exception)

        result `shouldContain` "Force rollback"

        claimed <- runHasqlDb env (HL.claimNextVisibleJobs TestPayload 2 60)
        claimed `shouldSatisfy` null
