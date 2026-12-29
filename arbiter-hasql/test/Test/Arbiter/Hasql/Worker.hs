{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE RequiredTypeArguments #-}
{-# LANGUAGE TypeFamilies #-}

module Test.Arbiter.Hasql.Worker (spec) where

import Arbiter.Core.Exceptions (CommitUnanswered (..), InternalException (..))
import Arbiter.Core.Job.Types (JobRead)
import Arbiter.Core.Listen (withChannels)
import Arbiter.Core.MonadArbiter (getListener, withDbTransaction)
import Arbiter.Core.QueueRegistry (JobPayloadRegistry (..), Queue, QueueWithResult, RegistrySchema, registrySchema)
import Arbiter.Test.Fixtures (QueueAPayload (..), QueueBPayload (..), WorkerTestPayload (..))
import Arbiter.Test.Poll (bumpRef, waitUntil)
import Arbiter.Test.Setup (addQueueTable, cleanupOnce, execute_, quietHubLog, setupOnce, withConn)
import Arbiter.Test.Worker qualified as TestKit
import Arbiter.Worker.Config (transactionalWorkerConfig)
import Arbiter.Worker.Pool (runWorkerPool)
import Control.Concurrent (threadDelay)
import Control.Concurrent.STM (atomically, check)
import Control.Monad (void)
import Data.ByteString (ByteString)
import Data.ByteString.Char8 qualified as BS8
import Data.IORef (newIORef, readIORef)
import Data.Maybe (isJust)
import Data.Text (Text)
import GHC.Clock (getMonotonicTime)
import GHC.TypeLits (KnownSymbol)
import System.Timeout (timeout)
import Test.Hspec
import UnliftIO.Async (async, cancel)
import UnliftIO.Exception (throwIO, tryAny)

import Arbiter.Hasql.HasqlDb
  ( HasqlDb
  , HasqlEnv
  , createHasqlEnv
  , createHasqlEnvWithPool
  , destroyHasqlEnv
  , disableListener
  , runHasqlDb
  , useDedicatedListener
  )
import Test.Arbiter.Hasql.TestHelpers
  ( coalescedNotifyConnect
  , createHasqlPool
  , createHasqlPoolWith
  , nativeConnect
  , refusingCancelConnect
  , runHasqlCommand
  , stalledExecConnect
  , stalledRollbackConnect
  , testConnect
  )

-- | A pause for the worker to start.
workerStartMicros :: Int
workerStartMicros = 1_000_000

-- | The most time a stop may take.
stopTimeoutMicros :: Int
stopTimeoutMicros = 5_000_000

-- | Each suite rebuilds its schema, so the suites share two registries, one per result type.
type ResultRegistry =
  Registry
    "arbiter_hasql_worker_test"
    '[QueueWithResult "arbiter_hasql_worker_test" WorkerTestPayload (Maybe [Text])]

type UnitRegistry =
  Registry
    "arbiter_hasql_worker_unit_test"
    '[Queue "arbiter_hasql_worker_unit_test" WorkerTestPayload]

spec :: ByteString -> Spec
spec connStr = do
  describe "Arbiter.Hasql.Worker" $ withHasqlBackend ResultRegistry connStr TestKit.workerSpec
  describe "Arbiter.Hasql.Listener" $ withHasqlBackend UnitRegistry connStr $ \backend -> do
    TestKit.listenerSpec backend
    dedicatedListenerSpec connStr
    transportListenerSpec connStr
  describe "Arbiter.Hasql.MultiQueueListener" $ multiQueueSpec connStr
  describe "Arbiter.Hasql.Deadline" $ withHasqlBackend UnitRegistry connStr TestKit.deadlineSpec
  describe "Arbiter.Hasql.Cron" $ withHasqlBackend UnitRegistry connStr TestKit.cronSpec
  describe "Arbiter.Hasql.ConnectionRecovery" $ withHasqlBackend UnitRegistry connStr TestKit.connectionRecoverySpec
  describe "Arbiter.Hasql.Lifecycle" $ withHasqlBackend ResultRegistry connStr TestKit.lifecycleSpec

unitSchema :: Text
unitSchema = registrySchema UnitRegistry

-- | An address that never completes the TCP handshake.
blackHoleConnStr :: ByteString
blackHoleConnStr = "host=10.255.255.1 port=5432 dbname=arbiter user=arbiter"

-- | The connection string with a refused address before the server's own.
refusedHostFirst :: ByteString -> ByteString
refusedHostFirst = BS8.unwords . map twoHosts . BS8.words
  where
    twoHosts setting
      | Just host <- BS8.stripPrefix "host=" setting = "host=" <> host <> "," <> host
      | Just port <- BS8.stripPrefix "port=" setting = "port=1," <> port
      | otherwise = setting

dedicatedListenerSpec :: ByteString -> Spec
dedicatedListenerSpec connStr =
  describe "dedicated listener" $ do
    it "tries the next host when the first refuses" $ do
      pool <- createHasqlPool 1 connStr
      env <-
        useDedicatedListener (testConnect (refusedHostFirst connStr))
          =<< createHasqlEnvWithPool UnitRegistry pool
      Just listener <- runHasqlDb env getListener
      withChannels listener quietHubLog [("arbiter_hasql_next_host", \_ -> pure ())] $ \ready ->
        timeout stopTimeoutMicros (atomically (ready >>= check)) `shouldReturn` Just ()
      destroyHasqlEnv env
    it "reads a NOTIFY without a blocking call" $ do
      pool <- createHasqlPool 1 connStr
      env <-
        useDedicatedListener (stalledExecConnect connStr)
          =<< createHasqlEnvWithPool UnitRegistry pool
      Just listener <- runHasqlDb env getListener
      received <- newIORef (0 :: Int)
      withChannels listener quietHubLog [("arbiter_hasql_stalled_exec", \_ -> bumpRef received)] $ \ready -> do
        waitUntil 5_000 (atomically ready)
        withConn connStr $ \conn -> execute_ conn "NOTIFY arbiter_hasql_stalled_exec"
        waitUntil 5_000 $ (== 1) <$> readIORef received
      destroyHasqlEnv env
    it "lets pool shutdown interrupt a connect in progress" $ do
      cleanupOnce connStr unitSchema unitSchema
      pool <- createHasqlPool 1 connStr
      env <-
        useDedicatedListener (testConnect blackHoleConnStr)
          =<< createHasqlEnvWithPool UnitRegistry pool
      let handler :: JobRead WorkerTestPayload -> HasqlDb UnitRegistry IO ()
          handler _job = pure ()
      config <- transactionalWorkerConfig 1 handler
      worker <- async (runHasqlDb env (runWorkerPool config))
      threadDelay workerStartMicros
      stopped <- timeout stopTimeoutMicros (cancel worker)
      stopped `shouldSatisfy` isJust
      destroyHasqlEnv env

transportListenerSpec :: ByteString -> Spec
transportListenerSpec connStr =
  describe "pool listener" $ do
    it "delivers a NOTIFY over the native transport" $ do
      env <- createHasqlEnv UnitRegistry (nativeConnect connStr)
      Just listener <- runHasqlDb env getListener
      received <- newIORef (0 :: Int)
      let chan = "arbiter_hasql_native_listen"
      withChannels listener quietHubLog [(chan, \_ -> bumpRef received)] $ \ready -> do
        waitUntil 5_000 (atomically ready)
        withConn connStr $ \conn -> execute_ conn "NOTIFY arbiter_hasql_native_listen"
        waitUntil 5_000 $ (== 1) <$> readIORef received
      destroyHasqlEnv env
    it "delivers a NOTIFY that arrives with the answer to the read before it" $ do
      let chan = "arbiter_hasql_coalesced"
          notify = withConn connStr $ \conn -> execute_ conn "NOTIFY arbiter_hasql_coalesced"
      env <- createHasqlEnv UnitRegistry =<< coalescedNotifyConnect notify connStr
      Just listener <- runHasqlDb env getListener
      received <- newIORef (0 :: Int)
      withChannels listener quietHubLog [(chan, \_ -> bumpRef received)] $ \ready -> do
        waitUntil 5_000 (atomically ready)
        notify
        waitUntil 5_000 $ (== 2) <$> readIORef received
      destroyHasqlEnv env
    it "lets an interrupt end a rollback that gets no answer" $ do
      env <- createHasqlEnv UnitRegistry (stalledRollbackConnect connStr)
      started <- getMonotonicTime
      timeout 500_000 (runHasqlDb env (withDbTransaction (throwIO (userError "handler"))))
        `shouldReturn` (Nothing :: Maybe ())
      ended <- getMonotonicTime
      ended - started `shouldSatisfy` (< 4)
      destroyHasqlEnv env
    it "refuses to commit an aborted transaction over the native transport" $ do
      env <- createHasqlEnv UnitRegistry (nativeConnect connStr)
      let failing = runHasqlDb env (withDbTransaction (void (tryAny (runHasqlCommand "SELECT 1 / 0"))))
      failing `shouldThrow` \(InternalException _) -> True
      destroyHasqlEnv env
    it "reports a transaction that its action already committed" $ do
      env <- createHasqlEnv UnitRegistry (testConnect connStr)
      let ending = runHasqlDb env (withDbTransaction (runHasqlCommand "COMMIT"))
      ending `shouldThrow` \(CommitUnanswered _) -> True
      destroyHasqlEnv env
    it "stops on deregistration when the session cleanup fails" $ do
      pool <- createHasqlPoolWith refusingCancelConnect 2 connStr
      env <- createHasqlEnvWithPool UnitRegistry pool
      Just listener <- runHasqlDb env getListener
      stopped <-
        timeout stopTimeoutMicros $
          withChannels listener quietHubLog [("arbiter_hasql_refused_cancel", \_ -> pure ())] $ \ready ->
            waitUntil 5_000 (atomically ready)
      stopped `shouldSatisfy` isJust
      destroyHasqlEnv env

mqSchema :: Text
mqSchema = registrySchema HasqlMultiQRegistry

mqTableA :: Text
mqTableA = "mqh_listen_a"

mqTableB :: Text
mqTableB = "mqh_listen_b"

type HasqlMultiQRegistry =
  Registry
    "arbiter_hasql_mq_test"
    '[ Queue "mqh_listen_a" QueueAPayload
     , Queue "mqh_listen_b" QueueBPayload
     ]

multiQueueSpec :: ByteString -> Spec
multiQueueSpec connStr =
  beforeAll (setupOnce connStr mqSchema mqTableA True >> addQueueTable connStr mqSchema mqTableB True) $
    TestKit.multiQueueListenerSpec backend QueueBPayload
  where
    backend =
      TestKit.TestBackend
        { schema = mqSchema
        , table = mqTableA
        , connStr
        , mkSimple = QueueAPayload
        , mkEnv = freshEnv
        , pollOnly = disableListener
        , mkFreshEnv = freshEnv
        , destroyEnv = destroyHasqlEnv
        , runCommand = runHasqlCommand
        , runM = runHasqlDb
        }
    freshEnv = do
      cleanupOnce connStr mqSchema mqTableA
      cleanupOnce connStr mqSchema mqTableB
      createHasqlEnv HasqlMultiQRegistry (testConnect connStr)

workerPoolSize :: Int
workerPoolSize = 10

-- | Build the schema and one env over a shared pool, then run a suite over the backend.
withHasqlBackend
  :: forall registry
  ->(KnownSymbol (RegistrySchema registry))
  => ByteString
  -> (TestKit.TestBackend WorkerTestPayload (HasqlDb registry IO) (HasqlEnv registry) -> Spec)
  -> Spec
withHasqlBackend registry connStr suite =
  beforeAll (setupOnce connStr schema schema True) $ do
    pool <- runIO (createHasqlPool workerPoolSize connStr)
    env <- runIO (createHasqlEnvWithPool registry pool)
    afterAll_ (destroyHasqlEnv env) $ suite (hasqlBackend connStr env)
  where
    schema = registrySchema registry

hasqlBackend
  :: forall registry
   . (KnownSymbol (RegistrySchema registry))
  => ByteString
  -> HasqlEnv registry
  -> TestKit.TestBackend WorkerTestPayload (HasqlDb registry IO) (HasqlEnv registry)
hasqlBackend connStr env =
  TestKit.TestBackend
    { schema
    , table = schema
    , connStr
    , mkSimple = SimpleTask
    , mkEnv = cleanupOnce connStr schema schema >> pure env
    , pollOnly = disableListener
    , mkFreshEnv = cleanupOnce connStr schema schema >> createHasqlEnv registry (testConnect connStr)
    , destroyEnv = destroyHasqlEnv
    , runCommand = runHasqlCommand
    , runM = runHasqlDb
    }
  where
    schema = registrySchema registry
