{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE RequiredTypeArguments #-}
{-# LANGUAGE TypeFamilies #-}

module Test.Arbiter.Hasql.Worker
  ( spec
  , listenerSpec
  , multiQueueSpec
  , deadlineSpec
  , cronSpec
  , reclaimSpec
  , connectionRecoverySpec
  , lifecycleSpec
  ) where

import Arbiter.Core.Exceptions (InternalException (..))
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
import Data.Text (Text, pack)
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

type HasqlWorkerTestRegistry =
  Registry
    "arbiter_hasql_worker_test"
    '[QueueWithResult "arbiter_hasql_worker_test" WorkerTestPayload (Maybe [Text])]

spec :: ByteString -> Spec
spec connStr = withHasqlBackend HasqlWorkerTestRegistry connStr TestKit.workerSpec

listenSchema :: Text
listenSchema = registrySchema HasqlListenRegistry

type HasqlListenRegistry =
  Registry
    "arbiter_hasql_listen_test"
    '[Queue "arbiter_hasql_listen_test" WorkerTestPayload]

listenerSpec :: ByteString -> Spec
listenerSpec connStr =
  withHasqlBackend HasqlListenRegistry connStr $ \backend -> do
    TestKit.listenerSpec backend
    dedicatedListenerSpec connStr
    transportListenerSpec connStr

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
          =<< createHasqlEnvWithPool HasqlListenRegistry pool
      Just listener <- runHasqlDb env getListener
      withChannels listener quietHubLog [("arbiter_hasql_next_host", \_ -> pure ())] $ \ready ->
        timeout stopTimeoutMicros (atomically (ready >>= check)) `shouldReturn` Just ()
      destroyHasqlEnv env
    it "reads a NOTIFY without a blocking call" $ do
      pool <- createHasqlPool 1 connStr
      env <-
        useDedicatedListener (stalledExecConnect connStr)
          =<< createHasqlEnvWithPool HasqlListenRegistry pool
      Just listener <- runHasqlDb env getListener
      received <- newIORef (0 :: Int)
      withChannels listener quietHubLog [("arbiter_hasql_stalled_exec", \_ -> bumpRef received)] $ \ready -> do
        waitUntil 5_000 (atomically ready)
        withConn connStr $ \conn -> execute_ conn "NOTIFY arbiter_hasql_stalled_exec"
        waitUntil 5_000 $ (== 1) <$> readIORef received
      destroyHasqlEnv env
    it "lets pool shutdown interrupt a connect in progress" $ do
      cleanupOnce connStr listenSchema listenSchema
      pool <- createHasqlPool 1 connStr
      env <-
        useDedicatedListener (testConnect blackHoleConnStr)
          =<< createHasqlEnvWithPool HasqlListenRegistry pool
      let handler :: JobRead WorkerTestPayload -> HasqlDb HasqlListenRegistry IO ()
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
      env <- createHasqlEnv HasqlListenRegistry (nativeConnect connStr)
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
      env <- createHasqlEnv HasqlListenRegistry =<< coalescedNotifyConnect notify connStr
      Just listener <- runHasqlDb env getListener
      received <- newIORef (0 :: Int)
      withChannels listener quietHubLog [(chan, \_ -> bumpRef received)] $ \ready -> do
        waitUntil 5_000 (atomically ready)
        notify
        waitUntil 5_000 $ (== 2) <$> readIORef received
      destroyHasqlEnv env
    it "lets an interrupt end a rollback that gets no answer" $ do
      env <- createHasqlEnv HasqlListenRegistry (stalledRollbackConnect connStr)
      started <- getMonotonicTime
      timeout 500_000 (runHasqlDb env (withDbTransaction (throwIO (userError "handler"))))
        `shouldReturn` (Nothing :: Maybe ())
      ended <- getMonotonicTime
      ended - started `shouldSatisfy` (< 4)
      destroyHasqlEnv env
    it "refuses to commit an aborted transaction over the native transport" $ do
      env <- createHasqlEnv HasqlListenRegistry (nativeConnect connStr)
      let failing = runHasqlDb env (withDbTransaction (void (tryAny (runHasqlCommand "SELECT 1 / 0"))))
      failing `shouldThrow` \(InternalException _) -> True
      destroyHasqlEnv env
    it "stops on deregistration when the session cleanup fails" $ do
      pool <- createHasqlPoolWith refusingCancelConnect 2 connStr
      env <- createHasqlEnvWithPool HasqlListenRegistry pool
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
    TestKit.multiQueueListenerSpec backend mqTableB QueueBPayload
  where
    backend =
      TestKit.TestBackend
        { schema = mqSchema
        , table = mqTableA
        , connStr
        , mkSimple = QueueAPayload
        , mkFailing = QueueAPayload . pack . show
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
    , mkFailing = FailingTask
    , mkEnv = cleanupOnce connStr schema schema >> pure env
    , pollOnly = disableListener
    , mkFreshEnv = cleanupOnce connStr schema schema >> createHasqlEnv registry (testConnect connStr)
    , destroyEnv = destroyHasqlEnv
    , runCommand = runHasqlCommand
    , runM = runHasqlDb
    }
  where
    schema = registrySchema registry

type HasqlDeadlineRegistry =
  Registry
    "arbiter_hasql_deadline_test"
    '[Queue "arbiter_hasql_deadline_test" WorkerTestPayload]

deadlineSpec :: ByteString -> Spec
deadlineSpec connStr = withHasqlBackend HasqlDeadlineRegistry connStr TestKit.deadlineSpec

type HasqlCronRegistry =
  Registry
    "arbiter_hasql_cron_test"
    '[Queue "arbiter_hasql_cron_test" WorkerTestPayload]

cronSpec :: ByteString -> Spec
cronSpec connStr = withHasqlBackend HasqlCronRegistry connStr TestKit.cronSpec

type HasqlReclaimRegistry =
  Registry
    "arbiter_hasql_reclaim_test"
    '[Queue "arbiter_hasql_reclaim_test" WorkerTestPayload]

reclaimSpec :: ByteString -> Spec
reclaimSpec connStr = withHasqlBackend HasqlReclaimRegistry connStr TestKit.reclaimSpec

type HasqlRecoveryRegistry =
  Registry
    "arbiter_hasql_recovery_test"
    '[Queue "arbiter_hasql_recovery_test" WorkerTestPayload]

connectionRecoverySpec :: ByteString -> Spec
connectionRecoverySpec connStr =
  withHasqlBackend HasqlRecoveryRegistry connStr TestKit.connectionRecoverySpec

type HasqlLifecycleRegistry =
  Registry
    "arbiter_hasql_lifecycle_test"
    '[QueueWithResult "arbiter_hasql_lifecycle_test" WorkerTestPayload (Maybe [Text])]

lifecycleSpec :: ByteString -> Spec
lifecycleSpec connStr = withHasqlBackend HasqlLifecycleRegistry connStr TestKit.lifecycleSpec
