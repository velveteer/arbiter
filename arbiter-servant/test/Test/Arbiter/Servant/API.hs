{-# LANGUAGE DeriveAnyClass #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}
{-# LANGUAGE TypeFamilies #-}
{-# OPTIONS_GHC -Wno-x-partial #-}

module Test.Arbiter.Servant.API (spec) where

import Arbiter.Core.Admin qualified as Admin
import Arbiter.Core.Backoff (Jitter (NoJitter), constantBackoff, withJitter)
import Arbiter.Core.Codec (maxAge)
import Arbiter.Core.Concurrency.Schema (arbiterConcurrencyPoliciesTable)
import Arbiter.Core.CronSchedule qualified as CS
import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.Archive (ArchiveJob, archivePrimaryKey)
import Arbiter.Core.Job.DLQ (DLQJob (..), dlqPrimaryKey)
import Arbiter.Core.Job.Id (ArchiveId (..), DLQId (..), JobId (..))
import Arbiter.Core.Job.Insert (InsertResult (..), SkipReason (..), insertedJob)
import Arbiter.Core.Job.Kind (constructorKinds)
import Arbiter.Core.Job.Schema qualified as Schema
import Arbiter.Core.Job.Types
  ( DedupKey (..)
  , JobRead
  , JobStatus (..)
  , Stored
  , StoredJob
  , archiveFor
  , attempts
  , claimSeq
  , claimedBy
  , decodeStored
  , dedupKey
  , defaultGroupedJob
  , defaultJob
  , groupKey
  , jobKind
  , lastError
  , notVisibleUntil
  , payload
  , payloadKeys
  , primaryKey
  , setArchiveFor
  , setBackoff
  , setDedupKey
  , setMaxAttempts
  , setNotVisibleUntil
  , suspended
  )
import Arbiter.Core.JobTree qualified as JT
import Arbiter.Core.Operations qualified as Ops
import Arbiter.Core.QueuePayload (QueuePayload (..))
import Arbiter.Core.QueueRegistry (JobPayloadRegistry (..), QueueSpec (QueueWithResult), registrySchema)
import Arbiter.Core.Queues qualified as Q
import Arbiter.Core.RateLimit.Schema (arbiterRateLimitsTable)
import Arbiter.Core.RateLimit.Stats (RateLimitBucketView (rateLimitKey))
import Arbiter.Core.Worker qualified as W
import Arbiter.Simple (createSimpleEnvWithPool, runSimpleDb)
import Arbiter.Test.Ids (jobKey, storedPayload)
import Arbiter.Test.RateLimit (RLPayload (..), RLReg, rateLimitTable, setupRateLimitPolicy)
import Arbiter.Test.Setup (cleanupData, createSharedPool, setupOnce, truncateToMicros)
import Arbiter.Worker.Config (MaintenanceConfig (..))
import Arbiter.Worker.Logger (LogConfig (..), LogDestination (..), defaultLogConfig)
import Control.Concurrent (forkIO, killThread, threadDelay)
import Control.Concurrent.MVar (newEmptyMVar, putMVar, takeMVar, tryPutMVar)
import Control.Exception (SomeException, finally, throwIO, try)
import Control.Monad (unless, void)
import Data.Aeson (FromJSON, ToJSON, Value (..), decode, encode, object, toJSON, (.=))
import Data.Aeson.KeyMap qualified as KM
import Data.Aeson.QQ.Simple (aesonQQ)
import Data.ByteString (ByteString)
import Data.ByteString qualified as BS
import Data.ByteString.Builder qualified as Builder
import Data.ByteString.Lazy qualified as LB
import Data.Foldable (for_, toList)
import Data.IORef (atomicModifyIORef', newIORef, readIORef)
import Data.Int (Int64)
import Data.List.NonEmpty (NonEmpty (..))
import Data.Map.Strict qualified as Map
import Data.Maybe (fromMaybe, isJust, mapMaybe)
import Data.Pool (withResource)
import Data.String (fromString)
import Data.Text (Text)
import Data.Text qualified as T
import Data.Text.Encoding qualified as TE
import Data.Time (NominalDiffTime, addUTCTime, getCurrentTime)
import Data.UUID.Types qualified as UUID
import Database.PostgreSQL.Simple qualified as PG
import GHC.Generics (Generic)
import Network.HTTP.Types (Status, status200, status204, status400, status404, status409)
import Network.Wai (defaultRequest, pathInfo, requestMethod, responseToStream)
import Network.Wai.Internal (ResponseReceived (..))
import System.Timeout (timeout)
import Test.Hspec
import Test.Hspec.Wai
import Test.Hspec.Wai.Internal (runWaiSession)

import Arbiter.Servant (ArbiterServerConfig (..), arbiterApp, createArbiterServer)
import Arbiter.Servant.Types
  ( AckRequest (arResult)
  , ApiJobWithStatus (..)
  , ApiJobWrite (..)
  , ArchiveResponse
  , BatchDeleteResponse (..)
  , BatchInsertRequest (..)
  , BatchInsertResponse (..)
  , BatchInsertResult (..)
  , BatchRetryResponse (..)
  , ClaimResponse (ClaimResponse)
  , DLQResponse
  , FailRequest (..)
  , GroupSummary (..)
  , GroupsResponse
  , InsertOutcome (..)
  , InsertResponse (..)
  , JobLease (..)
  , JobResponse (..)
  , JobsResponse (..)
  , KindsResponse (..)
  , MaintenanceResponse (..)
  , Page (..)
  , ReleaseRequest (rrRetryAfter)
  , StatsResponse (..)
  , WorkersResponse (..)
  , toAckRequest
  , toExtendRequest
  , toFailRequest
  , toReleaseRequest
  )

-- | Clock slack for a server-stamped time.
clockSlack :: NominalDiffTime
clockSlack = 1

-- | A JSON POST. Servant answers a typed body with 415 when the header is absent.
postJson :: ByteString -> LB.ByteString -> WaiSession st SResponse
postJson path = request "POST" path [("Content-Type", "application/json")]

-- | The jobs a claim response leased.
decodeClaim :: SResponse -> [JobRead ServantTestPayload]
decodeClaim response = case decode (simpleBody response) of
  Just (ClaimResponse claimed) -> claimed
  Nothing -> error "claim response did not decode"

-- | The lease a finalize has to present for this job.
jobLease :: JobRead ServantTestPayload -> JobLease
jobLease job = JobLease {jlClaimSeq = claimSeq job, jlClaimedBy = fromMaybe UUID.nil (claimedBy job)}

leaseBody :: JobRead ServantTestPayload -> LB.ByteString
leaseBody = encode . jobLease

-- | A worker-pool identity. The finalize routes refuse to act for it.
poolWorkerId :: UUID.UUID
poolWorkerId = UUID.fromWords 0xa1b2c3d4 0xe5f60718 0x293a4b5c 0x6d7e8f90

ackPath :: JobRead ServantTestPayload -> ByteString
ackPath = jobVerbPath "ack"

releasePath :: JobRead ServantTestPayload -> ByteString
releasePath = jobVerbPath "release"

failPath :: JobRead ServantTestPayload -> ByteString
failPath = jobVerbPath "fail"

-- | A retryable failure that takes the default backoff.
toFailure :: JobRead ServantTestPayload -> Text -> FailRequest
toFailure job msg = toFailRequest (jobLease job) msg

jobVerbPath :: Text -> JobRead ServantTestPayload -> ByteString
jobVerbPath verb job =
  TE.encodeUtf8 $
    "/api/queues/" <> testTable <> "/jobs/" <> T.pack (show (primaryKey job)) <> "/" <> verb

-- | A path under the test queue.
queuePath :: Text -> ByteString
queuePath rest = TE.encodeUtf8 ("/api/queues/" <> testTable <> "/" <> rest)

-- | A route on one row, e.g. @rowPath "dlq" 4 "retry"@.
rowPath :: Text -> Int64 -> Text -> ByteString
rowPath collection rowId verb = queuePath (collection <> "/" <> T.pack (show rowId) <> "/" <> verb)

-- | How long the event-stream test waits for each chunk.
streamChunkTimeoutMicros :: Int
streamChunkTimeoutMicros = 5_000_000

-- | How often a racing test looks for blocked requests.
lockPollMicros :: Int
lockPollMicros = 5_000

-- | How long a racing test waits for its requests to block.
raceTimeoutMicros :: Int
raceTimeoutMicros = 10_000_000

-- | A row ID that no test inserts.
absentJobId :: Int64
absentJobId = 99999

-- | A response with this status and exactly this body.
statusWithBody :: Int -> LB.ByteString -> ResponseMatcher
statusWithBody code expected =
  ResponseMatcher
    code
    []
    (MatchBody (\_ body -> if body == expected then Nothing else Just ("unexpected body: " <> show body)))

jsonMatch :: Value -> ResponseMatcher
jsonMatch expected = ResponseMatcher 200 [] (MatchBody matcher)
  where
    matcher _ body = case decode body of
      Just actual | actual == expected -> Nothing
      Just actual -> Just $ "JSON mismatch:\n  expected: " <> show expected <> "\n  actual: " <> show actual
      Nothing -> Just "Response body is not valid JSON"

testSchema :: Text
testSchema = registrySchema ServantTestRegistry

-- | A schema of its own. Its maintenance gates are separate from the other tests.
pacedSchema :: Text
pacedSchema = registrySchema PacedRegistry

data ServantTestPayload
  = TestMessage Text
  | TestCalculation Int Int
  deriving stock (Eq, Generic, Show)
  deriving anyclass (FromJSON, ToJSON)

instance QueuePayload ServantTestPayload where
  jobKinds = constructorKinds

type ServantQueues = '[QueueWithResult "arbiter_servant_test" ServantTestPayload [Text]]

type ServantTestRegistry = Registry "arbiter_servant_test" ServantQueues

-- | A schema nothing created. Every maintenance operation raises in it.
type MissingRegistry = Registry "arbiter_servant_missing" ServantQueues

type PacedRegistry = RLReg "arbiter_servant_paced_test"

testTable :: Text
testTable = "arbiter_servant_test"

-- | Decode a JSON response body or fail the test
decodeBody :: (FromJSON a) => SResponse -> IO a
decodeBody resp = case decode (simpleBody resp) of
  Just decoded -> pure decoded
  Nothing -> fail $ "Failed to decode JSON response: " <> show (simpleBody resp)

spec :: ByteString -> Spec
spec connStr = do
  runIO (setupOnce connStr testSchema testTable False)
  sharedPool <- runIO (createSharedPool connStr)
  mkEnv <- runIO (createSimpleEnvWithPool ServantTestRegistry sharedPool)
  serverConfig <- runIO (createArbiterServer (runSimpleDb mkEnv))
  let app = arbiterApp @ServantTestRegistry serverConfig

  let cleanupDb :: IO ()
      cleanupDb = withResource sharedPool $ \conn -> cleanupData testSchema testTable conn

      -- Set columns on one test-queue row.
      setColumns :: Text -> Int64 -> IO ()
      setColumns assignments jobId =
        void . withResource sharedPool $ \conn ->
          PG.execute
            conn
            ( fromString . T.unpack $
                "UPDATE " <> Schema.jobQueueTable testSchema testTable <> " SET " <> assignments <> " WHERE id = ?"
            )
            (PG.Only jobId)

      throttleMarked :: Int64 -> IO Bool
      throttleMarked jobId =
        withResource sharedPool $ \conn -> do
          [PG.Only marked] <-
            PG.query
              conn
              ( fromString . T.unpack $
                  "SELECT throttled_until IS NOT NULL FROM " <> Schema.jobQueueTable testSchema testTable <> " WHERE id = ?"
              )
              (PG.Only jobId)
          pure marked

      -- Wait until @wanted@ backends queue behind the backend @holder@, directly or behind
      -- another waiter. Suites that share the database have lock waits of their own.
      awaitBlocked :: Int -> Int -> IO ()
      awaitBlocked holder wanted = do
        [PG.Only blocked] <-
          withResource sharedPool $ \conn ->
            PG.query
              conn
              "WITH RECURSIVE queued (pid) AS (\
              \  SELECT ?::int\
              \  UNION\
              \  SELECT activity.pid FROM pg_stat_activity activity\
              \  JOIN queued ON queued.pid = ANY(pg_blocking_pids(activity.pid))\
              \) SELECT count(*)::int - 1 FROM queued"
              (PG.Only holder)
        unless (blocked >= wanted) $ threadDelay lockPollMicros >> awaitBlocked holder wanted

      -- The statuses of two requests that both wait on one row's lock, in order.
      racedOnRow :: Int64 -> WaiSession () SResponse -> WaiSession () SResponse -> IO (Status, Status)
      racedOnRow jobId firstRequest secondRequest = do
        let start session answer = void . forkIO $ try (runWaiSession session app) >>= putMVar answer
            statusOf answer = either (throwIO @SomeException) (pure . simpleStatus) =<< takeMVar answer
        firstAnswer <- newEmptyMVar
        secondAnswer <- newEmptyMVar
        blocked <- withResource sharedPool $ \conn -> PG.withTransaction conn $ do
          [PG.Only holder] <-
            PG.query
              conn
              ( fromString . T.unpack $
                  "SELECT pg_backend_pid() FROM " <> Schema.jobQueueTable testSchema testTable <> " WHERE id = ? FOR UPDATE"
              )
              (PG.Only jobId)
          timeout raceTimeoutMicros $ do
            start firstRequest firstAnswer
            awaitBlocked holder 1
            start secondRequest secondAnswer
            awaitBlocked holder 2
        blocked `shouldBe` Just ()
        (,) <$> statusOf firstAnswer <*> statusOf secondAnswer

      corruptPayload :: Text -> Text -> Int64 -> IO ()
      corruptPayload tbl idColumn jobId =
        void $
          withResource sharedPool $ \conn ->
            PG.execute
              conn
              (fromString . T.unpack $ "UPDATE " <> tbl <> " SET payload = '{\"bogus\": 1}' WHERE " <> idColumn <> " = ?")
              (PG.Only jobId)

  describe "Jobs API" $ with (cleanupDb >> pure app) $ do
    it "GET /api/queues/arbiter_servant_test/jobs returns empty list initially" $ do
      get "/api/queues/arbiter_servant_test/jobs"
        `shouldRespondWith` jsonMatch
          [aesonQQ|{
              "items": [],
              "total": 0,
              "offset": 0,
              "limit": 50,
              "childCounts": {},
              "pausedParents": [],
              "dlqChildCounts": {}
            }|]

    it "POST /api/queues/arbiter_servant_test/jobs inserts a new job" $ do
      postResp <-
        request
          "POST"
          "/api/queues/arbiter_servant_test/jobs"
          [("Content-Type", "application/json")]
          ( encode
              [aesonQQ|{
                "payload": {"tag": "TestMessage", "contents": "test message"},
                "queueName": "arbiter_servant_test",
                "dedupKey": {"key": "test-dedup-1", "strategy": "ignore"},
                "groupKey": "group1",
                "priority": 0,
                "maxAttempts": 3
              }|]
          )

      -- Verify POST response contains the inserted job
      liftIO $ do
        body :: InsertResponse ServantTestPayload <- decodeBody postResp
        let returnedJob = irJob body
        decodeStored (payload returnedJob) `shouldBe` Right (TestMessage "test message")
        groupKey returnedJob `shouldBe` Just "group1"
        dedupKey returnedJob `shouldBe` Just (IgnoreDuplicate "test-dedup-1")

      -- Verify job was inserted by checking job count
      resp <- get "/api/queues/arbiter_servant_test/jobs"
      liftIO $ do
        body :: JobsResponse ServantTestPayload <- decodeBody resp
        pageTotal (jobsPage body) `shouldBe` 1
        length (pageItems (jobsPage body)) `shouldBe` 1

    it "POST /api/queues/arbiter_servant_test/jobs with notVisibleUntil creates a scheduled job" $ do
      futureTime <- liftIO $ truncateToMicros . addUTCTime 3600 <$> getCurrentTime
      postResp <-
        request
          "POST"
          "/api/queues/arbiter_servant_test/jobs"
          [("Content-Type", "application/json")]
          ( encode $
              object
                [ "payload"
                    .= object
                      [ "tag" .= ("TestMessage" :: Text)
                      , "contents" .= ("delayed" :: Text)
                      ]
                , "notVisibleUntil" .= futureTime
                ]
          )

      liftIO $ do
        body :: InsertResponse ServantTestPayload <- decodeBody postResp
        let returnedJob = irJob body
        decodeStored (payload returnedJob) `shouldBe` Right (TestMessage "delayed")
        notVisibleUntil returnedJob `shouldBe` Just futureTime

    it "POST /api/queues/arbiter_servant_test/jobs refuses a key inside its window with 409" $ do
      let insertNamed (name :: Text) =
            request
              "POST"
              "/api/queues/arbiter_servant_test/jobs"
              [("Content-Type", "application/json")]
              ( encode $
                  object
                    [ "payload" .= TestMessage name
                    , "dedupKey" .= IgnoreWithin 3600 "window-key"
                    ]
              )
          insertedId name = do
            resp <- insertNamed name
            body :: InsertResponse ServantTestPayload <- liftIO (decodeBody resp)
            liftIO $ dedupKey (irJob body) `shouldBe` Just (IgnoreWithin 3600 "window-key")
            pure (primaryKey (irJob body))
      firstId <- insertedId "first"
      queuedId <- insertedId "second"
      liftIO $ queuedId `shouldBe` firstId
      liftIO . void $ runSimpleDb mkEnv (HL.cancelJob @ServantTestPayload firstId)
      insertNamed "third" `shouldRespondWith` 409

    it "POST /api/queues/arbiter_servant_test/jobs returns existing job on IgnoreDuplicate hit" $ do
      firstResp <-
        request
          "POST"
          "/api/queues/arbiter_servant_test/jobs"
          [("Content-Type", "application/json")]
          ( encode
              [aesonQQ|{
                "payload": {"tag": "TestMessage", "contents": "first"},
                "queueName": "arbiter_servant_test",
                "dedupKey": {"key": "duplicate-key", "strategy": "ignore"},
                "priority": 0
              }|]
          )
      firstId <- liftIO $ do
        body :: InsertResponse ServantTestPayload <- decodeBody firstResp
        let returnedJob = irJob body
        decodeStored (payload returnedJob) `shouldBe` Right (TestMessage "first")
        pure (primaryKey returnedJob)

      dupResp <-
        request
          "POST"
          "/api/queues/arbiter_servant_test/jobs"
          [("Content-Type", "application/json")]
          ( encode
              [aesonQQ|{
                "payload": {"tag": "TestMessage", "contents": "second"},
                "queueName": "arbiter_servant_test",
                "dedupKey": {"key": "duplicate-key", "strategy": "ignore"},
                "priority": 0
              }|]
          )
      liftIO $ do
        body :: InsertResponse ServantTestPayload <- decodeBody dupResp
        let returnedJob = irJob body
        irOutcome body `shouldBe` JobSkipped
        primaryKey returnedJob `shouldBe` firstId
        decodeStored (payload returnedJob) `shouldBe` Right (TestMessage "first")

    it "POST /api/queues/arbiter_servant_test/jobs returns a holder whose payload its type rejects" $ do
      let keyed = setDedupKey (Just (IgnoreDuplicate "stale-holder")) (defaultJob (TestMessage "stale"))
      holderId <- liftIO $ do
        Inserted holder <- runSimpleDb mkEnv (HL.insertJob keyed)
        corruptPayload (Schema.jobQueueTable testSchema testTable) "id" (jobKey holder)
        pure (jobKey holder)
      resp <- postJson "/api/queues/arbiter_servant_test/jobs" (encode (ApiJobWrite keyed))
      liftIO $ do
        Object body <- decodeBody resp
        KM.lookup "outcome" body `shouldBe` Just (String "skipped")
        Just (Object holder) <- pure (KM.lookup "job" body)
        KM.lookup "primaryKey" holder `shouldBe` Just (toJSON holderId)

    it "POST /api/queues/arbiter_servant_test/jobs/batch inserts multiple jobs" $ do
      postResp <-
        request
          "POST"
          "/api/queues/arbiter_servant_test/jobs/batch"
          [("Content-Type", "application/json")]
          ( encode $
              BatchInsertRequest
                [ ApiJobWrite (defaultGroupedJob "batch-g1" (TestMessage "batch 1"))
                , ApiJobWrite (defaultGroupedJob "batch-g2" (TestMessage "batch 2"))
                , ApiJobWrite (defaultGroupedJob "batch-g3" (TestMessage "batch 3"))
                ]
          )

      liftIO $ do
        body :: BatchInsertResponse ServantTestPayload <- decodeBody postResp
        map birOutcome (results body) `shouldBe` replicate 3 JobInserted
        map (fmap payload . birJob) (results body) `shouldBe` map (Just . TestMessage) ["batch 1", "batch 2", "batch 3"]

      -- Verify jobs exist in the queue
      resp <- get "/api/queues/arbiter_servant_test/jobs"
      liftIO $ do
        body :: JobsResponse ServantTestPayload <- decodeBody resp
        pageTotal (jobsPage body) `shouldBe` 3

    it "POST /api/queues/arbiter_servant_test/jobs/batch with empty list returns empty result" $ do
      postResp <-
        request
          "POST"
          "/api/queues/arbiter_servant_test/jobs/batch"
          [("Content-Type", "application/json")]
          (encode $ BatchInsertRequest ([] :: [ApiJobWrite ServantTestPayload]))

      liftIO $ do
        body :: BatchInsertResponse ServantTestPayload <- decodeBody postResp
        results body `shouldBe` []

    it "POST /api/queues/arbiter_servant_test/jobs/batch reports what each job's dedup key did, in order" $ do
      (holderId, windowEnds) <- liftIO . runSimpleDb mkEnv $ do
        Inserted holder <- HL.insertJob (setDedupKey (Just (IgnoreDuplicate "batch-held")) (defaultJob (TestMessage "holder")))
        void $ HL.insertJob (setDedupKey (Just (ReplaceDuplicate "batch-replaced")) (defaultJob (TestMessage "old")))
        let windowed = setDedupKey (Just (IgnoreWithin 3600 "batch-window")) (defaultJob (TestMessage "windowed"))
        Inserted gone <- HL.insertJob windowed
        void $ HL.cancelJob @ServantTestPayload (primaryKey gone)
        Skipped (HeldByWindow ends) <- HL.insertJob windowed
        pure (primaryKey holder, ends)
      postResp <-
        postJson "/api/queues/arbiter_servant_test/jobs/batch" . encode $
          BatchInsertRequest
            [ ApiJobWrite (setDedupKey (Just key) (defaultJob (TestMessage name)))
            | (key, name) <-
                [ (IgnoreDuplicate "batch-held", "held")
                , (IgnoreWithin 3600 "batch-window", "in the window")
                , (ReplaceDuplicate "batch-replaced", "new")
                , (IgnoreDuplicate "batch-free", "fresh")
                ]
            ]
      liftIO $ do
        body :: BatchInsertResponse ServantTestPayload <- decodeBody postResp
        [(birOutcome result, payload <$> birJob result, birHolderId result, birWindowEnds result) | result <- results body]
          `shouldBe` [ (JobSkipped, Nothing, Just holderId, Nothing)
                     , (JobSkipped, Nothing, Nothing, Just windowEnds)
                     , (JobReplaced, Just (TestMessage "new"), Nothing, Nothing)
                     , (JobInserted, Just (TestMessage "fresh"), Nothing, Nothing)
                     ]

    it "GET /api/queues/arbiter_servant_test/jobs/:id returns job details" $ do
      -- Insert a job
      jobId <- liftIO $ do
        let jobWrite = defaultGroupedJob "group1" (TestMessage "get me")
        Inserted jobRead <- runSimpleDb mkEnv $ HL.insertJob jobWrite
        pure $ primaryKey jobRead

      resp <- get (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/jobs/" <> T.pack (show jobId))
      liftIO $ do
        body :: JobResponse (JobRead ServantTestPayload) <- decodeBody resp
        let returnedJob = job body
        payload returnedJob `shouldBe` TestMessage "get me"
        groupKey returnedJob `shouldBe` Just "group1"
        primaryKey returnedJob `shouldBe` jobId

    it "GET /api/queues/arbiter_servant_test/jobs/:id returns 404 for non-existent job" $ do
      get (queuePath ("jobs/" <> T.pack (show absentJobId)))
        `shouldRespondWith` "Job not found" {matchStatus = 404}

    it "GET /api/queues/arbiter_servant_test/jobs supports limit parameter" $ do
      -- Insert 3 jobs
      liftIO $ do
        _ <- runSimpleDb mkEnv $ HL.insertJob (defaultGroupedJob "g1" (TestMessage "msg1"))
        _ <- runSimpleDb mkEnv $ HL.insertJob (defaultGroupedJob "g2" (TestMessage "msg2"))
        _ <- runSimpleDb mkEnv $ HL.insertJob (defaultGroupedJob "g3" (TestMessage "msg3"))
        pure ()

      -- Request with limit=2 returns 2 jobs and reports a total of 3
      resp <- get "/api/queues/arbiter_servant_test/jobs?limit=2"
      liftIO $ do
        body :: JobsResponse ServantTestPayload <- decodeBody resp
        pageLimit (jobsPage body) `shouldBe` 2
        pageTotal (jobsPage body) `shouldBe` 3
        length (pageItems (jobsPage body)) `shouldBe` 2

    it "GET /api/queues/arbiter_servant_test/jobs supports group_key filter" $ do
      -- Insert jobs with different group keys
      liftIO $ do
        _ <- runSimpleDb mkEnv $ HL.insertJob (defaultGroupedJob "groupA" (TestMessage "msg1"))
        _ <- runSimpleDb mkEnv $ HL.insertJob (defaultGroupedJob "groupB" (TestMessage "msg2"))
        pure ()

      -- Filter by group key returns the groupA job alone
      resp <- get "/api/queues/arbiter_servant_test/jobs?group_key=groupA"
      liftIO $ do
        body :: JobsResponse ServantTestPayload <- decodeBody resp
        pageTotal (jobsPage body) `shouldBe` 1
        length (pageItems (jobsPage body)) `shouldBe` 1
        -- Verify only groupA jobs returned
        for_ (pageItems (jobsPage body)) $ \listed -> groupKey (ajwsJob listed) `shouldBe` Just "groupA"

    it "GET /api/queues/arbiter_servant_test/jobs supports kind filter" $ do
      liftIO $ do
        _ <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "kinded"))
        _ <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestCalculation 1 2))
        pure ()

      resp <- get "/api/queues/arbiter_servant_test/jobs?kind=TestCalculation"
      liftIO $ do
        body :: JobsResponse ServantTestPayload <- decodeBody resp
        pageTotal (jobsPage body) `shouldBe` 1
        map (decodeStored . payload . ajwsJob) (pageItems (jobsPage body)) `shouldBe` [Right (TestCalculation 1 2)]

    it "GET /api/queues/arbiter_servant_test/kinds lists every label the payload carries" $ do
      resp <- get "/api/queues/arbiter_servant_test/kinds"
      liftIO $ do
        body <- decodeBody resp
        kinds body `shouldBe` ["TestMessage", "TestCalculation"]

    it "GET /api/queues/arbiter_servant_test/jobs sort_by/sort_dir changes ordering" $ do
      ids <- liftIO $ do
        Inserted job1 <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "sort1"))
        Inserted job2 <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "sort2"))
        Inserted job3 <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "sort3"))
        pure $ map primaryKey [job1, job2, job3]
      let sorted = [minimum ids, maximum ids]

      ascResp <- get "/api/queues/arbiter_servant_test/jobs?sort_by=id&sort_dir=asc"
      liftIO $ do
        body :: JobsResponse ServantTestPayload <- decodeBody ascResp
        let returned = map (primaryKey . ajwsJob) (pageItems (jobsPage body))
        [head returned, last returned] `shouldBe` sorted

      for_ ["desc", "DESC"] $ \dir -> do
        descResp <- get ("/api/queues/arbiter_servant_test/jobs?sort_by=id&sort_dir=" <> dir)
        liftIO $ do
          body :: JobsResponse ServantTestPayload <- decodeBody descResp
          let returned = map (primaryKey . ajwsJob) (pageItems (jobsPage body))
          [head returned, last returned] `shouldBe` reverse sorted

    it "GET /api/queues/arbiter_servant_test/jobs refuses an unknown sort column as sent" $ do
      resp <- get "/api/queues/arbiter_servant_test/jobs?sort_by=No_Such_Col"
      liftIO $ do
        simpleStatus resp `shouldBe` status400
        LB.toStrict (simpleBody resp) `shouldSatisfy` BS.isInfixOf "No_Such_Col"

    it "GET /api/queues/arbiter_servant_test/jobs roots_only and parent_id filter the tree" $ do
      (parentId, childIds) <- liftIO $ do
        Right (parent :| children) <-
          runSimpleDb mkEnv
            $ HL.insertJobTree
            $ JT.rollup
              (defaultGroupedJob "tree-parent" (TestMessage "parent"))
              ( JT.leaf (defaultJob (TestMessage "child-a"))
                  :| [JT.leaf (defaultJob (TestMessage "child-b"))]
              )
        pure (primaryKey parent, map primaryKey children)

      -- roots_only excludes children
      rootsResp <- get "/api/queues/arbiter_servant_test/jobs?roots_only"
      liftIO $ do
        body :: JobsResponse ServantTestPayload <- decodeBody rootsResp
        map (primaryKey . ajwsJob) (pageItems (jobsPage body)) `shouldBe` [parentId]

      -- parent_id returns exactly the children of that parent
      childResp <- get (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/jobs?parent_id=" <> T.pack (show parentId))
      liftIO $ do
        body :: JobsResponse ServantTestPayload <- decodeBody childResp
        pageTotal (jobsPage body) `shouldBe` 2
        let returned = map (primaryKey . ajwsJob) (pageItems (jobsPage body))
        for_ childIds $ \childId -> (childId `elem` returned) `shouldBe` True

    it "GET /api/queues/arbiter_servant_test/jobs clamps out-of-range limit and offset" $ do
      liftIO $ do
        _ <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "clamp"))
        pure ()

      -- limit above 1000 clamps to 1000, negative offset clamps to 0
      highResp <- get "/api/queues/arbiter_servant_test/jobs?limit=5000&offset=-10"
      liftIO $ do
        body :: JobsResponse ServantTestPayload <- decodeBody highResp
        pageLimit (jobsPage body) `shouldBe` 1000
        pageOffset (jobsPage body) `shouldBe` 0

      -- limit below 1 clamps to 1
      lowResp <- get "/api/queues/arbiter_servant_test/jobs?limit=0"
      liftIO $ do
        body :: JobsResponse ServantTestPayload <- decodeBody lowResp
        pageLimit (jobsPage body) `shouldBe` 1

    it "GET /api/queues/arbiter_servant_test/jobs returns dlqChildCounts for parent with DLQ'd children" $ do
      -- Insert parent + child
      parentId <- liftIO $ do
        Right (parent :| _children) <-
          runSimpleDb mkEnv
            $ HL.insertJobTree
            $ JT.rollup
              (defaultGroupedJob "dlq-count-parent" (TestMessage "parent"))
              (JT.leaf (defaultJob (TestMessage "dlq-count-child")) :| [])
        -- Claim and DLQ the child
        claimed <- runSimpleDb mkEnv $ HL.claimNextVisibleJobs ServantTestPayload 1 60
        _ <- runSimpleDb mkEnv $ HL.moveToDLQ "child failed" (head claimed)
        pure $ primaryKey parent

      -- List jobs - the parent should appear with dlqChildCounts showing 1
      resp <- get "/api/queues/arbiter_servant_test/jobs"
      liftIO $ do
        body :: JobsResponse ServantTestPayload <- decodeBody resp
        Map.lookup parentId (dlqChildCounts body) `shouldBe` Just 1

    it "GET /api/queues/arbiter_servant_test/jobs?status=in_flight returns empty list when no jobs are claimed" $ do
      resp <- get "/api/queues/arbiter_servant_test/jobs?status=in_flight"
      liftIO $ do
        body :: JobsResponse ServantTestPayload <- decodeBody resp
        pageTotal (jobsPage body) `shouldBe` 0
        pageItems (jobsPage body) `shouldBe` []

    it "GET /api/queues/arbiter_servant_test/jobs?status=in_flight returns claimed jobs" $ do
      liftIO $ do
        _ <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "in-flight test"))
        _ <- runSimpleDb mkEnv $ Ops.claimNextVisibleJobs @_ @ServantTestPayload testSchema testTable 1 60
        pure ()

      resp <- get "/api/queues/arbiter_servant_test/jobs?status=in_flight"
      liftIO $ do
        body :: JobsResponse ServantTestPayload <- decodeBody resp
        pageTotal (jobsPage body) `shouldBe` 1
        length (pageItems (jobsPage body)) `shouldBe` 1

    it "GET /api/queues/arbiter_servant_test/jobs?status filters across all derived states" $ do
      future <- liftIO $ truncateToMicros . addUTCTime 3600 <$> getCurrentTime
      backoffId <- liftIO $ do
        -- in_flight: insert then claim (the only visible job)
        _ <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "inflight-job"))
        _ <- runSimpleDb mkEnv $ Ops.claimNextVisibleJobs @_ @ServantTestPayload testSchema testTable 1 60
        -- backoff: insert, claim, then fail into retry backoff
        Inserted backoffJob <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "backoff-job"))
        claimedB <- runSimpleDb mkEnv $ HL.claimNextVisibleJobs ServantTestPayload 1 60
        _ <- runSimpleDb mkEnv $ HL.retryJobAfter 60 "boom" (head claimedB)
        -- ready
        _ <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "ready-job"))
        -- scheduled: future visibility with zero attempts
        _ <- runSimpleDb mkEnv $ HL.insertJob (setNotVisibleUntil (Just future) $ defaultJob (TestMessage "scheduled-job"))
        -- suspended
        Inserted suspendedJob <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "suspended-job"))
        _ <- runSimpleDb mkEnv $ Ops.suspendJob testSchema testTable (jobKey suspendedJob)
        pure (primaryKey backoffJob)

      let expectOne status pay = do
            resp <- get (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/jobs?status=" <> status)
            liftIO $ do
              body :: JobsResponse ServantTestPayload <- decodeBody resp
              pageTotal (jobsPage body) `shouldBe` 1
              map (decodeStored . payload . ajwsJob) (pageItems (jobsPage body)) `shouldBe` [Right pay]
      expectOne "ready" (TestMessage "ready-job")
      expectOne "in_flight" (TestMessage "inflight-job")
      expectOne "backoff" (TestMessage "backoff-job")
      expectOne "scheduled" (TestMessage "scheduled-job")
      expectOne "suspended" (TestMessage "suspended-job")

      -- getJob returns the derived status
      detailResp <- get (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/jobs/" <> T.pack (show backoffId))
      liftIO $ do
        body :: JobResponse (ApiJobWithStatus ServantTestPayload) <- decodeBody detailResp
        ajwsStatus (job body) `shouldBe` Backoff

    it "DELETE /api/queues/arbiter_servant_test/jobs/:id cancels a job" $ do
      -- Insert a job
      jobId <- liftIO $ do
        let jobWrite = defaultGroupedJob "cancel-group" (TestMessage "cancel me")
        Inserted jobRead <- runSimpleDb mkEnv $ HL.insertJob jobWrite
        pure $ primaryKey jobRead

      -- Cancel the job
      delete (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/jobs/" <> T.pack (show jobId))
        `shouldRespondWith` 204

      -- Verify job is gone
      get (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/jobs/" <> T.pack (show jobId))
        `shouldRespondWith` 404

    it "DELETE /api/queues/arbiter_servant_test/jobs/:id returns 404 for non-existent job" $ do
      delete (queuePath ("jobs/" <> T.pack (show absentJobId))) `shouldRespondWith` 404

    it "POST /api/queues/arbiter_servant_test/jobs/:id/force-cancel cancels a job" $ do
      jobId <- liftIO $ do
        let jobWrite = defaultGroupedJob "force-cancel-group" (TestMessage "force cancel me")
        Inserted jobRead <- runSimpleDb mkEnv $ HL.insertJob jobWrite
        pure $ primaryKey jobRead

      post (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/jobs/" <> T.pack (show jobId) <> "/force-cancel") ""
        `shouldRespondWith` 204

      get (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/jobs/" <> T.pack (show jobId))
        `shouldRespondWith` 404

    it "POST /api/queues/arbiter_servant_test/jobs/:id/force-cancel returns 404 for non-existent job" $ do
      post (rowPath "jobs" absentJobId "force-cancel") "" `shouldRespondWith` 404

    it "POST /api/queues/arbiter_servant_test/jobs/:id/force-cancel removes a parent and its children" $ do
      -- Plain cancel refuses a parent with children. force-cancel cascade-deletes the tree.
      (parentId, childId) <- liftIO $ do
        Right (parent :| (child1 : _)) <-
          runSimpleDb mkEnv
            $ HL.insertJobTree
            $ JT.rollup
              (defaultGroupedJob "force-cancel-tree" (TestMessage "parent"))
              ( JT.leaf (defaultJob (TestMessage "fc-child-a"))
                  :| [JT.leaf (defaultJob (TestMessage "fc-child-b"))]
              )
        pure (primaryKey parent, primaryKey child1)

      post (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/jobs/" <> T.pack (show parentId) <> "/force-cancel") ""
        `shouldRespondWith` 204

      get (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/jobs/" <> T.pack (show parentId))
        `shouldRespondWith` 404
      get (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/jobs/" <> T.pack (show childId))
        `shouldRespondWith` 404

    it "POST /api/queues/arbiter_servant_test/jobs/:id/promote returns 404 for non-existent job" $ do
      post (rowPath "jobs" absentJobId "promote") "" `shouldRespondWith` 404

    it "POST /api/queues/arbiter_servant_test/jobs/:id/move-to-dlq moves job to DLQ" $ do
      -- Insert a job
      jobId <- liftIO $ do
        let jobWrite = defaultGroupedJob "dlq-group" (TestMessage "move me to dlq")
        Inserted jobRead <- runSimpleDb mkEnv $ HL.insertJob jobWrite
        pure $ primaryKey jobRead

      -- Move to DLQ
      post (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/jobs/" <> T.pack (show jobId) <> "/move-to-dlq") ""
        `shouldRespondWith` 204

      -- Verify job is not in main queue
      get (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/jobs/" <> T.pack (show jobId))
        `shouldRespondWith` 404

      -- Verify job is in DLQ
      dlqResp <- get "/api/queues/arbiter_servant_test/dlq"
      liftIO $ do
        body :: DLQResponse ServantTestPayload <- decodeBody dlqResp
        pageTotal body `shouldBe` 1
        length (pageItems body) `shouldBe` 1

    it "GET jobs, job detail and dlq splice the stored payload bytes into the response" $ do
      -- JSONB spaces its output. A payload aeson re-encoded would carry no spaces.
      let stored = "\"payload\":{\"tag\": \"TestMessage\", \"contents\": \"as stored\"}"
          splices resp = LB.toStrict (simpleBody resp) `shouldSatisfy` BS.isInfixOf stored
      jobId <- liftIO $ do
        Inserted jobRead <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "as stored"))
        pure $ primaryKey jobRead

      get "/api/queues/arbiter_servant_test/jobs" >>= liftIO . splices
      get (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/jobs/" <> T.pack (show jobId)) >>= liftIO . splices
      post (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/jobs/" <> T.pack (show jobId) <> "/move-to-dlq") ""
        `shouldRespondWith` 204
      get "/api/queues/arbiter_servant_test/dlq" >>= liftIO . splices

    it "POST /api/queues/arbiter_servant_test/jobs/:id/move-to-dlq returns 404 for non-existent job" $ do
      post (rowPath "jobs" absentJobId "move-to-dlq") "" `shouldRespondWith` 404

    it "POST /api/queues/arbiter_servant_test/jobs/:id/pause-children pauses children" $ do
      -- Insert a finalizer tree - parent suspended, children unsuspended
      parentId <- liftIO $ do
        Right (parent :| _children) <-
          runSimpleDb mkEnv
            $ JT.insertJobTree testSchema testTable
            $ JT.rollup
              (defaultGroupedJob "pause-parent" (TestMessage "parent"))
              (JT.leaf (defaultGroupedJob "pause-child" (TestMessage "child")) :| [])
        pure $ primaryKey parent

      -- Pause children (they start unsuspended in finalizer pattern)
      post (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/jobs/" <> T.pack (show parentId) <> "/pause-children") ""
        `shouldRespondWith` 204

      -- Verify children are suspended
      liftIO $ do
        allJobs :: [StoredJob ServantTestPayload] <- runSimpleDb mkEnv $ Ops.listJobs testSchema testTable 10 0
        let childJobs = filter (\listed -> decodeStored (payload listed) == Right (TestMessage "child")) allJobs
        map suspended childJobs `shouldBe` [True]

    it "POST /api/queues/arbiter_servant_test/jobs/:id/pause-children returns 204 for job with no children" $ do
      jobId <- liftIO $ do
        Inserted jobRead <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "no children"))
        pure $ primaryKey jobRead
      post (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/jobs/" <> T.pack (show jobId) <> "/pause-children") ""
        `shouldRespondWith` 204

    it "POST /api/queues/arbiter_servant_test/jobs/:id/resume-children resumes children" $ do
      -- Insert a finalizer tree, then pause the children
      parentId <- liftIO $ do
        Right (parent :| _) <-
          runSimpleDb mkEnv
            $ JT.insertJobTree testSchema testTable
            $ JT.rollup
              (defaultGroupedJob "resume-parent" (TestMessage "parent"))
              (JT.leaf (defaultGroupedJob "resume-child" (TestMessage "child")) :| [])
        _ <- runSimpleDb mkEnv $ Ops.pauseChildren testSchema testTable (jobKey parent)
        pure $ primaryKey parent

      -- Resume children
      post (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/jobs/" <> T.pack (show parentId) <> "/resume-children") ""
        `shouldRespondWith` 204

      -- Verify children are no longer suspended
      liftIO $ do
        allJobs :: [StoredJob ServantTestPayload] <- runSimpleDb mkEnv $ Ops.listJobs testSchema testTable 10 0
        let childJobs = filter (\listed -> decodeStored (payload listed) == Right (TestMessage "child")) allJobs
        map suspended childJobs `shouldBe` [False]

    it "POST /api/queues/arbiter_servant_test/jobs/:id/resume-children returns 204 for job with no children" $ do
      jobId <- liftIO $ do
        Inserted jobRead <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "no children"))
        pure $ primaryKey jobRead
      post (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/jobs/" <> T.pack (show jobId) <> "/resume-children") ""
        `shouldRespondWith` 204

    it "POST /api/queues/arbiter_servant_test/jobs/:id/pause-children returns 404 for unknown job" $ do
      post (rowPath "jobs" absentJobId "pause-children") "" `shouldRespondWith` 404

    it "POST /api/queues/arbiter_servant_test/jobs/:id/resume-children returns 404 for unknown job" $ do
      post (rowPath "jobs" absentJobId "resume-children") "" `shouldRespondWith` 404

  describe "DLQ API" $ with (cleanupDb >> pure app) $ do
    it "GET /api/queues/arbiter_servant_test/dlq returns empty list initially" $ do
      get "/api/queues/arbiter_servant_test/dlq"
        `shouldRespondWith` jsonMatch [aesonQQ|{ "items": [], "total": 0, "offset": 0, "limit": 50 }|]

    it "GET /api/queues/arbiter_servant_test/dlq supports pagination" $ do
      -- Insert multiple jobs and move to DLQ
      liftIO $ do
        Inserted job1 <- runSimpleDb mkEnv $ HL.insertJob (defaultGroupedJob "dlq1" (TestMessage "dlq msg 1"))
        Inserted job2 <- runSimpleDb mkEnv $ HL.insertJob (defaultGroupedJob "dlq2" (TestMessage "dlq msg 2"))
        Inserted job3 <- runSimpleDb mkEnv $ HL.insertJob (defaultGroupedJob "dlq3" (TestMessage "dlq msg 3"))
        _ <- runSimpleDb mkEnv $ HL.moveToDLQ "Test error" job1
        _ <- runSimpleDb mkEnv $ HL.moveToDLQ "Test error" job2
        _ <- runSimpleDb mkEnv $ HL.moveToDLQ "Test error" job3
        pure ()

      -- Get with limit returns 2 of 3 jobs
      limitResp <- get "/api/queues/arbiter_servant_test/dlq?limit=2"
      liftIO $ do
        body :: DLQResponse ServantTestPayload <- decodeBody limitResp
        pageLimit body `shouldBe` 2
        pageTotal body `shouldBe` 3
        length (pageItems body) `shouldBe` 2

      -- Get with offset returns the 2 remaining jobs
      offsetResp <- get "/api/queues/arbiter_servant_test/dlq?offset=1"
      liftIO $ do
        body :: DLQResponse ServantTestPayload <- decodeBody offsetResp
        pageOffset body `shouldBe` 1
        pageTotal body `shouldBe` 3
        length (pageItems body) `shouldBe` 2

    it "POST /api/queues/arbiter_servant_test/dlq/batch-delete deletes multiple DLQ jobs" $ do
      -- Insert 3 jobs and move to DLQ
      dlqIds <- liftIO $ do
        Inserted job1 <- runSimpleDb mkEnv $ HL.insertJob (defaultGroupedJob "bd1" (TestMessage "batch del 1"))
        Inserted job2 <- runSimpleDb mkEnv $ HL.insertJob (defaultGroupedJob "bd2" (TestMessage "batch del 2"))
        Inserted job3 <- runSimpleDb mkEnv $ HL.insertJob (defaultGroupedJob "bd3" (TestMessage "batch del 3"))
        _ <- runSimpleDb mkEnv $ HL.moveToDLQ "err" job1
        _ <- runSimpleDb mkEnv $ HL.moveToDLQ "err" job2
        _ <- runSimpleDb mkEnv $ HL.moveToDLQ "err" job3
        dlqs <- runSimpleDb mkEnv (Admin.listDLQJobs ServantTestPayload 10 0)
        pure $ map dlqPrimaryKey dlqs

      -- Batch delete
      resp <-
        request
          "POST"
          "/api/queues/arbiter_servant_test/dlq/batch-delete"
          [("Content-Type", "application/json")]
          (encode $ object ["ids" .= (map unDLQId dlqIds :: [Int64])])
      liftIO $ do
        body :: BatchDeleteResponse <- decodeBody resp
        deleted body `shouldBe` 3

      -- Verify DLQ is empty
      get "/api/queues/arbiter_servant_test/dlq"
        `shouldRespondWith` jsonMatch [aesonQQ|{ "items": [], "total": 0, "offset": 0, "limit": 50 }|]

    it "POST /api/queues/arbiter_servant_test/dlq/batch-retry retries multiple DLQ jobs" $ do
      dlqIds <- liftIO $ do
        for_ ["br1", "br2"] $ \key -> do
          Inserted job <- runSimpleDb mkEnv $ HL.insertJob (defaultGroupedJob key (TestMessage ("batch retry " <> key)))
          runSimpleDb mkEnv $ HL.moveToDLQ "err" job
        dlqs <- runSimpleDb mkEnv (Admin.listDLQJobs ServantTestPayload 10 0)
        pure $ map dlqPrimaryKey dlqs

      resp <-
        request
          "POST"
          "/api/queues/arbiter_servant_test/dlq/batch-retry"
          [("Content-Type", "application/json")]
          (encode $ object ["ids" .= (absentJobId : map unDLQId dlqIds)])
      liftIO $ do
        body :: BatchRetryResponse <- decodeBody resp
        retried body `shouldBe` 2

      get "/api/queues/arbiter_servant_test/dlq"
        `shouldRespondWith` jsonMatch [aesonQQ|{ "items": [], "total": 0, "offset": 0, "limit": 50 }|]

    it "POST /api/queues/arbiter_servant_test/dlq/retry-matching retries only matching DLQ jobs" $ do
      liftIO $
        for_ [("rm1", "connection refused"), ("rm2", "connection refused"), ("rm3", "bad input")] $ \(key, err) -> do
          Inserted job <- runSimpleDb mkEnv $ HL.insertJob (defaultGroupedJob key (TestMessage key))
          runSimpleDb mkEnv $ HL.moveToDLQ err job

      resp <- post "/api/queues/arbiter_servant_test/dlq/retry-matching?error=refused" ""
      liftIO $ do
        body :: BatchRetryResponse <- decodeBody resp
        retried body `shouldBe` 2

      liftIO $ do
        remaining <- runSimpleDb mkEnv (Admin.listDLQJobs ServantTestPayload 10 0)
        map (storedPayload . jobSnapshot) remaining `shouldBe` [TestMessage "rm3"]

    it "POST /api/queues/arbiter_servant_test/dlq/retry-matching takes either filters or all=true" $ do
      liftIO $ do
        Inserted job <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "kept"))
        void . runSimpleDb mkEnv $ HL.moveToDLQ "boom" job
      let retryMatching query = post ("/api/queues/arbiter_servant_test/dlq/retry-matching" <> query) ""
      retryMatching "" `shouldRespondWith` 400
      retryMatching "?error=" `shouldRespondWith` 400
      retryMatching "?all=false" `shouldRespondWith` 400
      retryMatching "?all=true&error=boom" `shouldRespondWith` 400
      retryMatching "?all=true" `shouldRespondWith` jsonMatch [aesonQQ|{ "retried": 1 }|]

    it "PUT /api/queues/arbiter_servant_test/dlq-retention refuses a body with no retention" $
      request "PUT" "/api/queues/arbiter_servant_test/dlq-retention" [("Content-Type", "application/json")] "{}"
        `shouldRespondWith` 400

    it "PUT /api/queues/arbiter_servant_test/dlq-retention sets and clears the retention" $ do
      let retention body =
            request
              "PUT"
              "/api/queues/arbiter_servant_test/dlq-retention"
              [("Content-Type", "application/json")]
              (encode (body :: Value))
          storedRetention = liftIO (fmap Q.dlqRetention <$> runSimpleDb mkEnv (Admin.getQueue ServantTestPayload))
      retention [aesonQQ|{ "dlqRetentionSeconds": 3600 }|] `shouldRespondWith` 204
      storedRetention >>= liftIO . (`shouldBe` Just (Just 3600))
      retention [aesonQQ|{ "dlqRetentionSeconds": null }|] `shouldRespondWith` 204
      storedRetention >>= liftIO . (`shouldBe` Just Nothing)
      retention [aesonQQ|{ "dlqRetentionSeconds": 0 }|] `shouldRespondWith` 400
      request
        "PUT"
        "/api/queues/arbiter_servant_test/dlq-retention"
        [("Content-Type", "application/json")]
        "{\"dlqRetentionSeconds\":1e999}"
        `shouldRespondWith` 400
      retention [aesonQQ|{ "dlqRetentionSeconds": 1e12 }|] `shouldRespondWith` 400

    it "refuses times and ages that PostgreSQL cannot hold" $ do
      let farFuture = "300000-01-01T00:00:00Z" :: Text
          insertAt :: Text -> Value
          insertAt at = object ["payload" .= TestMessage "far", "notVisibleUntil" .= at]
      postJson "/api/queues/arbiter_servant_test/jobs" (encode (insertAt farFuture)) `shouldRespondWith` 400
      postJson "/api/queues/arbiter_servant_test/jobs/1/reschedule" (encode (object ["runAt" .= farFuture]))
        `shouldRespondWith` 400
      get "/api/workers?live=1e300" `shouldRespondWith` 400
      for_ ["completed_after", "completed_before"] $ \filterName ->
        for_ ["0000-01-01T00:00:00Z", farFuture] $ \at ->
          get (queuePath ("archive?" <> filterName <> "=" <> at)) `shouldRespondWith` 400

    it "POST /api/queues/arbiter_servant_test/dlq/:id/retry moves job back to main queue" $ do
      -- Insert a job, then move it to DLQ
      dlqId <- liftIO $ do
        let jobWrite = defaultGroupedJob "group1" (TestMessage "retry me")
        Inserted jobRead <- runSimpleDb mkEnv $ HL.insertJob jobWrite
        _ <- runSimpleDb mkEnv $ HL.moveToDLQ "Test error" jobRead
        dlqs <- runSimpleDb mkEnv (Admin.listDLQJobs ServantTestPayload 1 0)
        pure $ dlqPrimaryKey (head dlqs)

      -- Retry from DLQ
      post (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/dlq/" <> T.pack (show dlqId) <> "/retry") ""
        `shouldRespondWith` 204

      -- Verify DLQ is now empty
      get "/api/queues/arbiter_servant_test/dlq"
        `shouldRespondWith` jsonMatch [aesonQQ|{ "items": [], "total": 0, "offset": 0, "limit": 50 }|]

      -- Verify job is back in main queue
      liftIO $ do
        allJobs :: [StoredJob ServantTestPayload] <-
          runSimpleDb mkEnv $ Ops.listJobs testSchema testTable 10 0
        length allJobs `shouldBe` 1

    it "POST /api/queues/arbiter_servant_test/dlq/:id/retry leaves a row its payload type rejects in the DLQ" $ do
      dlqId <- liftIO $ do
        Inserted jobRead <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "bogus"))
        _ <- runSimpleDb mkEnv $ HL.moveToDLQ "Test error" jobRead
        corruptPayload (Schema.jobQueueDLQTable testSchema testTable) "job_id" (jobKey jobRead)
        dlqs :: [DLQJob ServantTestPayload] <- runSimpleDb mkEnv $ Ops.listDLQJobs testSchema testTable 1 0
        pure $ dlqPrimaryKey (head dlqs)

      post (rowPath "dlq" (unDLQId dlqId) "retry") "" `shouldRespondWith` 409

      resp <- get "/api/queues/arbiter_servant_test/dlq"
      liftIO $ do
        body :: DLQResponse ServantTestPayload <- decodeBody resp
        pageTotal body `shouldBe` 1
      jobsResp <- get "/api/queues/arbiter_servant_test/jobs"
      liftIO $ do
        queued :: JobsResponse ServantTestPayload <- decodeBody jobsResp
        pageTotal (jobsPage queued) `shouldBe` 0

    it "POST /api/queues/arbiter_servant_test/archive/:id/reenqueue enqueues nothing for a row its payload type rejects" $ do
      archiveId <- liftIO $ do
        Inserted jobRead <- runSimpleDb mkEnv $ HL.insertJob (setArchiveFor (Just 86400) (defaultJob (TestMessage "bogus")))
        [claimed] <- runSimpleDb mkEnv $ HL.claimNextVisibleJobsAs ServantTestPayload 1 60 UUID.nil
        _ <- runSimpleDb mkEnv $ HL.ackJob claimed
        corruptPayload (Schema.jobQueueArchiveTable testSchema testTable) "job_id" (jobKey jobRead)
        Just archived :: Maybe (ArchiveJob (Stored ServantTestPayload)) <-
          runSimpleDb mkEnv $ Ops.getArchiveJobById testSchema testTable (jobKey jobRead)
        pure $ archivePrimaryKey archived

      post (rowPath "archive" (unArchiveId archiveId) "reenqueue") "" `shouldRespondWith` 409

      resp <- get "/api/queues/arbiter_servant_test/jobs"
      liftIO $ do
        body :: JobsResponse ServantTestPayload <- decodeBody resp
        pageTotal (jobsPage body) `shouldBe` 0

    it "DELETE /api/queues/arbiter_servant_test/dlq/:id permanently deletes job" $ do
      -- Insert a job, then move it to DLQ
      dlqId <- liftIO $ do
        let jobWrite = defaultGroupedJob "group2" (TestMessage "delete me")
        Inserted jobRead <- runSimpleDb mkEnv $ HL.insertJob jobWrite
        _ <- runSimpleDb mkEnv $ HL.moveToDLQ "Test error" jobRead
        dlqs <- runSimpleDb mkEnv (Admin.listDLQJobs ServantTestPayload 1 0)
        pure $ dlqPrimaryKey (head dlqs)

      -- Delete from DLQ
      delete (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/dlq/" <> T.pack (show dlqId))
        `shouldRespondWith` 204

      -- Verify DLQ is empty
      get "/api/queues/arbiter_servant_test/dlq"
        `shouldRespondWith` jsonMatch [aesonQQ|{ "items": [], "total": 0, "offset": 0, "limit": 50 }|]

      -- Verify job is absent from the main queue
      liftIO $ do
        allJobs :: [StoredJob ServantTestPayload] <-
          runSimpleDb mkEnv $ Ops.listJobs testSchema testTable 10 0
        length allJobs `shouldBe` 0

    it "POST /api/queues/arbiter_servant_test/dlq/:id/retry returns 404 for non-existent DLQ job" $ do
      post (rowPath "dlq" absentJobId "retry") "" `shouldRespondWith` 404

    it "POST /api/queues/arbiter_servant_test/dlq/:id/retry returns 409 when parent no longer exists" $ do
      -- Insert parent + child via insertJobTree, ack parent (resumes children),
      -- claim + DLQ the child, then cascade-cancel the parent, then try retry
      dlqId <- liftIO $ do
        -- Insert parent with one child
        Right (parent :| _children) <-
          runSimpleDb mkEnv
            $ HL.insertJobTree
            $ JT.rollup
              (defaultGroupedJob "orphan-parent" (TestMessage "parent"))
              (JT.leaf (defaultJob (TestMessage "orphan-child")) :| [])
        -- Claim and DLQ the child
        claimed <- runSimpleDb mkEnv $ HL.claimNextVisibleJobs ServantTestPayload 1 60
        _ <- runSimpleDb mkEnv $ HL.moveToDLQ "child failed" (head claimed)
        -- Cancel parent (cascade). This removes the suspended parent
        _ <- runSimpleDb mkEnv $ HL.cancelJobCascade @ServantTestPayload (primaryKey parent)
        -- Get DLQ job ID
        dlqs <- runSimpleDb mkEnv (Admin.listDLQJobs ServantTestPayload 1 0)
        pure $ dlqPrimaryKey (head dlqs)

      -- Retry returns 409. The parent is gone
      post (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/dlq/" <> T.pack (show dlqId) <> "/retry") ""
        `shouldRespondWith` 409

    it "DELETE /api/queues/arbiter_servant_test/dlq/:id returns 404 for non-existent DLQ job" $ do
      delete (queuePath ("dlq/" <> T.pack (show absentJobId))) `shouldRespondWith` 404

    it "GET /api/queues/arbiter_servant_test/dlq searches the payload and the last error" $ do
      liftIO $ do
        Inserted first <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "invoice 50%_off"))
        Inserted second <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "receipt"))
        void $ runSimpleDb mkEnv $ HL.moveToDLQ "SMTP timeout" first
        void $ runSimpleDb mkEnv $ HL.moveToDLQ "template missing" second
      let totalFor query = do
            resp <- get (queuePath ("dlq?" <> query))
            liftIO (pageTotal <$> (decodeBody resp :: IO (DLQResponse ServantTestPayload)))
      totalFor "payload=50%25_off" >>= liftIO . (`shouldBe` 1)
      totalFor "payload=5_%25" >>= liftIO . (`shouldBe` 0)
      totalFor "error=smtp" >>= liftIO . (`shouldBe` 1)
      totalFor "error=missing&payload=receipt" >>= liftIO . (`shouldBe` 1)
      totalFor "error=missing&payload=invoice" >>= liftIO . (`shouldBe` 0)
      totalFor "error=" >>= liftIO . (`shouldBe` 2)

    it "POST /api/queues/arbiter_servant_test/dlq/:id/retry with a payload replaces it and its kind" $ do
      (jobId, dlqId) <- liftIO $ do
        Inserted jobRead <- runSimpleDb mkEnv $ HL.insertJob (defaultGroupedJob "edit-group" (TestMessage "wrong"))
        _ <- runSimpleDb mkEnv $ HL.moveToDLQ "Test error" jobRead
        dlqs <- runSimpleDb mkEnv (Admin.listDLQJobs ServantTestPayload 1 0)
        pure (primaryKey jobRead, dlqPrimaryKey (head dlqs))

      postJson
        (rowPath "dlq" (unDLQId dlqId) "retry")
        (encode [aesonQQ|{"payload": {"tag": "TestCalculation", "contents": [2, 3]}}|])
        `shouldRespondWith` 204

      liftIO $ do
        Just retried :: Maybe (StoredJob ServantTestPayload) <-
          runSimpleDb mkEnv $ Ops.getJobById testSchema testTable (unJobId jobId)
        decodeStored (payload retried) `shouldBe` Right (TestCalculation 2 3)
        jobKind (payloadKeys retried) `shouldBe` Just "TestCalculation"
        groupKey retried `shouldBe` Just "edit-group"
        attempts retried `shouldBe` 0

    it "POST /api/queues/arbiter_servant_test/dlq/:id/retry with an empty JSON body retries the stored payload" $ do
      (jobId, dlqId) <- liftIO $ do
        Inserted jobRead <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "as stored"))
        _ <- runSimpleDb mkEnv $ HL.moveToDLQ "Test error" jobRead
        dlqs <- runSimpleDb mkEnv (Admin.listDLQJobs ServantTestPayload 1 0)
        pure (primaryKey jobRead, dlqPrimaryKey (head dlqs))

      postJson (rowPath "dlq" (unDLQId dlqId) "retry") "" `shouldRespondWith` 204

      liftIO $ do
        Just retried :: Maybe (StoredJob ServantTestPayload) <-
          runSimpleDb mkEnv $ Ops.getJobById testSchema testTable (unJobId jobId)
        decodeStored (payload retried) `shouldBe` Right (TestMessage "as stored")

    it "POST /api/queues/arbiter_servant_test/dlq/:id/retry refuses a payload with no content type" $ do
      (jobId, dlqId) <- liftIO $ do
        Inserted jobRead <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "as stored"))
        _ <- runSimpleDb mkEnv $ HL.moveToDLQ "Test error" jobRead
        dlqs <- runSimpleDb mkEnv (Admin.listDLQJobs ServantTestPayload 1 0)
        pure (primaryKey jobRead, dlqPrimaryKey (head dlqs))

      post
        (rowPath "dlq" (unDLQId dlqId) "retry")
        (encode [aesonQQ|{"payload": {"tag": "TestMessage", "contents": "edited"}}|])
        `shouldRespondWith` 400
      liftIO $ do
        retried :: Maybe (StoredJob ServantTestPayload) <-
          runSimpleDb mkEnv $ Ops.getJobById testSchema testTable (unJobId jobId)
        retried `shouldBe` Nothing

    it "POST /api/queues/arbiter_servant_test/dlq/:id/retry refuses a payload the queue's type rejects" $ do
      dlqId <- liftIO $ do
        Inserted jobRead <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "keep"))
        _ <- runSimpleDb mkEnv $ HL.moveToDLQ "Test error" jobRead
        dlqs <- runSimpleDb mkEnv (Admin.listDLQJobs ServantTestPayload 1 0)
        pure $ dlqPrimaryKey (head dlqs)

      postJson (rowPath "dlq" (unDLQId dlqId) "retry") (encode [aesonQQ|{"payload": {"tag": "NoSuchTag"}}|])
        `shouldRespondWith` 400
      resp <- get (queuePath "dlq")
      liftIO $ do
        body :: DLQResponse ServantTestPayload <- decodeBody resp
        pageTotal body `shouldBe` 1

    it "POST /api/queues/arbiter_servant_test/dlq/:id/retry with a payload keeps the DLQ row unchanged on a 409" $ do
      dlqId <- liftIO $ do
        Right (parent :| _children) <-
          runSimpleDb mkEnv
            $ HL.insertJobTree
            $ JT.rollup
              (defaultGroupedJob "edit-orphan-parent" (TestMessage "parent"))
              (JT.leaf (defaultJob (TestMessage "edit-orphan-child")) :| [])
        claimed <- runSimpleDb mkEnv $ HL.claimNextVisibleJobs ServantTestPayload 1 60
        _ <- runSimpleDb mkEnv $ HL.moveToDLQ "child failed" (head claimed)
        _ <- runSimpleDb mkEnv $ HL.cancelJobCascade @ServantTestPayload (primaryKey parent)
        dlqs <- runSimpleDb mkEnv (Admin.listDLQJobs ServantTestPayload 1 0)
        pure $ dlqPrimaryKey (head dlqs)

      postJson
        (rowPath "dlq" (unDLQId dlqId) "retry")
        (encode [aesonQQ|{"payload": {"tag": "TestMessage", "contents": "edited"}}|])
        `shouldRespondWith` 409
      liftIO $ do
        dlqs <- runSimpleDb mkEnv (Admin.listDLQJobs ServantTestPayload 1 0)
        map (storedPayload . jobSnapshot) dlqs `shouldBe` [TestMessage "edit-orphan-child"]

    it "GET /api/queues/arbiter_servant_test/archive searches the payload" $ do
      liftIO $ do
        for_ ["archived invoice", "archived receipt"] $ \message ->
          runSimpleDb mkEnv $ HL.insertJob (setArchiveFor (Just 86400) (defaultJob (TestMessage message)))
        claimed <- runSimpleDb mkEnv $ HL.claimNextVisibleJobsAs ServantTestPayload 2 60 UUID.nil
        for_ claimed $ runSimpleDb mkEnv . HL.ackJob
      resp <- get (queuePath "archive?payload=INVOICE")
      liftIO $ do
        body :: ArchiveResponse ServantTestPayload <- decodeBody resp
        pageTotal body `shouldBe` 1

    it "POST /api/queues/arbiter_servant_test/archive/:id/reenqueue with a payload enqueues it" $ do
      archiveId <- liftIO $ do
        Inserted jobRead <- runSimpleDb mkEnv $ HL.insertJob (setArchiveFor (Just 86400) (defaultJob (TestMessage "ran once")))
        [claimed] <- runSimpleDb mkEnv $ HL.claimNextVisibleJobsAs ServantTestPayload 1 60 UUID.nil
        _ <- runSimpleDb mkEnv $ HL.ackJob claimed
        Just archived :: Maybe (ArchiveJob (Stored ServantTestPayload)) <-
          runSimpleDb mkEnv $ Ops.getArchiveJobById testSchema testTable (jobKey jobRead)
        pure $ archivePrimaryKey archived

      edited <-
        postJson
          (rowPath "archive" (unArchiveId archiveId) "reenqueue")
          (encode [aesonQQ|{"payload": {"tag": "TestCalculation", "contents": [4, 5]}}|])
      liftIO $ do
        created :: JobResponse (JobRead ServantTestPayload) <- decodeBody edited
        payload (job created) `shouldBe` TestCalculation 4 5
      post (rowPath "archive" (unArchiveId archiveId) "reenqueue") "" `shouldRespondWith` 200

      resp <- get (queuePath "jobs")
      liftIO $ do
        body :: JobsResponse ServantTestPayload <- decodeBody resp
        let queued = map ajwsJob (pageItems (jobsPage body))
        map (decodeStored . payload) queued `shouldMatchList` [Right (TestCalculation 4 5), Right (TestMessage "ran once")]
        map (jobKind . payloadKeys) queued `shouldMatchList` [Just "TestCalculation", Just "TestMessage"]

  describe "Suspend/Resume API" $ with (cleanupDb >> pure app) $ do
    it "POST /:id/suspend suspends a job" $ do
      jobId <- liftIO $ do
        Inserted jobRead <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "suspend me"))
        pure $ primaryKey jobRead

      post (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/jobs/" <> T.pack (show jobId) <> "/suspend") ""
        `shouldRespondWith` 204

      -- Verify the job is suspended
      liftIO $ do
        Just job :: Maybe (StoredJob ServantTestPayload) <-
          runSimpleDb mkEnv $ Ops.getJobById testSchema testTable (unJobId jobId)
        suspended job `shouldBe` True

    it "POST /:id/resume resumes a suspended job" $ do
      jobId <- liftIO $ do
        Inserted jobRead <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "resume me"))
        _ <- runSimpleDb mkEnv $ Ops.suspendJob testSchema testTable (jobKey jobRead)
        pure $ primaryKey jobRead

      post (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/jobs/" <> T.pack (show jobId) <> "/resume") ""
        `shouldRespondWith` 204

      -- Verify the job is no longer suspended
      liftIO $ do
        Just job :: Maybe (StoredJob ServantTestPayload) <-
          runSimpleDb mkEnv $ Ops.getJobById testSchema testTable (unJobId jobId)
        suspended job `shouldBe` False

    it "POST /:id/resume returns 404 for non-existent job" $ do
      post (rowPath "jobs" absentJobId "resume") "" `shouldRespondWith` 404

    it "POST /:id/resume returns 409 for non-suspended job" $ do
      jobId <- liftIO $ do
        Inserted jobRead <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "not suspended"))
        pure $ primaryKey jobRead

      post (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/jobs/" <> T.pack (show jobId) <> "/resume") ""
        `shouldRespondWith` 409

    it "POST /:id/promote on suspended job returns 409 with helpful message" $ do
      jobId <- liftIO $ do
        Inserted jobRead <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "promote suspended"))
        _ <- runSimpleDb mkEnv $ Ops.suspendJob testSchema testTable (jobKey jobRead)
        pure $ primaryKey jobRead

      post (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/jobs/" <> T.pack (show jobId) <> "/promote") ""
        `shouldRespondWith` 409

    it "POST /:id/promote on an in-flight job says so" $ do
      jobId <- liftIO $ do
        Inserted jobRead <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "promote in-flight"))
        _ <- runSimpleDb mkEnv $ Ops.claimNextVisibleJobs @_ @ServantTestPayload testSchema testTable 1 60
        pure $ primaryKey jobRead

      post (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/jobs/" <> T.pack (show jobId) <> "/promote") ""
        `shouldRespondWith` 409
          { matchBody =
              MatchBody
                ( \_ body ->
                    if body == "Job is in flight - wait for its lease to lapse" then Nothing else Just ("unexpected body: " <> show body)
                )
          }

    it "POST /:id/suspend on already-suspended job returns 409" $ do
      jobId <- liftIO $ do
        Inserted jobRead <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "double suspend"))
        _ <- runSimpleDb mkEnv $ Ops.suspendJob testSchema testTable (jobKey jobRead)
        pure $ primaryKey jobRead

      post (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/jobs/" <> T.pack (show jobId) <> "/suspend") ""
        `shouldRespondWith` 409

    it "POST /:id/suspend on in-flight job returns 409" $ do
      jobId <- liftIO $ do
        Inserted jobRead <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "suspend in-flight"))
        _ <- runSimpleDb mkEnv $ Ops.claimNextVisibleJobs @_ @ServantTestPayload testSchema testTable 1 60
        pure $ primaryKey jobRead

      post (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/jobs/" <> T.pack (show jobId) <> "/suspend") ""
        `shouldRespondWith` 409

    it "POST /:id/promote makes a delayed job immediately visible" $ do
      futureTime <- liftIO $ truncateToMicros . addUTCTime 3600 <$> getCurrentTime
      jobId <- liftIO $ do
        let job = setNotVisibleUntil (Just futureTime) $ defaultJob (TestMessage "promote delayed")
        Inserted inserted <- runSimpleDb mkEnv $ HL.insertJob job
        pure $ primaryKey inserted

      -- Job is delayed and unclaimable
      liftIO $ do
        visible <- runSimpleDb mkEnv $ Ops.claimNextVisibleJobs @_ @ServantTestPayload testSchema testTable 1 60
        length visible `shouldBe` 0

      post (TE.encodeUtf8 $ "/api/queues/arbiter_servant_test/jobs/" <> T.pack (show jobId) <> "/promote") ""
        `shouldRespondWith` 204

      -- After promote, job is now visible (claimable)
      liftIO $ do
        visible <- runSimpleDb mkEnv $ Ops.claimNextVisibleJobs @_ @ServantTestPayload testSchema testTable 1 60
        length visible `shouldBe` 1
        primaryKey (head visible) `shouldBe` jobId

  describe "Reschedule API" $ with (cleanupDb >> pure app) $ do
    let reschedule jobId at = postJson (rowPath "jobs" jobId "reschedule") (encode (object ["runAt" .= at]))
        insertedId message = liftIO $ do
          Inserted inserted <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage message))
          pure (primaryKey inserted)
        later = liftIO $ truncateToMicros . addUTCTime 7200 <$> getCurrentTime

    it "POST /:id/reschedule sets when the job becomes visible and clears its throttle marker" $ do
      at <- later
      jobId <- insertedId "reschedule me"
      liftIO $
        setColumns "throttled_until = NOW() + interval '1 hour', not_visible_until = NOW() + interval '1 hour'" (unJobId jobId)

      reschedule (unJobId jobId) at `shouldRespondWith` 204

      liftIO $ do
        Just job :: Maybe (StoredJob ServantTestPayload) <-
          runSimpleDb mkEnv $ Ops.getJobById testSchema testTable (unJobId jobId)
        notVisibleUntil job `shouldBe` Just at
        throttleMarked (unJobId jobId) `shouldReturn` False

    it "POST /:id/reschedule refuses an in-flight job" $ do
      at <- later
      jobId <- insertedId "reschedule in-flight"
      liftIO . void $ runSimpleDb mkEnv $ Ops.claimNextVisibleJobs @_ @ServantTestPayload testSchema testTable 1 60
      reschedule (unJobId jobId) at `shouldRespondWith` statusWithBody 409 "Job is in flight - wait for its lease to lapse"

    it "POST /:id/reschedule takes a job whose lease lapsed" $ do
      at <- later
      jobId <- insertedId "reschedule lapsed"
      liftIO $ do
        void $ runSimpleDb mkEnv $ Ops.claimNextVisibleJobs @_ @ServantTestPayload testSchema testTable 1 60
        setColumns "not_visible_until = NOW() - INTERVAL '1 second'" (unJobId jobId)
      reschedule (unJobId jobId) at `shouldRespondWith` 204
      liftIO $ do
        Just job :: Maybe (StoredJob ServantTestPayload) <-
          runSimpleDb mkEnv $ Ops.getJobById testSchema testTable (unJobId jobId)
        (notVisibleUntil job, claimedBy job) `shouldBe` (Just at, Nothing)

    it "POST /:id/reschedule voids the lapsed claim" $ do
      at <- later
      jobId <- insertedId "reschedule voids"
      [claimed] <- liftIO $ runSimpleDb mkEnv $ Ops.claimNextVisibleJobs @_ @ServantTestPayload testSchema testTable 1 60
      liftIO $ setColumns "not_visible_until = NOW() - INTERVAL '1 second'" (unJobId jobId)
      reschedule (unJobId jobId) at `shouldRespondWith` 204
      liftIO $ do
        runSimpleDb mkEnv (Ops.updateJobForRetry testSchema testTable 1 "late failure" claimed) `shouldReturn` 0
        Just job :: Maybe (StoredJob ServantTestPayload) <-
          runSimpleDb mkEnv $ Ops.getJobById testSchema testTable (unJobId jobId)
        notVisibleUntil job `shouldBe` Just at

    it "POST /:id/reschedule refuses a suspended job" $ do
      at <- later
      jobId <- insertedId "reschedule suspended"
      liftIO . void $ runSimpleDb mkEnv $ Ops.suspendJob testSchema testTable (unJobId jobId)
      reschedule (unJobId jobId) at `shouldRespondWith` statusWithBody 409 "Job is suspended - use resume endpoint"

    it "POST /:id/reschedule refuses a cancel-flagged job" $ do
      at <- later
      jobId <- insertedId "reschedule cancelled"
      liftIO $ setColumns "cancel_requested_at = NOW()" (unJobId jobId)
      reschedule (unJobId jobId) at `shouldRespondWith` statusWithBody 409 "Job is cancelled - it waits for removal"

    it "POST /:id/reschedule refuses an exhausted job" $ do
      at <- later
      jobId <- insertedId "reschedule exhausted"
      liftIO $ setColumns "attempts = 3, max_attempts = 3" (unJobId jobId)
      reschedule (unJobId jobId) at
        `shouldRespondWith` statusWithBody 409 "Job is exhausted - it waits for the dead letter queue"

    it "POST /:id/reschedule returns 404 for non-existent job" $ do
      at <- later
      reschedule absentJobId at `shouldRespondWith` 404

  describe "Groups API" $ with (cleanupDb >> pure app) $ do
    let seedGroups = liftIO $ do
          for_ ["big-1", "big-2", "big-3"] $ \message ->
            runSimpleDb mkEnv $ HL.insertJob (defaultGroupedJob "big" (TestMessage message))
          void . runSimpleDb mkEnv $ HL.insertJob (defaultGroupedJob "small" (TestMessage "small-1"))
          [held] <- runSimpleDb mkEnv $ HL.claimNextVisibleJobs ServantTestPayload 1 60
          pure (primaryKey held)
        groupsAt query = do
          resp <- get (queuePath ("groups" <> query))
          liftIO (decodeBody resp :: IO GroupsResponse)

    it "GET /groups lists open groups largest first with the job at each head" $ do
      heldId <- seedGroups
      body <- groupsAt ""
      liftIO $ do
        pageTotal body `shouldBe` 2
        map gsGroupKey (pageItems body) `shouldBe` ["big", "small"]
        map gsJobCount (pageItems body) `shouldBe` [3, 1]
        map gsInFlight (pageItems body) `shouldBe` [True, False]
        map gsHeadStatus (pageItems body) `shouldBe` [Just InFlight, Just Ready]
        map gsHeadJobId (take 1 (pageItems body)) `shouldBe` [Just (unJobId heldId)]

    it "GET /groups reports the holder as the head of a held group" $ do
      heldId <- liftIO $ do
        void . runSimpleDb mkEnv $ HL.insertJob (defaultGroupedJob "hd" (TestMessage "hd-1"))
        Inserted sibling <- runSimpleDb mkEnv $ HL.insertJob (defaultGroupedJob "hd" (TestMessage "hd-2"))
        [held] <- runSimpleDb mkEnv $ HL.claimNextVisibleJobs ServantTestPayload 1 60
        -- A visible sibling with more attempts ranks ahead of the holder in claim order.
        setColumns "attempts = 2" (jobKey sibling)
        pure (primaryKey held)
      body <- groupsAt "?group_key=hd"
      liftIO $ do
        map gsInFlight (pageItems body) `shouldBe` [True]
        map gsHeadJobId (pageItems body) `shouldBe` [Just (unJobId heldId)]
        map gsHeadStatus (pageItems body) `shouldBe` [Just InFlight]

    it "GET /groups narrows to one key and pages" $ do
      _ <- seedGroups
      narrowed <- groupsAt "?group_key=small"
      paged <- groupsAt "?limit=1&offset=1"
      liftIO $ do
        (pageTotal narrowed, map gsGroupKey (pageItems narrowed)) `shouldBe` (1, ["small"])
        (pageTotal paged, pageLimit paged, pageOffset paged) `shouldBe` (2, 1, 1)
        map gsGroupKey (pageItems paged) `shouldBe` ["small"]

    it "GET /groups skips an exhausted row the claim skips" $ do
      nextId <- liftIO $ do
        void . runSimpleDb mkEnv $ HL.insertJob (setMaxAttempts (Just 1) (defaultGroupedJob "ex" (TestMessage "ex-1")))
        Inserted next <- runSimpleDb mkEnv $ HL.insertJob (defaultGroupedJob "ex" (TestMessage "ex-2"))
        [spent] <- runSimpleDb mkEnv $ HL.claimNextVisibleJobs ServantTestPayload 1 60
        -- The last attempt's lease lapses, so the row waits for the reaper.
        setColumns "not_visible_until = NOW() - INTERVAL '1 second'" (jobKey spent)
        pure (primaryKey next)
      body <- groupsAt "?group_key=ex"
      liftIO $ do
        map gsHeadJobId (pageItems body) `shouldBe` [Just (unJobId nextId)]
        map gsHeadStatus (pageItems body) `shouldBe` [Just Ready]

    it "GET /groups marks a head that a full concurrency key holds back" $ do
      jobId <- liftIO $ do
        Inserted job <- runSimpleDb mkEnv $ HL.insertJob (defaultGroupedJob "gated" (TestMessage "gated-1"))
        setColumns "concurrency_key = 'cc:full', concurrency_prefix = 'cc'" (jobKey job)
        void . withResource sharedPool $ \conn ->
          PG.execute_ conn . fromString . T.unpack $
            "INSERT INTO " <> arbiterConcurrencyPoliciesTable testSchema <> " VALUES ('cc', 1, 0)"
        pure (primaryKey job)
      statsResp <- get (queuePath "stats")
      resp <- get (queuePath "groups?group_key=gated")
      liftIO $ do
        queueStats <- stats <$> (decodeBody statsResp :: IO StatsResponse)
        (Ops.readyJobs queueStats, Ops.blockedJobs queueStats) `shouldBe` (0, 1)
        body :: Value <- decodeBody resp
        let heads = case body of
              Object top
                | Just (Array page) <- KM.lookup "items" top ->
                    [(KM.lookup "headJobId" group, KM.lookup "headBlocked" group) | Object group <- toList page]
              _ -> []
        heads `shouldBe` [(Just (toJSON jobId), Just (Bool True))]

    it "GET /groups counts a job rescheduled into the past as ready" $ do
      jobId <- liftIO $ do
        inAnHour <- addUTCTime 3600 <$> getCurrentTime
        Inserted job <-
          runSimpleDb mkEnv $ HL.insertJob (setNotVisibleUntil (Just inAnHour) (defaultGroupedJob "rs" (TestMessage "rs-1")))
        pure (primaryKey job)
      past <- liftIO $ addUTCTime (-60) <$> getCurrentTime
      postJson (rowPath "jobs" (unJobId jobId) "reschedule") (encode (object ["runAt" .= past])) `shouldRespondWith` 204
      body <- groupsAt "?group_key=rs"
      liftIO $ map gsReadyCount (pageItems body) `shouldBe` [1]

  describe "Job wire contract" $ do
    -- A job object with only the required fields.
    let minimalJob =
          [aesonQQ|
            { "primaryKey": 1
            , "payload": {"tag": "TestMessage", "contents": "minimal"}
            , "queueName": "arbiter_servant_test"
            , "groupKey": null
            , "insertedAt": "2026-01-01T00:00:00Z"
            , "updatedAt": "2026-01-01T00:00:00Z"
            , "attempts": 0
            , "lastError": null
            , "priority": 0
            , "lastAttemptedAt": null
            , "notVisibleUntil": null
            , "dedupKey": null
            , "maxAttempts": null
            , "suspended": true
            , "claimSeq": 3
            }
          |]

    it "reads the archive retention of a job write from archiveForSeconds" $
      ( archiveFor . unApiJobWrite
          <$> decode @(ApiJobWrite ServantTestPayload)
            (encode (object ["payload" .= TestMessage "archived", "archiveForSeconds" .= (86400 :: Int)]))
      )
        `shouldBe` Just (Just 86400)

    it "decodes a job object that carries only the required fields" $
      ((\job -> (suspended job, claimSeq job)) <$> decode @(JobRead ServantTestPayload) (encode minimalJob))
        `shouldBe` Just (True, 3)

  -- QueueOverview's instances also carry a gauge snapshot through the shared gate.
  describe "Landing overview wire contract" $ do
    let overview =
          Ops.QueueOverview
            { Ops.overviewQueue = "greetings"
            , Ops.overviewStats =
                Ops.QueueStats
                  { Ops.totalJobs = 8
                  , Ops.readyJobs = 3
                  , Ops.inFlightJobs = 2
                  , Ops.scheduledJobs = 1
                  , Ops.backoffJobs = 1
                  , Ops.throttledJobs = 0
                  , Ops.suspendedJobs = 1
                  , Ops.cancelledJobs = 0
                  , Ops.exhaustedJobs = 0
                  , Ops.blockedJobs = 0
                  , Ops.oldestReadyAgeSeconds = Just 12.5
                  , Ops.oldestInFlightAgeSeconds = Just 4.5
                  , Ops.dlqJobs = 2
                  , Ops.kindCounts = Map.fromList [("TestMessage", 5), ("TestCalculation", 3)]
                  , Ops.dlqKindCounts = Map.fromList [("TestMessage", 2)]
                  }
            , Ops.overviewQueuePaused = True
            , Ops.overviewWorkersLive = 4
            , Ops.overviewWorkersPaused = 1
            }

    it "encodes one queue's entry exactly" $
      toJSON overview
        `shouldBe` [aesonQQ|
          { "queueName": "greetings"
          , "paused": true
          , "workersLive": 4
          , "workersPaused": 1
          , "stats":
              { "totalJobs": 8
              , "readyJobs": 3
              , "inFlightJobs": 2
              , "scheduledJobs": 1
              , "backoffJobs": 1
              , "throttledJobs": 0
              , "suspendedJobs": 1
              , "cancelledJobs": 0
              , "exhaustedJobs": 0
              , "blockedJobs": 0
              , "dlqJobs": 2
              , "oldestReadyAgeSeconds": 12.5
              , "oldestInFlightAgeSeconds": 4.5
              , "kindCounts": { "TestMessage": 5, "TestCalculation": 3 }
              , "dlqKindCounts": { "TestMessage": 2 }
              }
          }
        |]

    it "round-trips, which is what the shared gauge payload relies on" $
      decode (encode overview) `shouldBe` Just overview

  describe "Consumer API" $ with (cleanupDb >> pure app) $ do
    it "POST /claim leases a job and returns its lease" $ do
      liftIO $ void $ runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "claim me"))

      response <- postJson "/api/queues/arbiter_servant_test/claim" "{\"maxJobs\":1,\"leaseSeconds\":30}"
      liftIO $ simpleStatus response `shouldBe` status200

      let claimed = decodeClaim response
      liftIO $ length claimed `shouldBe` 1
      liftIO $ claimedBy (head claimed) `shouldNotBe` Nothing

    it "POST /claim keeps the decoded jobs and reports a rejected row it cannot dead-letter" $ liftIO @(WaiSession ()) $ do
      logged <- newIORef []
      let capturing = LogCallback (\_ msg _ -> atomicModifyIORef' logged (\seen -> (msg : seen, ())))
          reportingApp = arbiterApp @ServantTestRegistry serverConfig {serverLogConfig = defaultLogConfig {logDestination = capturing}}
          dlqTbl = Schema.jobQueueDLQTable testSchema testTable
      claimed <- do
        Inserted poison <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "poison"))
        void $ runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "sibling"))
        corruptPayload (Schema.jobQueueTable testSchema testTable) "id" (jobKey poison)
        withResource sharedPool $ \conn -> do
          void $
            PG.execute_
              conn
              ( fromString . T.unpack $
                  "ALTER TABLE "
                    <> dlqTbl
                    <> " ADD CONSTRAINT reject_poison CHECK (job_id <> "
                    <> T.pack (show (primaryKey poison))
                    <> ")"
              )
          decodeClaim
            <$> runWaiSession (postJson "/api/queues/arbiter_servant_test/claim" "{\"maxJobs\":2}") reportingApp
              `finally` PG.execute_ conn (fromString . T.unpack $ "ALTER TABLE " <> dlqTbl <> " DROP CONSTRAINT reject_poison")
      map payload claimed `shouldBe` [TestMessage "sibling"]
      messages <- readIORef logged
      messages `shouldSatisfy` any (T.isPrefixOf "Dead-letter undecodable job in arbiter_servant_test failed")

    it "POST /:id/ack completes a job the lease still holds" $ do
      liftIO $ void $ runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "ack me"))
      claimed <- decodeClaim <$> postJson "/api/queues/arbiter_servant_test/claim" "{\"maxJobs\":1}"
      let job = head claimed

      postJson (ackPath job) (leaseBody job) `shouldRespondWith` 204

      liftIO $ do
        gone :: Maybe (StoredJob ServantTestPayload) <-
          runSimpleDb mkEnv $ Ops.getJobById testSchema testTable (jobKey job)
        gone `shouldBe` Nothing

    it "POST /:id/ack refuses a lease the caller does not hold" $ do
      liftIO $ void $ runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "not yours"))
      claimed <- decodeClaim <$> postJson "/api/queues/arbiter_servant_test/claim" "{\"maxJobs\":1}"
      let job = head claimed
          forged = encode JobLease {jlClaimSeq = claimSeq job, jlClaimedBy = UUID.nil}

      postJson (ackPath job) forged `shouldRespondWith` 409

    it "POST /:id/ack keeps the result it carries for the parent rollup" $ do
      parent <- liftIO $ do
        Right (root :| _) <-
          runSimpleDb mkEnv
            $ JT.insertJobTree testSchema testTable
            $ JT.rollup
              (defaultJob (TestMessage "rollup parent"))
              (JT.leaf (defaultJob (TestMessage "rollup child")) :| [])
        pure (primaryKey root)

      claimed <- decodeClaim <$> postJson "/api/queues/arbiter_servant_test/claim" "{\"maxJobs\":1}"
      let child = head claimed
          body = encode (toAckRequest (jobLease child)) {arResult = Just ["done" :: Text]}

      postJson (ackPath child) body `shouldRespondWith` 204

      liftIO $ do
        raw <- runSimpleDb mkEnv $ Ops.readChildResultsRaw testSchema testTable (unJobId parent)
        Map.lookup (jobKey child) (Ops.rawResults raw) `shouldBe` Just (toJSON ["done" :: Text])

    it "POST /:id/ack refuses a result the queue's type does not accept" $ do
      liftIO $ void $ runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "wrong result"))
      claimed <- decodeClaim <$> postJson "/api/queues/arbiter_servant_test/claim" "{\"maxJobs\":1}"
      let job = head claimed
          body = encode $ object ["claimSeq" .= claimSeq job, "claimedBy" .= claimedBy job, "result" .= (42 :: Int)]

      postJson (ackPath job) body `shouldRespondWith` 400

    it "POST /:id/ack refuses a job a registered worker holds" $ do
      job <- liftIO $ do
        void $ runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "pool job"))
        void $ runSimpleDb mkEnv $ Ops.registerWorker testSchema poolWorkerId testTable Nothing Nothing 300 Nothing
        head <$> runSimpleDb mkEnv (Ops.claimNextVisibleJobsAs @_ @ServantTestPayload testSchema testTable 1 60 poolWorkerId)

      postJson (ackPath job) (leaseBody job) `shouldRespondWith` 409

      liftIO $ do
        still :: Maybe (StoredJob ServantTestPayload) <-
          runSimpleDb mkEnv $ Ops.getJobById testSchema testTable (jobKey job)
        fmap primaryKey still `shouldBe` Just (primaryKey job)

    it "POST /:id/release hands the job back without spending an attempt" $ do
      liftIO $ void $ runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "release me"))
      claimed <- decodeClaim <$> postJson "/api/queues/arbiter_servant_test/claim" "{\"maxJobs\":1}"
      let job = head claimed

      postJson (releasePath job) (leaseBody job) `shouldRespondWith` 204

      liftIO $ do
        Just back :: Maybe (StoredJob ServantTestPayload) <-
          runSimpleDb mkEnv $ Ops.getJobById testSchema testTable (jobKey job)
        attempts back `shouldBe` attempts job - 1

    it "POST /:id/release hides the job for the delay it names" $ do
      liftIO $ void $ runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "release me later"))
      claimed <- decodeClaim <$> postJson "/api/queues/arbiter_servant_test/claim" "{\"maxJobs\":1}"
      let job = head claimed
      releasedAt <- liftIO getCurrentTime
      postJson (releasePath job) (encode (toReleaseRequest (jobLease job)) {rrRetryAfter = Just 600}) `shouldRespondWith` 204

      liftIO $ do
        Just back :: Maybe (StoredJob ServantTestPayload) <-
          runSimpleDb mkEnv $ Ops.getJobById testSchema testTable (jobKey job)
        attempts back `shouldBe` attempts job - 1
        notVisibleUntil back `shouldSatisfy` maybe False (>= addUTCTime (600 - clockSlack) releasedAt)

    let claimOne write = do
          liftIO $ void $ runSimpleDb mkEnv $ HL.insertJob write
          head . decodeClaim <$> postJson "/api/queues/arbiter_servant_test/claim" "{\"maxJobs\":1}"
        stored :: JobRead ServantTestPayload -> WaiSession () (Maybe (StoredJob ServantTestPayload))
        stored job = liftIO $ runSimpleDb mkEnv $ Ops.getJobById testSchema testTable (jobKey job)
        deadLettered = do
          page :: DLQResponse ServantTestPayload <- liftIO . decodeBody =<< get (queuePath "dlq")
          pure [(primaryKey snapshot, lastError snapshot) | DLQJob {jobSnapshot = snapshot} <- pageItems page]

    it "POST /:id/fail records the error and spends the attempt" $ do
      job <- claimOne (defaultJob (TestMessage "fail me"))

      postJson (failPath job) (encode (toFailure job "boom")) `shouldRespondWith` 200

      Just back <- stored job
      liftIO $ do
        lastError back `shouldBe` Just "boom"
        attempts back `shouldBe` attempts job
        claimedBy back `shouldBe` Nothing

    it "POST /:id/fail retries after the backoff the job was enqueued with" $ do
      postJson
        (queuePath "jobs")
        ( encode
            (ApiJobWrite (setBackoff (Just (withJitter NoJitter (constantBackoff 600))) (defaultJob (TestMessage "own backoff"))))
        )
        `shouldRespondWith` 200
      job <- head . decodeClaim <$> postJson (queuePath "claim") "{\"maxJobs\":1}"
      failedAt <- liftIO getCurrentTime

      postJson (failPath job) (encode (toFailure job "boom")) `shouldRespondWith` 200

      Just back <- stored job
      liftIO $ notVisibleUntil back `shouldSatisfy` maybe False (>= addUTCTime (600 - clockSlack) failedAt)

    it "POST /:id/fail retries after the delay it carries" $ do
      job <- claimOne (defaultJob (TestMessage "fail later"))
      failedAt <- liftIO getCurrentTime

      postJson (failPath job) (encode ((toFailure job "busy") {frRetryAfter = Just 600}))
        `shouldRespondWith` jsonMatch [aesonQQ|{"outcome": "retry", "retryAfterSeconds": 600}|]

      Just back <- stored job
      liftIO $ notVisibleUntil back `shouldSatisfy` maybe False (>= addUTCTime (600 - clockSlack) failedAt)

    it "POST /:id/fail dead-letters the last attempt with its error" $ do
      job <- claimOne (setMaxAttempts (Just 1) (defaultJob (TestMessage "last try")))

      postJson (failPath job) (encode (toFailure job "boom")) `shouldRespondWith` 200

      moved <- deadLettered
      liftIO $ moved `shouldBe` [(primaryKey job, Just "boom")]

    it "POST /:id/fail dead-letters a failure that is not retryable" $ do
      job <- claimOne (defaultJob (TestMessage "corrupt"))

      postJson (failPath job) (encode ((toFailure job "corrupt") {frRetryable = False}))
        `shouldRespondWith` jsonMatch [aesonQQ|{"outcome": "dlq"}|]

      moved <- deadLettered
      liftIO $ moved `shouldBe` [(primaryKey job, Just "corrupt")]

    it "POST /:id/fail refuses a lease that already reported" $ do
      job <- claimOne (defaultJob (TestMessage "fail twice"))
      let body = encode (toFailure job "boom")

      postJson (failPath job) body `shouldRespondWith` 200
      postJson (failPath job) body `shouldRespondWith` 409

    it "POST /:id/fail records one of two reports that race on a lease" $ do
      job <- claimOne (defaultJob (TestMessage "fail race"))
      let body = encode (toFailure job "boom")

      statuses <- liftIO $ racedOnRow (jobKey job) (postJson (failPath job) body) (postJson (failPath job) body)

      liftIO $ statuses `shouldBe` (status200, status409)

    it "POST /:id/fail keeps a job that a racing report already released" $ do
      job <- claimOne (defaultJob (TestMessage "fail race to the DLQ"))
      let report retryable = postJson (failPath job) (encode ((toFailure job "boom") {frRetryable = retryable}))

      statuses <- liftIO $ racedOnRow (jobKey job) (report True) (report False)

      moved <- deadLettered
      liftIO $ (statuses, moved) `shouldBe` ((status200, status409), [])

    it "POST /:id/extend keeps the retry time of a racing failure report" $ do
      job <- claimOne (defaultJob (TestMessage "extend race"))
      failedAt <- liftIO getCurrentTime
      let failing = postJson (failPath job) (encode ((toFailure job "busy") {frRetryAfter = Just 600}))
          extending = postJson (jobVerbPath "extend" job) (encode (toExtendRequest (jobLease job) 30))

      (_, extended) <- liftIO $ racedOnRow (jobKey job) failing extending

      Just back <- stored job
      liftIO $ do
        extended `shouldBe` status409
        notVisibleUntil back `shouldSatisfy` maybe False (>= addUTCTime (600 - clockSlack) failedAt)

    it "POST /:id/extend reports the lease it set" $ do
      job <- claimOne (defaultJob (TestMessage "extend me"))
      let extend seconds = postJson (jobVerbPath "extend" job) (encode (toExtendRequest (jobLease job) seconds))

      extend 120 `shouldRespondWith` jsonMatch [aesonQQ|{"leaseSeconds": 120}|]
      extend 7200 `shouldRespondWith` jsonMatch [aesonQQ|{"leaseSeconds": 3600}|]

    for_ ["null", "1e999", "\"-inf\""] $ \seconds ->
      it ("POST /:id/extend refuses a lease of " <> show seconds <> " seconds") $ do
        job <- claimOne (defaultJob (TestMessage "extend forever"))
        let lease = jobLease job
            body =
              "{\"claimSeq\":"
                <> encode (jlClaimSeq lease)
                <> ",\"claimedBy\":"
                <> encode (jlClaimedBy lease)
                <> ",\"leaseSeconds\":"
                <> seconds
                <> "}"
        postJson (jobVerbPath "extend" job) body `shouldRespondWith` 400
        liftIO $ do
          Just held :: Maybe (StoredJob ServantTestPayload) <-
            runSimpleDb mkEnv $ Ops.getJobById testSchema testTable (jobKey job)
          notVisibleUntil held `shouldBe` notVisibleUntil job

    it "POST /maintenance runs a pass" $ do
      response <- post "/api/maintenance" ""
      liftIO $ simpleStatus response `shouldBe` status200

  describe "Stats API" $ with (cleanupDb >> pure app) $ do
    it "GET /api/queues/arbiter_servant_test/stats returns zero counts for empty queue" $ do
      requestedAt <- liftIO getCurrentTime
      resp <- get "/api/queues/arbiter_servant_test/stats"
      liftIO $ do
        body :: StatsResponse <- decodeBody resp
        let queueStats = stats body
        Ops.totalJobs queueStats `shouldBe` 0
        Ops.readyJobs queueStats `shouldBe` 0
        Ops.inFlightJobs queueStats `shouldBe` 0
        Ops.scheduledJobs queueStats `shouldBe` 0
        Ops.backoffJobs queueStats `shouldBe` 0
        Ops.suspendedJobs queueStats `shouldBe` 0
        Ops.oldestReadyAgeSeconds queueStats `shouldBe` Nothing
        timestamp body `shouldSatisfy` (>= addUTCTime (negate clockSlack) requestedAt)

    it "GET /api/queues/arbiter_servant_test/stats reflects inserted and claimed jobs" $ do
      -- Insert 3 jobs, claim 1
      liftIO $ do
        _ <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "stats1"))
        _ <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "stats2"))
        _ <- runSimpleDb mkEnv $ HL.insertJob (defaultJob (TestMessage "stats3"))
        _ <- runSimpleDb mkEnv $ Ops.claimNextVisibleJobs @_ @ServantTestPayload testSchema testTable 1 60
        pure ()

      resp <- get "/api/queues/arbiter_servant_test/stats"
      liftIO $ do
        body :: StatsResponse <- decodeBody resp
        let queueStats = stats body
        Ops.totalJobs queueStats `shouldBe` 3
        Ops.readyJobs queueStats `shouldBe` 2
        Ops.inFlightJobs queueStats `shouldBe` 1
        Ops.scheduledJobs queueStats `shouldBe` 0
        Ops.oldestReadyAgeSeconds queueStats `shouldSatisfy` isJust

  describe "Cron API" $ with (cleanupDb >> pure app) $ do
    let seedCron name expr overlap = liftIO $ runSimpleDb mkEnv $ do
          _ <- Ops.upsertCronDefault testSchema name testTable expr overlap Nothing True
          pure ()

    it "GET /api/cron/schedules returns seeded schedules" $ do
      seedCron "list-a" "0 3 * * *" CS.SkipOverlap
      seedCron "list-b" "*/5 * * * *" CS.AllowOverlap

      resp <- get "/api/cron/schedules"
      liftIO $ do
        simpleStatus resp `shouldBe` status200
        let body = decode @(Map.Map Text [CS.CronScheduleRow]) (simpleBody resp)
        case body of
          Just decoded -> case Map.lookup "schedules" decoded of
            Just rows -> length rows `shouldSatisfy` (>= 2)
            Nothing -> fail "Missing schedules key"
          Nothing -> fail "Failed to decode response"

    it "PATCH /api/cron/schedules/:name with empty body is a no-op" $ do
      seedCron "test-cron" "* * * * *" CS.AllowOverlap

      let fields
            CS.CronScheduleRow
              { CS.defaultExpression = defaultExpr
              , CS.defaultOverlap = defaultOv
              , CS.overrideExpression = overrideExpr
              , CS.overrideOverlap = overrideOv
              , CS.overrideTimezone = overrideTz
              , CS.enabled = isEnabled
              } =
              (defaultExpr, defaultOv, overrideExpr, overrideOv, overrideTz, isEnabled)

      beforeFields <- liftIO $ do
        Just row <- runSimpleDb mkEnv $ Ops.getCronScheduleByName testSchema "test-cron"
        pure (fields row)

      resp <-
        request
          "PATCH"
          "/api/cron/schedules/test-cron"
          [("Content-Type", "application/json")]
          "{}"

      liftIO $ do
        simpleStatus resp `shouldBe` status200
        case decode @CS.CronScheduleRow (simpleBody resp) of
          Nothing -> fail "Failed to decode response"
          -- No-op leaves the operator-facing fields untouched.
          Just afterRow -> fields afterRow `shouldBe` beforeFields

    it "PATCH /api/cron/schedules/:name updates expression override" $ do
      seedCron "expr-test" "* * * * *" CS.AllowOverlap

      resp <-
        request
          "PATCH"
          "/api/cron/schedules/expr-test"
          [("Content-Type", "application/json")]
          (encode [aesonQQ|{"overrideExpression": "0 3 * * *"}|])

      liftIO $ do
        simpleStatus resp `shouldBe` status200
        case decode @CS.CronScheduleRow (simpleBody resp) of
          Just CS.CronScheduleRow {CS.overrideExpression = overrideExpr} -> overrideExpr `shouldBe` Just "0 3 * * *"
          Nothing -> fail "Failed to decode response"

    it "PATCH /api/cron/schedules/:name clears override with null" $ do
      seedCron "clear-test" "* * * * *" CS.AllowOverlap

      -- Set an override first
      _ <-
        request
          "PATCH"
          "/api/cron/schedules/clear-test"
          [("Content-Type", "application/json")]
          (encode [aesonQQ|{"overrideExpression": "0 3 * * *"}|])

      -- Clear it with null
      resp <-
        request
          "PATCH"
          "/api/cron/schedules/clear-test"
          [("Content-Type", "application/json")]
          (encode [aesonQQ|{"overrideExpression": null}|])

      liftIO $ do
        simpleStatus resp `shouldBe` status200
        case decode @CS.CronScheduleRow (simpleBody resp) of
          Just CS.CronScheduleRow {CS.overrideExpression = overrideExpr} -> overrideExpr `shouldBe` Nothing
          Nothing -> fail "Failed to decode response"

    it "PATCH /api/cron/schedules/:name can disable a schedule" $ do
      seedCron "disable-test" "* * * * *" CS.AllowOverlap

      resp <-
        request
          "PATCH"
          "/api/cron/schedules/disable-test"
          [("Content-Type", "application/json")]
          (encode [aesonQQ|{"enabled": false}|])

      liftIO $ do
        simpleStatus resp `shouldBe` status200
        case decode @CS.CronScheduleRow (simpleBody resp) of
          Just CS.CronScheduleRow {CS.enabled = isEnabled} -> isEnabled `shouldBe` False
          Nothing -> fail "Failed to decode response"

    it "PATCH /api/cron/schedules/:name rejects invalid cron expression" $ do
      seedCron "bad-expr" "* * * * *" CS.AllowOverlap

      resp <-
        request
          "PATCH"
          "/api/cron/schedules/bad-expr"
          [("Content-Type", "application/json")]
          (encode [aesonQQ|{"overrideExpression": "not a cron"}|])

      liftIO $ simpleStatus resp `shouldBe` status400

    it "PATCH /api/cron/schedules/:name updates timezone override" $ do
      seedCron "tz-test" "0 9 * * *" CS.SkipOverlap

      resp <-
        request
          "PATCH"
          "/api/cron/schedules/tz-test"
          [("Content-Type", "application/json")]
          (encode [aesonQQ|{"overrideTimezone": "America/New_York"}|])

      liftIO $ do
        simpleStatus resp `shouldBe` status200
        case decode @CS.CronScheduleRow (simpleBody resp) of
          Just CS.CronScheduleRow {CS.overrideTimezone = overrideTz} ->
            overrideTz `shouldBe` Just "America/New_York"
          Nothing -> fail "Failed to decode response"

    it "PATCH /api/cron/schedules/:name rejects invalid timezone" $ do
      seedCron "bad-tz" "* * * * *" CS.AllowOverlap

      resp <-
        request
          "PATCH"
          "/api/cron/schedules/bad-tz"
          [("Content-Type", "application/json")]
          (encode [aesonQQ|{"overrideTimezone": "Made/Up_Zone"}|])

      liftIO $ simpleStatus resp `shouldBe` status400

    it "POST /api/cron/schedules/:name/run stamps a run request" $ do
      seedCron "run-me" "0 3 * * *" CS.SkipOverlap

      resp <- request "POST" "/api/cron/schedules/run-me/run" [] ""

      liftIO $ do
        simpleStatus resp `shouldBe` status204
        Just row <- runSimpleDb mkEnv $ Ops.getCronScheduleByName testSchema "run-me"
        CS.runRequestedAt row `shouldSatisfy` isJust

    it "POST /api/cron/schedules/:name/run 409s a schedule with a run pending" $ do
      seedCron "run-twice" "0 3 * * *" CS.SkipOverlap
      first <- request "POST" "/api/cron/schedules/run-twice/run" [] ""
      second <- request "POST" "/api/cron/schedules/run-twice/run" [] ""

      liftIO $ do
        simpleStatus first `shouldBe` status204
        simpleStatus second `shouldBe` status409
        Just row <- runSimpleDb mkEnv $ Ops.getCronScheduleByName testSchema "run-twice"
        CS.runRequestedAt row `shouldSatisfy` isJust

    it "POST /api/cron/schedules/:name/run 404s an unknown schedule" $ do
      resp <- request "POST" "/api/cron/schedules/no-such-schedule/run" [] ""
      liftIO $ simpleStatus resp `shouldBe` status404

    it "POST /api/cron/schedules/:name/run 409s a disabled schedule" $ do
      seedCron "run-disabled" "0 3 * * *" CS.SkipOverlap
      _ <-
        request
          "PATCH"
          "/api/cron/schedules/run-disabled"
          [("Content-Type", "application/json")]
          (encode [aesonQQ|{"enabled": false}|])

      resp <- request "POST" "/api/cron/schedules/run-disabled/run" [] ""

      liftIO $ do
        simpleStatus resp `shouldBe` status409
        Just row <- runSimpleDb mkEnv $ Ops.getCronScheduleByName testSchema "run-disabled"
        CS.runRequestedAt row `shouldBe` Nothing

    it "PATCH /api/cron/schedules/:name rejects invalid overlap policy" $ do
      seedCron "bad-overlap" "* * * * *" CS.AllowOverlap

      resp <-
        request
          "PATCH"
          "/api/cron/schedules/bad-overlap"
          [("Content-Type", "application/json")]
          (encode [aesonQQ|{"overrideOverlap": "BadPolicy"}|])

      liftIO $ simpleStatus resp `shouldBe` status400

    it "PATCH /api/cron/schedules/:name with non-existent name returns 404" $ do
      resp <-
        request
          "PATCH"
          "/api/cron/schedules/does-not-exist"
          [("Content-Type", "application/json")]
          "{}"

      liftIO $ simpleStatus resp `shouldBe` status404

  describe "Queues API" $ with (cleanupDb >> pure app) $ do
    it "GET /api/queues returns list of all available queues" $ do
      get "/api/queues"
        `shouldRespondWith` jsonMatch [aesonQQ|{ "queues": ["arbiter_servant_test"] }|]

    it "GET /api/queues/:queue/details returns 404 before any state, then the row" $ do
      -- No arbiter_queues row exists yet.
      get "/api/queues/arbiter_servant_test/details" `shouldRespondWith` 404

      -- Pausing creates the row lazily.
      post "/api/queues/arbiter_servant_test/pause" "" `shouldRespondWith` 204
      someResp <- get "/api/queues/arbiter_servant_test/details"
      liftIO $ do
        body <- decodeBody someResp
        Q.paused body `shouldBe` True

    it "POST /api/queues/:queue/pause then resume flips the paused flag" $ do
      post "/api/queues/arbiter_servant_test/pause" "" `shouldRespondWith` 204
      liftIO $ do
        Just queueRow <- runSimpleDb mkEnv $ Ops.getQueue testSchema "arbiter_servant_test"
        Q.paused queueRow `shouldBe` True

      post "/api/queues/arbiter_servant_test/resume" "" `shouldRespondWith` 204
      liftIO $ do
        Just queueRow <- runSimpleDb mkEnv $ Ops.getQueue testSchema "arbiter_servant_test"
        Q.paused queueRow `shouldBe` False

    it "POST /api/queues/:queue/pause returns 404 for unknown queue" $ do
      post "/api/queues/not-a-real-queue/pause" "" `shouldRespondWith` 404

    it "POST /api/queues/:queue/resume returns 404 for unknown queue" $ do
      post "/api/queues/not-a-real-queue/resume" "" `shouldRespondWith` 404

    it "GET /api/queues/:queue/details returns 404 for unknown queue" $ do
      get "/api/queues/not-a-real-queue/details" `shouldRespondWith` 404

  describe "Workers API" $ with (cleanupDb >> pure app) $ do
    let testWorkerId = "11111111-1111-1111-1111-111111111111"
        seedWorker = liftIO $ withResource sharedPool $ \conn ->
          PG.execute
            conn
            ( fromString $
                "INSERT INTO "
                  <> T.unpack testSchema
                  <> ".arbiter_workers (worker_id, queue_name) VALUES (?, ?)"
            )
            (testWorkerId :: Text, "arbiter_servant_test" :: Text)

    it "GET /api/workers lists registered workers" $ do
      _ <- seedWorker
      resp <- get "/api/workers"
      liftIO $ do
        body :: WorkersResponse <- decodeBody resp
        length (workers body) `shouldBe` 1
        for_ (workers body) $ \worker -> W.paused worker `shouldBe` False

    it "POST /api/workers/:id/pause then resume flips the paused flag" $ do
      _ <- seedWorker

      post (TE.encodeUtf8 $ "/api/workers/" <> testWorkerId <> "/pause") ""
        `shouldRespondWith` 204
      pausedResp <- get "/api/workers"
      liftIO $ do
        body :: WorkersResponse <- decodeBody pausedResp
        map W.paused (workers body) `shouldBe` [True]

      post (TE.encodeUtf8 $ "/api/workers/" <> testWorkerId <> "/resume") ""
        `shouldRespondWith` 204
      resumedResp <- get "/api/workers"
      liftIO $ do
        body :: WorkersResponse <- decodeBody resumedResp
        map W.paused (workers body) `shouldBe` [False]

    it "POST /api/workers/:id/pause returns 404 for unknown worker" $ do
      post "/api/workers/22222222-2222-2222-2222-222222222222/pause" ""
        `shouldRespondWith` 404

    it "POST /api/workers/:id/resume returns 404 for unknown worker" $ do
      post "/api/workers/22222222-2222-2222-2222-222222222222/resume" ""
        `shouldRespondWith` 404

  describe "Events API" $
    it "GET /api/events/stream relays notifications on the event channel" $ do
      chunks <- newIORef []
      arrived <- newEmptyMVar
      let streamRequest = defaultRequest {requestMethod = "GET", pathInfo = ["api", "events", "stream"]}
          capture builder = do
            atomicModifyIORef' chunks (\acc -> (LB.toStrict (Builder.toLazyByteString builder) : acc, ()))
            void (tryPutMVar arrived ())
          awaitChunk needle = do
            got <- timeout streamChunkTimeoutMicros (takeMVar arrived)
            received <- readIORef chunks
            if any (BS.isInfixOf needle) received
              then pure True
              else if isJust got then awaitChunk needle else pure False
      streaming <- forkIO . void $ app streamRequest $ \response -> do
        let (_, _, withBody) = responseToStream response
        withBody (\body -> body capture (pure ()))
        pure ResponseReceived
      flip finally (killThread streaming) $ do
        awaitChunk "\"event\":\"connected\"" `shouldReturn` True
        void . withResource sharedPool $ \conn ->
          PG.query
            conn
            "SELECT pg_notify(?, '{\"event\":\"ping\"}')"
            (PG.Only (Schema.eventStreamingChannel testSchema))
            :: IO [PG.Only ()]
        awaitChunk "\"event\":\"ping\"" `shouldReturn` True

  describe "Maintenance API" $ do
    (pacedEnv, pacedConfig) <- runIO $ do
      setupOnce connStr pacedSchema rateLimitTable False
      setupRateLimitPolicy connStr pacedSchema
      pacedEnv <- createSimpleEnvWithPool PacedRegistry sharedPool
      (,) pacedEnv <$> createArbiterServer (runSimpleDb pacedEnv)
    let pacedCleanup = withResource sharedPool $ cleanupData pacedSchema rateLimitTable

    with (pacedCleanup >> pure (arbiterApp @PacedRegistry pacedConfig)) $
      it "POST /maintenance holds the sparse operations to their own cadence" $ do
        firstResp <- post "/api/maintenance" ""
        secondResp <- post "/api/maintenance" ""
        liftIO $ do
          firstPass :: MaintenanceResponse <- decodeBody firstResp
          secondPass :: MaintenanceResponse <- decodeBody secondResp
          maintenanceFailed firstPass `shouldBe` []
          maintenanceFailed secondPass `shouldBe` []
          Map.member "prune-rate-limit-buckets" (maintenanceOps firstPass) `shouldBe` True
          Map.member "prune-rate-limit-buckets" (maintenanceOps secondPass) `shouldBe` False
          Map.member "sweep-stale-workers" (maintenanceOps secondPass) `shouldBe` True

    with (pacedCleanup >> pure (arbiterApp @PacedRegistry pacedConfig)) $ do
      let grant key amount =
            postJson
              (TE.encodeUtf8 ("/api/rate-limits/rl/buckets/" <> key <> "/tokens"))
              (encode (object ["tokens" .= (amount :: Double)]))

      it "POST /rate-limits/:prefix/buckets/:key/tokens wakes the key's throttled jobs" $ do
        liftIO $ do
          void
            ( runSimpleDb pacedEnv (mapMaybe insertedJob <$> HL.insertJobsBatch (replicate 5 (defaultJob (RLPayload "topup" 1))))
                :: IO [JobRead RLPayload]
            )
          admitted <- runSimpleDb pacedEnv (HL.claimNextVisibleJobs (type RLPayload) 100 60)
          length admitted `shouldBe` 3
        grant "rl:topup" 2 `shouldRespondWith` jsonMatch [aesonQQ|{"woken": 2}|]
        liftIO $ do
          woken <- runSimpleDb pacedEnv (HL.claimNextVisibleJobs (type RLPayload) 100 60)
          length woken `shouldBe` 2

      it "POST /queues/:queue/claim seeds a missing bucket when it claims no job" $ do
        let enqueue suffix =
              void (runSimpleDb pacedEnv (HL.insertJob (defaultJob (RLPayload suffix 1))) :: IO (InsertResult RLPayload))
            claimCount =
              length . maybe [] (\(ClaimResponse claimed) -> claimed :: [JobRead RLPayload]) . decode . simpleBody
                <$> postJson "/api/queues/arbiter_ratelimit_test/claim" "{\"maxJobs\":5,\"leaseSeconds\":30}"
            bucketKeys = map rateLimitKey <$> runSimpleDb pacedEnv (Admin.listRateLimitBuckets "rl" 100 0)
        liftIO $ do
          enqueue "missing"
          void . withResource sharedPool $ \conn ->
            PG.execute_ conn (fromString (T.unpack ("DELETE FROM " <> arbiterRateLimitsTable pacedSchema)))
          enqueue "free"
        claimCount >>= liftIO . (`shouldBe` 1)
        liftIO (bucketKeys `shouldReturn` ["rl:free"])
        claimCount >>= liftIO . (`shouldBe` 0)
        claimCount >>= liftIO . (`shouldBe` 1)

      it "POST /rate-limits/:prefix/buckets/:key/tokens refuses an unknown prefix and a key outside it" $ do
        postJson "/api/rate-limits/nope/buckets/nope:x/tokens" (encode (object ["tokens" .= (1 :: Double)]))
          `shouldRespondWith` 404
        grant "other:x" 1 `shouldRespondWith` 400

      it "GET /rate-limits/:prefix/buckets returns 404 for an unknown prefix" $ do
        get "/api/rate-limits/nope/buckets" `shouldRespondWith` 404
        get "/api/rate-limits/rl/buckets" `shouldRespondWith` 200

      it "GET /concurrency/:prefix/keys returns 404 for an unknown prefix" $
        get "/api/concurrency/nope/keys" `shouldRespondWith` 404

      it "POST /rate-limits/:prefix/buckets/:key/tokens refuses an amount that is not positive" $ do
        grant "rl:topup" 0 `shouldRespondWith` 400
        grant "rl:topup" (-5) `shouldRespondWith` 400
        for_ ["null", "1e999"] $ \amount ->
          postJson "/api/rate-limits/rl/buckets/rl:free/tokens" ("{\"tokens\":" <> amount <> "}") `shouldRespondWith` 400

      it "POST /rate-limits/prune deletes full buckets idle past the given age" $ do
        -- A top-up seeds an absent bucket at full.
        grant "rl:idle" 1 `shouldRespondWith` jsonMatch [aesonQQ|{"woken": 0}|]
        post "/api/rate-limits/prune" "" `shouldRespondWith` jsonMatch [aesonQQ|{"pruned": 0}|]
        post "/api/rate-limits/prune?idle=0" "" `shouldRespondWith` jsonMatch [aesonQQ|{"pruned": 1}|]
        post "/api/rate-limits/prune?idle=-1" "" `shouldRespondWith` 400
        post "/api/rate-limits/prune?idle=Infinity" "" `shouldRespondWith` 400
        post "/api/rate-limits/prune?idle=1e300" "" `shouldRespondWith` 400

    let patient = pacedConfig {serverMaintenance = (serverMaintenance pacedConfig) {maintenanceBucketIdle = 2 * maxAge}}
    with (pacedCleanup >> pure (arbiterApp @PacedRegistry patient))
      $ it "POST /rate-limits/prune takes the configured idle age of any length"
      $ post "/api/rate-limits/prune" "" `shouldRespondWith` jsonMatch [aesonQQ|{"pruned": 0}|]

    with (pacedCleanup >> pure (arbiterApp @PacedRegistry pacedConfig)) $ do
      it "PATCH /rate-limits/:prefix refuses an override out of range" $
        for_ ["overrideMaxTokens", "overrideRefillAmount", "overrideIntervalSeconds"] $ \field ->
          for_ ["1e999", "1e300", "1e-300", "-1"] $ \value ->
            request "PATCH" "/api/rate-limits/rl" [("Content-Type", "application/json")] ("{\"" <> field <> "\":" <> value <> "}")
              `shouldRespondWith` 400

      it "POST /concurrency/prune reports the rows it deleted" $
        post "/api/concurrency/prune" "" `shouldRespondWith` jsonMatch [aesonQQ|{"pruned": 0}|]

    missingConfig <- runIO $ do
      missingEnv <- createSimpleEnvWithPool MissingRegistry sharedPool
      createArbiterServer (runSimpleDb missingEnv)
    with (pure (arbiterApp @MissingRegistry missingConfig)) $
      it "POST /maintenance names the operations that raised" $ do
        resp <- post "/api/maintenance" ""
        liftIO $ do
          simpleStatus resp `shouldBe` status200
          body :: MaintenanceResponse <- decodeBody resp
          maintenanceOps body `shouldBe` Map.empty
          maintenanceFailed body `shouldSatisfy` elem "sweep-stale-workers"
