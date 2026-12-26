{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE OverloadedStrings #-}

import Arbiter.Core.Concurrency.Stats (ConcurrencyPolicyUpdate (..))
import Arbiter.Core.CronSchedule (CronScheduleUpdate (..), OverlapPolicy (SkipOverlap))
import Arbiter.Core.Job.Archive (ArchiveId (..), ArchiveJob (..))
import Arbiter.Core.Job.DLQ (DLQId (..), DLQJob (..))
import Arbiter.Core.Job.Status (JobStatus (InFlight))
import Arbiter.Core.Job.Types (DedupKey (..), JobId (..), JobRead, PayloadKeys (..), StoredJob, defaultJob, toStored)
import Arbiter.Core.Job.Types.Internal (JobRecord (..))
import Arbiter.Core.Operations (QueueStats (..))
import Arbiter.Core.QueueRegistry (JobPayloadRegistry (..), Queue)
import Arbiter.Core.Queues (QueueRow (..))
import Arbiter.Core.RateLimit.Stats (RateLimitPolicyUpdate (..))
import Arbiter.Servant.Types
  ( ApiJobWithStatus (..)
  , ArchiveResponse
  , DLQResponse
  , DLQRetentionRequest (..)
  , ExtendResponse (..)
  , FailRequest (..)
  , FailResponse (..)
  , GroupsResponse
  , JobLease (..)
  , JobsResponse (..)
  , Page (..)
  , ReleaseRequest (rrRetryAfter)
  , toFailRequest
  , toReleaseRequest
  )
import Data.Aeson (Object, ToJSON, Value (Array, Object, String), toJSON)
import Data.Aeson.Key (fromText, toText)
import Data.Aeson.KeyMap (elems, keys)
import Data.Aeson.KeyMap qualified as KeyMap
import Data.Char (isAsciiLower, isAsciiUpper, isDigit)
import Data.Foldable (toList)
import Data.HashMap.Strict.InsOrd qualified as InsOrd
import Data.List ((\\))
import Data.OpenApi (Schema (..), ToSchema, toSchema)
import Data.Proxy (Proxy (..))
import Data.Set qualified as Set
import Data.Text (Text)
import Data.Text qualified as T
import Data.Time (UTCTime (..), fromGregorian)
import Data.UUID.Types qualified as UUID
import Test.Tasty (defaultMain, testGroup)
import Test.Tasty.HUnit (testCase, (@?=))

import Arbiter.Servant.OpenApi (openApiSpec)

main :: IO ()
main =
  defaultMain $
    testGroup
      "schemas describe the encodings"
      [ testCase "queues with unnamed payload types keep their own job schemas" $
          payloadTypes (openApiSpec (type (Registry "arbiter" '[Queue "a" Int, Queue "b" Text])) "test") @?= ["integer", "string"]
      , testCase "every path has an operation" $
          pathsWithoutOperation (openApiSpec (type (Registry "arbiter" '[Queue "a" Int])) "test") @?= []
      , testCase "every operation has a summary" $
          [name | (name, op) <- operations twoQueues, not (KeyMap.member "summary" op)] @?= []
      , testCase "operation ids are present and unique across queues" $
          let ids = [opId | (_, op) <- operations twoQueues, Just (String opId) <- [KeyMap.lookup "operationId" op]]
           in (length ids, length (distinct ids)) @?= (length (operations twoQueues), length (operations twoQueues))
      , testCase "operation ids keep queue names that differ only in case or separator apart" $
          let doc =
                openApiSpec
                  (type (Registry "arbiter" '[Queue "fooBar" Int, Queue "foobar" Text, Queue "foo-bar" Bool, Queue "foo_bar" Double]))
                  "test"
              ids = [opId | (_, op) <- operations doc, Just (String opId) <- [KeyMap.lookup "operationId" op]]
           in length (distinct ids) @?= length (operations doc)
      , testCase "operation ids keep queue names that escape to the same hex digits apart" $
          let doc =
                openApiSpec
                  (type (Registry "arbiter" '[Queue "-41" Int, Queue "\x2D41" Text, Queue "\tA" Bool, Queue "\x9A" Double]))
                  "test"
              ids = [opId | (_, op) <- operations doc, Just (String opId) <- [KeyMap.lookup "operationId" op]]
           in length (distinct ids) @?= length (operations doc)
      , testCase "operation ids are identifiers" $
          let doc = openApiSpec (type (Registry "arbiter" '[Queue "foo-bar" Int, Queue "foo.bar" Text, Queue "2fa" Bool])) "test"
           in [opId | (_, op) <- operations doc, Just (String opId) <- [KeyMap.lookup "operationId" op], not (identifier opId)]
                @?= []
      , testCase "operation ids keep snake_case queue names readable" $
          let doc = openApiSpec (type (Registry "arbiter" '[Queue "email_queue" Int])) "test"
           in [ opId
              | (_, op) <- operations doc
              , Just (String opId) <- [KeyMap.lookup "operationId" op]
              , "email_queueGet" `T.isPrefixOf` opId
              ]
                /= []
                @?= True
      , testCase "a queue named after a shared section leaves the shared ids alone" $
          let shared = sharedIds twoQueues
           in [ entry
              | entry@(name, _) <- sharedIds (openApiSpec (type (Registry "arbiter" '[Queue "health" Int])) "test")
              , name `elem` map fst shared
              ]
                @?= shared
      , testCase "a queue named after a shared section gets its own section" $
          let doc = openApiSpec (type (Registry "arbiter" '[Queue "health" Int])) "test"
              tagsUnder prefix = distinct [tag | (name, op) <- operations doc, prefix `T.isInfixOf` name, tag <- operationTags op]
           in filter (`elem` tagsUnder " /api/health") (tagsUnder "/api/queues/health/") @?= []
      , testCase "a down readiness answer declares its body" $
          responseContent "get /api/health" "503" twoQueues @?= responseContent "get /api/health" "200" twoQueues
      , testCase "a lease route declares its refusal" $
          responseCodes "post /api/queues/a/jobs/{id}/ack" twoQueues @?= ["204", "400", "404", "409"]
      , testCase "a refusal declares no content type" $
          responseContent "post /api/queues/a/jobs/{id}/ack" "409" twoQueues @?= []
      , testGroup
          "handwritten schemas name the keys the encoding sends"
          [ testCase "JobWithStatus" $ keyDrift ApiJobWithStatus {ajwsJob = storedJob, ajwsStatus = InFlight} @?= ([], [])
          , testCase "GroupsResponse" $ keyDrift @GroupsResponse emptyPage @?= ([], [])
          , testCase "DLQResponse" $ keyDrift @(DLQResponse Int) emptyPage @?= ([], [])
          , testCase "ArchiveResponse" $ keyDrift @(ArchiveResponse Int) emptyPage @?= ([], [])
          , testCase "DLQEntry" $
              keyDrift DLQJob {dlqPrimaryKey = DLQId 1, failedAt = epoch, jobSnapshot = storedJob} @?= ([], [])
          , testCase "ArchiveEntry" $ keyDrift archived @?= ([], [])
          , testCase "JobsResponse" $
              keyDrift @(JobsResponse Int)
                JobsResponse
                  { jobsPage = emptyPage
                  , childCounts = mempty
                  , pausedParents = []
                  , dlqChildCounts = mempty
                  }
                @?= ([], [])
          , testCase "FailRequest" $
              keyDrift
                (toFailRequest JobLease {jlClaimSeq = 1, jlClaimedBy = UUID.nil} "x") {frRetryAfter = Just 1}
                @?= ([], [])
          , testCase "ReleaseRequest" $
              keyDrift
                (toReleaseRequest JobLease {jlClaimSeq = 1, jlClaimedBy = UUID.nil}) {rrRetryAfter = Just 1}
                @?= ([], [])
          , testCase "FailResponse" $ keyDrift (JobRetried 1) @?= ([], [])
          , testCase "ExtendResponse" $ keyDrift ExtendResponse {leaseSeconds = 1} @?= ([], [])
          , testCase "RateLimitPolicyUpdate" $
              keyDrift
                RateLimitPolicyUpdate
                  { patchMaxTokens = Just (Just 1)
                  , patchRefillAmount = Just (Just 1)
                  , patchIntervalSeconds = Just (Just 1)
                  }
                @?= ([], [])
          , testCase "ConcurrencyPolicyUpdate" $ keyDrift ConcurrencyPolicyUpdate {patchLimit = Just (Just 1)} @?= ([], [])
          , testCase "DLQRetentionRequest" $ keyDrift DLQRetentionRequest {dlqRetentionSeconds = Nothing} @?= ([], [])
          , testCase "QueueRow" $
              keyDrift
                QueueRow
                  { queueName = "q"
                  , paused = False
                  , pausedAt = Nothing
                  , metadata = Nothing
                  , createdAt = epoch
                  , updatedAt = epoch
                  , dlqRetention = Nothing
                  }
                @?= ([], [])
          , testCase "QueueStats" $
              keyDrift
                QueueStats
                  { totalJobs = 0
                  , readyJobs = 0
                  , inFlightJobs = 0
                  , scheduledJobs = 0
                  , backoffJobs = 0
                  , throttledJobs = 0
                  , suspendedJobs = 0
                  , cancelledJobs = 0
                  , exhaustedJobs = 0
                  , blockedJobs = 0
                  , oldestReadyAgeSeconds = Nothing
                  , oldestInFlightAgeSeconds = Nothing
                  , dlqJobs = 0
                  , kindCounts = mempty
                  , dlqKindCounts = mempty
                  }
                @?= ([], [])
          , testCase "DedupKey" $ keyDrift (IgnoreWithin 60 "k") @?= ([], [])
          , testCase "DedupKey requires only the key and strategy" $
              _schemaRequired (toSchema (Proxy @DedupKey)) @?= ["key", "strategy"]
          , testCase "CronScheduleUpdate" $
              keyDrift
                CronScheduleUpdate
                  { patchExpression = Just (Just "x")
                  , patchOverlap = Just (Just SkipOverlap)
                  , patchTimezone = Just (Just "x")
                  , patchEnabled = Just True
                  }
                @?= ([], [])
          ]
      ]

-- | Keys the schema declares that the encoding omits, then keys the encoding sends that the schema omits.
keyDrift :: forall a. (ToJSON a, ToSchema a) => a -> ([Text], [Text])
keyDrift sample = (declared \\ sent, sent \\ declared)
  where
    declared = InsOrd.keys (_schemaProperties (toSchema (Proxy @a)))
    sent = case toJSON sample of
      Object o -> map toText (keys o)
      _ -> []

-- | The distinct types of every payload property in a document.
payloadTypes :: Value -> [Text]
payloadTypes doc = distinct [ty | p <- payloadProps doc, Just (String ty) <- [KeyMap.lookup "type" p]]

-- | Every payload property in a document, inline or defined.
payloadProps :: Value -> [Object]
payloadProps (Object o) =
  [p | Just (Object ps) <- [KeyMap.lookup "properties" o], Just (Object p) <- [KeyMap.lookup "payload" ps]]
    <> concatMap payloadProps (elems o)
payloadProps (Array vs) = concatMap payloadProps vs
payloadProps _ = []

-- | A document with two queues, so per-queue routes appear twice.
twoQueues :: Value
twoQueues = openApiSpec (type (Registry "arbiter" '[Queue "a" Int, Queue "b" Text])) "test"

-- | The operation ids under the shared health section.
sharedIds :: Value -> [(Text, Value)]
sharedIds doc =
  [ (name, opId)
  | (name, op) <- operations doc
  , "/api/health" `T.isInfixOf` name
  , Just opId <- [KeyMap.lookup "operationId" op]
  ]

-- | Every operation in a document, named by its method and path.
operations :: Value -> [(Text, Object)]
operations (Object doc)
  | Just (Object paths) <- KeyMap.lookup "paths" doc =
      [ (toText method <> " " <> toText path, op)
      | (path, Object item) <- KeyMap.toList paths
      , (method, Object op) <- KeyMap.toList item
      ]
operations _ = []

-- | The tags of one operation.
operationTags :: Object -> [Text]
operationTags op = [tag | Just (Array tags) <- [KeyMap.lookup "tags" op], String tag <- toList tags]

-- | The response codes one operation declares.
responseCodes :: Text -> Value -> [Text]
responseCodes name doc =
  distinct
    [ toText code | (n, op) <- operations doc, n == name, Just (Object rs) <- [KeyMap.lookup "responses" op], code <- keys rs
    ]

-- | The content types one response of one operation declares.
responseContent :: Text -> Text -> Value -> [Text]
responseContent name code doc =
  [ toText contentType
  | (n, op) <- operations doc
  , n == name
  , Just (Object rs) <- [KeyMap.lookup "responses" op]
  , Just (Object r) <- [KeyMap.lookup (fromText code) rs]
  , Just (Object content) <- [KeyMap.lookup "content" r]
  , contentType <- keys content
  ]

-- | The paths in a document that declare no operation.
pathsWithoutOperation :: Value -> [Text]
pathsWithoutOperation (Object doc)
  | Just (Object paths) <- KeyMap.lookup "paths" doc =
      [toText path | (path, Object item) <- KeyMap.toList paths, not (any (`KeyMap.member` item) operationKeys)]
  where
    operationKeys = ["get", "put", "post", "delete", "options", "head", "patch", "trace"]
pathsWithoutOperation _ = []

identChar :: Char -> Bool
identChar c = isAsciiUpper c || isAsciiLower c || isDigit c || c == '_'

identifier :: Text -> Bool
identifier text = T.all identChar text && maybe False (not . isDigit . fst) (T.uncons text)

distinct :: (Ord a) => [a] -> [a]
distinct = Set.toList . Set.fromList

-- | A page with no rows.
emptyPage :: Page a
emptyPage = Page {pageItems = [], pageTotal = 0, pageOffset = 0, pageLimit = 0}

-- | An archived job without a stored result.
archived :: ArchiveJob Value
archived = ArchiveJob {archivePrimaryKey = ArchiveId 1, completedAt = epoch, jobSnapshot = job, archivedResult = Nothing}

epoch :: UTCTime
epoch = UTCTime (fromGregorian 2026 1 1) 0

job :: JobRead Value
job =
  (defaultJob (String "x"))
    { primaryKey = JobId 1
    , parentId = Nothing
    , queueName = "q"
    , insertedAt = epoch
    , payloadKeys = PayloadKeys {jobKind = Nothing, jobRateLimitKey = Nothing, jobConcurrencyKey = Nothing}
    }

-- | 'job' with its payload as stored.
storedJob :: StoredJob Value
storedJob = job {payload = toStored (String "x")}
