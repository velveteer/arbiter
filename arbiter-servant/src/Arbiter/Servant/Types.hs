{-# LANGUAGE DerivingVia #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE OverloadedStrings #-}

-- | Request and response types for the Arbiter REST API.
module Arbiter.Servant.Types
  ( -- * Jobs
    ApiJobWithStatus (..)
  , ApiJobWrite (..)
  , mkApiJobWrite
  , JobResponse (..)
  , JobsResponse (..)
  , RescheduleRequest (..)
  , DLQRetentionRequest (..)
  , BatchInsertRequest (..)
  , BatchInsertResponse (..)
  , BatchInsertResult (..)
  , toBatchInsertResult
  , InsertResponse (..)
  , InsertOutcome (..)
  , insertOutcomeToText

    -- * DLQ and archive
  , PayloadEdit (..)
  , OptionalJSON
  , BatchDeleteRequest (..)
  , BatchDeleteResponse (..)
  , BatchRetryRequest (..)
  , BatchRetryResponse (..)

    -- * Pages
  , Page (..)
  , PageSize (..)
  , PageLimit
  , KeyPageLimit
  , pageSizeDefault
  , pageLimitRange
  , Items (..)
  , ArchiveResponse
  , DLQResponse
  , GroupsResponse

    -- * Leases
  , ClaimRequest (maxJobs, leaseSeconds)
  , defaultClaimRequest
  , claimJobsRange
  , defaultClaimJobs
  , leaseSecondsRange
  , defaultLeaseSeconds
  , ClaimResponse (..)
  , JobLease (..)
  , AckRequest (arLease, arResult)
  , toAckRequest
  , ReleaseRequest (rrLease, rrRetryAfter)
  , toReleaseRequest
  , ExtendRequest (erLease, erSeconds)
  , toExtendRequest
  , ExtendResponse (..)
  , FailRequest (frLease, frError, frRetryAfter, frRetryable)
  , toFailRequest
  , FailResponse (..)
  , retryAfterSecondsRange

    -- * Queues and stats
  , StatsResponse (..)
  , AllStatsResponse (..)
  , QueuesResponse (..)
  , KindsResponse (..)

    -- * Maintenance
  , MaintenanceResponse (..)

    -- * Cron and workers
  , CronScheduleView (..)
  , CronSchedulesResponse (..)
  , WorkersResponse (..)

    -- * Admission policies
  , RateLimitPoliciesResponse (..)
  , RateLimitBucketsResponse
  , RateLimitResetResponse (..)
  , AddTokensRequest (..)
  , AddTokensResponse (..)
  , PruneResponse (..)
  , ConcurrencyPoliciesResponse (..)
  , ConcurrencyKeysResponse
  , ConcurrencyReconcileResponse (..)

    -- * Health
  , HealthStatus (..)
  , healthStatusToText
  , HealthResponse (..)
  , LivenessResponse (..)

    -- * Re-exported core types
  , CronScheduleRow (..)
  , CronScheduleUpdate (patchExpression, patchOverlap, patchTimezone, patchEnabled)
  , unchangedCronSchedule
  , OverlapPolicy (..)
  , QueueOverview (..)
  , QueueStats (..)
  , QueueRow (..)
  , WorkerRow (..)
  , RateLimitPolicyView (..)
  , RateLimitBucketView (..)
  , RateLimitPolicyUpdate (patchMaxTokens, patchRefillAmount, patchIntervalSeconds)
  , unchangedRateLimitPolicy
  , ConcurrencyPolicyView (..)
  , ConcurrencyKeyView (..)
  , ConcurrencyPolicyUpdate (patchLimit)
  , unchangedConcurrencyPolicy
  , PgDbHealth (..)
  , GroupSummary (..)
  ) where

import Arbiter.Core.Backoff (RetryBackoff, maxRetryDelay)
import Arbiter.Core.Concurrency.Stats
  ( ConcurrencyKeyView (..)
  , ConcurrencyPolicyUpdate (..)
  , ConcurrencyPolicyView (..)
  , unchangedConcurrencyPolicy
  )
import Arbiter.Core.CronSchedule
  ( CronScheduleRow (..)
  , CronScheduleUpdate (..)
  , OverlapPolicy (..)
  , unchangedCronSchedule
  )
import Arbiter.Core.Enum (enumFromText)
import Arbiter.Core.Health (PgDbHealth (..))
import Arbiter.Core.Job.Archive qualified as Archive
import Arbiter.Core.Job.DLQ qualified as DLQ
import Arbiter.Core.Job.Insert (InsertResult (..), SkipReason (..))
import Arbiter.Core.Job.Types (JobId, JobRead, JobStatus, JobWrite, Stored, StoredJob, jobReadPairs, jobReadSeries)
import Arbiter.Core.Job.Types qualified as Arb
import Arbiter.Core.Job.Types.Internal (retentionSeconds)
import Arbiter.Core.Operations (GroupSummary (..), QueueOverview (..), QueueStats (..))
import Arbiter.Core.Queues (QueueRow (..))
import Arbiter.Core.RateLimit.Stats
  ( RateLimitBucketView (..)
  , RateLimitPolicyUpdate (..)
  , RateLimitPolicyView (..)
  , unchangedRateLimitPolicy
  )
import Arbiter.Core.Worker (WorkerRow (..))
import Data.Aeson
  ( FromJSON (..)
  , KeyValue
  , ToJSON (..)
  , Value (Object)
  , eitherDecode
  , encode
  , object
  , pairs
  , withObject
  , withText
  , (.:)
  , (.:?)
  , (.=)
  )
import Data.Aeson.KeyMap qualified as KM
import Data.Aeson.Types (Object, Parser)
import Data.ByteString.Lazy.Char8 qualified as LBS8
import Data.Char (isSpace)
import Data.Int (Int32, Int64)
import Data.Map.Strict (Map)
import Data.Proxy (Proxy (..))
import Data.String (IsString)
import Data.Text (Text, unpack)
import Data.Time.Clock (UTCTime)
import GHC.Generics (Generic, Generically (..))
import GHC.TypeLits (KnownNat, Nat, natVal)
import Servant.API (Accept (..), FromHttpApiData, JSON, MimeRender (..), MimeUnrender (..), ToHttpApiData)

import Arbiter.Servant.Types.Internal

-- | A job row plus its SQL-derived status, for the list and detail endpoints.
data ApiJobWithStatus payload = ApiJobWithStatus
  { ajwsJob :: StoredJob payload
  -- ^ The job. Its fields are flattened into the object.
  , ajwsStatus :: JobStatus
  }
  deriving stock (Eq, Show)

-- | Write-side job for REST insertion. Lineage, suspension and trace fields are not settable.
newtype ApiJobWrite payload = ApiJobWrite
  { unApiJobWrite :: JobWrite payload
  -- ^ The job to insert. Its settable fields are flattened into the object.
  }
  deriving newtype (Eq, Show)

instance ToJSON (ApiJobWithStatus payload) where
  toJSON (ApiJobWithStatus job status) = object (jobReadPairs job <> ["status" .= status])
  toEncoding (ApiJobWithStatus job status) = pairs (jobReadSeries job <> "status" .= status)

instance FromJSON (ApiJobWithStatus payload) where
  parseJSON value = ApiJobWithStatus <$> parseJSON value <*> withObject "JobWithStatus" (.: "status") value

instance (ToJSON payload) => ToJSON (ApiJobWrite payload) where
  toJSON (ApiJobWrite job) =
    object
      [ "payload" .= Arb.payload job
      , "groupKey" .= Arb.groupKey job
      , "priority" .= Arb.priority job
      , "notVisibleUntil" .= Arb.notVisibleUntil job
      , "dedupKey" .= Arb.dedupKey job
      , "maxAttempts" .= Arb.maxAttempts job
      , "archiveForSeconds" .= fmap retentionSeconds (Arb.archiveFor job)
      , "backoff" .= Arb.backoff job
      ]

instance (FromJSON payload) => FromJSON (ApiJobWrite payload) where
  parseJSON = withObject "JobWrite" $ \obj ->
    mkApiJobWrite
      <$> obj .: "payload"
      <*> obj .:? "groupKey"
      <*> obj .:? "priority"
      <*> (obj .:? "notVisibleUntil" >>= traverse (storable "notVisibleUntil"))
      <*> obj .:? "dedupKey"
      <*> obj .:? "maxAttempts"
      <*> obj .:? "archiveForSeconds"
      <*> obj .:? "backoff"

-- | A job write from the fields the REST API accepts. A missing priority keeps the
-- default.
mkApiJobWrite
  :: payload
  -> Maybe Text
  -- ^ Group key
  -> Maybe Int32
  -- ^ Priority
  -> Maybe UTCTime
  -- ^ Not visible until
  -> Maybe Arb.DedupKey
  -> Maybe Int32
  -- ^ Max attempts
  -> Maybe Int32
  -- ^ Archive retention in seconds
  -> Maybe RetryBackoff
  -> ApiJobWrite payload
mkApiJobWrite payload group priority visibleAt dedup attempts retention backoff =
  ApiJobWrite
    . Arb.setBackoff backoff
    . Arb.setArchiveFor (fromIntegral <$> retention)
    . Arb.setMaxAttempts attempts
    . Arb.setDedupKey dedup
    . Arb.setNotVisibleUntil visibleAt
    . maybe id Arb.setPriority priority
    . Arb.setGroupKey group
    $ Arb.defaultJob payload

-- | Page size of a listing, with the size it takes when the request omits it.
newtype PageSize (def :: Nat) = PageSize {unPageSize :: Int}
  deriving newtype (Eq, FromHttpApiData, Show, ToHttpApiData)

-- | Page size of a job, DLQ, archive or group listing.
type PageLimit = PageSize 50

-- | Page size of a bucket or key listing.
type KeyPageLimit = PageSize 100

-- | Bounds on page size.
pageLimitRange :: (Int, Int)
pageLimitRange = (1, 1000)

-- | The page size a listing takes when the request omits it.
pageSizeDefault :: (KnownNat def) => proxy def -> Int
pageSizeDefault = fromInteger . natVal

-- | One page of a list, with the size of the full list.
data Page a = Page
  { pageItems :: [a]
  , pageTotal :: Int
  -- ^ Rows that match the filters, across all pages.
  , pageOffset :: Int
  , pageLimit :: Int
  -- ^ Page size, clamped to 'pageLimitRange'.
  }
  deriving stock (Eq, Show)

instance (ToJSON a) => ToJSON (Page a) where
  toJSON = object . pageKeys
  toEncoding = pairs . mconcat . pageKeys

pageKeys :: (KeyValue e kv, ToJSON a) => Page a -> [kv]
pageKeys p = ["items" .= pageItems p, "total" .= pageTotal p, "offset" .= pageOffset p, "limit" .= pageLimit p]

instance (FromJSON a) => FromJSON (Page a) where
  parseJSON = withObject "Page" parsePage

parsePage :: (FromJSON a) => Object -> Parser (Page a)
parsePage obj = Page <$> obj .: "items" <*> obj .: "total" <*> obj .: "offset" <*> obj .: "limit"

-- | A list of rows without a total.
newtype Items a = Items
  { items :: [a]
  }
  deriving stock (Eq, Generic, Show)
  deriving (FromJSON, ToJSON) via Generically (Items a)

-- | A page of archived jobs.
type ArchiveResponse payload = Page (Archive.ArchiveJob (Stored payload))

-- | Single-job response envelope, parameterized over the job representation
-- ('JobRead' for insert, 'ApiJobWithStatus' for the detail endpoint).
newtype JobResponse a = JobResponse
  { job :: a
  }
  deriving stock (Eq, Generic, Show)
  deriving (FromJSON, ToJSON) via Generically (JobResponse a)

-- | A page of jobs with their tree counts.
data JobsResponse payload = JobsResponse
  { jobsPage :: Page (ApiJobWithStatus payload)
  -- ^ The page. Its fields are flattened into the object.
  , childCounts :: Map (JobId payload) Int64
  -- ^ Child count, keyed by the id of each parent on the page.
  , pausedParents :: [JobId payload]
  -- ^ Ids of the parents on the page whose children are all paused.
  , dlqChildCounts :: Map (JobId payload) Int64
  -- ^ DLQ child count, keyed by the id of each parent on the page.
  }
  deriving stock (Eq, Show)

instance ToJSON (JobsResponse payload) where
  toJSON = object . jobsResponseKeys
  toEncoding = pairs . mconcat . jobsResponseKeys

jobsResponseKeys :: (KeyValue e kv) => JobsResponse payload -> [kv]
jobsResponseKeys r =
  pageKeys (jobsPage r)
    <> ["childCounts" .= childCounts r, "pausedParents" .= pausedParents r, "dlqChildCounts" .= dlqChildCounts r]

instance FromJSON (JobsResponse payload) where
  parseJSON = withObject "JobsResponse" $ \obj ->
    JobsResponse <$> parsePage obj <*> obj .: "childCounts" <*> obj .: "pausedParents" <*> obj .: "dlqChildCounts"

-- | Bounds on jobs per claim.
claimJobsRange :: (Int, Int)
claimJobsRange = (1, 1000)

-- | Jobs per claim when the request omits it.
defaultClaimJobs :: Int
defaultClaimJobs = 1

-- | Bounds on lease seconds.
leaseSecondsRange :: (Double, Double)
leaseSecondsRange = (1, 3600)

-- | Lease seconds when the request omits it.
defaultLeaseSeconds :: Double
defaultLeaseSeconds = 60

-- | Jobs returned by one claim. Each job contains the lease fields required for
-- finalization.
newtype ClaimResponse payload = ClaimResponse
  { jobs :: [JobRead payload]
  }
  deriving stock (Eq, Generic, Show)
  deriving (FromJSON, ToJSON) via Generically (ClaimResponse payload)

-- | The lease that an extend set.
newtype ExtendResponse = ExtendResponse
  { leaseSeconds :: Double
  -- ^ Seconds from now to the end of the lease, after the clamp to 'leaseSecondsRange'.
  }
  deriving stock (Eq, Generic, Show)
  deriving (FromJSON, ToJSON) via Generically ExtendResponse

-- | Bounds on the retry delay a consumer can ask for.
retryAfterSecondsRange :: (Double, Double)
retryAfterSecondsRange = (0, realToFrac maxRetryDelay)

-- | Where a failure report left the job.
data FailResponse
  = -- | The job retries after this many seconds.
    JobRetried Int64
  | -- | The job is in the DLQ.
    JobDeadLettered
  deriving stock (Eq, Show)

instance FromJSON FailResponse where
  parseJSON = withObject "FailResponse" $ \obj -> do
    outcome <- obj .: "outcome"
    case outcome :: Text of
      "retry" -> JobRetried <$> obj .: "retryAfterSeconds"
      "dlq" -> pure JobDeadLettered
      _ -> fail "outcome must be retry or dlq"

instance ToJSON FailResponse where
  toJSON response = object $ case response of
    JobRetried seconds -> ["outcome" .= ("retry" :: Text), "retryAfterSeconds" .= seconds]
    JobDeadLettered -> ["outcome" .= ("dlq" :: Text)]

-- | Rows each maintenance operation touched, and the operations that raised. An
-- operation in neither was skipped.
data MaintenanceResponse = MaintenanceResponse
  { maintenanceOps :: Map Text Int64
  -- ^ Rows touched, keyed by operation name.
  , maintenanceFailed :: [Text]
  -- ^ Names of the operations that raised.
  }
  deriving stock (Eq, Show)

instance ToJSON MaintenanceResponse where
  toJSON (MaintenanceResponse ops failed) = object ["ops" .= ops, "failed" .= failed]

instance FromJSON MaintenanceResponse where
  parseJSON = withObject "MaintenanceResponse" $ \obj ->
    MaintenanceResponse <$> obj .: "ops" <*> obj .: "failed"

-- | JSON that a request can leave out. An empty body decodes as 'Nothing'. A request
-- with no content type is read as this type and must have an empty body.
data OptionalJSON

-- | The type Servant gives a request that has no content type.
bodylessContentType :: (IsString s) => s
bodylessContentType = "application/octet-stream"

instance Accept OptionalJSON where
  contentTypes _ = contentTypes (Proxy @JSON) <> pure bodylessContentType

instance (FromJSON a) => MimeUnrender OptionalJSON (Maybe a) where
  mimeUnrender proxy = mimeUnrenderWithType proxy bodylessContentType
  mimeUnrenderWithType _ mediaType body
    | LBS8.all isSpace body = Right Nothing
    | mediaType == bodylessContentType = Left "a request body needs a JSON content type"
    | otherwise = Just <$> eitherDecode body

-- | 'Nothing' renders an empty body.
instance (ToJSON a) => MimeRender OptionalJSON (Maybe a) where
  mimeRender _ = maybe mempty encode

-- | A replacement payload for a retry or a re-enqueue.
newtype PayloadEdit payload = PayloadEdit
  { editPayload :: payload
  }
  deriving stock (Eq, Show)

instance (FromJSON payload) => FromJSON (PayloadEdit payload) where
  parseJSON = withObject "PayloadEdit" $ \obj -> PayloadEdit <$> obj .: "payload"

instance (ToJSON payload) => ToJSON (PayloadEdit payload) where
  toJSON edit = object ["payload" .= editPayload edit]

-- | When a rescheduled job becomes visible.
newtype RescheduleRequest = RescheduleRequest
  { runAt :: UTCTime
  }
  deriving stock (Eq, Generic, Show)
  deriving (ToJSON) via Generically RescheduleRequest

instance FromJSON RescheduleRequest where
  parseJSON = withObject "RescheduleRequest" $ \obj -> RescheduleRequest <$> (obj .: "runAt" >>= storable "runAt")

-- | Request body for setting a queue's DLQ retention.
newtype DLQRetentionRequest = DLQRetentionRequest
  { dlqRetentionSeconds :: Maybe Double
  -- ^ 'Nothing' keeps the DLQ jobs. The JSON key is required.
  }
  deriving stock (Eq, Show)

instance FromJSON DLQRetentionRequest where
  parseJSON = withObject "DLQRetentionRequest" $ \obj ->
    DLQRetentionRequest <$> (obj .: "dlqRetentionSeconds" >>= traverse (finite "dlqRetentionSeconds"))

instance ToJSON DLQRetentionRequest where
  toJSON request = object ["dlqRetentionSeconds" .= dlqRetentionSeconds request]

-- | Tokens to add to one rate-limit bucket.
newtype AddTokensRequest = AddTokensRequest
  { addedTokens :: Double
  }
  deriving stock (Eq, Show)

instance FromJSON AddTokensRequest where
  parseJSON = withObject "AddTokensRequest" $ \obj -> AddTokensRequest <$> (obj .: "tokens" >>= finite "tokens")

instance ToJSON AddTokensRequest where
  toJSON request = object ["tokens" .= addedTokens request]

-- | Jobs a token grant made claimable again.
newtype AddTokensResponse = AddTokensResponse
  { woken :: Int64
  }
  deriving stock (Eq, Generic, Show)
  deriving (FromJSON, ToJSON) via Generically AddTokensResponse

-- | Rows a prune deleted.
newtype PruneResponse = PruneResponse
  { pruned :: Int64
  }
  deriving stock (Eq, Generic, Show)
  deriving (FromJSON, ToJSON) via Generically PruneResponse

-- | A page of a queue's open groups.
type GroupsResponse = Page GroupSummary

-- | A page of DLQ jobs.
type DLQResponse payload = Page (DLQ.DLQJob payload)

-- | Queue statistics response.
data StatsResponse = StatsResponse
  { stats :: QueueStats
  , timestamp :: UTCTime
  -- ^ When the stats were read.
  }
  deriving stock (Eq, Generic, Show)
  deriving (FromJSON, ToJSON) via Generically StatsResponse

-- | Every queue's stats, for the landing overview.
newtype AllStatsResponse = AllStatsResponse
  { queues :: [QueueOverview]
  }
  deriving stock (Eq, Generic, Show)
  deriving (FromJSON, ToJSON) via Generically AllStatsResponse

-- | Queues list response.
newtype QueuesResponse = QueuesResponse
  { queues :: [Text]
  -- ^ Registry queue names.
  }
  deriving stock (Eq, Generic, Show)
  deriving (FromJSON, ToJSON) via Generically QueuesResponse

-- | The kinds a queue's payload type can carry.
newtype KindsResponse = KindsResponse
  { kinds :: [Text]
  }
  deriving stock (Eq, Generic, Show)
  deriving (FromJSON, ToJSON) via Generically KindsResponse

-- | Request body for batch job insert.
newtype BatchInsertRequest payload = BatchInsertRequest
  { jobs :: [ApiJobWrite payload]
  }
  deriving stock (Eq, Generic, Show)
  deriving (FromJSON, ToJSON) via Generically (BatchInsertRequest payload)

-- | What an insert did with a job.
data InsertOutcome
  = -- | The job is new in the queue.
    JobInserted
  | -- | The job took the place of the queued job with its replace dedup key.
    JobReplaced
  | -- | The dedup key refused the job.
    JobSkipped
  deriving stock (Bounded, Enum, Eq, Show)

-- | An insert outcome's wire name.
insertOutcomeToText :: InsertOutcome -> Text
insertOutcomeToText = \case
  JobInserted -> "inserted"
  JobReplaced -> "replaced"
  JobSkipped -> "skipped"

instance ToJSON InsertOutcome where
  toJSON = toJSON . insertOutcomeToText

instance FromJSON InsertOutcome where
  parseJSON =
    withText "InsertOutcome" $
      either (fail . unpack) pure . enumFromText "insert outcome" insertOutcomeToText

-- | Response body for a job insert.
data InsertResponse payload = InsertResponse
  { irOutcome :: InsertOutcome
  , irJob :: JobRead payload
  -- ^ The job in the queue. A skipped insert gives the job that holds the dedup key.
  }
  deriving stock (Eq, Show)

instance (ToJSON payload) => ToJSON (InsertResponse payload) where
  toJSON response = object ["outcome" .= irOutcome response, "job" .= irJob response]

instance (FromJSON payload) => FromJSON (InsertResponse payload) where
  parseJSON = withObject "InsertResponse" $ \obj -> InsertResponse <$> obj .: "outcome" <*> obj .: "job"

-- | The outcome of one job of a batch insert.
data BatchInsertResult payload = BatchInsertResult
  { birOutcome :: InsertOutcome
  , birJob :: Maybe (JobRead payload)
  -- ^ The job an insert or a replace wrote.
  , birHolderId :: Maybe (JobId payload)
  -- ^ The job that holds the dedup key of a skipped job.
  , birWindowEnds :: Maybe UTCTime
  -- ^ When the window of a skipped job's within dedup key ends, if no queued job holds the key.
  }
  deriving stock (Eq, Show)

-- | One result of a batch insert, as the REST API reports it. A skipped job with no holder and
-- no window lost its key's holder before the server could read it.
toBatchInsertResult :: InsertResult payload -> BatchInsertResult payload
toBatchInsertResult = \case
  Inserted fresh -> none {birOutcome = JobInserted, birJob = Just fresh}
  Replaced fresh -> none {birOutcome = JobReplaced, birJob = Just fresh}
  Skipped (HeldByJob holder) -> none {birHolderId = Just holder}
  Skipped (HeldByWindow ends) -> none {birWindowEnds = Just ends}
  Skipped HolderGone -> none
  where
    none = BatchInsertResult {birOutcome = JobSkipped, birJob = Nothing, birHolderId = Nothing, birWindowEnds = Nothing}

instance (ToJSON payload) => ToJSON (BatchInsertResult payload) where
  toJSON result =
    object
      [ "outcome" .= birOutcome result
      , "job" .= birJob result
      , "holderId" .= birHolderId result
      , "windowEnds" .= birWindowEnds result
      ]

instance (FromJSON payload) => FromJSON (BatchInsertResult payload) where
  parseJSON = withObject "BatchInsertResult" $ \obj ->
    BatchInsertResult <$> obj .: "outcome" <*> obj .:? "job" <*> obj .:? "holderId" <*> obj .:? "windowEnds"

-- | Response body for batch job insert.
newtype BatchInsertResponse payload = BatchInsertResponse
  { results :: [BatchInsertResult payload]
  -- ^ One result for each job, in the order of the request.
  }
  deriving stock (Eq, Generic, Show)
  deriving (FromJSON, ToJSON) via Generically (BatchInsertResponse payload)

-- | Request body for a batch DLQ or archive delete.
newtype BatchDeleteRequest = BatchDeleteRequest
  { ids :: [Int64]
  }
  deriving stock (Eq, Generic, Show)
  deriving (FromJSON, ToJSON) via Generically BatchDeleteRequest

-- | Response body for a batch DLQ or archive delete.
newtype BatchDeleteResponse = BatchDeleteResponse
  { deleted :: Int64
  }
  deriving stock (Eq, Generic, Show)
  deriving (FromJSON, ToJSON) via Generically BatchDeleteResponse

-- | Request body for a batch DLQ retry.
newtype BatchRetryRequest = BatchRetryRequest
  { ids :: [Int64]
  }
  deriving stock (Eq, Generic, Show)
  deriving (FromJSON, ToJSON) via Generically BatchRetryRequest

-- | Response body for a batch or filtered DLQ retry.
newtype BatchRetryResponse = BatchRetryResponse
  { retried :: Int64
  }
  deriving stock (Eq, Generic, Show)
  deriving (FromJSON, ToJSON) via Generically BatchRetryResponse

-- | A cron schedule row plus the next tick its effective expression fires at.
-- A disabled schedule, an expression that never fires again, or one the server
-- cannot parse has none.
data CronScheduleView = CronScheduleView
  { schedule :: CronScheduleRow
  -- ^ The row. Its fields are flattened into the object.
  , nextRunAt :: Maybe UTCTime
  }
  deriving stock (Eq, Generic, Show)

-- | The row's own fields, with @nextRunAt@ alongside them.
instance ToJSON CronScheduleView where
  toJSON view = case toJSON (schedule view) of
    Object obj -> Object (KM.insert "nextRunAt" (toJSON (nextRunAt view)) obj)
    other -> other

instance FromJSON CronScheduleView where
  parseJSON = withObject "CronScheduleView" $ \obj ->
    CronScheduleView <$> parseJSON (Object obj) <*> obj .:? "nextRunAt"

-- | Cron schedules response.
newtype CronSchedulesResponse = CronSchedulesResponse
  { schedules :: [CronScheduleView]
  }
  deriving stock (Eq, Generic, Show)
  deriving (FromJSON, ToJSON) via Generically CronSchedulesResponse

-- | Worker registry response.
newtype WorkersResponse = WorkersResponse
  { workers :: [WorkerRow]
  }
  deriving stock (Eq, Generic, Show)
  deriving (FromJSON, ToJSON) via Generically WorkersResponse

-- | Rate-limit policies response.
newtype RateLimitPoliciesResponse = RateLimitPoliciesResponse
  { policies :: [RateLimitPolicyView]
  }
  deriving stock (Eq, Generic, Show)
  deriving (FromJSON, ToJSON) via Generically RateLimitPoliciesResponse

-- | Rate-limit buckets response (one prefix's keys).
type RateLimitBucketsResponse = Items RateLimitBucketView

-- | Number of buckets a reset refilled to full.
newtype RateLimitResetResponse = RateLimitResetResponse
  { reset :: Int64
  }
  deriving stock (Eq, Generic, Show)
  deriving (FromJSON, ToJSON) via Generically RateLimitResetResponse

-- | Concurrency policies response.
newtype ConcurrencyPoliciesResponse = ConcurrencyPoliciesResponse
  { policies :: [ConcurrencyPolicyView]
  }
  deriving stock (Eq, Generic, Show)
  deriving (FromJSON, ToJSON) via Generically ConcurrencyPoliciesResponse

-- | Concurrency keys response (one prefix's keys).
type ConcurrencyKeysResponse = Items ConcurrencyKeyView

-- | Number of count rows repaired from live jobs.
newtype ConcurrencyReconcileResponse = ConcurrencyReconcileResponse
  { reconciled :: Int64
  }
  deriving stock (Eq, Generic, Show)
  deriving (FromJSON, ToJSON) via Generically ConcurrencyReconcileResponse

-- | Whether the API can reach its database.
data HealthStatus
  = -- | The database answered.
    Ok
  | -- | The database did not answer.
    Down
  deriving stock (Bounded, Enum, Eq, Generic, Show)

instance ToJSON HealthStatus where
  toJSON = toJSON . healthStatusToText

instance FromJSON HealthStatus where
  parseJSON = withText "HealthStatus" $ either (fail . unpack) pure . enumFromText "health status" healthStatusToText

-- | The JSON text of a status: @ok@ or @down@.
healthStatusToText :: HealthStatus -> Text
healthStatusToText = \case
  Ok -> "ok"
  Down -> "down"

-- | Readiness of the API and the database behind it.
data HealthResponse = HealthResponse
  { status :: HealthStatus
  , schemaName :: Text
  -- ^ The schema the API serves.
  , checkedAt :: UTCTime
  -- ^ When the probe finished.
  , dbLatencyMs :: Maybe Double
  -- ^ Null when the database could not be reached.
  , db :: Maybe PgDbHealth
  -- ^ Connection and age counters. Null when the database is unreachable or reports no row.
  }
  deriving stock (Eq, Generic, Show)
  deriving (FromJSON, ToJSON) via Generically HealthResponse

-- | The process is running. Answered without touching the database.
newtype LivenessResponse = LivenessResponse
  { alive :: Bool
  }
  deriving stock (Eq, Generic, Show)
  deriving (FromJSON, ToJSON) via Generically LivenessResponse
