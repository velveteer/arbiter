{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE UndecidableInstances #-}

-- | REST API server for the Arbiter job queue, over any 'MonadArbiter' backend.
--
-- __Security:__ No built-in authentication. All endpoints are publicly
-- accessible. Add auth middleware before exposing to untrusted networks.
module Arbiter.Servant.Server
  ( -- * Server
    arbiterServer
  , arbiterServerHoisted
  , arbiterApp
  , runArbiterAPI
  , ArbiterServerConfig
    ( enableSSE
    , statsCacheTtl
    , serverMaintenance
    , serverLogConfig
    )
  , createArbiterServer
  , defaultStatsCacheTtl
  , BuildServer (..)
  , ServesRegistry
  ) where

import Arbiter.Core.Admin qualified as Admin
import Arbiter.Core.Codec (maxAge, storableTime)
import Arbiter.Core.Concurrency.Stats (ConcurrencyPolicyUpdate (ConcurrencyPolicyUpdate))
import Arbiter.Core.CronSchedule qualified as CS
import Arbiter.Core.Health qualified as Health
import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.Dedup (isReplaceDuplicate)
import Arbiter.Core.Job.Insert (InsertResult (..), SkipReason (..))
import Arbiter.Core.Job.Schema qualified as Schema
import Arbiter.Core.Job.Types (JobStatus, QueuePayload, isRollup, kindsFor)
import Arbiter.Core.Job.Types qualified as Job
import Arbiter.Core.JobResult (EncodeJobResult, encodeJobResult)
import Arbiter.Core.Listen (Notification (..), withChannels)
import Arbiter.Core.MonadArbiter (HasRegistry, MonadArbiter, RegistryOf, getListener, getSchema, withDbTransaction)
import Arbiter.Core.Operations qualified as Ops
import Arbiter.Core.QueueRegistry
  ( QueueSpec
  , RegistryQueues
  , RegistryTables
  , SpecName
  , SpecPayload
  , SpecResult
  , registryQueueKinds
  , registryTableNames
  )
import Arbiter.Core.Queues qualified as Queues
import Arbiter.Core.RateLimit.Spec (RateLimitKey (..))
import Arbiter.Core.RateLimit.Stats (RateLimitPolicyUpdate (RateLimitPolicyUpdate))
import Arbiter.Core.Sql.DLQ (DLQMove (MoveIfHeld))
import Arbiter.Core.Sql.Jobs (ArchiveSortColumn, DLQSortColumn, JobFilter (..), JobSortColumn, SortDir)
import Arbiter.Core.Trace (withPublishSpan)
import Arbiter.Worker (runMaintenancePass)
import Arbiter.Worker.Config
  ( MaintenanceConfig (..)
  , defaultMaintenanceConfig
  , maintenanceOpName
  , withMaintenanceReport
  )
import Arbiter.Worker.Cron (nextRunFromExpression, updateCronScheduleChecked)
import Arbiter.Worker.Logger
  ( FailureGates
  , LogConfig
  , LogLevel (..)
  , defaultLogConfig
  , newFailureGates
  , toHubLog
  , tryReportedOn
  )
import Control.Concurrent.STM
  ( TVar
  , atomically
  , check
  , modifyTVar'
  , newTChanIO
  , newTVarIO
  , readTChan
  , readTVar
  , readTVarIO
  , writeTChan
  )
import Control.Exception (bracket_)
import Control.Monad (forever, guard, join, mfilter, unless, void, when)
import Control.Monad.IO.Class (MonadIO, liftIO)
import Data.Aeson (FromJSON, encode)
import Data.ByteString (ByteString)
import Data.ByteString.Builder qualified as Builder
import Data.ByteString.Lazy qualified as LBS
import Data.Coerce (coerce)
import Data.Either (fromRight)
import Data.Foldable (traverse_)
import Data.IORef (modifyIORef', newIORef, readIORef)
import Data.Int (Int64)
import Data.Kind (Type)
import Data.List (genericLength)
import Data.Map.Strict qualified as Map
import Data.Maybe (catMaybes, fromMaybe, isJust)
import Data.Ord (clamp)
import Data.Set qualified as Set
import Data.Text (Text)
import Data.Text qualified as T
import Data.Text.Encoding (encodeUtf8)
import Data.Time (NominalDiffTime, UTCTime, diffUTCTime, getCurrentTime)
import Data.UUID.Types (UUID)
import Data.UUID.V4 qualified as UUID
import GHC.TypeLits (KnownNat, KnownSymbol, symbolVal)
import Network.HTTP.Types (hCacheControl, hContentType, status200)
import Network.Wai (responseStream)
import Network.Wai.Handler.Warp (Port, defaultSettings, runSettings, setPort)
import Servant
import Servant.Server.Generic (AsServerT)
import System.Timeout (timeout)
import UnliftIO.Exception (SomeException, handleAny, throwIO, try, tryAny)

import Arbiter.Servant.API
  ( ArbiterAPI
  , ArchiveAPI (..)
  , ConcurrencyAPI (..)
  , CronAPI (..)
  , DLQAPI (..)
  , HealthAPI (..)
  , JobsAPI (..)
  , MaintenanceAPI (..)
  , QueuesAPI (..)
  , RateLimitsAPI (..)
  , RegistryToAPI
  , SharedAPI
  , StatsAPI (..)
  , TableAPI (..)
  , WorkersAPI (..)
  )
import Arbiter.Servant.Types

-- | Configuration for the API server. @m@ is the backend monad every handler's
-- statements run in. Build one with 'createArbiterServer', then set the exported fields.
data ArbiterServerConfig m = ArbiterServerConfig
  { serverRun :: forall a. m a -> IO a
  -- ^ Backend runner, such as @runSimpleDb env@ or @runHasqlDb env@.
  , serverSchema :: Text
  -- ^ The env's schema. 'createArbiterServer' reads it from the runner. Keep it equal
  -- to the env's schema.
  , enableSSE :: Bool
  -- ^ Enable the Server-Sent Events streaming endpoint. When 'False', the
  -- @\/events\/stream@ endpoint returns one \"disabled\" event and closes.
  -- A backend with no listener answers the same way.
  -- Default: 'True'.
  , rateLimitPoliciesCache :: CacheCell RateLimitPoliciesResponse
  -- ^ Cache for the rate-limit policy list, used when 'statsCacheTtl' is positive.
  , concurrencyPoliciesCache :: CacheCell ConcurrencyPoliciesResponse
  -- ^ Cache for the concurrency policy list, used when 'statsCacheTtl' is positive.
  , allQueueStatsCache :: CacheCell AllStatsResponse
  -- ^ Cache for the all-queues overview, used when 'statsCacheTtl' is positive.
  , queueStatsCache :: CacheCell StatsResponse
  -- ^ Per-queue stats cache, used when 'statsCacheTtl' is positive.
  , statsCacheTtl :: NominalDiffTime
  -- ^ How old the queue stats, the overview and the policy lists can be. Zero
  -- reads the database on each request. Default: 'defaultStatsCacheTtl'.
  , healthCache :: CacheCell HealthResponse
  -- ^ Short-TTL cache for the readiness probe.
  , serverMaintenance :: MaintenanceConfig m
  -- ^ Settings for @POST \/api\/maintenance@. Default: 'defaultMaintenanceConfig'
  -- with a zero 'maintenanceInterval', which runs each ordinary operation on every
  -- call. Concurrent callers exclude each other on the gate.
  , serverLogConfig :: LogConfig
  -- ^ Where the server logs.
  -- Default: 'defaultLogConfig'.
  , deadLetterGates :: FailureGates
  -- ^ Failure gates for the reports of dead-letter moves and bucket seeds, per queue.
  }

-- | Run a statement on the backend.
runDb :: (MonadIO n) => ArbiterServerConfig m -> m a -> n a
runDb config = liftIO . serverRun config

-- | 404 for a job id that matches no row.
jobNotFound :: ServerError
jobNotFound = err404 {errBody = "Job not found"}

-- | 404 for a DLQ id that matches no row.
dlqJobNotFound :: ServerError
dlqJobNotFound = err404 {errBody = "DLQ job not found"}

-- | 404 for an archive id that matches no row.
archivedJobNotFound :: ServerError
archivedJobNotFound = err404 {errBody = "Archived job not found"}

-- | 404 for a queue with no @arbiter_queues@ row.
queueRowNotFound :: ServerError
queueRowNotFound = err404 {errBody = "Queue row not found"}

-- | 404 for a rate-limit prefix that matches no policy.
rateLimitPolicyNotFound :: ServerError
rateLimitPolicyNotFound = err404 {errBody = "Rate-limit policy not found"}

-- | 404 for a cron name that matches no schedule.
cronScheduleNotFound :: ServerError
cronScheduleNotFound = err404 {errBody = "Cron schedule not found"}

-- | 404 for a worker id that matches no registry row.
workerNotFound :: ServerError
workerNotFound = err404 {errBody = "Worker not found"}

-- | 404 for a concurrency prefix that matches no policy.
concurrencyPolicyNotFound :: ServerError
concurrencyPolicyNotFound = err404 {errBody = "Concurrency policy not found"}

-- | 409 with this body.
conflict :: LBS.ByteString -> ServerError
conflict body = err409 {errBody = body}

-- | 400 with this body.
badRequest :: LBS.ByteString -> ServerError
badRequest body = err400 {errBody = body}

-- | 400 for an age in seconds past 'maxAge', in either direction.
refuseLongAge :: (Real a) => LBS.ByteString -> a -> Handler ()
refuseLongAge name seconds =
  when (abs (toRational seconds) > toRational maxAge) $ throwError (badRequest (name <> " must be at most 100 years"))

-- | Answer a handler that decided its own error.
noContentOr :: Either ServerError () -> Handler NoContent
noContentOr = either throwError (const (pure NoContent))

-- | The job with its payload decoded, or a thrown 409 that rolls back the caller's transaction.
typedOrRefuse
  :: forall payload m. (FromJSON payload, MonadArbiter m) => Job.StoredJob payload -> m (Job.JobRead payload)
typedOrRefuse = either (const (throwIO refusal)) pure . Ops.decodeRow
  where
    refusal = conflict "The queue's payload type rejects the stored payload. Send a payload to replace it"

-- | 'runDb' for an action that throws its error answer.
runRefusing :: (MonadIO n) => ArbiterServerConfig m -> m a -> n (Either ServerError a)
runRefusing config = liftIO . try . serverRun config

-- | 400 for a time that PostgreSQL cannot hold.
refuseUnstorable :: LBS.ByteString -> UTCTime -> Handler ()
refuseUnstorable name at =
  unless (storableTime at) $ throwError (badRequest (name <> " must be from year 1 to year 294276"))

-- | Run a mutation. When it touches no row, answer what @probe@ finds.
mutateOr
  :: (Monad m)
  => ArbiterServerConfig m
  -> (Text -> m Int64)
  -> (Text -> m (Either ServerError ()))
  -> Handler NoContent
mutateOr config mutate probe =
  noContentOr =<< runDb config (mutate schemaName >>= diagnose)
  where
    schemaName = serverSchema config
    diagnose rowsAffected
      | rowsAffected > 0 = pure (Right ())
      | otherwise = probe schemaName

-- | Run a mutation. When it touches no row, answer @missing@.
mutateOr404
  :: (Monad m)
  => ArbiterServerConfig m
  -> ServerError
  -> (Text -> m Int64)
  -> Handler NoContent
mutateOr404 config missing mutate =
  mutateOr config mutate (const (pure (Left missing)))

-- | Run a job mutation. When it touches no row, re-read the job and answer 404, or
-- the 409 that @refuse@ derives from the job and its status.
mutateJob
  :: forall (payload :: Type) m
   . (MonadArbiter m)
  => Text
  -> ArbiterServerConfig m
  -> Int64
  -> (Text -> m Int64)
  -> (Job.StoredJob payload -> JobStatus -> LBS.ByteString)
  -> Handler NoContent
mutateJob tableName config jobId mutate refuse =
  mutateOr config mutate $ \schemaName ->
    maybe (Left jobNotFound) (\(job, status) -> Left (conflict (refuse job status)))
      <$> Ops.getJobByIdWithStatus @_ @payload schemaName tableName jobId

-- | Run a mutation over a parent's subtree. When it changes no row, it succeeds, unless the parent is gone.
mutateChildren
  :: forall m
   . (MonadArbiter m)
  => Text
  -> ArbiterServerConfig m
  -> Int64
  -> (Text -> Text -> Int64 -> m Int64)
  -> Handler NoContent
mutateChildren tableName config jobId mutate =
  mutateOr config (\schemaName -> mutate schemaName tableName jobId) $ \schemaName ->
    (\exists -> if exists then Right () else Left jobNotFound)
      <$> Ops.jobExists schemaName tableName jobId

-- | Create an 'ArbiterServerConfig' over a backend runner. SSE needs the
-- @enableEventStreaming@ migration option and a backend with a listener.
createArbiterServer
  :: forall m
   . (MonadArbiter m)
  => (forall a. m a -> IO a)
  -> IO (ArbiterServerConfig m)
createArbiterServer run = do
  schemaName <- run getSchema
  rlCache <- newCacheCell
  ccCache <- newCacheCell
  statsCache <- newCacheCell
  perQueueCache <- newCacheCell
  healthCell <- newCacheCell
  gates <- newFailureGates
  pure
    ArbiterServerConfig
      { serverRun = run
      , serverSchema = schemaName
      , enableSSE = True
      , rateLimitPoliciesCache = rlCache
      , concurrencyPoliciesCache = ccCache
      , allQueueStatsCache = statsCache
      , queueStatsCache = perQueueCache
      , statsCacheTtl = defaultStatsCacheTtl
      , healthCache = healthCell
      , serverMaintenance = defaultMaintenanceConfig {maintenanceInterval = 0}
      , serverLogConfig = defaultLogConfig
      , deadLetterGates = gates
      }

-- | Jobs API handlers for a specific table.
jobsServer
  :: forall payload result m
   . (EncodeJobResult result, MonadArbiter m, QueuePayload payload)
  => Text
  -> ArbiterServerConfig m
  -> JobsAPI payload result (AsServerT Handler)
jobsServer table config =
  JobsAPI
    { listJobs = listJobsHandler @payload table config
    , insertJob = insertJobHandler @payload table config
    , insertJobsBatch = insertJobsBatchHandler @payload table config
    , getJob = getJobHandler @payload table config
    , cancelJob = cancelJobHandler table config
    , forceCancelJob = forceCancelJobHandler table config
    , promoteJob = promoteJobHandler table config
    , rescheduleJob = rescheduleJobHandler table config
    , moveToDLQ = moveToDLQHandler table config
    , pauseChildren = pauseChildrenHandler table config
    , resumeChildren = resumeChildrenHandler table config
    , suspendJob = suspendJobHandler table config
    , resumeJob = resumeJobHandler table config
    , ackClaimedJob = ackClaimedJobHandler @result table config
    , releaseClaimedJob = releaseClaimedJobHandler table config
    , failClaimedJob = failClaimedJobHandler table config
    , extendClaimedJob = extendClaimedJobHandler table config
    }

-- | List jobs with pagination and composable filters.
listJobsHandler
  :: forall (payload :: Type) m
   . (MonadArbiter m)
  => Text
  -> ArbiterServerConfig m
  -> Maybe PageLimit
  -> Maybe Int
  -> Maybe Text
  -> Maybe Int64
  -> Maybe Int64
  -> Bool
  -> Maybe JobStatus
  -> Maybe UUID
  -> Maybe Text
  -> Maybe Text
  -> Maybe Text
  -> Maybe Text
  -> Maybe JobSortColumn
  -> Maybe SortDir
  -> Handler (JobsResponse payload)
listJobsHandler tableName config mLimit mOffset mGroupKey mParentId mJobId rootsOnly mStatus mClaimedBy mKind mPayload mRatePrefix mConcPrefix mSortBy mSortDir = liftIO $ do
  let (limit, offset) = validatePagination mLimit mOffset
      schemaName = serverSchema config
      filters =
        catMaybes $
          listingFilters mParentId mGroupKey mKind mPayload
            <> [ FilterId <$> mJobId
               , FilterRootsOnly <$ guard rootsOnly
               , FilterStatus <$> mStatus
               , FilterClaimedBy <$> mClaimedBy
               , FilterRateLimitPrefix <$> mRatePrefix
               , FilterConcurrencyPrefix <$> mConcPrefix
               ]

  (jobs, total, combined, dlqCounts) <- runDb config $ withDbTransaction $ do
    page <- Ops.listJobsWithStatus schemaName tableName filters mSortBy mSortDir limit offset
    matching <- Ops.countJobsFiltered schemaName tableName filters
    -- Every parent is a rollup finalizer. A page without one skips the count queries.
    let jobIds = map (Job.unJobId . Job.primaryKey . fst) page
        hasParents = any (isRollup . fst) page
    if hasParents
      then do
        children <- Ops.countChildrenBatch schemaName tableName jobIds
        dlqChildren <- Ops.countDLQChildrenBatch schemaName tableName jobIds
        pure (page, matching, children, dlqChildren)
      else pure (page, matching, Map.empty, Map.empty)

  let childCounts = byJobId (fmap fst combined)
      allPaused (childTotal, childPaused) = childPaused == childTotal
      pausedParents = map Job.JobId $ Map.keys $ Map.filter allPaused combined
      apiJobs = map (\(found, jobStatus) -> ApiJobWithStatus {ajwsJob = found, ajwsStatus = jobStatus}) jobs
  pure $
    JobsResponse
      { jobsPage = toPage (limit, offset) total apiJobs
      , childCounts = childCounts
      , pausedParents = pausedParents
      , dlqChildCounts = byJobId dlqCounts
      }
  where
    byJobId :: Map.Map Int64 a -> Map.Map (Job.JobId payload) a
    byJobId = Map.mapKeysMonotonic Job.JobId

-- | Insert a new job into the queue.
insertJobHandler
  :: forall payload m
   . (MonadArbiter m, QueuePayload payload)
  => Text
  -> ArbiterServerConfig m
  -> ApiJobWrite payload
  -> Handler (InsertResponse payload)
insertJobHandler tableName config (ApiJobWrite jobWrite) = do
  let schemaName = serverSchema config
  found <- runDb config $ withPublishSpan tableName [jobWrite] $ do
    result <- Ops.insertJob schemaName tableName jobWrite
    case result of
      Inserted fresh -> pure (Right (InsertResponse JobInserted (stored fresh)))
      Replaced fresh -> pure (Right (InsertResponse JobReplaced (stored fresh)))
      Skipped (HeldByJob holder)
        | isReplaceDuplicate (Job.dedupKey jobWrite) -> pure (Left blocked)
        | otherwise ->
            maybe (Left vanished) (Right . InsertResponse JobSkipped)
              <$> Ops.getJobById schemaName tableName (Job.unJobId holder)
      Skipped (HeldByWindow _) -> pure (Left windowOpen)
      Skipped HolderGone -> pure (Left vanished)
  either throwError pure found
  where
    stored = Job.mapPayload Job.toStored
    windowOpen = conflict "The window of the dedup key is open, and its job is no longer in the queue"
    vanished = conflict "Duplicate job was deleted before it could be read"
    blocked =
      conflict
        "Replace blocked: existing job is actively claimed, force-cancel flagged, under another parent, or has children"

-- | Insert multiple jobs in a single batch operation.
insertJobsBatchHandler
  :: forall payload m
   . (MonadArbiter m, QueuePayload payload)
  => Text
  -> ArbiterServerConfig m
  -> BatchInsertRequest payload
  -> Handler (BatchInsertResponse payload)
insertJobsBatchHandler tableName config (BatchInsertRequest apiWrites) = do
  let schemaName = serverSchema config
      writes = map unApiJobWrite apiWrites

  results <-
    runDb config
      . withPublishSpan tableName writes
      $ Ops.insertJobsBatch schemaName tableName writes
  pure $ BatchInsertResponse {results = map toBatchInsertResult results}

-- | Fetch a job by id.
getJobHandler
  :: forall (payload :: Type) m
   . (MonadArbiter m)
  => Text
  -> ArbiterServerConfig m
  -> Int64
  -> Handler (JobResponse (ApiJobWithStatus payload))
getJobHandler tableName config jobId =
  (\(found, jobStatus) -> JobResponse {job = ApiJobWithStatus {ajwsJob = found, ajwsStatus = jobStatus}})
    <$> orNotFound config jobNotFound (Ops.getJobByIdWithStatus (serverSchema config) tableName jobId)

-- | Cancel a job (delete it from the queue).
cancelJobHandler
  :: forall m
   . (MonadArbiter m)
  => Text
  -> ArbiterServerConfig m
  -> Int64
  -> Handler NoContent
cancelJobHandler tableName config jobId =
  mutateOr404 config jobNotFound $ \schemaName ->
    genericLength <$> Ops.cancelJobCascade schemaName tableName jobId

-- | Cascade-cancel a job and async-cancel any in-flight handlers via NOTIFY.
forceCancelJobHandler
  :: forall m
   . (MonadArbiter m)
  => Text
  -> ArbiterServerConfig m
  -> Int64
  -> Handler NoContent
forceCancelJobHandler tableName config jobId =
  mutateOr404 config jobNotFound $ \schemaName -> Ops.forceCancelJob schemaName tableName jobId

-- | Promote a job (make it immediately visible).
promoteJobHandler
  :: forall m
   . (MonadArbiter m)
  => Text
  -> ArbiterServerConfig m
  -> Int64
  -> Handler NoContent
promoteJobHandler tableName config jobId =
  mutateJob tableName config jobId (\schemaName -> Ops.promoteJob schemaName tableName jobId) refuse
  where
    refuse job status = fromMaybe "Job is already visible" (heldReason job status)

-- | Why a job cannot be moved in time: it is suspended, in flight, or flagged for cancel.
heldReason :: Job.StoredJob payload -> JobStatus -> Maybe LBS.ByteString
heldReason job status
  | Job.suspended job = Just "Job is suspended - use resume endpoint"
  | status == Job.InFlight = Just "Job is in flight - wait for its lease to lapse"
  | status == Job.Cancelled = Just "Job is cancelled - it waits for removal"
  | otherwise = Nothing

-- | Set when a job next becomes visible. Refuses an in-flight, suspended,
-- cancel-flagged or exhausted job.
rescheduleJobHandler
  :: forall m
   . (MonadArbiter m)
  => Text
  -> ArbiterServerConfig m
  -> Int64
  -> RescheduleRequest
  -> Handler NoContent
rescheduleJobHandler tableName config jobId request =
  mutateJob tableName config jobId (\schemaName -> Ops.rescheduleJob schemaName tableName jobId (runAt request)) refuse
  where
    refuse job status
      | status == Job.Exhausted = "Job is exhausted - it waits for the dead letter queue"
      | otherwise = fromMaybe "Job could not be rescheduled (concurrent modification)" (heldReason job status)

-- | Move a job to the dead letter queue.
moveToDLQHandler
  :: forall m
   . (MonadArbiter m)
  => Text
  -> ArbiterServerConfig m
  -> Int64
  -> Handler NoContent
moveToDLQHandler tableName config jobId =
  noContentOr =<< runDb config (withDbTransaction moved)
  where
    schemaName = serverSchema config
    moved = Ops.getJobById schemaName tableName jobId >>= maybe (pure notFound) move
    notFound = Left jobNotFound
    move job = decide <$> Ops.moveToDLQ Ops.TakeLocks schemaName tableName "Manually moved to DLQ via admin API" job
    decide rowsAffected
      | rowsAffected > 0 = Right ()
      | otherwise = Left (conflict "Job was concurrently modified")

-- | Pause all children of a parent job.
pauseChildrenHandler
  :: forall m
   . (MonadArbiter m)
  => Text
  -> ArbiterServerConfig m
  -> Int64
  -> Handler NoContent
pauseChildrenHandler tableName config jobId =
  mutateChildren tableName config jobId Ops.pauseChildren

-- | Resume all suspended children of a parent job.
resumeChildrenHandler
  :: forall m
   . (MonadArbiter m)
  => Text
  -> ArbiterServerConfig m
  -> Int64
  -> Handler NoContent
resumeChildrenHandler tableName config jobId =
  mutateChildren tableName config jobId Ops.resumeChildren

-- | Suspend a job (make it unclaimable).
suspendJobHandler
  :: forall m
   . (MonadArbiter m)
  => Text
  -> ArbiterServerConfig m
  -> Int64
  -> Handler NoContent
suspendJobHandler tableName config jobId =
  mutateJob tableName config jobId (\schemaName -> Ops.suspendJob schemaName tableName jobId) refuse
  where
    refuse job _
      | Job.suspended job = "Job is already suspended"
      | otherwise = "Job is in flight - cannot suspend"

-- | Resume a suspended job, making it claimable again. Refuses a finalizer with children
-- still running.
resumeJobHandler
  :: forall m
   . (MonadArbiter m)
  => Text
  -> ArbiterServerConfig m
  -> Int64
  -> Handler NoContent
resumeJobHandler tableName config jobId =
  mutateJob tableName config jobId (\schemaName -> Ops.resumeJob schemaName tableName jobId) refuse
  where
    refuse job _
      | not (Job.suspended job) = "Job is not suspended"
      | isRollup job = "Cannot resume a rollup finalizer with active children"
      | otherwise = "Job could not be resumed (concurrent modification)"

-- | DLQ API handlers for a specific table.
dlqServer
  :: forall payload m
   . (MonadArbiter m, QueuePayload payload)
  => Text
  -> ArbiterServerConfig m
  -> DLQAPI payload (AsServerT Handler)
dlqServer table config =
  DLQAPI
    { listDLQ = listDLQHandler @payload table config
    , retryFromDLQ = retryFromDLQHandler @payload table config
    , deleteDLQ = deleteDLQHandler table config
    , deleteDLQBatch = deleteBatchHandler config (`Ops.deleteDLQJobsBatch` table)
    , retryDLQBatch = \(BatchRetryRequest dlqIds) ->
        retriedResponse config (\schemaName -> Ops.retryFromDLQBatch schemaName table dlqIds)
    , retryDLQMatching = \mParentId mJobId mGroupKey mKind mPayload mError mAll ->
        retryDLQMatchingHandler table config (dlqFilters mParentId mJobId mGroupKey mKind mPayload mError) (mAll == Just True)
    }

-- | List DLQ jobs with pagination and composable filters.
listDLQHandler
  :: forall (payload :: Type) m
   . (MonadArbiter m)
  => Text
  -> ArbiterServerConfig m
  -> Maybe PageLimit
  -> Maybe Int
  -> Maybe Int64
  -> Maybe Int64
  -> Maybe Text
  -> Maybe Text
  -> Maybe Text
  -> Maybe Text
  -> Maybe DLQSortColumn
  -> Maybe SortDir
  -> Handler (DLQResponse payload)
listDLQHandler tableName config mLimit mOffset mParentId mJobId mGroupKey mKind mPayload mError mSortBy mSortDir =
  readPage config mLimit mOffset page (Ops.countDLQFiltered schemaName tableName filters)
  where
    schemaName = serverSchema config
    page = Ops.listDLQFilteredOrdered schemaName tableName filters mSortBy mSortDir
    filters = dlqFilters mParentId mJobId mGroupKey mKind mPayload mError

-- | The DLQ filters from their query parameters.
dlqFilters :: Maybe Int64 -> Maybe Int64 -> Maybe Text -> Maybe Text -> Maybe Text -> Maybe Text -> [JobFilter payload]
dlqFilters mParentId mJobId mGroupKey mKind mPayload mError =
  catMaybes $
    listingFilters mParentId mGroupKey mKind mPayload
      <> [FilterJobId . Job.JobId <$> mJobId, FilterErrorText <$> nonBlank mError]

-- | Retry the DLQ jobs the filters match, or every one. 400 unless the request asks for
-- exactly one of the two.
retryDLQMatchingHandler
  :: (MonadArbiter m) => Text -> ArbiterServerConfig m -> [JobFilter payload] -> Bool -> Handler BatchRetryResponse
retryDLQMatchingHandler table config filters wholeDLQ = do
  when (null filters /= wholeDLQ) $ throwError (badRequest "Send at least one filter, or all=true with no filter")
  retriedResponse config $ \schemaName -> Ops.retryDLQFiltered schemaName table filters

-- | Run a DLQ retry and report how many trees it restored.
retriedResponse :: ArbiterServerConfig m -> (Text -> m Int64) -> Handler BatchRetryResponse
retriedResponse config retry = BatchRetryResponse <$> runDb config (retry (serverSchema config))

-- | Retry a DLQ job back into the main queue, with its payload replaced when the
-- request carries one. 409 when its parent is gone, or when its payload does not decode.
retryFromDLQHandler
  :: forall (payload :: Type) m
   . (MonadArbiter m, QueuePayload payload)
  => Text
  -> ArbiterServerConfig m
  -> Int64
  -> Maybe (PayloadEdit payload)
  -> Handler NoContent
retryFromDLQHandler tableName config dlqId edit =
  noContentOr . join =<< runRefusing config (withDbTransaction retried)
  where
    schemaName = serverSchema config
    retried =
      Ops.retryFromDLQWithPayload schemaName tableName dlqId (editPayload <$> edit)
        >>= traverse (typedOrRefuse @payload)
        >>= maybe missing (const (pure (Right ())))
    missing = refuse <$> Ops.dlqJobExists schemaName tableName dlqId
    refuse exists
      | exists = Left (conflict "Cannot retry: parent job no longer exists (not in queue or DLQ)")
      | otherwise = Left dlqJobNotFound

-- | Delete a job from DLQ permanently.
deleteDLQHandler
  :: forall m
   . (MonadArbiter m)
  => Text
  -> ArbiterServerConfig m
  -> Int64
  -> Handler NoContent
deleteDLQHandler tableName config dlqId =
  mutateOr404 config dlqJobNotFound $ \schemaName -> Ops.deleteDLQJob schemaName tableName dlqId

-- | Delete a batch of rows by primary key with this statement.
deleteBatchHandler
  :: ArbiterServerConfig m
  -> (Text -> [Int64] -> m Int64)
  -> BatchDeleteRequest
  -> Handler BatchDeleteResponse
deleteBatchHandler config deleteRows (BatchDeleteRequest rowIds) = do
  rowsDeleted <- runDb config $ deleteRows (serverSchema config) rowIds
  pure $ BatchDeleteResponse {deleted = rowsDeleted}

-- | Archive API handler for a specific table.
archiveServer
  :: forall payload m
   . (MonadArbiter m, QueuePayload payload)
  => Text
  -> ArbiterServerConfig m
  -> ArchiveAPI payload (AsServerT Handler)
archiveServer table config =
  ArchiveAPI
    { listArchive = listArchiveHandler @payload table config
    , reEnqueueArchive = reEnqueueArchiveHandler @payload table config
    , deleteArchive = deleteArchiveHandler table config
    , deleteArchiveBatch = deleteBatchHandler config (`Ops.deleteArchiveJobsBatch` table)
    }

-- | List archived jobs with pagination and composable filters.
listArchiveHandler
  :: forall (payload :: Type) m
   . (MonadArbiter m)
  => Text
  -> ArbiterServerConfig m
  -> Maybe PageLimit
  -> Maybe Int
  -> Maybe Int64
  -> Maybe Int64
  -> Maybe Text
  -> Maybe Text
  -> Maybe Text
  -> Maybe UTCTime
  -> Maybe UTCTime
  -> Maybe ArchiveSortColumn
  -> Maybe SortDir
  -> Handler (ArchiveResponse payload)
listArchiveHandler tableName config mLimit mOffset mParentId mJobId mGroupKey mKind mPayload mCompletedAfter mCompletedBefore mSortBy mSortDir = do
  traverse_ (refuseUnstorable "completed_after") mCompletedAfter
  traverse_ (refuseUnstorable "completed_before") mCompletedBefore
  readPage config mLimit mOffset page (Ops.countArchiveFiltered schemaName tableName filters)
  where
    schemaName = serverSchema config
    page = Ops.listArchiveFilteredOrdered schemaName tableName filters mSortBy mSortDir
    filters =
      catMaybes $
        listingFilters mParentId mGroupKey mKind mPayload
          <> [ FilterJobId . Job.JobId <$> mJobId
             , FilterCompletedAfter <$> mCompletedAfter
             , FilterCompletedBefore <$> mCompletedBefore
             ]

-- | Re-enqueue an archived job as a fresh job, with its payload replaced when the
-- request carries one. 404 if the archive row is gone, and 409 when its payload does not decode.
reEnqueueArchiveHandler
  :: forall (payload :: Type) m
   . (MonadArbiter m, QueuePayload payload)
  => Text
  -> ArbiterServerConfig m
  -> Int64
  -> Maybe (PayloadEdit payload)
  -> Handler (JobResponse (Job.JobRead payload))
reEnqueueArchiveHandler tableName config archiveId edit = do
  let schemaName = serverSchema config
      reEnqueue = Ops.reEnqueueFromArchiveWithPayload schemaName tableName archiveId (editPayload <$> edit)
  requeued <-
    either throwError pure =<< runRefusing config (withDbTransaction (reEnqueue >>= traverse (typedOrRefuse @payload)))
  maybe (throwError archivedJobNotFound) (pure . JobResponse) requeued

-- | Purge one archived job by its archive primary key.
deleteArchiveHandler
  :: forall m
   . (MonadArbiter m)
  => Text
  -> ArbiterServerConfig m
  -> Int64
  -> Handler NoContent
deleteArchiveHandler tableName config archiveId =
  mutateOr404 config archivedJobNotFound $ \schemaName -> Ops.deleteArchiveJob schemaName tableName archiveId

-- | Stats API handler for a specific table.
statsServer
  :: forall payload m
   . (MonadArbiter m, QueuePayload payload)
  => Text
  -> ArbiterServerConfig m
  -> StatsAPI (AsServerT Handler)
statsServer tableName config =
  StatsAPI
    { getStats = getStatsHandler tableName config (kindsFor payload)
    }

-- | Get queue statistics.
getStatsHandler
  :: forall m
   . (MonadArbiter m)
  => Text
  -> ArbiterServerConfig m
  -> [Text]
  -> Handler StatsResponse
getStatsHandler tableName config kinds =
  liftIO $ cachedForKey (statsCacheTtl config) (queueStatsCache config) tableName $ do
    let schemaName = serverSchema config

    queueStats <- runDb config $ Ops.getQueueStats schemaName tableName kinds
    now <- getCurrentTime

    pure $ StatsResponse {stats = queueStats, timestamp = now}

-- | Every queue's stats in one request, for the landing overview.
getAllStatsHandler
  :: forall m
   . (MonadArbiter m)
  => ArbiterServerConfig m
  -> [(Text, [Text])]
  -> Handler AllStatsResponse
getAllStatsHandler config queueKinds =
  cachedRead config (allQueueStatsCache config) (\overviews -> AllStatsResponse {queues = overviews}) $
    Ops.getAllQueueStats (serverSchema config) queueKinds

-- | Table API handlers for a specific table.
tableServer
  :: forall payload result m
   . (EncodeJobResult result, MonadArbiter m, QueuePayload payload)
  => Text
  -> ArbiterServerConfig m
  -> TableAPI payload result (AsServerT Handler)
tableServer table config =
  TableAPI
    { jobs = jobsServer @payload @result table config
    , claimJobs = claimJobsHandler @payload table config
    , dlq = dlqServer @payload table config
    , archive = archiveServer @payload table config
    , stats = statsServer @payload table config
    , listKinds = pure KindsResponse {kinds = kindsFor payload}
    , listGroups = listGroupsHandler table config
    , getDetails = orNotFound config queueRowNotFound (Ops.getQueue (serverSchema config) table)
    , pauseQueue = setQueuePausedHandler config table True
    , resumeQueue = setQueuePausedHandler config table False
    , setDLQRetention = setDLQRetentionHandler config table
    }

-- | A page of a queue's open groups, largest first.
listGroupsHandler
  :: forall m
   . (MonadArbiter m)
  => Text
  -> ArbiterServerConfig m
  -> Maybe PageLimit
  -> Maybe Int
  -> Maybe Text
  -> Handler GroupsResponse
listGroupsHandler tableName config mLimit mOffset mGroupKey =
  readPage config mLimit mOffset (Ops.listGroups schemaName tableName key) (Ops.countGroups schemaName tableName key)
  where
    schemaName = serverSchema config
    key = nonBlank mGroupKey

-- | Read one page and the total it pages through in one transaction.
readPage
  :: (MonadArbiter m)
  => ArbiterServerConfig m
  -> Maybe PageLimit
  -> Maybe Int
  -> (Int -> Int -> m [a])
  -> m Int64
  -> Handler (Page a)
readPage config mLimit mOffset page count = do
  let pagination@(limit, offset) = validatePagination mLimit mOffset
  (rows, total) <- runDb config . withDbTransaction $ (,) <$> page limit offset <*> count
  pure (toPage pagination total rows)

-- | Rows read at a limit and offset, and the total they page through.
toPage :: (Int, Int) -> Int64 -> [a] -> Page a
toPage (limit, offset) total rows =
  Page {pageItems = rows, pageTotal = fromIntegral total, pageOffset = offset, pageLimit = limit}

-- | Lease visible jobs to a consumer outside a worker pool. Each returned job
-- contains the claim sequence and claimant required for finalization.
claimJobsHandler
  :: forall payload m
   . (MonadArbiter m, QueuePayload payload)
  => Text
  -> ArbiterServerConfig m
  -> ClaimRequest
  -> Handler (ClaimResponse payload)
claimJobsHandler tableName config req = liftIO $ do
  let schemaName = serverSchema config
      wanted = clamp claimJobsRange (fromMaybe defaultClaimJobs (maxJobs req))
      leaseSecs = realToFrac (clamp leaseSecondsRange (fromMaybe defaultLeaseSeconds req.leaseSeconds))
  claimant <- UUID.nextRandom
  claimed <- runDb config $ do
    mQueue <- Ops.getQueue schemaName tableName
    if any Queues.paused mQueue
      then pure []
      else do
        Ops.Claimed {claimedJobs = jobs, rejectedRows, unseededKeys} <-
          Ops.claimJobsCached
            (Ops.mkJobStatements @payload schemaName tableName Ops.singleJobBatchSize Ops.noStagedCapacities leaseSecs claimant)
            wanted
        traverse_ deadLetter rejectedRows
        -- A seed can wait for another transaction while the lease of a claimed job runs.
        when (null jobs && not (null unseededKeys)) . void $
          reported ("Seed rate-limit buckets for " <> tableName) (Ops.seedUnseededKeys unseededKeys)
        pure jobs
  pure ClaimResponse {jobs = claimed}
  where
    deadLetter = reported ("Dead-letter undecodable job in " <> tableName) . Ops.deadLetterRejected
    reported :: Text -> m a -> m (Either SomeException a)
    reported = tryReportedOn (serverLogConfig config) Error (deadLetterGates config)

-- | Complete a job that the caller holds. Store an optional result in the
-- parent rollup or archive entry, as worker @ackWith@ does.
ackClaimedJobHandler
  :: forall result m
   . (EncodeJobResult result, MonadArbiter m)
  => Text
  -> ArbiterServerConfig m
  -> Int64
  -> AckRequest result
  -> Handler NoContent
ackClaimedJobHandler tableName config jobId req =
  withHeldJob tableName config jobId (arLease req) $ \schemaName job ->
    landed NoContent <$> Ops.ackJobStoring schemaName tableName job (arResult req >>= encodeJobResult)

-- | Restore the attempt used by a claim. The job becomes available when its
-- lease expires, or after the delay in the request.
releaseClaimedJobHandler
  :: forall m
   . (MonadArbiter m)
  => Text
  -> ArbiterServerConfig m
  -> Int64
  -> ReleaseRequest
  -> Handler NoContent
releaseClaimedJobHandler tableName config jobId req =
  withHeldJob tableName config jobId (rrLease req) $ \schemaName job ->
    landed NoContent <$> Ops.releaseJob schemaName tableName delay job
  where
    delay = realToFrac . clamp retryAfterSecondsRange <$> rrRetryAfter req

-- | Record a held job's failure. Retry it, or move it to the DLQ when it is permanent
-- or out of attempts.
failClaimedJobHandler
  :: forall m
   . (MonadArbiter m)
  => Text
  -> ArbiterServerConfig m
  -> Int64
  -> FailRequest
  -> Handler FailResponse
failClaimedJobHandler tableName config jobId req =
  withHeldJob tableName config jobId (frLease req) settle
  where
    settle schemaName job
      | Job.suspended job = pure Nothing
      | not (frRetryable req) || Job.attempts job >= Job.jobMaxAttempts job =
          landed JobDeadLettered
            <$> Ops.moveToDLQFields
              Ops.TakeLocks
              MoveIfHeld
              schemaName
              tableName
              (frError req)
              Ops.DLQMoveTarget
                { Ops.moveJobId = Job.unJobId (Job.primaryKey job)
                , Ops.moveClaimSeq = Job.claimSeq job
                , Ops.moveParentId = Job.unJobId <$> Job.parentId job
                }
      | otherwise = do
          delay <- case frRetryAfter req of
            Just seconds -> pure (realToFrac (clamp retryAfterSecondsRange seconds))
            Nothing -> liftIO (Job.jobRetryDelay job)
          let seconds = ceiling delay
          landed (JobRetried seconds)
            <$> Ops.updateJobForRetry schemaName tableName (fromIntegral seconds) (frError req) job

-- | Set a held HTTP lease to end the requested time from now.
extendClaimedJobHandler
  :: forall m
   . (MonadArbiter m)
  => Text
  -> ArbiterServerConfig m
  -> Int64
  -> ExtendRequest
  -> Handler ExtendResponse
extendClaimedJobHandler tableName config jobId req =
  withHeldJob tableName config jobId (erLease req) $ \schemaName job ->
    landed (ExtendResponse granted) <$> Ops.setVisibilityTimeout schemaName tableName (realToFrac granted) job
  where
    granted = clamp leaseSecondsRange (erSeconds req)

-- | The reply to a write that touched a row.
landed :: reply -> Int64 -> Maybe reply
landed reply rowsAffected = reply <$ guard (rowsAffected > 0)

-- | Finalize the job identified by a lease. Refuse a lease that the caller no
-- longer holds or a lease held by a registered worker. Each statement checks the claim
-- sequence and writes no change after a lease is lost. 'Nothing' from @finalize@ means
-- that it wrote no row.
withHeldJob
  :: forall (payload :: Type) reply m
   . (MonadArbiter m)
  => Text
  -> ArbiterServerConfig m
  -> Int64
  -> JobLease
  -> (Text -> Job.JobRead (Job.Stored payload) -> m (Maybe reply))
  -> Handler reply
withHeldJob tableName config jobId lease finalize =
  either throwError pure
    =<< runDb config (Ops.getJobById @_ @payload schemaName tableName jobId >>= maybe (pure notFound) finalizeHeld)
  where
    schemaName = serverSchema config
    notFound = Left jobNotFound
    refuse body = Left (conflict body)
    held job = Job.claimedBy job == Just (jlClaimedBy lease) && Job.claimSeq job == jlClaimSeq lease
    finalizeHeld job
      | not (held job) = pure (refuse "Job is not held by this lease")
      | otherwise = do
          pooled <- Ops.workerRegistered schemaName (jlClaimedBy lease)
          if pooled
            then pure (refuse "Job is held by a registered worker")
            else decide job <$> finalize schemaName (coerce job)
    decide job = maybe (Left (lost job)) Right
    lost job
      | Job.suspended job = conflict "Job is suspended"
      | otherwise = conflict "Lease no longer held"

-- | Maintenance API handler.
maintenanceServer
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => ArbiterServerConfig m
  -> MaintenanceAPI (AsServerT Handler)
maintenanceServer config = MaintenanceAPI {runMaintenance = maintenanceHandler config}

-- | Run one maintenance pass. A worker pool's reaper does the same work. Operations
-- exclude each other across callers. An operation another caller is running is
-- skipped and absent from the response.
maintenanceHandler
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => ArbiterServerConfig m
  -> Handler MaintenanceResponse
maintenanceHandler config = liftIO $ do
  touched <- newIORef Map.empty
  let report operation rows = liftIO $ modifyIORef' touched (Map.insertWith (+) (maintenanceOpName operation) rows)
  failed <-
    runDb config $
      runMaintenancePass (serverLogConfig config) (withMaintenanceReport report (serverMaintenance config))
  ops <- readIORef touched
  pure MaintenanceResponse {maintenanceOps = ops, maintenanceFailed = map maintenanceOpName failed}

-- | Queues API handler.
queuesServer
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => ArbiterServerConfig m
  -> QueuesAPI (AsServerT Handler)
queuesServer config =
  QueuesAPI
    { listQueues = pure $ QueuesResponse {queues = registryTableNames (RegistryOf m)}
    , getAllStats = getAllStatsHandler config (registryQueueKinds (RegistryOf m))
    }

-- | Set a queue's DLQ retention. 400 for a retention that is not positive.
setDLQRetentionHandler
  :: forall m
   . (MonadArbiter m)
  => ArbiterServerConfig m
  -> Text
  -> DLQRetentionRequest
  -> Handler NoContent
setDLQRetentionHandler config queue (DLQRetentionRequest retention) = do
  when (any (<= 0) retention) $ throwError (badRequest "dlqRetentionSeconds must be positive")
  traverse_ (refuseLongAge "dlqRetentionSeconds") retention
  NoContent <$ runDb config (Ops.setQueueDLQRetention (serverSchema config) queue (realToFrac <$> retention))

-- | Flip the @paused@ flag for a queue, creating its @arbiter_queues@ row when missing.
setQueuePausedHandler
  :: forall m
   . (MonadArbiter m)
  => ArbiterServerConfig m
  -> Text
  -> Bool
  -> Handler NoContent
setQueuePausedHandler config queue pauseFlag =
  -- The landing overview shows each queue's paused flag.
  invalidating (queueStatsCache config) . invalidating (allQueueStatsCache config) $
    NoContent <$ runDb config (Ops.setQueuePaused (serverSchema config) queue pauseFlag)

-- | Serve the SSE stream as a raw WAI application. Each client registers on the
-- backend's shared listener for the response's lifetime and gets a @connected@
-- event once its channel is subscribed. If 'enableSSE' is false or the backend
-- has no listener, send one @disabled@ event and close the stream.
eventsServer
  :: forall m
   . (MonadArbiter m)
  => ArbiterServerConfig m
  -> Tagged Handler Application
eventsServer config = Tagged $ \_req sendResponse -> do
  mListener <- if enableSSE config then runDb config getListener else pure Nothing
  case mListener of
    Nothing -> sendResponse $ responseStream status200 sseHeaders $ \write flush -> do
      write "data: {\"event\":\"disabled\"}\n\n"
      flush
    Just listener -> do
      events <- newTChanIO
      let deliver = atomically . writeTChan events . notificationData
      -- The registration wraps the whole response. The hub is released when the
      -- streaming body never runs.
      let channel = eventStreamingChannel (serverSchema config)
      withChannels listener (toHubLog (serverLogConfig config)) [(channel, deliver)] $ \ready ->
        sendResponse $ responseStream status200 sseHeaders $ \write flush ->
          -- A failed write (client gone) ends the stream. The keepalive comment
          -- every 15s is how a gone client is noticed.
          handleAny (const (pure ())) $ do
            let keepalive = write ": keepalive\n\n" >> flush
                event payload = write ("data: " <> Builder.byteString payload <> "\n\n") >> flush
                awaitReady = timeout sseKeepaliveMicros (atomically (ready >>= check)) >>= maybe (keepalive >> awaitReady) pure
                pump = forever (timeout sseKeepaliveMicros (atomically (readTChan events)) >>= maybe keepalive event)
            -- The connected event says the channel is subscribed.
            awaitReady
            event "{\"event\":\"connected\",\"message\":\"Stream connected\"}"
            pump
  where
    sseHeaders =
      [ (hContentType, "text/event-stream")
      , (hCacheControl, "no-cache")
      , ("Connection", "keep-alive")
      , ("X-Accel-Buffering", "no")
      ]

-- | Idle gap before an SSE client gets a keepalive comment.
sseKeepaliveMicros :: Int
sseKeepaliveMicros = 15_000_000

-- | The schema's event-streaming channel as the hub names it.
eventStreamingChannel :: Text -> ByteString
eventStreamingChannel = encodeUtf8 . Schema.eventStreamingChannel

-- | Cron API handlers.
cronServer
  :: forall m
   . (MonadArbiter m)
  => ArbiterServerConfig m
  -> CronAPI (AsServerT Handler)
cronServer config =
  CronAPI
    { listSchedules = listCronSchedulesHandler config
    , updateSchedule = updateCronScheduleHandler config
    , runSchedule = runCronScheduleHandler config
    }

-- | List cron schedules, optionally scoped to a queue.
listCronSchedulesHandler
  :: forall m
   . (MonadArbiter m)
  => ArbiterServerConfig m
  -> Maybe Text
  -> Handler CronSchedulesResponse
listCronSchedulesHandler config mQueue = do
  let schemaName = serverSchema config
  rows <- runDb config $ Ops.listCronSchedules schemaName mQueue
  now <- liftIO getCurrentTime
  pure $ CronSchedulesResponse {schedules = map (cronScheduleView now) rows}

-- | A schedule row with the next tick it fires at. A disabled schedule has none.
cronScheduleView :: UTCTime -> CronScheduleRow -> CronScheduleView
cronScheduleView now row@CS.CronScheduleRow {CS.enabled = isEnabled} =
  CronScheduleView
    { schedule = row
    , nextRunAt = do
        guard isEnabled
        nextRunFromExpression (CS.effectiveTimezone row) (CS.effectiveExpression row) now
    }

-- | Update a cron schedule.
updateCronScheduleHandler
  :: forall m
   . (MonadArbiter m)
  => ArbiterServerConfig m
  -> Text
  -> CronScheduleUpdate
  -> Handler CronScheduleView
updateCronScheduleHandler config name update = do
  let schemaName = serverSchema config
  result <- runDb config $ withDbTransaction $ do
    outcome <- updateCronScheduleChecked name update
    traverse (const (Ops.getCronScheduleByName schemaName name)) outcome

  case result of
    Left err -> throwError (badRequest (LBS.fromStrict (encodeUtf8 err)))
    Right Nothing -> throwError cronScheduleNotFound
    Right (Just row) -> flip cronScheduleView row <$> liftIO getCurrentTime

-- | Request an out-of-band run of a cron schedule. A disabled schedule is
-- refused. A schedule with a run already pending is refused.
runCronScheduleHandler
  :: forall m
   . (MonadArbiter m)
  => ArbiterServerConfig m
  -> Text
  -> Handler NoContent
runCronScheduleHandler config name = do
  let schemaName = serverSchema config
  outcome <- runDb config $ Ops.requestCronRun schemaName name
  case outcome of
    Ops.RunReqNotFound -> throwError cronScheduleNotFound
    Ops.RunReqDisabled -> throwError (conflict "Cron schedule is disabled")
    Ops.RunReqPending -> throwError (conflict "Cron schedule already has a run pending")
    Ops.RunReqStamped -> pure NoContent

-- | Workers API handlers.
workersServer
  :: forall m
   . (MonadArbiter m)
  => ArbiterServerConfig m
  -> WorkersAPI (AsServerT Handler)
workersServer config =
  WorkersAPI
    { listWorkers = listWorkersHandler config
    , pauseWorker = setWorkerPausedHandler config True
    , resumeWorker = setWorkerPausedHandler config False
    }

-- | List workers, optionally scoped to a queue and/or to recent heartbeats.
listWorkersHandler
  :: forall m
   . (MonadArbiter m)
  => ArbiterServerConfig m
  -> Maybe Text
  -> Maybe Double
  -> Handler WorkersResponse
listWorkersHandler config mQueue mLiveSecs = do
  let schemaName = serverSchema config
  traverse_ (refuseLongAge "live") mLiveSecs
  rows <- runDb config $ Ops.listWorkers schemaName mQueue (realToFrac <$> mLiveSecs)
  pure $ WorkersResponse {workers = rows}

-- | Set a worker's @paused@ flag. The worker reconciles its local state on
-- the next heartbeat.
setWorkerPausedHandler
  :: forall m
   . (MonadArbiter m)
  => ArbiterServerConfig m
  -> Bool
  -> UUID
  -> Handler NoContent
setWorkerPausedHandler config pauseFlag workerId =
  mutateOr404 config workerNotFound $ \schemaName -> Ops.setWorkerPaused schemaName workerId pauseFlag

-- | Rate-limit management/observability handlers.
rateLimitsServer
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => ArbiterServerConfig m
  -> RateLimitsAPI (AsServerT Handler)
rateLimitsServer config =
  RateLimitsAPI
    { listRateLimits = listRateLimitsHandler config
    , listRateLimitBuckets = listRateLimitBucketsHandler config
    , updateRateLimitPolicy = updateRateLimitPolicyHandler config
    , resetRateLimitBuckets = resetRateLimitBucketsHandler config
    , addRateLimitTokens = addRateLimitTokensHandler config
    , pruneRateLimitBuckets = pruneRateLimitBucketsHandler config
    }

-- | Liveness and readiness handlers.
healthServer
  :: forall m
   . (MonadArbiter m)
  => ArbiterServerConfig m
  -> HealthAPI (AsServerT Handler)
healthServer config =
  HealthAPI
    { getHealth = healthHandler config
    , getLiveness = pure LivenessResponse {alive = True}
    }

-- | Readiness for probes and the dashboard. An unreachable database is a 503.
-- Both answers carry the same body.
healthHandler
  :: forall m
   . (MonadArbiter m)
  => ArbiterServerConfig m
  -> Handler HealthResponse
healthHandler config = do
  report <- liftIO (probeHealth config)
  case status report of
    Ok -> pure report
    Down ->
      throwError
        err503
          { errBody = encode report
          , errHeaders = [(hContentType, "application/json;charset=utf-8")]
          }

-- | Timed database health probe. Cancellation propagates.
probeHealth
  :: forall m
   . (MonadArbiter m)
  => ArbiterServerConfig m
  -> IO HealthResponse
probeHealth config = cachedFor healthCacheTtl (healthCache config) $ do
  let schemaName = serverSchema config
  started <- getCurrentTime
  probed <- tryAny (timeout healthProbeMicros (runDb config Health.getPgDbHealth))
  finished <- getCurrentTime
  let elapsedMs = realToFrac (diffUTCTime finished started) * millisPerSecond
      reached = fromRight Nothing probed
  pure
    HealthResponse
      { status = maybe Down (const Ok) reached
      , schemaName = schemaName
      , checkedAt = finished
      , dbLatencyMs = elapsedMs <$ reached
      , db = join reached
      }

-- | Poll-collapsing TTL for the readiness probe.
healthCacheTtl :: NominalDiffTime
healthCacheTtl = 2

-- | Probe time limit. A pool with no available connection reports @down@ when it
-- lapses. A connect blocked in the driver is not interruptible. The connection
-- string needs its own @connect_timeout@.
healthProbeMicros :: Int
healthProbeMicros = 5_000_000

-- | Milliseconds in one second.
millisPerSecond :: Double
millisPerSecond = 1000

-- | Stats are read live by default.
defaultStatsCacheTtl :: NominalDiffTime
defaultStatsCacheTtl = 0

-- | Keyed TTL cache. 'createArbiterServer' creates each cell.
data CacheCell a = CacheCell
  { cacheEntries :: TVar (Word, Map.Map Text (UTCTime, a))
  , cacheFilling :: TVar (Set.Set Text)
  }

newCacheCell :: IO (CacheCell a)
newCacheCell = CacheCell <$> newTVarIO (0, Map.empty) <*> newTVarIO Set.empty

-- | Serve the sole entry of a single-key cell.
cachedFor :: NominalDiffTime -> CacheCell a -> IO a -> IO a
cachedFor ttl cell = cachedForKey ttl cell ""

-- | Serve one key. Concurrent misses on a key collapse onto one @produce@. Its
-- write is skipped when 'invalidate' bumped the epoch meanwhile.
cachedForKey :: NominalDiffTime -> CacheCell a -> Text -> IO a -> IO a
cachedForKey ttl cell key produce
  | ttl <= 0 = produce
  | otherwise = fresh >>= maybe fill pure
  where
    fresh = do
      now <- getCurrentTime
      (_, entries) <- readTVarIO (cacheEntries cell)
      pure $ do
        (storedAt, value) <- Map.lookup key entries
        guard (diffUTCTime now storedAt < ttl)
        pure value
    fill = bracket_ acquire release (fresh >>= maybe store pure)
    acquire = atomically $ do
      inflight <- readTVar (cacheFilling cell)
      check (Set.notMember key inflight)
      modifyTVar' (cacheFilling cell) (Set.insert key)
    release = atomically $ modifyTVar' (cacheFilling cell) (Set.delete key)
    store = do
      (epoch, _) <- readTVarIO (cacheEntries cell)
      value <- produce
      now <- getCurrentTime
      atomically $ modifyTVar' (cacheEntries cell) $ \(current, cached) ->
        if current == epoch then (current, Map.insert key (now, value) cached) else (current, cached)
      pure value

-- | Increment a cache cell's epoch and clear its entries after an operator mutation.
invalidate :: CacheCell a -> Handler ()
invalidate cell = liftIO $ atomically $ modifyTVar' (cacheEntries cell) $ \(epoch, _) -> (epoch + 1, Map.empty)

-- | Run an operator mutation, then 'invalidate' the cache it makes stale.
invalidating :: CacheCell a -> Handler b -> Handler b
invalidating cell mutation = mutation <* invalidate cell

-- | Run a read through a stats-TTL cache cell and wrap its result.
cachedRead :: ArbiterServerConfig m -> CacheCell a -> (b -> a) -> m b -> Handler a
cachedRead config cell wrap action = liftIO $ cachedFor (statsCacheTtl config) cell (wrap <$> runDb config action)

-- | List policies with bucket stats and currently-throttled job counts.
listRateLimitsHandler
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => ArbiterServerConfig m
  -> Handler RateLimitPoliciesResponse
listRateLimitsHandler config =
  cachedRead
    config
    (rateLimitPoliciesCache config)
    (\views -> RateLimitPoliciesResponse {policies = views})
    Admin.listRateLimitPolicies

-- | List a prefix's buckets with fill levels, paginated.
listRateLimitBucketsHandler
  :: forall m
   . (MonadArbiter m)
  => ArbiterServerConfig m
  -> Text
  -> Maybe KeyPageLimit
  -> Maybe Int
  -> Handler RateLimitBucketsResponse
listRateLimitBucketsHandler config prefix =
  keyPage config rateLimitPolicyNotFound $ \limit offset ->
    onRateLimitPolicy prefix (Admin.listRateLimitBuckets prefix limit offset)

-- | Read one page of keys at a limit and offset. 'Nothing' throws the given error.
keyPage
  :: ArbiterServerConfig m
  -> ServerError
  -> (Int -> Int -> m (Maybe [a]))
  -> Maybe KeyPageLimit
  -> Maybe Int
  -> Handler (Items a)
keyPage config notFound page mLimit mOffset =
  let (limit, offset) = validatePagination mLimit mOffset
   in (\rows -> Items {items = rows}) <$> orNotFound config notFound (page limit offset)

-- | Run an action. 'Nothing' throws the given error.
orNotFound
  :: ArbiterServerConfig m
  -> ServerError
  -> m (Maybe a)
  -> Handler a
orNotFound config notFound action =
  runDb config action >>= maybe (throwError notFound) pure

-- | Set or clear a policy's override params, then return the updated view.
updateRateLimitPolicyHandler
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => ArbiterServerConfig m
  -> Text
  -> RateLimitPolicyUpdate
  -> Handler RateLimitPolicyView
updateRateLimitPolicyHandler config prefix upd@(RateLimitPolicyUpdate mMax mRefill mInterval) = do
  let invalid
        | any (< 0) (join mMax) = Just "override max tokens must be >= 0"
        | any (< 0) (join mRefill) = Just "override refill amount must be >= 0"
        | any (<= 0) (join mInterval) = Just "override interval must be > 0"
        | any (any isInfinite . join) [mMax, mRefill, mInterval] = Just "an override must be finite"
        | otherwise = Nothing
  traverse_ (throwError . badRequest) invalid
  -- An all-absent patch reads the view without rewriting the row.
  let update = when (any isJust [mMax, mRefill, mInterval]) (void (Admin.updateRateLimitPolicyOverrides prefix upd))
  invalidating (rateLimitPoliciesCache config) $
    orNotFound config rateLimitPolicyNotFound (update >> Admin.getRateLimitPolicy prefix)

-- | Refill every bucket for a prefix to full. Returns the number reset. 404s an unknown prefix.
resetRateLimitBucketsHandler
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => ArbiterServerConfig m
  -> Text
  -> Handler RateLimitResetResponse
resetRateLimitBucketsHandler config prefix =
  invalidating (rateLimitPoliciesCache config) $
    RateLimitResetResponse
      <$> orNotFound config rateLimitPolicyNotFound (onRateLimitPolicy prefix (Admin.resetRateLimitBucketsByPrefix prefix))

-- | Run an action for a rate-limit policy. 'Nothing' for an unknown prefix.
onRateLimitPolicy :: (MonadArbiter m) => Text -> m a -> m (Maybe a)
onRateLimitPolicy prefix action =
  Admin.rateLimitPolicyExists prefix >>= \exists -> if exists then Just <$> action else pure Nothing

-- | Add tokens to one bucket, named by its full key as the bucket listing shows it,
-- and wake the key's throttled jobs. 404s an unknown prefix. 400s a key outside it.
addRateLimitTokensHandler
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => ArbiterServerConfig m
  -> Text
  -> Text
  -> AddTokensRequest
  -> Handler AddTokensResponse
addRateLimitTokensHandler config prefix key request = do
  when (addedTokens request <= 0) $ throwError (badRequest "tokens must be > 0")
  suffix <-
    maybe
      (throwError (badRequest "The bucket key does not start with the policy prefix"))
      pure
      (T.stripPrefix (prefix <> ":") key)
  let grant = HL.addRateLimitTokens RateLimitKey {rlkPrefix = prefix, rlkSuffix = suffix} (addedTokens request)
  invalidating (rateLimitPoliciesCache config) $
    AddTokensResponse <$> orNotFound config rateLimitPolicyNotFound (onRateLimitPolicy prefix grant)

-- | Delete full buckets idle for @idle@ seconds, the maintenance idle age by default.
pruneRateLimitBucketsHandler
  :: forall m
   . (MonadArbiter m)
  => ArbiterServerConfig m
  -> Maybe Double
  -> Handler PruneResponse
pruneRateLimitBucketsHandler config mIdle = do
  let idle = maybe (maintenanceBucketIdle (serverMaintenance config)) realToFrac mIdle
  when (idle < 0) $ throwError (badRequest "idle must be >= 0")
  traverse_ (refuseLongAge "idle") mIdle
  invalidating (rateLimitPoliciesCache config) $
    PruneResponse <$> runDb config (Admin.pruneRateLimitBuckets idle)

-- | Concurrency management/observability handlers.
concurrencyServer
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => ArbiterServerConfig m
  -> ConcurrencyAPI (AsServerT Handler)
concurrencyServer config =
  ConcurrencyAPI
    { listConcurrency = listConcurrencyHandler config
    , listConcurrencyKeys = listConcurrencyKeysHandler config
    , updateConcurrencyPolicy = updateConcurrencyPolicyHandler config
    , reconcileConcurrency = reconcileConcurrencyHandler config
    , pruneConcurrencyKeys = pruneConcurrencyKeysHandler config
    }

-- | List concurrency policies with their default/override limit and live key/in-flight stats.
listConcurrencyHandler
  :: forall m
   . (MonadArbiter m)
  => ArbiterServerConfig m
  -> Handler ConcurrencyPoliciesResponse
listConcurrencyHandler config =
  cachedRead
    config
    (concurrencyPoliciesCache config)
    (\views -> ConcurrencyPoliciesResponse {policies = views})
    Admin.listConcurrencyPolicies

-- | List a prefix's keys with in-flight fill levels, paginated.
listConcurrencyKeysHandler
  :: forall m
   . (MonadArbiter m)
  => ArbiterServerConfig m
  -> Text
  -> Maybe KeyPageLimit
  -> Maybe Int
  -> Handler ConcurrencyKeysResponse
listConcurrencyKeysHandler config prefix =
  keyPage config concurrencyPolicyNotFound $ \limit offset -> do
    known <- Admin.concurrencyPolicyExists prefix
    if known then Just <$> Admin.listConcurrencyKeys prefix limit offset else pure Nothing

-- | Set or clear a concurrency policy's override limit, then return the updated view.
updateConcurrencyPolicyHandler
  :: forall m
   . (MonadArbiter m)
  => ArbiterServerConfig m
  -> Text
  -> ConcurrencyPolicyUpdate
  -> Handler ConcurrencyPolicyView
updateConcurrencyPolicyHandler config prefix upd@(ConcurrencyPolicyUpdate mLimit) = do
  when (any (< 0) (join mLimit)) $ throwError (badRequest "override limit must be >= 0")
  -- An absent overrideLimit reads the view without rewriting the row.
  let action = when (isJust mLimit) (void (Admin.updateConcurrencyPolicyOverrides prefix upd)) >> Admin.getConcurrencyPolicy prefix
  invalidating (concurrencyPoliciesCache config) $
    orNotFound config concurrencyPolicyNotFound action

-- | Recompute every key's in-flight count from live jobs. Returns rows repaired.
reconcileConcurrencyHandler
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => ArbiterServerConfig m
  -> Handler ConcurrencyReconcileResponse
reconcileConcurrencyHandler config =
  invalidating (concurrencyPoliciesCache config) $
    ConcurrencyReconcileResponse <$> runDb config Admin.reconcileConcurrencyCounts

-- | Delete drained concurrency keys with no live job. Returns rows deleted.
pruneConcurrencyKeysHandler
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => ArbiterServerConfig m
  -> Handler PruneResponse
pruneConcurrencyKeysHandler config =
  invalidating (concurrencyPoliciesCache config) $
    PruneResponse <$> runDb config Admin.pruneConcurrencyKeys

-- | Server for the shared top-level routes.
sharedServer
  :: forall m
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => ArbiterServerConfig m
  -> ServerT SharedAPI Handler
sharedServer config =
  queuesServer config
    :<|> maintenanceServer config
    :<|> eventsServer config
    :<|> cronServer config
    :<|> workersServer config
    :<|> rateLimitsServer config
    :<|> concurrencyServer config
    :<|> healthServer config

-- | Builds a registry's per-queue server implementations. @registry@ is the whole
-- registry. @reg@ has the queues still to build. Each result type needs @FromJSON@ and an
-- 'EncodeJobResult' instance. Each payload type needs 'QueuePayload'.
class BuildServer registry (reg :: [QueueSpec]) where
  -- | The server for the queues in @reg@, then the shared routes.
  buildServer :: (HasRegistry m registry) => ArbiterServerConfig m -> ServerT (RegistryToAPI reg) Handler

-- The empty registry builds the shared top-level routes alone.
instance
  (RegistryTables registry)
  => BuildServer registry '[]
  where
  buildServer = sharedServer

-- One table builds its endpoints, then the rest of the registry.
instance
  ( BuildServer registry rest
  , EncodeJobResult (SpecResult spec)
  , KnownSymbol (SpecName spec)
  , QueuePayload (SpecPayload spec)
  )
  => BuildServer registry (spec ': rest)
  where
  buildServer config =
    let tableName = T.pack $ symbolVal (Proxy @(SpecName spec))
     in tableServer @(SpecPayload spec) @(SpecResult spec) tableName config
          :<|> buildServer @registry @rest config

-- | A backend @m@ that serves the full API for @registry@.
type ServesRegistry registry m =
  (BuildServer registry (RegistryQueues registry), HasRegistry m registry, HasServer (ArbiterAPI registry) '[])

-- | Complete Arbiter server at @\/api\/...@.
arbiterServer
  :: forall registry m
   . (BuildServer registry (RegistryQueues registry), HasRegistry m registry)
  => ArbiterServerConfig m
  -> ServerT (ArbiterAPI registry) Handler
arbiterServer = buildServer @registry @(RegistryQueues registry)

-- | Hoisted server for integration into a route tree using a custom monad.
arbiterServerHoisted
  :: forall registry m n
   . (ServesRegistry registry m)
  => (forall x. Handler x -> n x)
  -> ArbiterServerConfig m
  -> ServerT (ArbiterAPI registry) n
arbiterServerHoisted natTrans config =
  hoistServer (Proxy @(ArbiterAPI registry)) natTrans (arbiterServer config)

-- | Convert to WAI Application.
arbiterApp
  :: forall registry m
   . (ServesRegistry registry m)
  => ArbiterServerConfig m
  -> Application
arbiterApp config =
  serve (Proxy @(ArbiterAPI registry)) (arbiterServer config)

-- | Run the API server on a port. Prints a start line to stdout.
runArbiterAPI
  :: forall registry m
   . (ServesRegistry registry m)
  => Port
  -> ArbiterServerConfig m
  -> IO ()
runArbiterAPI port config = do
  putStrLn $ "Starting Arbiter API server on port " <> show port
  let settings = setPort port defaultSettings
  runSettings settings (arbiterApp config)

-- | The filters every listing takes: parent, group, kind and payload search.
listingFilters :: Maybe Int64 -> Maybe Text -> Maybe Text -> Maybe Text -> [Maybe (JobFilter payload)]
listingFilters mParentId mGroupKey mKind mPayload =
  [ FilterParentId . Job.JobId <$> mParentId
  , FilterGroupKey <$> mGroupKey
  , FilterKind <$> nonBlank mKind
  , FilterPayloadText <$> nonBlank mPayload
  ]

-- | Remove an empty search parameter.
nonBlank :: Maybe Text -> Maybe Text
nonBlank = mfilter (not . T.null . T.strip)

-- | Clamp the limit to 'pageLimitRange' with its default, and keep the offset non-negative.
validatePagination :: forall def. (KnownNat def) => Maybe (PageSize def) -> Maybe Int -> (Int, Int)
validatePagination mLimit mOffset =
  (clamp pageLimitRange (maybe (pageSizeDefault (Proxy @def)) unPageSize mLimit), max 0 (fromMaybe 0 mOffset))
