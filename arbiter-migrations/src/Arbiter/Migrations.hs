{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE RequiredTypeArguments #-}

-- | Versioned, tracked migrations for job queue schemas, run once in order.
-- History lives in a @schema_migrations@ table inside the target schema.
-- Each run also seeds the admission policies and cron schedules, and reconciles the
-- rate-limit durability and optional triggers in 'MigrationConfig'.
module Arbiter.Migrations
  ( -- * Configuration
    MigrationConfig
      ( enableNotifications
      , enableEventStreaming
      , rateLimitDurability
      , migrationLockTimeout
      , ddlLockTimeout
      , pruneCron
      , retiredQueues
      )
  , defaultMigrationConfig

    -- * Tracked migrations
  , runMigrationsForRegistry
  , runMigrationsForRegistryOrThrow
  , MigrationResult (..)
  , MigrationFailed (..)
  , runMigrationsTrackedForTables
  , jobQueueMigrationsForTable
  , schemaLevelMigrations
  , MigrationScript (scriptName, scriptSql)
  , RegistrySeeds (..)
  , noRegistrySeeds
  , TableAdmission (..)
  , allTableAdmission

    -- * Dropping queues
  , dropQueue
  , forceDropQueue
  , orphanedQueues

    -- * Validation
  , validateRegistryNames
  , maxQueueNameBytes
  , conflictingPolicyPrefixes

    -- * Re-exports
  , QueueSpec (..)
  , Queue
  , Durability (..)
  , RateLimitPolicy (..)
  , ConcurrencyPolicy (..)
  , SchemaName
  , TableName
  ) where

import Arbiter.Core.Concurrency.Schema
  ( addConcurrencyColumnsSQL
  , concurrencyTriggerBase
  , concurrencyTriggerFunctionsVersion
  , createConcurrencyIndexSQL
  , createConcurrencyPoliciesTableSQL
  , createConcurrencyTableSQL
  , createConcurrencyTriggerFunctionsSQL
  , createConcurrencyTriggersSQL
  , upsertConcurrencyPolicyRowSQL
  )
import Arbiter.Core.Concurrency.Spec (ConcurrencyPolicy (..))
import Arbiter.Core.Cron (CronDeclaration (..))
import Arbiter.Core.CronSchedule
  ( addLastManualRunColumnSQL
  , addQueueNameColumnSQL
  , addRunRequestedColumnSQL
  , addTimezoneColumnSQL
  , createCronSchedulesTableSQL
  , cronSchedulesTable
  , reconcileCronSchedulesSQL
  )
import Arbiter.Core.DedupWindows (arbiterDedupWindowsTable, createDedupWindowsTableSQL)
import Arbiter.Core.Enum (showText)
import Arbiter.Core.Exceptions (displayEx)
import Arbiter.Core.Gates (addGateMetadataColumnSQL, createGatesTableSQL)
import Arbiter.Core.Job.Schema
  ( SchemaName
  , TableName
  , addArchiveForColumnSQL
  , addBackoffColumnSQL
  , addCancelRequestedAtColumnSQL
  , addClaimSeqColumnSQL
  , addClaimedByColumnSQL
  , addKindColumnSQL
  , addTraceContextColumnSQL
  , cancelNotifyChannel
  , createDedupKeyIndexSQL
  , createEventStreamingFunctionSQL
  , createEventStreamingTriggersSQL
  , createJobQueueArchiveTableSQL
  , createJobQueueDLQTableSQL
  , createJobQueueTableSQL
  , createNotifyFunctionSQL
  , createNotifyTriggerSQL
  , createResultsTableSQL
  , createSchemaSQL
  , dlqSuffix
  , dropEventStreamingFunctionSQL
  , eventStreamingAdoptedObjectComment
  , eventStreamingDLQTriggerName
  , eventStreamingFunctionName
  , eventStreamingObjectCommentPrefix
  , eventStreamingObjectVersion
  , eventStreamingTriggerName
  , jobQueueArchiveTable
  , jobQueueDLQTable
  , jobQueueTable
  , legacyEventStreamingTriggers
  , migrateUngroupedDueRankingSQL
  , migrateUngroupedReadySplitIndexesSQL
  , notifyAdoptedObjectComment
  , notifyFunctionName
  , notifyObjectCommentPrefix
  , notifyObjectVersion
  , notifyTriggerName
  , pauseNotifyChannel
  , qualifiedName
  , queueIndexSQL
  , queueTableNames
  , setMaxAttemptsDefaultSQL
  , triggerFunctionsCommentPrefix
  )
import Arbiter.Core.Job.Schema.Groups
  ( addGroupsReadyRankColumnsSQL
  , createGroupsEmptiedIndexSQL
  , createGroupsTableSQL
  , createGroupsTriggerFunctionsSQL
  , createGroupsTriggersSQL
  , createJobQueueGroupInFlightIndexSQL
  , createJobQueueGroupKeyIndexSQL
  , createJobQueueGroupRetriedIndexSQL
  , createJobQueueGroupedDueIndexSQL
  , groupsTriggerBase
  , groupsTriggerFunctionsVersion
  , migrateGroupsDueRankingSQL
  , migrateGroupsReadyRankSQL
  , migrateGroupsReadyRankingSQL
  )
import Arbiter.Core.QueueRegistry (Queue, QueueSpec (..), RegistryTables, registrySchema, registryTableNames)
import Arbiter.Core.QueueRegistry.Seeds
  ( registryConcurrencyPolicies
  , registryConcurrencyTables
  , registryCronSchedules
  , registryRateLimitPolicies
  , registryRateLimitTables
  )
import Arbiter.Core.Queues (addDLQRetentionColumnSQL, arbiterQueuesTable, createQueuesTableSQL, registerQueuesSQL)
import Arbiter.Core.RateLimit.Schema
  ( addRateLimitColumnsSQL
  , addRateLimitCostColumnSQL
  , alterRateLimitsDurabilitySQL
  , arbiterRateLimitsTableName
  , bucketTriggerBase
  , createRateLimitBucketTriggerFunctionsSQL
  , createRateLimitBucketTriggersSQL
  , createRateLimitPoliciesTableSQL
  , createRateLimitsTableSQL
  , createThrottledIndexSQL
  , rateLimitBucketTriggerFunctionsVersion
  , upsertRateLimitPolicyRowSQL
  )
import Arbiter.Core.RateLimit.Spec
  ( Durability (..)
  , RateLimitPolicy (..)
  , policyRangeError
  )
import Arbiter.Core.SchemaTables (sharedArbiterTables)
import Arbiter.Core.Sql.Workers (workerStaleSQL)
import Arbiter.Core.SqlLiterals (dollarQuote, maxIdentifierBytes, quoteIdentifier)
import Arbiter.Core.Worker (arbiterWorkersTable, createWorkersTableSQL)
import Control.Exception (Exception (..), bracket, bracket_, catch, throwIO, try)
import Control.Monad (filterM, unless, void, when)
import Data.ByteString (ByteString)
import Data.ByteString qualified as BS
import Data.Foldable (find, for_, traverse_)
import Data.Int (Int32)
import Data.List (sort)
import Data.List.NonEmpty qualified as NE
import Data.Map.Strict qualified as Map
import Data.Maybe (isJust, listToMaybe)
import Data.Set qualified as Set
import Data.Text (Text)
import Data.Text qualified as T
import Data.Text.Encoding (decodeUtf8, decodeUtf8Lenient, encodeUtf8)
import Data.Time (NominalDiffTime)
import Database.PostgreSQL.LibPQ qualified as LibPQ
import Database.PostgreSQL.Simple (Only (..), close, connectPostgreSQL, execute_, query, query_)
import Database.PostgreSQL.Simple qualified as PG
import Database.PostgreSQL.Simple.Internal (withConnection)
import Database.PostgreSQL.Simple.Migration qualified as PGM
import Database.PostgreSQL.Simple.Types (PGArray (..), Query (..))
import UnliftIO.Exception (tryAny)

-- | Migration options and the desired state reconciled after a schema's tracked migrations run.
data MigrationConfig = MigrationConfig
  { enableNotifications :: Bool
  -- ^ Install the LISTEN\/NOTIFY triggers that wake workers. Each run adds or drops
  -- them to match. Default: 'True'.
  , enableEventStreaming :: Bool
  -- ^ Install the admin UI's event-streaming triggers, which send a JSON event via
  -- @pg_notify@ for every insert, update and delete on a queue table and every insert on
  -- its DLQ. A lease extend sends no event. Each run adds or drops them to match, and
  -- drops the shared function when no trigger uses it.
  -- Default: 'False'.
  , rateLimitDurability :: Durability
  -- ^ WAL-logging for the rate-limit bucket table in this schema. 'Unlogged'
  -- (default) resets buckets on crash\/failover. 'Durable' preserves them at a
  -- throughput cost.
  , migrationLockTimeout :: Maybe NominalDiffTime
  -- ^ Seconds to wait for the schema's migration lock, then return 'MigrationError'.
  -- 'Nothing' (default) waits indefinitely.
  , ddlLockTimeout :: Maybe NominalDiffTime
  -- ^ Seconds each migration statement waits for a table lock, then the run returns
  -- 'MigrationError'. With a timeout set, each script commits on its own. The scripts
  -- before a timed-out one stay applied, and the next run resumes from it. 'Nothing'
  -- (default) runs every script in one transaction and leaves the session's
  -- @lock_timeout@ as it is.
  , pruneCron :: Bool
  -- ^ Delete the cron schedule rows that no payload's
  -- 'Arbiter.Core.QueuePayload.cronSchedules' declare, with their overrides and enabled
  -- state. Off, a removed schedule keeps its row and no worker fires it. Default: 'False'.
  , retiredQueues :: [TableName]
  -- ^ Queues removed from the registry. Each run drops them as 'dropQueue' does. A
  -- queue the drop refuses stays until a later run. A name also in the registry
  -- returns 'MigrationError'. Default: @[]@.
  }
  deriving stock (Eq, Show)

-- | Notify triggers on, event streaming off, unlogged rate-limit buckets, no lock
-- timeouts, no cron schedule removal.
defaultMigrationConfig :: MigrationConfig
defaultMigrationConfig =
  MigrationConfig
    { enableNotifications = True
    , enableEventStreaming = False
    , rateLimitDurability = Unlogged
    , migrationLockTimeout = Nothing
    , ddlLockTimeout = Nothing
    , pruneCron = False
    , retiredQueues = []
    }

-- | Migrate every queue in a registry into the registry's schema. The schema itself is created
-- first, outside migration tracking. Names that fail 'validateRegistryNames' return
-- 'MigrationError' before the connection opens. A database failure also returns it. A migration
-- that changed after it was applied stops the run before it applies a script.
--
-- @
-- type AppRegistry =
--   Registry "arbiter"
--     '[ Queue "email_jobs" EmailPayload
--      , Queue "order_jobs" OrderPayload
--      ]
--
-- main :: IO ()
-- main = do
--   result <- runMigrationsForRegistry
--               AppRegistry
--               "host=localhost dbname=mydb"
--               defaultMigrationConfig
--   print result
-- @
runMigrationsForRegistry
  :: forall registry
  ->(RegistryTables registry)
  => ByteString
  -- ^ Database connection string
  -> MigrationConfig
  -- ^ Migration options
  -> IO MigrationResult
runMigrationsForRegistry registry connStr config = do
  let ccTables = Map.fromList (registryConcurrencyTables registry)
      rlTables = Map.fromList (registryRateLimitTables registry)
      admissionFor table =
        TableAdmission
          { tableConcurrency = Map.findWithDefault False table ccTables
          , tableRateLimit = Map.findWithDefault False table rlTables
          }
      tables = [(table, admissionFor table) | table <- registryTableNames registry]
      -- Policies come from each payload's 'rateLimitFor' and 'concurrencyFor' selectors.
      seeds =
        RegistrySeeds
          { seedRateLimitPolicies = Set.toList (registryRateLimitPolicies registry)
          , seedConcurrencyPolicies = Set.toList (registryConcurrencyPolicies registry)
          , seedCronSchedules = registryCronSchedules registry
          }
  runMigrationsTrackedForTables connStr (registrySchema registry) tables config seeds

-- | 'runMigrationsForRegistry' that throws 'MigrationFailed' when a migration fails.
runMigrationsForRegistryOrThrow
  :: forall registry
  ->(RegistryTables registry)
  => ByteString
  -- ^ Database connection string
  -> MigrationConfig
  -- ^ Migration options
  -> IO ()
runMigrationsForRegistryOrThrow registry connStr config =
  runMigrationsForRegistry registry connStr config >>= \case
    MigrationSuccess -> pure ()
    MigrationError err -> throwIO (MigrationFailed err)

-- | The outcome of a migration run or a queue drop.
data MigrationResult
  = MigrationSuccess
  | -- | The reason the run failed or the drop was refused.
    MigrationError String
  deriving stock (Eq, Show)

-- | One tracked migration.
data MigrationScript = MigrationScript
  { scriptName :: Text
  -- ^ The name the migration history records.
  , scriptSql :: Text
  -- ^ The SQL to run. It can hold several statements.
  }
  deriving stock (Eq, Show)

-- | A migration run failed, with the reason.
newtype MigrationFailed = MigrationFailed String
  deriving stock (Eq, Show)

instance Exception MigrationFailed where
  displayException (MigrationFailed err) = "Arbiter migration failed: " <> err

-- | Registry rows to seed after a successful migration.
data RegistrySeeds = RegistrySeeds
  { seedRateLimitPolicies :: [RateLimitPolicy]
  -- ^ Rate-limit policies to upsert into the policies table.
  , seedConcurrencyPolicies :: [ConcurrencyPolicy]
  -- ^ Concurrency policies to upsert into the policies table.
  , seedCronSchedules :: [(TableName, CronDeclaration)]
  -- ^ Every cron schedule in the schema, with its queue. With
  -- 'pruneCron' on, the reconcile deletes the rows of schedules not
  -- in the list.
  }

-- | Seeds for a deployment with no admission policies and no cron schedules.
noRegistrySeeds :: RegistrySeeds
noRegistrySeeds = RegistrySeeds {seedRateLimitPolicies = [], seedConcurrencyPolicies = [], seedCronSchedules = []}

-- | Which admission trigger kinds a table's payload declares. Trigger migrations are
-- install-only. A kind removed from a payload keeps its triggers.
data TableAdmission = TableAdmission
  { tableConcurrency :: Bool
  -- ^ Install the concurrency triggers.
  , tableRateLimit :: Bool
  -- ^ Install the rate-limit bucket triggers.
  }
  deriving stock (Eq, Show)

-- | Install every admission trigger kind.
allTableAdmission :: TableAdmission
allTableAdmission = TableAdmission {tableConcurrency = True, tableRateLimit = True}

-- | The longest queue name whose generated identifiers stay distinct after PostgreSQL
-- truncates them to 'maxIdentifierBytes'.
maxQueueNameBytes :: Int
maxQueueNameBytes = length (takeWhile identifiersDistinct [1 .. maxIdentifierBytes])
  where
    identifiersDistinct len = null (conflictingPrefixes (T.take maxIdentifierBytes) id (renderedIdentifiers (T.replicate len "q")))

-- | All identifiers in a queue's rendered DDL.
renderedIdentifiers :: TableName -> [Text]
renderedIdentifiers table =
  concatMap quoted $
    map scriptSql (jobQueueMigrationsForTable probeSchema table allTableAdmission)
      <> [ createNotifyFunctionSQL probeSchema table
         , createNotifyTriggerSQL probeSchema table
         , createEventStreamingTriggersSQL probeSchema table
         ]
  where
    probeSchema = "arbiter"
    quoted body = [name | (index, name) <- zip [0 :: Int ..] (T.splitOn "\"" body), odd index]

-- | Reject an empty or over-long schema name, and queue names that are empty, exceed
-- 'maxQueueNameBytes', generate a schema-wide arbiter table, or generate the same
-- object or channel name as another queue. Reject any name that contains @?@, a parameter
-- of the migration queries, or @$$@, the quote of the generated function bodies.
validateRegistryNames :: SchemaName -> [TableName] -> Either Text ()
validateRegistryNames schemaName tables
  | T.null schemaName = Left "Arbiter schema name must not be empty"
  | byteLength schemaName > maxIdentifierBytes =
      Left ("Arbiter schema name exceeds PostgreSQL's " <> showText maxIdentifierBytes <> "-byte identifier limit")
  | Just forbidden <- forbiddenIn schemaName =
      Left ("Arbiter schema name must not contain " <> forbidden <> ": " <> schemaName)
  | any T.null tables = Left "Arbiter queue name must not be empty"
  | (table, forbidden) : _ <- [(table, forbidden) | table <- tables, Just forbidden <- [forbiddenIn table]] =
      Left ("Arbiter queue name must not contain " <> forbidden <> ": " <> table)
  | Just table <- find ((> maxQueueNameBytes) . byteLength) tables =
      Left
        ( "Arbiter queue name exceeds the "
            <> showText maxQueueNameBytes
            <> "-byte generated-identifier limit: "
            <> table
        )
  | Just reserved <- reservedCollision =
      Left ("Arbiter queue name generates a reserved arbiter table: " <> reserved)
  | Just generated <- generatedCollision =
      Left ("Arbiter queue names generate the same PostgreSQL object: " <> generated)
  | Just channel <- channelCollision =
      Left ("Arbiter queue names generate the same notification channel: " <> channel)
  | otherwise = Right ()
  where
    byteLength = BS.length . encodeUtf8
    forbiddenIn name = find (`T.isInfixOf` name) ["?", dollarQuote]
    generatedCollision =
      sharedName [(generated, table) | table <- tables, generated <- queueTableNames table]
    reservedCollision =
      find
        (`Set.member` Set.fromList (concatMap queueTableNames tables))
        (migrationTableName : sharedArbiterTables)
    channelCollision =
      sharedName
        [ (channel schemaName table, table)
        | table <- tables
        , channel <- [pauseNotifyChannel, cancelNotifyChannel]
        ]
    -- The first generated name more than one queue claims.
    sharedName = listToMaybe . conflictingPrefixes fst snd

-- | Migrate several tables in one schema. On success, seed the policies and cron
-- schedules, then reconcile durability and triggers on the same connection. The table list must be the schema's
-- whole queue set. An omitted queue loses its notify and event-streaming objects.
-- Names that fail 'validateRegistryNames' return 'MigrationError' before the
-- connection opens. A database failure also returns 'MigrationError'.
runMigrationsTrackedForTables
  :: ByteString
  -- ^ Database connection string
  -> SchemaName
  -- ^ Schema for the arbiter tables
  -> [(TableName, TableAdmission)]
  -- ^ Every queue table in the schema, with its admission trigger kinds
  -> MigrationConfig
  -- ^ Migration options
  -> RegistrySeeds
  -- ^ Policy and cron schedule rows to seed
  -> IO MigrationResult
runMigrationsTrackedForTables connStr schemaName tableAdmissions config seeds =
  case validateRegistryNames schemaName tables
    >> traverse_ validateRetired (retiredQueues config)
    >> validatePolicies
    >> validateCron of
    Left err -> pure (MigrationError (T.unpack err))
    Right () -> reportFailures . bracket (connectPostgreSQL connStr) close $ \conn ->
      withMigrationLock conn schemaName (migrationLockTimeout config) $
        migrateSchema conn schemaName tableAdmissions config seeds
  where
    tables = map fst tableAdmissions
    validatePolicies = do
      traverse_ validatePolicy (seedRateLimitPolicies seeds)
      validatePrefixes "rate-limit" policyPrefix policyParamsKey (seedRateLimitPolicies seeds)
      validatePrefixes "concurrency" cpPrefix cpLimit (seedConcurrencyPolicies seeds)
    validatePolicy policy =
      traverse_
        (\problem -> Left ("Arbiter rate-limit policy " <> policyPrefix policy <> ": " <> problem))
        (policyRangeError (Just (policyMax policy)) (Just (policyRefill policy)) (Just (realToFrac (policyInterval policy))))
    validateCron = case repeatedNames (map (declaredName . snd) (seedCronSchedules seeds)) of
      [] -> Right ()
      names -> Left ("Arbiter cron schedule names repeat: " <> T.intercalate ", " names)
    repeatedNames = map NE.head . filter ((> 1) . length) . NE.group . sort
    validateRetired table
      | table `elem` tables = Left ("Arbiter queue is both registered and retired: " <> table)
      | otherwise = validateRegistryNames schemaName [table]

-- | Refuse a policy prefix that contains the @:@ key separator or is declared with more than one
-- parameter set.
validatePrefixes :: (Ord params) => Text -> (row -> Text) -> (row -> params) -> [row] -> Either Text ()
validatePrefixes kind prefixOf paramsOf rows = do
  traverse_ (refuse "Its prefix contains ':', the key separator. Use a prefix without a colon.") $
    find (T.isInfixOf ":") (map prefixOf rows)
  traverse_ (refuse "Its prefix is declared with different settings. Give each policy a unique prefix.") $
    listToMaybe (conflictingPrefixes prefixOf paramsOf rows)
  where
    refuse problem prefix = Left ("Arbiter " <> kind <> " policy " <> prefix <> ": " <> problem)

-- | Return a synchronous exception, such as a refused connection or a failed statement, as
-- 'MigrationError'.
reportFailures :: IO MigrationResult -> IO MigrationResult
reportFailures = fmap (either (MigrationError . T.unpack . describe) id) . tryAny
  where
    describe failure = case fromException failure of
      Just sqlError ->
        decodeUtf8Lenient (PG.sqlErrorMsg sqlError) <> " (SQLSTATE " <> decodeUtf8Lenient (PG.sqlState sqlError) <> ")"
      Nothing -> displayEx failure

-- | Hold the schema's session-level migration lock for the run. Replicas that migrate at
-- the same time run one after another. A session lock spans the reconciles, which run
-- after the tracked migrations commit.
withMigrationLock
  :: PG.Connection
  -> SchemaName
  -> Maybe NominalDiffTime
  -> IO MigrationResult
  -> IO MigrationResult
withMigrationLock conn schemaName timeout act = bracket acquire release run
  where
    lockName = Only ("arbiter.migrations:" <> schemaName)
    acquire =
      try (PG.withTransaction conn (setTimeouts >> lock)) >>= \case
        Right () -> pure True
        Left sqlError
          | isJust timeout, PG.sqlState sqlError == lockNotAvailable -> pure False
          | otherwise -> throwIO sqlError
    lock = void (query conn "SELECT pg_advisory_lock(hashtextextended(?, 0))::text" lockName :: IO [Only (Maybe Text)])
    -- Pinned for this transaction.
    setTimeouts = traverse_ (setLocal conn) [lockTimeoutSetting timeout, ("statement_timeout", "0")]
    release locked =
      when locked $
        void (try unlock :: IO (Either PG.SqlError [Only Bool]))
    unlock = query conn "SELECT pg_advisory_unlock(hashtextextended(?, 0))" lockName :: IO [Only Bool]
    run locked
      | locked = act
      | otherwise =
          pure (MigrationError ("Timed out waiting on the arbiter migration lock for schema " <> T.unpack schemaName))

-- | Set a parameter for the current transaction.
setLocal :: PG.Connection -> (Text, Text) -> IO ()
setLocal conn (name, value) = void (query conn "SELECT set_config(?, ?, TRUE)" (name, value) :: IO [Only Text])

-- | The @lock_timeout@ for a wait bound. 'Nothing' waits without bound.
lockTimeoutSetting :: Maybe NominalDiffTime -> (Text, Text)
lockTimeoutSetting timeout = ("lock_timeout", maybe "0" millis timeout)
  where
    millis seconds = showText (max 1 (min maxLockTimeoutMillis (ceiling (seconds * millisPerSecond) :: Int)))
    maxLockTimeoutMillis = fromIntegral (maxBound :: Int32)
    millisPerSecond = 1000

-- | Apply a schema's tracked migrations and reconcile it, under the migration lock.
migrateSchema
  :: PG.Connection
  -> SchemaName
  -> [(TableName, TableAdmission)]
  -> MigrationConfig
  -> RegistrySeeds
  -> IO MigrationResult
migrateSchema conn schemaName tableAdmissions config seeds = do
  withConnection conn LibPQ.disableNoticeReporting

  ensureSchema conn schemaName

  withConnection conn LibPQ.enableNoticeReporting

  let schemaMigrations = schemaLevelMigrations schemaName
      tableMigrations = concatMap (uncurry (jobQueueMigrationsForTable schemaName)) tableAdmissions
      migrations = schemaMigrations <> tableMigrations
      command script = PGM.MigrationScript (T.unpack (scriptName script)) (encodeUtf8 (scriptSql script))
      options =
        PGM.defaultOptions
          { PGM.optVerbose = PGM.Quiet
          , PGM.optTableName = encodeUtf8 (migrationTable schemaName)
          , PGM.optTransactionControl =
              maybe PGM.TransactionPerRun (const PGM.TransactionPerStep) (ddlLockTimeout config)
          }

  withDDLLockTimeout conn (ddlLockTimeout config) $ do
    void (PGM.runMigrations conn options [PGM.MigrationInitialization])
    applied <- Set.fromList . map PGM.schemaMigrationName <$> PGM.getMigrations' conn (PGM.optTableName options)
    let alreadyApplied = filter ((`Set.member` applied) . encodeUtf8 . scriptName) migrations
    unchanged <- PGM.runMigrations conn options (map (PGM.MigrationValidation . command) alreadyApplied)
    case unchanged of
      PGM.MigrationError err -> pure (MigrationError (editedMigration <> err))
      PGM.MigrationSuccess ->
        PGM.runMigrations conn options (map command migrations) >>= \case
          PGM.MigrationSuccess -> MigrationSuccess <$ reconcile
          PGM.MigrationError err -> pure (MigrationError err)
  where
    editedMigration =
      "A migration changed after it was applied to schema " <> T.unpack schemaName <> ". This run applied nothing. "
    reconcile = do
      PG.withTransaction conn $ traverse_ (uncurry (reconcileTriggerFunctions conn schemaName)) tableAdmissions
      registerQueues conn schemaName (map fst tableAdmissions)
      reconcileRateLimitPolicies conn schemaName (seedRateLimitPolicies seeds)
      reconcileConcurrencyPolicies conn schemaName (seedConcurrencyPolicies seeds)
      traverse_
        (PG.withTransaction conn . executeSQL conn)
        (reconcileCronSchedulesSQL schemaName (pruneCron config) (seedCronSchedules seeds))
      reconcileRateLimitDurability conn schemaName (rateLimitDurability config)
      reconcileOptionalTriggers conn schemaName (map fst tableAdmissions) config
      traverse_ (void . dropQueueOn conn schemaName RefuseInUse) (retiredQueues config)

-- | Run with a session @lock_timeout@ for the migration's statements, restored after.
-- A statement that times out on a lock returns 'MigrationError'.
withDDLLockTimeout
  :: PG.Connection
  -> Maybe NominalDiffTime
  -> IO MigrationResult
  -> IO MigrationResult
withDDLLockTimeout _ Nothing act = act
withDDLLockTimeout conn timeout@(Just _) act =
  bracket_ (setSession (lockTimeoutSetting timeout)) (execute_ conn "RESET lock_timeout") act `catch` lockTimedOut
  where
    setSession (name, value) = void (query conn "SELECT set_config(?, ?, FALSE)" (name, value) :: IO [Only Text])
    lockTimedOut sqlError
      | PG.sqlState sqlError == lockNotAvailable =
          pure . MigrationError $
            "Timed out waiting on a table lock. Rerun to resume: " <> T.unpack (decodeUtf8 (PG.sqlErrorMsg sqlError))
      | otherwise = throwIO sqlError

-- | Replace a queue's trigger functions with the current versions.
reconcileTriggerFunctions :: PG.Connection -> SchemaName -> TableName -> TableAdmission -> IO ()
reconcileTriggerFunctions conn schemaName table admission =
  traverse_ (\(version, sql) -> replaceOlderFunctions conn version (sql schemaName table)) $
    [(groupsTriggerFunctionsVersion, createGroupsTriggerFunctionsSQL)]
      <> [(concurrencyTriggerFunctionsVersion, createConcurrencyTriggerFunctionsSQL) | tableConcurrency admission]
      <> [(rateLimitBucketTriggerFunctionsVersion, createRateLimitBucketTriggerFunctionsSQL) | tableRateLimit admission]

-- | Install rendered trigger functions, unless every one already carries the given
-- version or a newer one. The SQL stamps the version.
replaceOlderFunctions :: PG.Connection -> Int -> Text -> IO ()
replaceOlderFunctions conn version functionsSQL = do
  current <-
    exists
      conn
      ( "SELECT COALESCE(bool_and("
          <> markerVersion "obj_description(to_regprocedure(fn || '()'), 'pg_proc')"
          <> " >= ?), FALSE) FROM unnest(?::text[]) fn"
      )
      (triggerFunctionsCommentPrefix, version, PGArray functionNames)
  unless current $ executeSQL conn functionsSQL
  where
    createPrefix = "CREATE OR REPLACE FUNCTION "
    functionNames =
      map (T.takeWhile (/= '(') . T.drop (T.length createPrefix) . snd) (T.breakOnAll createPrefix functionsSQL)

-- | Add an @arbiter_queues@ row for each migrated queue. Maintenance sweeps every
-- queue listed there, including queues outside the pool's registry. Existing rows
-- keep their state.
registerQueues :: PG.Connection -> SchemaName -> [TableName] -> IO ()
registerQueues conn schemaName tables =
  void (PG.execute conn (Query (encodeUtf8 (registerQueuesSQL schemaName))) (Only (PGArray tables)))

-- | Drop one queue from the registry's schema: its tables, its trigger functions,
-- its @arbiter_queues@, @cron_schedules@, @arbiter_workers@ and @arbiter_dedup_windows@ rows,
-- and its migration history. Its archive goes with it. A later migrate that names the queue creates it fresh. Policy rows are
-- keyed by prefix and stay. Runs in one transaction under the schema's migration lock.
-- Returns 'MigrationError' for a name without an @arbiter_queues@ row, while a live
-- worker serves the queue, while the queue or its DLQ holds jobs, or while another
-- transaction holds a lock on one of its tables. 'forceDropQueue' skips the in-use checks.
dropQueue
  :: forall registry
  ->(RegistryTables registry)
  => ByteString
  -- ^ Database connection string
  -> MigrationConfig
  -- ^ Only 'migrationLockTimeout' applies
  -> TableName
  -- ^ Queue table name
  -> IO MigrationResult
dropQueue registry connStr config = runDrop connStr (registrySchema registry) config RefuseInUse

-- | 'dropQueue' without the in-use refusals. Drops the queue with its jobs, DLQ rows
-- and archive, releasing the concurrency slots its claimed jobs hold. Drops it even
-- while workers serve it. Stop them and its producers first, or their next statement
-- on the queue fails. Waits for the migration lock and then for other transactions'
-- locks on its tables, each wait bounded by 'migrationLockTimeout'. Still returns
-- 'MigrationError' for a name without an
-- @arbiter_queues@ row.
forceDropQueue
  :: forall registry
  ->(RegistryTables registry)
  => ByteString
  -- ^ Database connection string
  -> MigrationConfig
  -- ^ Only 'migrationLockTimeout' applies
  -> TableName
  -- ^ Queue table name
  -> IO MigrationResult
forceDropQueue registry connStr config =
  runDrop connStr (registrySchema registry) config (Force (migrationLockTimeout config))

runDrop :: ByteString -> SchemaName -> MigrationConfig -> DropMode -> TableName -> IO MigrationResult
runDrop connStr schemaName config mode table =
  case validateRegistryNames schemaName [table] of
    Left err -> pure (MigrationError (T.unpack err))
    Right () -> reportFailures . bracket (connectPostgreSQL connStr) close $ \conn ->
      withMigrationLock conn schemaName (migrationLockTimeout config) $
        maybe MigrationSuccess (MigrationError . T.unpack) <$> dropQueueOn conn schemaName mode table

-- | The schema's @arbiter_queues@ names that the registry does not declare, in name
-- order. Candidates for 'retiredQueues'.
orphanedQueues
  :: forall registry
  ->(RegistryTables registry)
  => ByteString
  -- ^ Database connection string
  -> IO [TableName]
orphanedQueues registry connStr =
  bracket (connectPostgreSQL connStr) close $ \conn ->
    Set.toAscList . (`Set.difference` Set.fromList (registryTableNames registry))
      <$> recordedQueues conn (registrySchema registry)

-- | The schema's @arbiter_queues@ names.
recordedQueues :: PG.Connection -> SchemaName -> IO (Set.Set TableName)
recordedQueues conn schemaName =
  Set.fromList . map fromOnly <$> query_ conn (textQuery ("SELECT queue_name FROM " <> arbiterQueuesTable schemaName))

-- | Whether a drop refuses a queue in use, or forces it with a bound on each lock wait.
data DropMode = RefuseInUse | Force (Maybe NominalDiffTime)

-- | Drop a queue on an open connection, in one transaction. Returns why it refused.
dropQueueOn :: PG.Connection -> SchemaName -> DropMode -> TableName -> IO (Maybe Text)
dropQueueOn conn schemaName mode table = guarded `catch` lockRefusal
  where
    guarded = PG.withTransaction conn $ do
      recorded <- Set.member table <$> recordedQueues conn schemaName
      if not recorded
        then refuse "has no arbiter_queues row"
        else case mode of
          Force timeout -> do
            setLocal conn (lockTimeoutSetting timeout)
            present <- lockPresent ""
            when (jobQueueTable schemaName table `elem` present) releaseConcurrency
            Nothing <$ dropObjects
          RefuseInUse -> do
            served <- exists conn liveWorkerProbe (Only table)
            if served
              then refuse "still has a live worker"
              else do
                present <- lockPresent " NOWAIT"
                holdsJobs <- or <$> traverse hasRows (filter (`elem` jobTables) present)
                if holdsJobs then refuse "still holds jobs" else Nothing <$ dropObjects
    lockPresent wait = do
      present <- filterM relationExists tables
      unless (null present) $
        executeSQL conn ("LOCK TABLE " <> T.intercalate ", " present <> " IN ACCESS EXCLUSIVE MODE" <> wait <> ";")
      pure present
    lockRefusal sqlError
      | PG.sqlState sqlError == lockNotAvailable = refuse "is in use by another transaction"
      | otherwise = throwIO sqlError
    refuse reason = pure (Just ("Queue " <> table <> " " <> reason))
    tables = map (qualifiedName schemaName) (queueTableNames table)
    jobTables = [jobQueueTable schemaName table, jobQueueDLQTable schemaName table]
    liveWorkerProbe =
      textQuery $
        "SELECT EXISTS (SELECT 1 FROM "
          <> arbiterWorkersTable schemaName
          <> " WHERE queue_name = ? AND NOT ("
          <> workerStaleSQL
          <> "))"
    releaseConcurrency =
      executeSQL
        conn
        ("DELETE FROM " <> jobQueueTable schemaName table <> " WHERE claimed_by IS NOT NULL AND concurrency_key IS NOT NULL;")
    relationExists relation = exists conn "SELECT to_regclass(?) IS NOT NULL" (Only relation)
    hasRows relation = exists conn (textQuery ("SELECT EXISTS (SELECT 1 FROM " <> relation <> ")")) ()

    dropObjects = do
      executeSQL conn ("DROP TABLE IF EXISTS " <> T.intercalate ", " tables <> ";")
      executeRendered
        conn
        ( "SELECT format('DROP FUNCTION %I.%I();', namespace.nspname, function.proname) "
            <> functionJoins
            <> "WHERE namespace.nspname = ? AND function.proname = ANY(?::text[]) AND function.pronargs = 0"
        )
        (schemaName, PGArray functions)
      -- A schema from an earlier version can lack one of these tables until it is migrated.
      shared <-
        filterM
          relationExists
          [ arbiterQueuesTable schemaName
          , cronSchedulesTable schemaName
          , arbiterWorkersTable schemaName
          , arbiterDedupWindowsTable schemaName
          ]
      for_ shared $ \tbl ->
        PG.execute conn (textQuery ("DELETE FROM " <> tbl <> " WHERE queue_name = ?")) (Only table)
      history <- map fromOnly <$> query_ conn (textQuery ("SELECT filename FROM " <> migrationTable schemaName))
      let extending = [queue | filename <- history, Just queue <- [T.stripSuffix "-create-table" filename], owns table queue]
          ownHistory filename = owns table filename && not (any (`owns` filename) extending)
      void $
        PG.execute
          conn
          (textQuery ("DELETE FROM " <> migrationTable schemaName <> " WHERE filename = ANY(?)"))
          (Only (PGArray (ownNames <> filter ownHistory history)))

    ownNames = map scriptName (jobQueueMigrationsForTable schemaName table allTableAdmission)
    owns queue filename = (queue <> "-") `T.isPrefixOf` filename

    functions =
      notifyFunctionName table
        : [ base <> suffix
          | base <- [groupsTriggerBase table, concurrencyTriggerBase table, bucketTriggerBase table]
          , suffix <- ["_insert", "_delete", "_update"]
          ]

-- | SQLSTATE for a lock a statement could not take.
lockNotAvailable :: ByteString
lockNotAvailable = "55P03"

-- | The schema's migration history table.
migrationTable :: SchemaName -> Text
migrationTable schemaName = quoteIdentifier schemaName <> "." <> migrationTableName

-- | The migration history table, unqualified.
migrationTableName :: Text
migrationTableName = "schema_migrations"

-- | Create the schema. A failed CREATE is fine when the schema exists.
ensureSchema :: PG.Connection -> SchemaName -> IO ()
ensureSchema conn schemaName =
  executeSQL conn (createSchemaSQL schemaName) `catch` \(createError :: PG.SqlError) -> do
    present <- schemaExists conn schemaName
    unless present $
      ioError
        ( userError $
            "Failed to create schema "
              <> T.unpack schemaName
              <> " and it does not exist. Either grant CREATE privilege on the database"
              <> " or create the schema manually: CREATE SCHEMA "
              <> T.unpack schemaName
              <> ";"
              <> "\nOriginal error: "
              <> show createError
        )

-- | Upsert each policy's @default_*@ params into the policies table. Operator
-- @override_*@ values stay intact. Idempotent. Overrides and removed prefixes survive
-- a deploy.
reconcileRateLimitPolicies :: PG.Connection -> SchemaName -> [RateLimitPolicy] -> IO ()
reconcileRateLimitPolicies =
  reconcilePolicyRows upsertRateLimitPolicyRowSQL

-- | Rate-limit policy prefixes declared with more than one parameter set.
conflictingPolicyPrefixes :: [RateLimitPolicy] -> [Text]
conflictingPolicyPrefixes = conflictingPrefixes policyPrefix policyParamsKey

-- | A canonical conflict key for a policy's params, rendered as text. A NaN compares
-- equal to itself.
policyParamsKey :: RateLimitPolicy -> String
policyParamsKey policy = show (policyMax policy, policyRefill policy, policyInterval policy)

-- | Upsert each policy's @default_limit@, leaving operator overrides intact.
reconcileConcurrencyPolicies :: PG.Connection -> SchemaName -> [ConcurrencyPolicy] -> IO ()
reconcileConcurrencyPolicies =
  reconcilePolicyRows upsertConcurrencyPolicyRowSQL

-- | Upsert each policy row's @default_*@ params. Idempotent. Operator overrides and removed
-- prefixes survive a deploy.
reconcilePolicyRows :: (SchemaName -> row -> Text) -> PG.Connection -> SchemaName -> [row] -> IO ()
reconcilePolicyRows upsertSQL conn schemaName rows =
  PG.withTransaction conn $
    traverse_ (executeSQL conn . upsertSQL schemaName) rows

-- | Prefixes declared with more than one distinct parameter set.
conflictingPrefixes :: (Ord params) => (row -> Text) -> (row -> params) -> [row] -> [Text]
conflictingPrefixes prefixOf paramsOf rows =
  Map.keys (Map.filter ((> 1) . Set.size) paramsByPrefix)
  where
    paramsByPrefix =
      Map.fromListWith Set.union [(prefixOf row, Set.singleton (paramsOf row)) | row <- rows]

-- | Converge the bucket table's WAL persistence to the declared durability. Reads
-- the current @pg_class.relpersistence@ and issues @SET LOGGED@ or @SET UNLOGGED@ on a
-- change. The ALTER rewrites the table under @ACCESS EXCLUSIVE@. Token consumes block
-- briefly while a switch runs.
reconcileRateLimitDurability :: PG.Connection -> SchemaName -> Durability -> IO ()
reconcileRateLimitDurability conn schemaName durability = do
  rows <-
    query
      conn
      "SELECT relation.relpersistence::text FROM pg_class relation \
      \JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace \
      \WHERE namespace.nspname = ? AND relation.relname = ?"
      (schemaName, arbiterRateLimitsTableName)
  let target = case durability of
        Durable -> "p" :: Text
        Unlogged -> "u"
  traverse_
    (\(Only current) -> when (current /= target) $ executeSQL conn (alterRateLimitsDurabilitySQL schemaName durability))
    (listToMaybe rows)

-- | Reconcile optional triggers schema-wide after tracked migrations. Install or drop
-- each option's objects to match the config. Drop objects for queues outside the
-- supplied table list. Migration history remains unchanged.
reconcileOptionalTriggers :: PG.Connection -> SchemaName -> [TableName] -> MigrationConfig -> IO ()
reconcileOptionalTriggers conn schemaName tables config =
  PG.withTransaction conn $ do
    adoptUnmarkedObjects conn schemaName tables
    reconcileNotify conn schemaName tables (enableNotifications config)
    reconcileEventStreaming conn schemaName tables (enableEventStreaming config)

-- | Install notify objects for each queue and drop the rest, or drop them all when disabled.
reconcileNotify :: PG.Connection -> SchemaName -> [TableName] -> Bool -> IO ()
reconcileNotify conn schemaName tables enabled
  | enabled = do
      dropNotifyObjectsExcept conn schemaName tables
      traverse_ (installNotify conn schemaName) tables
  | otherwise = dropNotifyObjectsExcept conn schemaName []

-- | Install event-stream objects for each queue and drop the rest, or drop them all when disabled.
reconcileEventStreaming :: PG.Connection -> SchemaName -> [TableName] -> Bool -> IO ()
reconcileEventStreaming conn schemaName tables enabled
  | enabled = do
      replaceUnlessNewer
        conn
        schemaName
        eventStreamingFunctionName
        eventStreamingObjectCommentPrefix
        eventStreamingObjectVersion
        (createEventStreamingFunctionSQL schemaName)
      dropEventTriggersExcept conn schemaName (eventTables tables)
      traverse_ (installEventStream conn schemaName) tables
  | otherwise = do
      dropEventTriggersExcept conn schemaName []
      dropEventFunctionIfUnused conn schemaName

-- | Install one queue's notify function and trigger. Functions are replaced in place.
-- That takes no lock on the queue table. Triggers are rebuilt when their marker is older
-- than the current version.
installNotify :: PG.Connection -> SchemaName -> TableName -> IO ()
installNotify conn schemaName table = do
  replaceUnlessNewer
    conn
    schemaName
    (notifyFunctionName table)
    notifyObjectCommentPrefix
    notifyObjectVersion
    (createNotifyFunctionSQL schemaName table)
  current <-
    triggerIsCurrent conn schemaName table (notifyTriggerName table) notifyObjectCommentPrefix notifyObjectVersion
  unless current $ executeSQL conn (createNotifyTriggerSQL schemaName table)

-- | Install one queue's event-stream triggers on its main and DLQ tables when either
-- marker is older than the current version.
installEventStream :: PG.Connection -> SchemaName -> TableName -> IO ()
installEventStream conn schemaName table = do
  mainCurrent <- isCurrent table (eventStreamingTriggerName table)
  dlqCurrent <- isCurrent (table <> dlqSuffix) (eventStreamingDLQTriggerName table)
  unless (mainCurrent && dlqCurrent) $
    executeSQL conn (createEventStreamingTriggersSQL schemaName table)
  where
    isCurrent relation trigger =
      triggerIsCurrent conn schemaName relation trigger eventStreamingObjectCommentPrefix eventStreamingObjectVersion

-- | Run a function's @CREATE OR REPLACE@, unless the installed one carries a newer version marker.
replaceUnlessNewer :: PG.Connection -> SchemaName -> Text -> Text -> Int -> Text -> IO ()
replaceUnlessNewer conn schemaName function prefix version functionSQL = do
  newer <-
    exists
      conn
      ( "SELECT EXISTS (SELECT 1 "
          <> functionJoins
          <> "WHERE namespace.nspname = ? AND function.proname = ? AND function.pronargs = 0 AND "
          <> markerVersion "obj_description(function.oid, 'pg_proc')"
          <> " > ?)"
      )
      (schemaName, function, prefix, version)
  unless newer $ executeSQL conn functionSQL

-- | The version in an object's marker, 0 without one. Takes the marker prefix as a parameter.
markerVersion :: Query -> Query
markerVersion comment = "COALESCE(substring(" <> comment <> " FROM '^' || ? || 'v([0-9]+)$')::int, 0)"

-- | Drop the shared event-stream function when arbiter marked it and no trigger uses it.
dropEventFunctionIfUnused :: PG.Connection -> SchemaName -> IO ()
dropEventFunctionIfUnused conn schemaName = do
  ours <- eventFunctionIsMarked
  -- The function stays while foreign triggers depend on it.
  depended <- eventFunctionHasTriggers
  when (ours && not depended) $ executeSQL conn (dropEventStreamingFunctionSQL schemaName)
  where
    eventFunctionIsMarked =
      exists
        conn
        ( "SELECT EXISTS (SELECT 1 "
            <> functionJoins
            <> "WHERE namespace.nspname = ? AND function.proname = ? AND function.pronargs = 0 \
               \AND obj_description(function.oid, 'pg_proc') LIKE ?)"
        )
        (schemaName, eventStreamingFunctionName, eventStreamingObjectCommentPrefix <> "%")

    eventFunctionHasTriggers =
      exists
        conn
        "SELECT EXISTS (SELECT 1 FROM pg_trigger trigger JOIN pg_proc function ON function.oid = trigger.tgfoid \
        \JOIN pg_namespace namespace ON namespace.oid = function.pronamespace \
        \WHERE namespace.nspname = ? AND function.proname = ? AND NOT trigger.tgisinternal)"
        (schemaName, eventStreamingFunctionName)

-- | Drop event-stream triggers outside the @keep@ tables.
dropEventTriggersExcept :: PG.Connection -> SchemaName -> [TableName] -> IO ()
dropEventTriggersExcept conn schemaName = dropTriggersMarked conn schemaName eventStreamingObjectCommentPrefix

-- | Drop notify triggers and functions for queues outside @keep@.
dropNotifyObjectsExcept :: PG.Connection -> SchemaName -> [TableName] -> IO ()
dropNotifyObjectsExcept conn schemaName keep = do
  dropTriggersMarked conn schemaName notifyObjectCommentPrefix keep
  -- A function that still carries a trigger stays.
  executeRendered
    conn
    ( "SELECT format('DROP FUNCTION IF EXISTS %I.%I();', namespace.nspname, function.proname) "
        <> functionJoins
        <> "WHERE namespace.nspname = ? AND obj_description(function.oid, 'pg_proc') LIKE ? AND function.pronargs = 0 \
           \AND NOT (function.proname::text = ANY(?::text[])) \
           \AND NOT EXISTS (SELECT 1 FROM pg_trigger trigger WHERE trigger.tgfoid = function.oid AND NOT trigger.tgisinternal)"
    )
    (schemaName, notifyObjectCommentPrefix <> "%", PGArray (map notifyFunctionName keep))

-- | Objects installed before arbiter stamped markers carry no comment. Adoption
-- stamps a marker that no install writes. The sweeps match it. The currency probe
-- rejects it. Adoption covers the names this registry generates. An unmarked
-- lookalike stays foreign.
adoptUnmarkedObjects :: PG.Connection -> SchemaName -> [TableName] -> IO ()
adoptUnmarkedObjects conn schemaName tables = do
  executeRendered
    conn
    ( commentFunctionSelect
        <> functionJoins
        <> "WHERE namespace.nspname = ? AND function.proname = ANY(?::text[]) AND function.pronargs = 0 \
           \AND obj_description(function.oid, 'pg_proc') IS NULL"
    )
    (notifyAdoptedObjectComment, schemaName, PGArray (map notifyFunctionName tables))
  adoptTriggers notifyAdoptedObjectComment (map notifyTriggerName tables) tables
  adoptTriggers eventStreamingAdoptedObjectComment eventTriggerNames (eventTables tables)
  -- The shared function is adopted when one of its triggers is.
  executeRendered
    conn
    ( commentFunctionSelect
        <> functionJoins
        <> "WHERE namespace.nspname = ? AND function.proname = ? AND function.pronargs = 0 \
           \AND obj_description(function.oid, 'pg_proc') IS NULL \
           \AND EXISTS (SELECT 1 FROM pg_trigger trigger WHERE trigger.tgfoid = function.oid AND NOT trigger.tgisinternal \
           \AND obj_description(trigger.oid, 'pg_trigger') LIKE ?)"
    )
    ( eventStreamingAdoptedObjectComment
    , schemaName
    , eventStreamingFunctionName
    , eventStreamingObjectCommentPrefix <> "%"
    )
  where
    adoptTriggers marker triggerNames relNames =
      executeRendered
        conn
        ( commentTriggerSelect
            <> triggerJoins
            <> "WHERE namespace.nspname = ? AND NOT trigger.tgisinternal AND trigger.tgname = ANY(?::text[]) \
               \AND relation.relname = ANY(?::text[]) AND obj_description(trigger.oid, 'pg_trigger') IS NULL"
        )
        (marker, schemaName, PGArray triggerNames, PGArray relNames)

    eventTriggerNames =
      map fst legacyEventStreamingTriggers
        <> concatMap (\table -> [eventStreamingTriggerName table, eventStreamingDLQTriggerName table]) tables

-- | Each queue's main and DLQ tables, which carry event-stream triggers.
eventTables :: [TableName] -> [TableName]
eventTables = concatMap (\table -> [table, table <> dlqSuffix])

-- | Run one rendered DDL or DML statement.
executeSQL :: PG.Connection -> Text -> IO ()
executeSQL conn = void . execute_ conn . textQuery

-- | A query from rendered SQL text.
textQuery :: Text -> Query
textQuery = Query . encodeUtf8

-- | The catalog joins the trigger sweeps share.
triggerJoins :: Query
triggerJoins =
  "FROM pg_trigger trigger \
  \JOIN pg_class relation ON relation.oid = trigger.tgrelid \
  \JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace "

-- | The catalog joins the function sweeps share.
functionJoins :: Query
functionJoins = "FROM pg_proc function JOIN pg_namespace namespace ON namespace.oid = function.pronamespace "

-- | A @COMMENT ON FUNCTION@ statement per matched row, stamping the first parameter.
commentFunctionSelect :: Query
commentFunctionSelect = "SELECT format('COMMENT ON FUNCTION %I.%I() IS %L;', namespace.nspname, function.proname, ?::text) "

-- | Whether a single-row boolean probe returns true.
exists :: (PG.ToRow params) => PG.Connection -> Query -> params -> IO Bool
exists conn sql params = maybe False fromOnly . listToMaybe <$> query conn sql params

-- | Whether a trigger exists on a table with a marker of at least the given version.
triggerIsCurrent :: PG.Connection -> SchemaName -> TableName -> Text -> Text -> Int -> IO Bool
triggerIsCurrent conn schemaName table trigger prefix version =
  exists
    conn
    ( "SELECT EXISTS (SELECT 1 "
        <> triggerJoins
        <> "WHERE namespace.nspname = ? AND relation.relname = ? AND trigger.tgname = ? AND "
        <> markerVersion "obj_description(trigger.oid, 'pg_trigger')"
        <> " >= ?)"
    )
    (schemaName, table, trigger, prefix, version)

-- | Drop the triggers whose marker starts with @marker@, outside the @keep@ tables.
dropTriggersMarked :: PG.Connection -> SchemaName -> Text -> [TableName] -> IO ()
dropTriggersMarked conn schemaName marker keep =
  executeRendered
    conn
    ( dropTriggerSelect
        <> triggerJoins
        <> "WHERE namespace.nspname = ? AND obj_description(trigger.oid, 'pg_trigger') LIKE ? \
           \AND NOT (relation.relname::text = ANY(?::text[]))"
    )
    (schemaName, marker <> "%", PGArray keep)

-- | Run each statement a rendering query returns.
executeRendered :: (PG.ToRow params) => PG.Connection -> Query -> params -> IO ()
executeRendered conn sql params = do
  commands <- query conn sql params
  traverse_ (\(Only command) -> executeSQL conn command) commands

-- | A @DROP TRIGGER@ statement per matched row.
dropTriggerSelect :: Query
dropTriggerSelect = "SELECT format('DROP TRIGGER IF EXISTS %I ON %I.%I;', trigger.tgname, namespace.nspname, relation.relname) "

-- | A @COMMENT ON TRIGGER@ statement per matched row, stamping the first parameter.
commentTriggerSelect :: Query
commentTriggerSelect =
  "SELECT format('COMMENT ON TRIGGER %I ON %I.%I IS %L;', trigger.tgname, namespace.nspname, relation.relname, ?::text) "

-- | The schema-level migrations, run once per schema. The optional notification and
-- event-streaming objects are reconciled after the migrations run.
schemaLevelMigrations :: SchemaName -> [MigrationScript]
schemaLevelMigrations schemaName =
  [ script "create-cron-schedules" createCronSchedulesTableSQL
  , script "cron-schedules-add-timezone" addTimezoneColumnSQL
  , script "cron-schedules-add-queue-name" addQueueNameColumnSQL
  , script "cron-schedules-add-run-requested" addRunRequestedColumnSQL
  , script "cron-schedules-add-last-manual-run" addLastManualRunColumnSQL
  , script "create-arbiter-workers" createWorkersTableSQL
  , script "create-arbiter-queues" createQueuesTableSQL
  , script "arbiter-queues-add-dlq-retention" addDLQRetentionColumnSQL
  , script "create-arbiter-dedup-windows" createDedupWindowsTableSQL
  , script "create-arbiter-gates" createGatesTableSQL
  , script "arbiter-gates-add-metadata" addGateMetadataColumnSQL
  , script "create-arbiter-rate-limit-policies" createRateLimitPoliciesTableSQL
  , script "create-arbiter-rate-limits" createRateLimitsTableSQL
  , script "create-arbiter-concurrency-policies" createConcurrencyPoliciesTableSQL
  , script "create-arbiter-concurrency" createConcurrencyTableSQL
  ]
  where
    script name sql = MigrationScript {scriptName = name, scriptSql = sql schemaName}

-- | One queue's tracked migrations, each under its own version identifier.
-- The optional notify and event-streaming objects are reconciled after the migrations run.
jobQueueMigrationsForTable
  :: SchemaName
  -- ^ Schema for the arbiter tables
  -> TableName
  -- ^ Queue table name
  -> TableAdmission
  -- ^ Which admission trigger kinds to install
  -> [MigrationScript]
jobQueueMigrationsForTable schemaName tableName admission =
  coreMigrations <> concurrencyTriggers <> rateLimitTriggers
  where
    script name sql =
      MigrationScript {scriptName = tableName <> "-" <> name, scriptSql = sql schemaName tableName}
    versioned name version = name <> "-v" <> showText version

    coreMigrations =
      [ script "create-table" createJobQueueTableSQL
      , script "create-dlq-table" createJobQueueDLQTableSQL
      , script "create-dlq-group-key-index" (queueIndexSQL jobQueueDLQTable "dlq_group_key" "group_key" Nothing)
      , script "create-dlq-failed-at-index" (queueIndexSQL jobQueueDLQTable "dlq_failed_at" "failed_at DESC" Nothing)
      , script "create-dedup-key-index" createDedupKeyIndexSQL
      , script "create-group-key-index" createJobQueueGroupKeyIndexSQL
      , script "create-parent-id-index" (queueIndexSQL jobQueueTable "parent_id" "parent_id" (Just "parent_id IS NOT NULL"))
      , script
          "create-dlq-parent-id-index"
          (queueIndexSQL jobQueueDLQTable "dlq_parent_id" "parent_id" (Just "parent_id IS NOT NULL"))
      , script "create-dlq-job-id-index" (queueIndexSQL jobQueueDLQTable "dlq_job_id" "job_id" Nothing)
      , script "create-results-table" createResultsTableSQL
      , script "create-groups-table" createGroupsTableSQL
      , script "add-claimed-by-column" addClaimedByColumnSQL
      , script "migrate-ungrouped-ready-split-indexes" migrateUngroupedReadySplitIndexesSQL
      , script "migrate-groups-ready-ranking" migrateGroupsReadyRankingSQL
      , script "add-rate-limit-columns" addRateLimitColumnsSQL
      , script "create-throttled-index" createThrottledIndexSQL
      , script "add-concurrency-columns" addConcurrencyColumnsSQL
      , script "create-concurrency-index" createConcurrencyIndexSQL
      , script "add-rate-limit-cost-column" addRateLimitCostColumnSQL
      , script "set-job-queue-fillfactor-100" setJobQueueFillfactorSQL
      , script "set-max-attempts-default" setMaxAttemptsDefaultSQL
      , script "add-cancel-requested-at-column" addCancelRequestedAtColumnSQL
      , script "add-archive-for-column" addArchiveForColumnSQL
      , script "create-archive-table" createJobQueueArchiveTableSQL
      , script
          "create-archive-completed-at-index"
          (queueIndexSQL jobQueueArchiveTable "archive_completed_at" "completed_at DESC" Nothing)
      , script
          "create-archive-expires-at-index"
          (queueIndexSQL jobQueueArchiveTable "archive_expires_at" "archive_expires_at" Nothing)
      , script "create-archive-job-id-index" (queueIndexSQL jobQueueArchiveTable "archive_job_id" "job_id" Nothing)
      , script
          "create-archive-parent-id-index"
          (queueIndexSQL jobQueueArchiveTable "archive_parent_id" "parent_id" (Just "parent_id IS NOT NULL"))
      , script "create-archive-group-key-index" (queueIndexSQL jobQueueArchiveTable "archive_group_key" "group_key" Nothing)
      , -- Runs after the archive table exists. It alters that table too.
        script "add-trace-context-column" addTraceContextColumnSQL
      , script "add-claim-seq-column" addClaimSeqColumnSQL
      , script "create-groups-emptied-index" createGroupsEmptiedIndexSQL
      , script "create-group-retried-index" createJobQueueGroupRetriedIndexSQL
      , script "create-grouped-due-index" createJobQueueGroupedDueIndexSQL
      , script "create-group-in-flight-index" createJobQueueGroupInFlightIndexSQL
      , script "add-groups-ready-rank-columns" addGroupsReadyRankColumnsSQL
      , script (versioned "create-groups-trigger-functions" groupsTriggerFunctionsVersion) createGroupsTriggerFunctionsSQL
      , script "create-groups-triggers" createGroupsTriggersSQL
      , script "add-kind-column" addKindColumnSQL
      , script "add-backoff-column" addBackoffColumnSQL
      , script "migrate-ungrouped-due-ranking" migrateUngroupedDueRankingSQL
      , script "migrate-groups-due-ranking" migrateGroupsDueRankingSQL
      , script "migrate-groups-ready-rank" migrateGroupsReadyRankSQL
      ]
    concurrencyTriggers
      | tableConcurrency admission =
          [ script
              (versioned "create-concurrency-trigger-functions" concurrencyTriggerFunctionsVersion)
              createConcurrencyTriggerFunctionsSQL
          , script "create-concurrency-triggers-v2" createConcurrencyTriggersSQL
          ]
      | otherwise = []
    rateLimitTriggers
      | tableRateLimit admission =
          [ script
              (versioned "create-rate-limit-bucket-trigger-functions" rateLimitBucketTriggerFunctionsVersion)
              createRateLimitBucketTriggerFunctionsSQL
          , script "create-rate-limit-bucket-triggers-v2" createRateLimitBucketTriggersSQL
          ]
      | otherwise = []

    setJobQueueFillfactorSQL schema table = "ALTER TABLE " <> jobQueueTable schema table <> " SET (fillfactor = 100);"

-- | Whether a schema exists.
schemaExists :: PG.Connection -> SchemaName -> IO Bool
schemaExists conn schemaName =
  exists conn "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = ?)" (Only schemaName)
