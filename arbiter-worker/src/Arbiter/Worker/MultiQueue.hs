{-# LANGUAGE DataKinds #-}
{-# LANGUAGE DefaultSignatures #-}
{-# LANGUAGE FunctionalDependencies #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeFamilies #-}
{-# LANGUAGE UndecidableInstances #-}

-- | Naming, sizing, and coordinated lifecycle for multiple worker pools.
module Arbiter.Worker.MultiQueue
  ( WorkerPools (mapWorkerPools)
  , PoolPayload
  , foldMapWorkerPools
  , WithMaintenance
  , withMaintenance
  , workerPoolsMaintenance
  , WorkerPoolSelectionException (..)
  , shutdownWorkerPools
  , runWorkerPools
  , runSelectedWorkerPools
  , DbBracket
  , runWorkerPoolsIn
  , poolConfigForWorkers
  ) where

import Arbiter.Core.Exceptions (displayEx)
import Arbiter.Core.HighLevel (QueueOperation)
import Arbiter.Core.HighLevel qualified as Arb
import Arbiter.Core.JobResult (EncodeJobResult)
import Arbiter.Core.MonadArbiter (MonadArbiter (..), ResultOf)
import Arbiter.Core.PoolConfig (PoolConfig (..), defaultPoolConfig)
import Arbiter.Core.QueueRegistry (RegistryTables, TableForPayload)
import Arbiter.Core.Threads (labelArbiterThread)
import Control.Exception qualified as E
import Control.Monad.IO.Class (MonadIO, liftIO)
import Control.Monad.Trans.Class (lift)
import Control.Monad.Trans.Cont (ContT (..), evalContT)
import Data.Foldable (for_, traverse_)
import Data.Kind (Constraint, Type)
import Data.Maybe (fromMaybe, maybeToList)
import Data.Set qualified as Set
import Data.Text (Text)
import Data.Text qualified as T
import GHC.Generics (C, D, Generic (..), Generically (..), K1 (..), M1 (..), R, S, (:*:) (..))
import GHC.TypeLits (ErrorMessage (..), TypeError)
import UnliftIO (MonadUnliftIO, finally)
import UnliftIO.Async qualified as Async
import UnliftIO.STM qualified as STM

import Arbiter.Worker.Config
  ( MaintenanceConfig
  , WorkerConfig (..)
  , WorkerConfigException (..)
  , WorkerPoolCrashed (..)
  , defaultMaintenanceConfig
  , resetRuntime
  , validateMaintenanceConfig
  , workerStateVar
  )
import Arbiter.Worker.Cron.Types (queueCronJobs)
import Arbiter.Worker.EnabledQueues (WorkerPoolSelectionException (..), requestedQueues)
import Arbiter.Worker.Logger (LogLevel (..), tryLog, withIdentity, (.=))
import Arbiter.Worker.Pool (runWorkerPool, throwIfInvalid)
import Arbiter.Worker.Reaper (reaperLoop)
import Arbiter.Worker.Retry (spawnRetried)
import Arbiter.Worker.WorkerState (WorkerState (ShuttingDown))

-- | What a pool's payload needs to run.
type PoolPayload m payload = (EncodeJobResult (ResultOf m payload), QueueOperation m payload)

-- | One config, a tuple of them, or a record of them, at most one per queue:
--
-- @
-- Worker.runWorkerPools emailConfig
-- Worker.runWorkerPools (emailConfig, imageConfig)
--
-- data Workers = Workers
--   { email :: WorkerConfig App EmailPayload
--   , images :: WorkerConfig App ImagePayload
--   }
--   deriving stock (Generic)
--   deriving (WorkerPools App) via (Generically Workers)
--
-- workers <- Workers \<$\> Worker.transactionalWorkerConfig 5 processEmail \<*\> Worker.workerConfig 2 processImage
-- Worker.runWorkerPools workers
-- @
--
-- Tuples run to seven and nest for more. A record field holds a config, a tuple or
-- another record. A second pool for a queue is a type error that names the queue.
-- A run has one reaper for all its pools. Set it with 'withMaintenance', on the whole
-- value or on any part of it. A later part applies after an earlier one.
class WorkerPools m pools | pools -> m where
  -- | Change every pool's config, such as one setting for all of them.
  mapWorkerPools
    :: (forall payload. (PoolPayload m payload) => WorkerConfig m payload -> WorkerConfig m payload)
    -> pools
    -> pools
  default mapWorkerPools
    :: (GWorkerPools m (Rep pools), Generic pools)
    => (forall payload. (PoolPayload m payload) => WorkerConfig m payload -> WorkerConfig m payload)
    -> pools
    -> pools
  mapWorkerPools change = to . gMapWorkerPools change . from

  -- | The pools as a list, in pool order.
  poolList :: pools -> [NamedWorkerPool m]
  default poolList :: (GWorkerPools m (Rep pools), Generic pools) => pools -> [NamedWorkerPool m]
  poolList = gPoolList . from

  -- | The changes 'withMaintenance' made to the run's reaper settings, in pool order.
  adjustMaintenance :: pools -> MaintenanceConfig m -> MaintenanceConfig m
  default adjustMaintenance
    :: (GWorkerPools m (Rep pools), Generic pools) => pools -> MaintenanceConfig m -> MaintenanceConfig m
  adjustMaintenance = gAdjustMaintenance . from

-- | 'WorkerPools' over a record's generic representation.
class GWorkerPools m rep | rep -> m where
  gMapWorkerPools
    :: (forall payload. (PoolPayload m payload) => WorkerConfig m payload -> WorkerConfig m payload)
    -> rep x
    -> rep x
  gPoolList :: rep x -> [NamedWorkerPool m]
  gAdjustMaintenance :: rep x -> MaintenanceConfig m -> MaintenanceConfig m

instance (Distinct m (GPoolPayloads fields), GWorkerPools m fields) => GWorkerPools m (M1 D meta fields) where
  gMapWorkerPools change (M1 fields) = M1 (gMapWorkerPools change fields)
  gPoolList (M1 fields) = gPoolList fields
  gAdjustMaintenance (M1 fields) = gAdjustMaintenance fields

instance (GWorkerPools m fields) => GWorkerPools m (M1 C meta fields) where
  gMapWorkerPools change (M1 fields) = M1 (gMapWorkerPools change fields)
  gPoolList (M1 fields) = gPoolList fields
  gAdjustMaintenance (M1 fields) = gAdjustMaintenance fields

instance (GWorkerPools m left, GWorkerPools m right) => GWorkerPools m (left :*: right) where
  gMapWorkerPools change (left :*: right) = gMapWorkerPools change left :*: gMapWorkerPools change right
  gPoolList (left :*: right) = gPoolList left <> gPoolList right
  gAdjustMaintenance (left :*: right) = gAdjustMaintenance right . gAdjustMaintenance left

instance (WorkerPools m pools) => GWorkerPools m (M1 S meta (K1 R pools)) where
  gMapWorkerPools change (M1 (K1 pools)) = M1 (K1 (mapWorkerPools change pools))
  gPoolList (M1 (K1 pools)) = poolList pools
  gAdjustMaintenance (M1 (K1 pools)) = adjustMaintenance pools

-- | The payload types of a pool value's type, in pool order.
type family PoolPayloads (pools :: Type) :: [Type] where
  PoolPayloads (WorkerConfig _m payload) = '[payload]
  PoolPayloads (WithMaintenance _m pools) = PoolPayloads pools
  PoolPayloads (a, b) = Append (PoolPayloads a) (PoolPayloads b)
  PoolPayloads (a, b, c) = Append (PoolPayloads a) (PoolPayloads (b, c))
  PoolPayloads (a, b, c, d) = Append (PoolPayloads a) (PoolPayloads (b, c, d))
  PoolPayloads (a, b, c, d, e) = Append (PoolPayloads a) (PoolPayloads (b, c, d, e))
  PoolPayloads (a, b, c, d, e, f) = Append (PoolPayloads a) (PoolPayloads (b, c, d, e, f))
  PoolPayloads (a, b, c, d, e, f, g) = Append (PoolPayloads a) (PoolPayloads (b, c, d, e, f, g))
  PoolPayloads (Generically pools) = GPoolPayloads (Rep pools)
  PoolPayloads pools = GPoolPayloads (Rep pools)

-- | The payload types of a record's fields, in field order.
type family GPoolPayloads (rep :: Type -> Type) :: [Type] where
  GPoolPayloads (M1 _ _ fields) = GPoolPayloads fields
  GPoolPayloads (left :*: right) = Append (GPoolPayloads left) (GPoolPayloads right)
  GPoolPayloads (K1 _ pools) = PoolPayloads pools

-- | A record of pools, for @DerivingVia@.
instance (GWorkerPools m (Rep pools), Generic pools) => WorkerPools m (Generically pools) where
  mapWorkerPools change (Generically pools) = Generically (to (gMapWorkerPools change (from pools)))
  poolList (Generically pools) = gPoolList (from pools)
  adjustMaintenance (Generically pools) = gAdjustMaintenance (from pools)

instance (PoolPayload m payload) => WorkerPools m (WorkerConfig m payload) where
  mapWorkerPools change = change
  poolList cfg = [NamedWorkerPool (Arb.queueTable payload m) cfg]
  adjustMaintenance _ = id

instance (Distinct m (PoolPayloads (a, b)), WorkerPools m a, WorkerPools m b) => WorkerPools m (a, b) where
  mapWorkerPools change (a, b) = (mapWorkerPools change a, mapWorkerPools change b)
  poolList (a, b) = poolList a <> poolList b
  adjustMaintenance (a, b) = adjustMaintenance b . adjustMaintenance a

instance (Distinct m (PoolPayloads (a, b, c)), WorkerPools m a, WorkerPools m b, WorkerPools m c) => WorkerPools m (a, b, c) where
  mapWorkerPools change (a, b, c) = (mapWorkerPools change a, mapWorkerPools change b, mapWorkerPools change c)
  poolList (a, b, c) = poolList a <> poolList b <> poolList c
  adjustMaintenance (a, b, c) = adjustMaintenance c . adjustMaintenance b . adjustMaintenance a

instance
  (Distinct m (PoolPayloads (a, b, c, d)), WorkerPools m a, WorkerPools m b, WorkerPools m c, WorkerPools m d)
  => WorkerPools m (a, b, c, d)
  where
  mapWorkerPools change (a, b, c, d) = (mapWorkerPools change a, mapWorkerPools change b, mapWorkerPools change c, mapWorkerPools change d)
  poolList (a, b, c, d) = poolList a <> poolList b <> poolList c <> poolList d
  adjustMaintenance (a, b, c, d) = adjustMaintenance d . adjustMaintenance c . adjustMaintenance b . adjustMaintenance a

instance
  ( Distinct m (PoolPayloads (a, b, c, d, e))
  , WorkerPools m a
  , WorkerPools m b
  , WorkerPools m c
  , WorkerPools m d
  , WorkerPools m e
  )
  => WorkerPools m (a, b, c, d, e)
  where
  mapWorkerPools change (a, b, c, d, e) =
    ( mapWorkerPools change a
    , mapWorkerPools change b
    , mapWorkerPools change c
    , mapWorkerPools change d
    , mapWorkerPools change e
    )
  poolList (a, b, c, d, e) = poolList a <> poolList b <> poolList c <> poolList d <> poolList e
  adjustMaintenance (a, b, c, d, e) = adjustMaintenance e . adjustMaintenance d . adjustMaintenance c . adjustMaintenance b . adjustMaintenance a

instance
  ( Distinct m (PoolPayloads (a, b, c, d, e, f))
  , WorkerPools m a
  , WorkerPools m b
  , WorkerPools m c
  , WorkerPools m d
  , WorkerPools m e
  , WorkerPools m f
  )
  => WorkerPools m (a, b, c, d, e, f)
  where
  mapWorkerPools change (a, b, c, d, e, f) =
    ( mapWorkerPools change a
    , mapWorkerPools change b
    , mapWorkerPools change c
    , mapWorkerPools change d
    , mapWorkerPools change e
    , mapWorkerPools change f
    )
  poolList (a, b, c, d, e, f) = poolList a <> poolList b <> poolList c <> poolList d <> poolList e <> poolList f
  adjustMaintenance (a, b, c, d, e, f) =
    adjustMaintenance f
      . adjustMaintenance e
      . adjustMaintenance d
      . adjustMaintenance c
      . adjustMaintenance b
      . adjustMaintenance a

instance
  ( Distinct m (PoolPayloads (a, b, c, d, e, f, g))
  , WorkerPools m a
  , WorkerPools m b
  , WorkerPools m c
  , WorkerPools m d
  , WorkerPools m e
  , WorkerPools m f
  , WorkerPools m g
  )
  => WorkerPools m (a, b, c, d, e, f, g)
  where
  mapWorkerPools change (a, b, c, d, e, f, g) =
    ( mapWorkerPools change a
    , mapWorkerPools change b
    , mapWorkerPools change c
    , mapWorkerPools change d
    , mapWorkerPools change e
    , mapWorkerPools change f
    , mapWorkerPools change g
    )
  poolList (a, b, c, d, e, f, g) = poolList a <> poolList b <> poolList c <> poolList d <> poolList e <> poolList f <> poolList g
  adjustMaintenance (a, b, c, d, e, f, g) =
    adjustMaintenance g
      . adjustMaintenance f
      . adjustMaintenance e
      . adjustMaintenance d
      . adjustMaintenance c
      . adjustMaintenance b
      . adjustMaintenance a

-- | Pools with changes to their run's reaper settings. Built by 'withMaintenance'.
data WithMaintenance m pools = WithMaintenance (MaintenanceConfig m -> MaintenanceConfig m) pools

instance (WorkerPools m pools) => WorkerPools m (WithMaintenance m pools) where
  mapWorkerPools change (WithMaintenance adjust pools) = WithMaintenance adjust (mapWorkerPools change pools)
  poolList (WithMaintenance _ pools) = poolList pools
  adjustMaintenance (WithMaintenance adjust pools) = adjust . adjustMaintenance pools

-- | Change the reaper settings of a run. A run has one reaper, whatever its number
-- of pools, so a change on one part applies to all of them. Wrap the value you run:
--
-- @
-- Worker.runWorkerPools (Worker.withMaintenance (\\cfg -> cfg {Worker.maintenanceTimeout = 60}) workers)
-- @
withMaintenance :: (MaintenanceConfig m -> MaintenanceConfig m) -> pools -> WithMaintenance m pools
withMaintenance = WithMaintenance

-- | The reaper settings a run of these pools uses.
workerPoolsMaintenance :: (Applicative m, WorkerPools m pools) => pools -> MaintenanceConfig m
workerPoolsMaintenance pools = adjustMaintenance pools defaultMaintenanceConfig

-- | Throw 'WorkerConfigException' for invalid reaper settings.
throwIfInvalidMaintenance :: (MonadIO n) => MaintenanceConfig m -> n ()
throwIfInvalidMaintenance = either (liftIO . E.throwIO . WorkerConfigException) pure . validateMaintenanceConfig

-- | The payload lists end to end.
type family Append (xs :: [Type]) (ys :: [Type]) :: [Type] where
  Append '[] ys = ys
  Append (x ': xs) ys = x ': Append xs ys

-- | No payload appears twice.
type family Distinct (m :: Type -> Type) (payloads :: [Type]) :: Constraint where
  Distinct _ '[] = ()
  Distinct m (payload ': payloads) = (NotInPools m payload payloads, Distinct m payloads)

-- | No pool for @payload@ among @payloads@.
type family NotInPools (m :: Type -> Type) (payload :: Type) (payloads :: [Type]) :: Constraint where
  NotInPools _ _ '[] = ()
  NotInPools m payload (payload ': _) =
    TypeError ('Text "More than one worker pool for queue " ':<>: 'ShowType (TableForPayload payload (RegistryOf m)))
  NotInPools m payload (_ ': payloads) = NotInPools m payload payloads

-- | Combine a summary of each pool's config, in pool order.
foldMapWorkerPools
  :: (Monoid r, WorkerPools m pools)
  => (forall payload. (PoolPayload m payload) => WorkerConfig m payload -> r)
  -> pools
  -> r
foldMapWorkerPools summarize pools = mconcat [summarize cfg | NamedWorkerPool _ cfg <- poolList pools]

-- | Throw 'WorkerConfigException' for an invalid pool config.
throwIfInvalidNamed :: (MonadIO n) => NamedWorkerPool m -> n ()
throwIfInvalidNamed (NamedWorkerPool _ cfg) = throwIfInvalid cfg

-- | One pool with its queue name, for the runtime plumbing.
data NamedWorkerPool m
  = forall payload.
  (PoolPayload m payload) =>
  NamedWorkerPool
  { workerPoolName :: Text
  , _workerPoolConfig :: WorkerConfig m payload
  }

-- | Open a database pool of the given size and run the body with a function that runs
-- @m@ actions over it. @withSimpleDb@ and @withHasqlDb@, applied to their registry
-- and connection settings, are brackets that close the pool when the body returns. A
-- bracket for an application monad can be a top-level definition:
--
-- @
-- withApp :: DbBracket AppM
-- withApp poolCfg body =
--   bracket (openPool poolCfg) closePool $ \pool -> body (runAppM pool)
-- @
type DbBracket m = PoolConfig -> ((forall a. m a -> IO a) -> IO ()) -> IO ()

-- | Run the pools selected by @ARBITER_ENABLED_QUEUES@ over a database pool sized for
-- them. Unset or blank @ARBITER_ENABLED_QUEUES@ runs every pool. The bracket gets the
-- 'poolConfigForWorkers' size:
--
-- @
-- Worker.runWorkerPoolsIn (ArbS.withSimpleDb AppRegistry connStr) workers
-- @
--
-- Throws as 'runWorkerPools' and 'poolConfigForWorkers' do. A bad selection or config
-- throws before the bracket opens.
runWorkerPoolsIn
  :: forall m pools
   . (MonadUnliftIO m, RegistryTables (RegistryOf m), WorkerPools m pools)
  => DbBracket m
  -> pools
  -> IO ()
runWorkerPoolsIn withDb pools = do
  selected <- selectFromEnvironment pools
  throwIfInvalidMaintenance maintenance
  withDb (poolConfigFor selected) (\run -> run (runPools maintenance selected))
  where
    maintenance = workerPoolsMaintenance pools

-- | Run the pools selected by @ARBITER_ENABLED_QUEUES@, or every configured
-- pool when it is unset or blank. Throws 'WorkerPoolSelectionException' when
-- @ARBITER_ENABLED_QUEUES@ has an unknown name or names no queues, for a selected
-- queue with no pool, or when no pool is selected, and
-- 'Arbiter.Worker.Config.WorkerConfigException' for an invalid selected pool config
-- or reaper settings, before any pool starts. A pool thread or the reaper dying winds
-- down every pool, then 'Arbiter.Worker.Config.WorkerPoolCrashed' is thrown.
runWorkerPools
  :: forall m pools
   . (MonadUnliftIO m, RegistryTables (RegistryOf m), WorkerPools m pools)
  => pools
  -> m ()
runWorkerPools pools = do
  selected <- liftIO (selectFromEnvironment pools)
  throwIfInvalidMaintenance maintenance
  runPools maintenance selected
  where
    maintenance = workerPoolsMaintenance pools

-- | Signal graceful shutdown to every pool atomically.
shutdownWorkerPools :: (MonadIO m, WorkerPools m' pools) => pools -> m ()
shutdownWorkerPools = shutdownPools . poolList

-- | 'shutdownWorkerPools' over listed pools.
shutdownPools :: (MonadIO m) => [NamedWorkerPool m'] -> m ()
shutdownPools pools =
  STM.atomically $
    traverse_ (`STM.writeTVar` ShuttingDown) [workerStateVar cfg | NamedWorkerPool _ cfg <- pools]

-- | Run only named pools. A pool that exits winds down its peers. After every peer has
-- been joined, the failure of the first failed pool in list order is rethrown. Throws
-- 'WorkerPoolSelectionException' for a name with no pool, or when no pool is selected,
-- and 'Arbiter.Worker.Config.WorkerConfigException' for an invalid selected pool config
-- or reaper settings, before any pool starts. A pool thread or the reaper dying winds
-- down every pool, then 'Arbiter.Worker.Config.WorkerPoolCrashed' is thrown.
runSelectedWorkerPools
  :: forall m pools
   . (MonadUnliftIO m, RegistryTables (RegistryOf m), WorkerPools m pools)
  => [Text]
  -> pools
  -> m ()
runSelectedWorkerPools enabled pools = do
  selected <- either (liftIO . E.throwIO) pure (selectPools enabled (poolList pools))
  traverse_ throwIfInvalidNamed selected
  throwIfInvalidMaintenance maintenance
  runPools maintenance selected
  where
    maintenance = workerPoolsMaintenance pools

-- | Run already selected pools together with one reaper, then reset each pool's
-- runtime once every pool has ended. The reaper logs through the first pool's log
-- config and stops with the pools. A reaper that dies winds down every pool, then
-- 'WorkerPoolCrashed' is thrown.
runPools
  :: forall m
   . (MonadUnliftIO m, RegistryTables (RegistryOf m))
  => MaintenanceConfig m
  -> [NamedWorkerPool m]
  -> m ()
runPools maintenance selected = runAll `finally` traverse_ (\(NamedWorkerPool _ cfg) -> resetRuntime cfg) selected
  where
    runAll = evalContT $ do
      reaper <- case selected of
        NamedWorkerPool _ first : _ ->
          fmap (Just . (logConfig first,))
            . spawnRetried (workerStateVar first) (logConfig first) Nothing "Reaper"
            $ reaperLoop (logConfig first) maintenance
        [] -> pure Nothing
      asyncs <- traverse withPoolAsync selected
      lift $ do
        (_, firstExit) <- Async.waitAnyCatch (asyncs <> map snd (maybeToList reaper))
        for_ reaper $ \(logCfg, thread) -> do
          let logDeath = tryLog logCfg Error . ("Reaper died, shutting down every pool: " <>) . displayEx
          Async.poll thread >>= traverse_ (either logDeath pure)
        shutdownPools selected
        poolExits <- traverse Async.waitCatch asyncs
        either (liftIO . E.throwIO) pure (sequence_ poolExits)
        -- No pool failed, which leaves the reaper as the only possible failure.
        either (liftIO . E.throwIO . WorkerPoolCrashed) pure firstExit

    withPoolAsync :: NamedWorkerPool m -> ContT () m (Async.Async ())
    withPoolAsync (NamedWorkerPool name cfg) =
      let cfg' = cfg {logConfig = withIdentity ("pool" .= name) (logConfig cfg)}
       in ContT $ Async.withAsync (labelArbiterThread "pool" (Just name) >> runWorkerPool cfg')

-- | Pool connections per handler thread of an enabled pool.
connectionsPerWorker :: Int
connectionsPerWorker = 1

-- | Pool connections for an enabled pool's background threads: the dispatcher,
-- the job heartbeat guard and its one abandoned extension, and the worker heartbeat.
backgroundConnections :: Int
backgroundConnections = 4

-- | Pool connections for the run's reaper.
reaperConnections :: Int
reaperConnections = 1

-- | Pool connections for a pool's cron scheduler.
cronConnections :: Int
cronConnections = 1

-- | Pool connections for the listener.
listenerConnections :: Int
listenerConnections = 1

-- | Pool connections for arbiter-otel's gauge loop, which runs its queries one at a time.
gaugeConnections :: Int
gaugeConnections = 1

-- | A single-stripe connection pool sized for the selected pools' threads, the reaper,
-- the listener and arbiter-otel's gauge loop. Selects as 'runWorkerPools' does, and
-- throws its exceptions.
poolConfigForWorkers
  :: forall m pools
   . (RegistryTables (RegistryOf m), WorkerPools m pools)
  => pools
  -> IO PoolConfig
poolConfigForWorkers pools = poolConfigFor <$> selectFromEnvironment pools

-- | The pool config for selected pools.
poolConfigFor :: [NamedWorkerPool m] -> PoolConfig
poolConfigFor selected =
  defaultPoolConfig
    { poolSize =
        sum (map poolConnections selected)
          + reaperConnections
          + listenerConnections
          + gaugeConnections
    }

-- | Pool connections one enabled worker pool needs.
poolConnections :: NamedWorkerPool m -> Int
poolConnections (NamedWorkerPool _ (cfg :: WorkerConfig m payload)) =
  connectionsPerWorker * workerCount cfg
    + backgroundConnections
    + (if cronEnabled cfg && not (null (queueCronJobs @payload)) then cronConnections else 0)

-- | The pools @ARBITER_ENABLED_QUEUES@ selects, or every pool when it is unset or
-- blank. Throws for a bad selection or an invalid selected config.
selectFromEnvironment
  :: forall m pools
   . (RegistryTables (RegistryOf m), WorkerPools m pools)
  => pools
  -> IO [NamedWorkerPool m]
selectFromEnvironment pools = do
  requested <- requestedQueues (RegistryOf m)
  let listed = poolList pools
  selected <- either E.throwIO pure (selectPools (fromMaybe (map workerPoolName listed) requested) listed)
  traverse_ throwIfInvalidNamed selected
  pure selected

-- | The named pools, in pool order. Fails for a name with no pool, or when nothing is
-- selected.
selectPools :: [Text] -> [NamedWorkerPool m] -> Either WorkerPoolSelectionException [NamedWorkerPool m]
selectPools enabled pools
  | not (null missing) =
      Left . WorkerPoolSelectionException $ "No worker pool configured for: " <> T.intercalate ", " missing
  | null selected = Left (WorkerPoolSelectionException "No worker pools selected")
  | otherwise = Right selected
  where
    missing = Set.toList (Set.fromList enabled `Set.difference` Set.fromList (map workerPoolName pools))
    selected = filter ((`elem` enabled) . workerPoolName) pools
