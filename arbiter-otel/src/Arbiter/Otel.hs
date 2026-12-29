{-# LANGUAGE OverloadedStrings #-}

-- | OpenTelemetry for arbiter: traces, metrics and logs.
--
-- Spans and trace-context propagation are built in. This module is the SDK side.
-- Install a 'Telemetry' handle, then run instrumented pools with it:
--
-- @
-- import Arbiter.Hasql qualified as ArbH
-- import Arbiter.Otel qualified as Otel
--
-- Otel.withTelemetryFromEnv $ \\tel ->
--   Otel.runWorkerPoolsIn tel (ArbH.withHasqlDb AppRegistry connect) (emailCfg, imageCfg)
-- @
module Arbiter.Otel
  ( -- * Setup
    Telemetry (..)
  , ArbiterMeters
  , withTelemetry
  , withTelemetryIf
  , withTelemetryFromEnv
  , withExternalTelemetry
  , ExternalProviders (..)
  , defaultExternalProviders
  , telemetryLogConfig

    -- * Instrumenting a pool
  , instrumentPools
  , instrumentConfig

    -- * Running pools
  , runWorkerPools
  , runWorkerPoolsIn
  , runSelectedWorkerPools
  , runSelectedWorkerPoolsIn

    -- * Gauges
  , withGauges
  , startGauges

    -- * Metric names
  , MetricName (..)
  , metricName
  , arbiterMetricNames
  ) where

import Arbiter.Core.HighLevel qualified as Arb
import Arbiter.Core.MonadArbiter (MonadArbiter, RegistryOf, getSchema)
import Arbiter.Core.QueuePayload (QueuePayload)
import Arbiter.Core.QueueRegistry (RegistryTables, TableForPayload, registryQueueKinds)
import Arbiter.Core.Threads (labelArbiterThread)
import Arbiter.Worker (WorkerPools, foldMapWorkerPools, mapWorkerPools)
import Arbiter.Worker qualified as Worker
import Arbiter.Worker.Config (WorkerConfig (..), withHooks, withMaintenanceReport)
import Arbiter.Worker.Logger (LogConfig, defaultLogConfig)
import Data.Maybe (fromMaybe)
import Data.Monoid (First (..))
import Data.Text (Text)
import GHC.TypeLits (KnownSymbol)
import UnliftIO (MonadUnliftIO, withRunInIO)
import UnliftIO.Async (withAsync)

import Arbiter.Otel.Gauges (startGauges, withGaugeLoop)
import Arbiter.Otel.MetricNames (MetricName (..), arbiterMetricNames, metricName)
import Arbiter.Otel.Metrics (ArbiterMeters, otelHooks, otelMaintenance)
import Arbiter.Otel.Telemetry
  ( ExternalProviders (..)
  , Telemetry (..)
  , defaultExternalProviders
  , telemetryLogConfig
  , withExternalTelemetry
  , withTelemetry
  , withTelemetryFromEnv
  , withTelemetryIf
  )

-- | Give each pool lifecycle metrics and the telemetry log destination, and the run's
-- reaper maintenance metrics. A pool's registry queue name labels its metrics. Apply
-- it once.
instrumentPools
  :: (MonadUnliftIO m, WorkerPools m pools)
  => Telemetry
  -> pools
  -> Worker.WithMaintenance m pools
instrumentPools tel pools = Worker.withMaintenance reportMaintenance (mapWorkerPools (instrumentConfig tel) pools)
  where
    reportMaintenance = maybe id (withMaintenanceReport . otelMaintenance) (meters tel)

-- | Run the registry's depth and health gauges alongside @action@. Nothing is scanned
-- when the handle has metrics off.
withGauges
  :: forall m b
   . (MonadArbiter m, RegistryTables (RegistryOf m))
  => Telemetry
  -> LogConfig
  -> m b
  -> m b
withGauges tel baseLog action = do
  schema <- getSchema
  withRunInIO $ \runDb ->
    withGaugeLoop tel baseLog runDb schema (registryQueueKinds (RegistryOf m)) $
      \loop -> withAsync (labelArbiterThread "gauges" Nothing >> loop) (const (runDb action))

-- | 'Arbiter.Worker.runWorkerPools' with the pools instrumented and the gauges running.
-- Size a pool you open yourself with 'Arbiter.Worker.poolConfigForWorkers'.
runWorkerPools
  :: forall m pools
   . (MonadArbiter m, RegistryTables (RegistryOf m), WorkerPools m pools)
  => Telemetry
  -> pools
  -> m ()
runWorkerPools tel pools =
  withGauges tel (poolsLogConfig pools) (Worker.runWorkerPools (instrumentPools tel pools))

-- | 'Arbiter.Worker.runSelectedWorkerPools' with the pools instrumented and the gauges
-- running. Size a pool you open yourself with 'Arbiter.Worker.poolConfigForWorkers'.
runSelectedWorkerPools
  :: forall m pools
   . (MonadArbiter m, RegistryTables (RegistryOf m), WorkerPools m pools)
  => Telemetry
  -> [Text]
  -> pools
  -> m ()
runSelectedWorkerPools tel enabled pools =
  withGauges tel (poolsLogConfig pools) (Worker.runSelectedWorkerPools enabled (instrumentPools tel pools))

-- | 'Arbiter.Worker.runWorkerPoolsIn' with the pools instrumented and the gauges running.
runWorkerPoolsIn
  :: forall m pools
   . (MonadArbiter m, RegistryTables (RegistryOf m), WorkerPools m pools)
  => Telemetry
  -> Worker.DbBracket m
  -> pools
  -> IO ()
runWorkerPoolsIn tel withDb pools =
  Worker.runWorkerPoolsIn (withGaugesIn tel withDb pools) (instrumentPools tel pools)

-- | 'Arbiter.Worker.runSelectedWorkerPoolsIn' with the pools instrumented and the gauges
-- running.
runSelectedWorkerPoolsIn
  :: forall m pools
   . (MonadArbiter m, RegistryTables (RegistryOf m), WorkerPools m pools)
  => Telemetry
  -> [Text]
  -> Worker.DbBracket m
  -> pools
  -> IO ()
runSelectedWorkerPoolsIn tel enabled withDb pools =
  Worker.runSelectedWorkerPoolsIn enabled (withGaugesIn tel withDb pools) (instrumentPools tel pools)

-- | A database bracket that also runs the gauges around its body.
withGaugesIn
  :: forall m pools
   . (MonadArbiter m, RegistryTables (RegistryOf m), WorkerPools m pools)
  => Telemetry
  -> Worker.DbBracket m
  -> pools
  -> Worker.DbBracket m
withGaugesIn tel withDb pools poolCfg body =
  withDb poolCfg (\run -> body (run . withGauges tel (poolsLogConfig pools)))

-- | The first pool's log config, used as the gauge loop's base.
poolsLogConfig :: (WorkerPools m pools) => pools -> LogConfig
poolsLogConfig = fromMaybe defaultLogConfig . getFirst . foldMapWorkerPools (First . Just . logConfig)

-- | Lifecycle metrics and the telemetry log destination for one config, labelled by
-- the payload's registry queue. Maintenance metrics come from 'instrumentPools'.
instrumentConfig
  :: forall m payload
   . (KnownSymbol (TableForPayload payload (RegistryOf m)), MonadUnliftIO m, QueuePayload payload)
  => Telemetry
  -> WorkerConfig m payload
  -> WorkerConfig m payload
instrumentConfig tel = labelledConfig tel (Arb.queueTable payload m)

labelledConfig
  :: (MonadUnliftIO m, QueuePayload payload)
  => Telemetry
  -> Text
  -> WorkerConfig m payload
  -> WorkerConfig m payload
labelledConfig tel queue cfg =
  maybe id instrument (meters tel) $ cfg {logConfig = telemetryLogConfig tel (logConfig cfg)}
  where
    instrument meterSet = withHooks (otelHooks meterSet queue <>)
