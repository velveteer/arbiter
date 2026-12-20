-- | Public worker API: pools, job results, configuration, logging, maintenance,
-- and cron.
module Arbiter.Worker
  ( -- * Running worker pools
    module Arbiter.Worker.MultiQueue
  , getEnabledQueues

    -- * Job results
  , module Arbiter.Core.JobResult
  , childResults
  , mergedChildResults
  , mergeChildResults
  , storeJobResult
  , storeEncodedResult

    -- * Configuration
  , WorkerConfig (..)
  , workerId
  , transactionalWorkerConfig
  , manualWorkerConfig
  , batchedWorkerConfig
  , withHooks
  , HandlerMode (..)
  , handlerBatchSize
  , ResultOf
  , WorkerConfigException (..)
  , WorkerPoolCrashed (..)
  , validateWorkerConfig

    -- * Batch callbacks
  , BatchCallbacks (..)
  , hoistBatchCallbacks

    -- * Worker state
  , WorkerState (..)
  , shutdownWorkerPool
  , getWorkerState
  , getListenerReady
  , readEffectiveState

    -- * Logging
  , LogConfig (..)
  , LogDestination (..)
  , defaultLogConfig
  , silentLogConfig
  , LogLevel (..)
  , Pair
  , (.=)

    -- * Maintenance
  , MaintenanceConfig (..)
  , defaultMaintenanceConfig
  , withMaintenanceReport
  , validateMaintenanceConfig
  , runMaintenancePass
  , MaintenanceOp (..)
  , maintenanceOpName

    -- * Cron
  , CronBuilder (..)
  , QueueCron
  , OverlapPolicy (..)
  , TickKind (..)
  , validateCronScheduleUpdate
  , updateCronScheduleChecked
  ) where

import Arbiter.Core.JobResult

import Arbiter.Worker.Config
  ( BatchCallbacks (..)
  , HandlerMode (..)
  , MaintenanceConfig (..)
  , MaintenanceOp (..)
  , ResultOf
  , WorkerConfig (..)
  , WorkerConfigException (..)
  , WorkerPoolCrashed (..)
  , batchedWorkerConfig
  , defaultMaintenanceConfig
  , getListenerReady
  , getWorkerState
  , handlerBatchSize
  , hoistBatchCallbacks
  , maintenanceOpName
  , manualWorkerConfig
  , readEffectiveState
  , shutdownWorkerPool
  , transactionalWorkerConfig
  , validateMaintenanceConfig
  , validateWorkerConfig
  , withHooks
  , withMaintenanceReport
  , workerId
  )
import Arbiter.Worker.Cron.Types
  ( CronBuilder (..)
  , OverlapPolicy (..)
  , QueueCron
  , TickKind (..)
  , updateCronScheduleChecked
  , validateCronScheduleUpdate
  )
import Arbiter.Worker.EnabledQueues (getEnabledQueues)
import Arbiter.Worker.Logger
  ( LogConfig (..)
  , LogDestination (..)
  , LogLevel (..)
  , Pair
  , defaultLogConfig
  , silentLogConfig
  , (.=)
  )
import Arbiter.Worker.MultiQueue
import Arbiter.Worker.Reaper (runMaintenancePass)
import Arbiter.Worker.Results (childResults, mergeChildResults, mergedChildResults, storeEncodedResult, storeJobResult)
import Arbiter.Worker.WorkerState (WorkerState (..))
