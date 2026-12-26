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
  , workerConfig
  , OutcomeHandler
  , Outcome (..)
  , done
  , hoistOutcome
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
  , QueuePayload (..)
  , OverlapPolicy (..)
  , Tick (..)
  , TickKind (..)
  , validateCronScheduleUpdate
  , updateCronScheduleChecked
  ) where

import Arbiter.Core.JobResult
import Arbiter.Core.QueuePayload (QueuePayload (..))

import Arbiter.Worker.Config
  ( BatchCallbacks (..)
  , HandlerMode (..)
  , MaintenanceConfig (..)
  , MaintenanceOp (..)
  , Outcome (..)
  , OutcomeHandler
  , ResultOf
  , WorkerConfig (..)
  , WorkerConfigException (..)
  , WorkerPoolCrashed (..)
  , batchedWorkerConfig
  , defaultMaintenanceConfig
  , done
  , getListenerReady
  , getWorkerState
  , handlerBatchSize
  , hoistBatchCallbacks
  , hoistOutcome
  , maintenanceOpName
  , readEffectiveState
  , shutdownWorkerPool
  , transactionalWorkerConfig
  , validateMaintenanceConfig
  , validateWorkerConfig
  , withHooks
  , withMaintenanceReport
  , workerConfig
  , workerId
  )
import Arbiter.Worker.Cron.Types
  ( OverlapPolicy (..)
  , Tick (..)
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
