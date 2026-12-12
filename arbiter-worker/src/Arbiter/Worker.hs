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
  , validateWorkerConfig
  , module Arbiter.Worker.BackoffStrategy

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
  , defaultMaintenanceSparseInterval
  , defaultMaintenanceBucketIdle
  , defaultMaintenanceTimeout
  , runMaintenancePass
  , MaintenancePace (..)
  , MaintenanceOp (..)
  , maintenanceOpName

    -- * Cron
  , CronJob (..)
  , OverlapPolicy (..)
  , BackfillPolicy (..)
  , TickKind (..)
  , cronJob
  , cronJobInTimezone
  , overlapPolicyToText
  , overlapPolicyFromText
  , validateCronScheduleUpdate
  , updateCronScheduleChecked
  ) where

import Arbiter.Core.JobResult

import Arbiter.Worker.BackoffStrategy
import Arbiter.Worker.Config
  ( BatchCallbacks (..)
  , HandlerMode (..)
  , MaintenanceConfig (..)
  , MaintenanceOp (..)
  , ResultOf
  , WorkerConfig (..)
  , WorkerConfigException (..)
  , batchedWorkerConfig
  , defaultMaintenanceBucketIdle
  , defaultMaintenanceConfig
  , defaultMaintenanceSparseInterval
  , defaultMaintenanceTimeout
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
  ( BackfillPolicy (..)
  , CronJob (..)
  , OverlapPolicy (..)
  , TickKind (..)
  , cronJob
  , cronJobInTimezone
  , overlapPolicyFromText
  , overlapPolicyToText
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
import Arbiter.Worker.Reaper (MaintenancePace (..), runMaintenancePass)
import Arbiter.Worker.Results (childResults, mergeChildResults, mergedChildResults, storeEncodedResult, storeJobResult)
import Arbiter.Worker.WorkerState (WorkerState (..))
