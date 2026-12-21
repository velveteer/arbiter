-- | The worker side of cron. A payload's 'HasCron' instance declares its queue's schedules.
module Arbiter.Worker.Cron
  ( -- * Builders
    HasCron (..)
  , queueCronJobs
  , OverlapPolicy (..)
  , TickKind (..)

    -- * Schedule updates
  , validateCronScheduleUpdate
  , updateCronScheduleChecked

    -- * Next run
  , nextRunInTimezone
  , nextRunFromExpression

    -- * Testing internals

    -- | Exposed for the arbiter test suites. Not covered by the PVP.
  , CronJob (..)
  , BackfillPolicy (..)
  , cronJob
  , cronJobInTimezone
  , validateCronJobs
  , formatMinute
  , resolveTZ
  , matchesInTimezone
  , enumMinutes
  , truncateToMinute
  , enumerateCatchUpTicks
  , mkDedupKeyFromParts
  , computeDelayMicros
  , CronLog
  , newCronLog
  , runCronScheduler
  , processCronCatchUp
  , processRunRequests
  , initCronSchedules
  ) where

import Arbiter.Core.Cron (HasCron (..))

import Arbiter.Worker.Cron.Scheduler
  ( CronLog
  , computeDelayMicros
  , enumerateCatchUpTicks
  , initCronSchedules
  , mkDedupKeyFromParts
  , newCronLog
  , processCronCatchUp
  , processRunRequests
  , runCronScheduler
  )
import Arbiter.Worker.Cron.Types
  ( BackfillPolicy (..)
  , CronJob (..)
  , OverlapPolicy (..)
  , TickKind (..)
  , cronJob
  , cronJobInTimezone
  , enumMinutes
  , formatMinute
  , matchesInTimezone
  , nextRunFromExpression
  , nextRunInTimezone
  , queueCronJobs
  , resolveTZ
  , truncateToMinute
  , updateCronScheduleChecked
  , validateCronJobs
  , validateCronScheduleUpdate
  )
