{-# LANGUAGE DuplicateRecordFields #-}

-- | Re-exports commonly used Arbiter functionality.
module Arbiter.Core
  ( -- * Core types
    module Arbiter.Core.Job.DLQ
  , module Arbiter.Core.Job.Types
  , module Arbiter.Core.MonadArbiter
  , module Arbiter.Core.QueueRegistry

    -- * Retry backoff
  , RetryBackoff (..)
  , BackoffStrategy (..)
  , Jitter (..)
  , ExponentialConfig (..)
  , LinearConfig (..)
  , exponentialBackoff
  , linearBackoff
  , constantBackoff
  , withJitter
  , defaultBackoff

    -- * High-level operations

    -- | The admin row records share field names with each other and with 'Job'.
    -- Unqualified use needs @DuplicateRecordFields@ or @OverloadedRecordDot@.
  , module Arbiter.Core.HighLevel

    -- * Job tree DSL
  , module Arbiter.Core.JobTree

    -- * Job results
  , module Arbiter.Core.JobResult

    -- * Archived jobs
  , ArchiveJob (..)

    -- * Schema names
  , SchemaName
  , TableName

    -- * Exceptions
  , module Arbiter.Core.Exceptions

    -- * Payload feature classes
  , HasRateLimit (..)
  , HasConcurrency (..)

    -- * Cron schedules

    -- | 'Arbiter.Core.Cron.TickKind' collides with 'Arbiter.Core.Worker.WorkerHealth'.
    -- Import it from @Arbiter.Core.Cron@ or @Arbiter.Worker@. 'Arbiter.Core.Cron.RegistryCron'
    -- is in @Arbiter.Core.Cron@.
  , module Arbiter.Core.Cron

    -- * Cron schedule and worker health helpers
  , effectiveExpression
  , effectiveOverlap
  , effectiveTimezone
  , workerHealthFromText
  , workerHealthToText

    -- * Connection pool settings
  , module Arbiter.Core.PoolConfig

    -- * Listener

    -- | 'Arbiter.Core.Listen.Notification' collides with @Database.PostgreSQL.Simple.Notification@.
    -- Import it from @Arbiter.Core.Listen@.
  , Listener
  , ListenConn (..)
  , HubLog (..)
  , withChannels
  , newListener
  ) where

import Arbiter.Core.Backoff
  ( BackoffStrategy (..)
  , ExponentialConfig (..)
  , Jitter (..)
  , LinearConfig (..)
  , RetryBackoff (..)
  , constantBackoff
  , defaultBackoff
  , exponentialBackoff
  , linearBackoff
  , withJitter
  )
import Arbiter.Core.Concurrency.Spec (HasConcurrency (..))
import Arbiter.Core.Cron hiding (RegistryCron (..), TickKind (..))
import Arbiter.Core.CronSchedule
  ( effectiveExpression
  , effectiveOverlap
  , effectiveTimezone
  )
import Arbiter.Core.Exceptions hiding
  ( displayEx
  , namedJobIds
  , orThrowInternal
  , orThrowParsing
  , throwInternal
  , throwJobGone
  , throwJobGoneIds
  , throwParsing
  , throwScopedFailure
  )
import Arbiter.Core.HighLevel
import Arbiter.Core.Job.Archive (ArchiveJob (..))
import Arbiter.Core.Job.DLQ
import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.Job.Types hiding (JobRecord, PayloadColumns (..), dedupParts)
import Arbiter.Core.JobResult
import Arbiter.Core.JobTree hiding (insertJobTree) -- use HighLevel.insertJobTree
import Arbiter.Core.Listen
  ( HubLog (..)
  , ListenConn (..)
  , Listener
  , newListener
  , withChannels
  )
import Arbiter.Core.MonadArbiter hiding
  ( Col (..)
  , NullCol (..)
  , ParamType (..)
  , Params
  , Piece (..)
  , Query (..)
  , RowCodec
  , SomeParam (..)
  , Stored (..)
  , countOr0
  , countOr0Prepared
  , mkQuery
  , queryAny
  , queryMaybe
  , runCodec
  , storedBytes
  )
import Arbiter.Core.PoolConfig
import Arbiter.Core.QueueRegistry
import Arbiter.Core.RateLimit.Spec (HasRateLimit (..))
import Arbiter.Core.Worker (workerHealthFromText, workerHealthToText)
