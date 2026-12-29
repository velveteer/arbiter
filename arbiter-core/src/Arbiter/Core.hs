{-# LANGUAGE DuplicateRecordFields #-}

-- | Re-exports commonly used Arbiter functionality.
module Arbiter.Core
  ( -- * Core types
    module Arbiter.Core.Job.DLQ
  , module Arbiter.Core.Job.Insert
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

    -- | Operator functions are in "Arbiter.Core.Admin".
  , module Arbiter.Core.HighLevel

    -- * Job tree DSL
  , module Arbiter.Core.JobTree

    -- * Job results
  , module Arbiter.Core.JobResult

    -- * Archived jobs
  , ArchiveJob (..)
  , ArchiveId (..)

    -- * Schema names
  , SchemaName
  , TableName

    -- * Exceptions
  , module Arbiter.Core.Exceptions

    -- * Cron schedules
  , module Arbiter.Core.Cron

    -- * Connection pool settings
  , module Arbiter.Core.PoolConfig

    -- * Listener

    -- | 'Arbiter.Core.Listen.Notification' collides with @Database.PostgreSQL.Simple.Notification@.
    -- Import it from @Arbiter.Core.Listen@.
  , Listener
  , ListenConfig (listenReplyTimeout)
  , defaultListenConfig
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
import Arbiter.Core.Cron
import Arbiter.Core.Exceptions hiding
  ( displayEx
  , namedJobIds
  , orThrowInternal
  , orThrowParsing
  , refuseAborted
  , throwInternal
  , throwJobGone
  , throwJobGoneIds
  , throwParsing
  , throwScopedFailure
  )
import Arbiter.Core.HighLevel
import Arbiter.Core.Job.Archive (ArchiveId (..), ArchiveJob (..))
import Arbiter.Core.Job.DLQ
import Arbiter.Core.Job.Insert
import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.Job.Types hiding (JobRecord, PayloadColumns (..), dedupParts)
import Arbiter.Core.JobResult
import Arbiter.Core.JobTree hiding (insertJobTree) -- use HighLevel.insertJobTree
import Arbiter.Core.Listen
  ( HubLog (..)
  , ListenConfig (listenReplyTimeout)
  , ListenConn (..)
  , Listener
  , defaultListenConfig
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
  , refuseNul
  , runCodec
  , storedBytes
  )
import Arbiter.Core.PoolConfig
import Arbiter.Core.QueueRegistry
