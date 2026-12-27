{-# LANGUAGE OverloadedStrings #-}

-- | Lease extension, retry and release.
module Arbiter.Core.Operations.Visibility
  ( setVisibilityTimeout
  , VisibilityUpdateInfo (..)
  , setVisibilityTimeoutBatch
  , updateJobForRetry
  , releaseJob
  , releaseJobsBatch
  ) where

import Data.Int (Int64)
import Data.Text (Text)
import Data.Time (NominalDiffTime)
import Data.UUID.Types (UUID)
import GHC.Generics (Generic)

import Arbiter.Core.Backoff (maxRetryDelay)
import Arbiter.Core.Codec (Col (..), RowCodec, col, ncol)
import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.Job.Types (ClaimSeq, JobId (..), JobRead, attempts, claimSeq, primaryKey)
import Arbiter.Core.MonadArbiter (MonadArbiter, countOr0)
import Arbiter.Core.MonadArbiter qualified as MA
import Arbiter.Core.Sql.Lifecycle qualified as Tmpl
import Arbiter.Core.Sql.Query qualified as Q

visibilityUpdateCodec :: RowCodec VisibilityUpdateInfo
visibilityUpdateCodec =
  VisibilityUpdateInfo
    <$> col "id" CInt8
    <*> col "was_heartbeated" CBool
    <*> ncol "current_db_claim_seq" CInt8
    <*> col "cancel_requested" CBool
    <*> col "suspended" CBool
    <*> ncol "claimed_by" CUuid

-- | Extend a job's visibility timeout. Matches the claim token only.
setVisibilityTimeout
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> NominalDiffTime
  -- ^ Timeout in seconds
  -> JobRead payload
  -> m Int64
  -- ^ Rows updated. 0 for a row that is gone, reclaimed, voided or suspended, and for an
  -- extension of a cancel-flagged row, a visible unheld row, a cleared lease or a lapsed
  -- lease beside another claim's live one.
setVisibilityTimeout schemaName tableName timeout job =
  countOr0
    (Tmpl.setVisibilityTimeoutSQL schemaName tableName (realToFrac timeout) (unJobId (primaryKey job)) (claimSeq job))

-- | What a batch visibility update found for one job.
data VisibilityUpdateInfo = VisibilityUpdateInfo
  { vuiJobId :: Int64
  -- ^ The job this row is for.
  , vuiWasHeartbeated :: Bool
  -- ^ Whether the update extended this row.
  , vuiCurrentDbClaimSeq :: Maybe ClaimSeq
  -- ^ The row's claim token now. 'Nothing' when the row is gone.
  , vuiCancelRequested :: Bool
  -- ^ 'True' when a force-cancel has flagged this job.
  , vuiSuspended :: Bool
  -- ^ 'True' when the row is suspended.
  , vuiClaimedBy :: Maybe UUID
  -- ^ Who holds the row's claim now.
  }
  deriving stock (Eq, Generic, Show)

-- | 'setVisibilityTimeout' over a batch, reporting each row through 'VisibilityUpdateInfo'.
-- Each row must also match its holder. A row whose row lock is busy is not changed, nor
-- is a lease cleared while its group summary is busy.
setVisibilityTimeoutBatch
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> NominalDiffTime
  -- ^ Timeout in seconds
  -> [JobRead payload]
  -> m [VisibilityUpdateInfo]
  -- ^ One status record per job targeted.
setVisibilityTimeoutBatch _ _ _ [] = pure []
setVisibilityTimeoutBatch schemaName tableName timeout jobs =
  MA.executeQuery
    $ Q.rows visibilityUpdateCodec
    $ Tmpl.setVisibilityTimeoutBatchSQL schemaName tableName (realToFrac timeout) jobs

-- | A delay in whole seconds, rounded up, at most 'maxRetryDelay'.
parkSeconds :: NominalDiffTime -> Int64
parkSeconds = ceiling . min maxRetryDelay

-- | Park a failed job for its retry backoff, recording the error. Returns 0 for a job
-- another worker holds or a suspended job.
updateJobForRetry
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> NominalDiffTime
  -- ^ Backoff, rounded up to whole seconds, at most 'maxRetryDelay'
  -> Text
  -- ^ Error message
  -> JobRead payload
  -> m Int64
updateJobForRetry schemaName tableName backoff errorMsg job =
  MA.executeStatement
    ( Tmpl.updateJobForRetrySQL
        schemaName
        tableName
        (parkSeconds backoff)
        errorMsg
        (unJobId (primaryKey job))
        (claimSeq job)
    )

-- | Release a job. Hands back the attempt the claim consumed and records no failure.
-- A delay parks the job for that long, rounded up to whole seconds. Without one, it
-- is reprocessed once its lease lapses. Returns 0 for a job another worker holds, a
-- suspended job, or a released claim.
releaseJob
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Maybe NominalDiffTime
  -- ^ Delay in seconds, at most 'maxRetryDelay'
  -> JobRead payload
  -> m Int64
releaseJob schemaName tableName delay job =
  MA.executeStatement
    (Tmpl.releaseJobSQL schemaName tableName (parkSeconds <$> delay) (unJobId (primaryKey job)) (claimSeq job) (attempts job))

-- | 'releaseJob' over a batch in one statement, returning the ids released. Jobs another
-- worker holds, suspended jobs and released claims are absent.
releaseJobsBatch
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Maybe NominalDiffTime
  -- ^ Delay in seconds, at most 'maxRetryDelay'
  -> [JobRead payload]
  -> m [Int64]
releaseJobsBatch _ _ _ [] = pure []
releaseJobsBatch schemaName tableName delay jobs =
  MA.executeQuery
    ( Tmpl.releaseJobsBatchSQL
        schemaName
        tableName
        (parkSeconds <$> delay)
        (map (unJobId . primaryKey) jobs)
        (map claimSeq jobs)
        (map attempts jobs)
    )
