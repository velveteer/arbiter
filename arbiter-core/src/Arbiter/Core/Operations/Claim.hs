{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE OverloadedStrings #-}

-- | Claims, the statements a pool stages for them, and rows whose payload the type rejects.
module Arbiter.Core.Operations.Claim
  ( Claimed (..)
  , RejectedRow
  , seedUnseededKeys
  , trySeedUnseededKeys
  , deadLetterRejected
  , claimNextVisibleJobs
  , claimNextVisibleJobsAs
  , claimJobsCached
  , hasClaimableWork
  , claimNextVisibleJobsBatched
  , claimJobsBatchedCached
  , JobStatements
  , statementsAck
  , mkJobStatements
  , singleJobBatchSize
  , noStagedCapacities
  ) where

import Control.Monad (void)
import Data.Aeson (Value)
import Data.Bifunctor (first)
import Data.Coerce (coerce)
import Data.Either (partitionEithers)
import Data.Foldable (toList, traverse_)
import Data.Functor (($>))
import Data.Int (Int64)
import Data.IntMap qualified as IntMap
import Data.List (partition, unfoldr)
import Data.List.NonEmpty (NonEmpty (..))
import Data.List.NonEmpty qualified as NE
import Data.Maybe (isJust, mapMaybe)
import Data.Ord (Down (..))
import Data.Set (Set)
import Data.Set qualified as Set
import Data.Text (Text)
import Data.Time (NominalDiffTime)
import Data.UUID.Types (UUID)
import Data.UUID.Types qualified as UUID
import UnliftIO (tryAny)

import Arbiter.Core.Codec (Col (CBool), col, jobRowCodec)
import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.Job.Types (JobRead, StoredJob, groupKey)
import Arbiter.Core.Job.Types qualified as JT
import Arbiter.Core.MonadArbiter (MonadArbiter)
import Arbiter.Core.MonadArbiter qualified as MA
import Arbiter.Core.Operations.Ack (AckStatements (..), mkAckStatements)
import Arbiter.Core.Operations.DLQ (moveToDLQ)
import Arbiter.Core.Operations.RateLimit (seedRateLimitBucket, trySeedRateLimitBucket)
import Arbiter.Core.Operations.Rows (decodeRow)
import Arbiter.Core.Operations.Tree (TreeLocks (..))
import Arbiter.Core.QueuePayload (QueuePayload (..))
import Arbiter.Core.RateLimit.Spec (RateLimitKey)
import Arbiter.Core.Selector (usesAnyPolicy)
import Arbiter.Core.Sql.Claim qualified as Claim
import Arbiter.Core.Sql.Query qualified as Q

-- | A claimed row its payload type rejected, with the decode error.
type RejectedRow payload = (StoredJob payload, Text)

-- | What one claim returned.
data Claimed payload jobs = Claimed
  { claimedJobs :: jobs
  , rejectedRows :: [RejectedRow payload]
  -- ^ Claimed rows to dead-letter with 'deadLetterRejected'.
  , unseededKeys :: Set RateLimitKey
  -- ^ Keys with no bucket, to seed with 'seedUnseededKeys'. Their jobs were not claimed.
  }
  deriving stock (Functor)

-- | A row of the claim statement, and whether it is a job left behind because its rate-limit
-- key has no bucket.
type ClaimRow = (StoredJob Value, Bool)

-- | Split the rows of a claim into decoded jobs, rejected rows and unseeded keys.
decodeClaimed :: forall payload. (QueuePayload payload) => [ClaimRow] -> Claimed payload [JobRead payload]
decodeClaimed found = Claimed {claimedJobs, rejectedRows, unseededKeys}
  where
    (unseeded, held) = partition snd found
    (rejectedRows, claimedJobs) = partitionEithers (map (decodeOne . coerce . fst) held)
    unseededKeys = Set.fromList (mapMaybe (JT.jobRateLimitKey . JT.payloadKeys . fst) unseeded)
    decodeOne row = first (row,) (decodeRow row)

-- | Give each key a full bucket, one transaction or savepoint per key. A key waits for an open
-- transaction that inserted the same key, and a claimed job's lease runs during the wait. Run
-- this when no claimed job waits for it. In a caller's transaction it can deadlock with the
-- transaction it waits for.
seedUnseededKeys :: (MonadArbiter m) => Set RateLimitKey -> m ()
seedUnseededKeys keys = do
  schemaName <- MA.getSchema
  traverse_ (MA.withDbTransaction . seedRateLimitBucket schemaName) keys

-- | 'seedUnseededKeys' for a caller that has claimed jobs or a pool to serve. It never waits for
-- another transaction. A key it cannot seed is left for a later claim.
trySeedUnseededKeys :: (MonadArbiter m) => Set RateLimitKey -> m ()
trySeedUnseededKeys keys = do
  schemaName <- MA.getSchema
  traverse_ (tryAny . MA.withDbTransaction . trySeedRateLimitBucket schemaName) keys

-- | Move a rejected row to the DLQ with its decode error.
-- Returns the number of rows moved. Zero means the claim was voided first.
deadLetterRejected :: (MonadArbiter m) => RejectedRow payload -> m Int64
deadLetterRejected (row, err) = do
  schemaName <- MA.getSchema
  moveToDLQ TakeLocks schemaName (JT.queueName row) err row

-- | The 'Claim.ClaimAdmission' for this payload type.
claimAdmissionFor :: forall payload. (QueuePayload payload) => Claim.ClaimAdmission
claimAdmissionFor =
  Claim.ClaimAdmission
    { Claim.admitRateLimited = usesAnyPolicy (rateLimitFor @payload)
    , Claim.admitConcurrent = usesAnyPolicy (concurrencyFor @payload)
    }

-- | The claimant stamped by the claim variants that take no worker id.
anonymousClaimant :: UUID
anonymousClaimant = UUID.fromWords 0xa4b17e40 0 0 1

-- | Claim up to @maxJobs@ visible jobs, one per group. Stamps the anonymous claimant.
claimNextVisibleJobs
  :: forall m payload
   . (MonadArbiter m, QueuePayload payload)
  => SchemaName
  -> TableName
  -> Int
  -> NominalDiffTime
  -> m [JobRead payload]
claimNextVisibleJobs schemaName tableName maxJobs timeout =
  claimNextVisibleJobsAs schemaName tableName maxJobs timeout anonymousClaimant

-- | 'claimNextVisibleJobs' under a given worker id.
claimNextVisibleJobsAs
  :: forall m payload
   . (MonadArbiter m, QueuePayload payload)
  => SchemaName
  -> TableName
  -> Int
  -> NominalDiffTime
  -> UUID
  -> m [JobRead payload]
claimNextVisibleJobsAs schemaName tableName maxJobs timeout workerId =
  claimJobsCached
    (mkJobStatements @payload schemaName tableName singleJobBatchSize noStagedCapacities timeout workerId)
    maxJobs
    >>= settleRest

-- | 'claimNextVisibleJobsAs' over a pool's staged statements. The caller settles the rest of
-- the 'Claimed'.
claimJobsCached
  :: forall m payload
   . (MonadArbiter m, QueuePayload payload)
  => JobStatements
  -> Int
  -> m (Claimed payload [JobRead payload])
claimJobsCached statements maxJobs =
  decodeClaimed <$> MA.executeQueryPrepared (claimFor statements maxJobs)

-- | Whether the queue holds work a claim could take, over a pool's staged statements.
-- False when the check returns no row.
hasClaimableWork :: (MonadArbiter m) => JobStatements -> m Bool
hasClaimableWork statements = or <$> MA.executeQueryPrepared (claimableWork statements)

-- | Dead-letter a claim's rejected rows and keep the decoded jobs. A row whose move fails stays
-- claimed until its visibility timeout, so the next claim retries it. Then seed the unseeded
-- keys, without a wait when the claim has jobs. A later claim returns a key that is still
-- unseeded.
settleRest :: (MonadArbiter m) => Claimed payload [job] -> m [job]
settleRest claimed = do
  traverse_ (tryAny . deadLetterRejected) (rejectedRows claimed)
  if null (claimedJobs claimed)
    then void $ tryAny (seedUnseededKeys (unseededKeys claimed))
    else trySeedUnseededKeys (unseededKeys claimed)
  pure (claimedJobs claimed)

-- | 'claimNextVisibleJobs' claiming at most @maxBatches@ batches of up to @batchSize@ jobs.
-- Each batch is one group, or ungrouped jobs batched together. Stamps the anonymous claimant.
claimNextVisibleJobsBatched
  :: forall m payload
   . (MonadArbiter m, QueuePayload payload)
  => SchemaName
  -> TableName
  -> Int
  -> Int
  -> NominalDiffTime
  -> m [NonEmpty (JobRead payload)]
claimNextVisibleJobsBatched schemaName tableName batchSize maxBatches timeout =
  claimJobsBatchedCached
    (mkJobStatements @payload schemaName tableName batchSize noStagedCapacities timeout anonymousClaimant)
    maxBatches
    >>= settleRest

-- | 'claimNextVisibleJobsBatched' over a pool's staged statements.
claimJobsBatchedCached
  :: forall m payload
   . (MonadArbiter m, QueuePayload payload)
  => JobStatements
  -> Int
  -> m (Claimed payload [NonEmpty (JobRead payload)])
claimJobsBatchedCached statements maxBatches
  | claimBatchSize statements < 1 = pure (decodeClaimed [] $> [])
  | maxBatches < 1 = pure (decodeClaimed [] $> [])
  | otherwise = fmap batches . decodeClaimed <$> MA.executeQueryPrepared (claimFor statements maxBatches)
  where
    batches = concatMap (chunksOfNE (claimBatchSize statements) . inClaimOrder) . NE.groupAllWith groupKey

-- | Put a group's jobs in the order that the claim takes them, which starts with a retried job.
-- Ungrouped jobs keep the order of the rows.
inClaimOrder :: NonEmpty (JobRead payload) -> NonEmpty (JobRead payload)
inClaimOrder jobs@(job :| _)
  | isJust (groupKey job) =
      NE.sortOn (\member -> (Down (JT.attempts member), JT.priority member, JT.primaryKey member)) jobs
  | otherwise = jobs

-- | Split a NonEmpty list into chunks of at most @size@ elements.
chunksOfNE :: Int -> NonEmpty a -> [NonEmpty a]
chunksOfNE size = unfoldr (fmap split . NE.nonEmpty) . toList
  where
    split (next :| more) = first (next :|) (splitAt (size - 1) more)

-- | A pool's statements, rendered once. A call binds only its parameters.
data JobStatements = JobStatements
  { claimBatchSize :: Int
  -- ^ Jobs per claim batch.
  , claimFor :: Int -> Q.Query ClaimRow
  -- ^ The claim at a capacity, with this pool's claimant bound.
  , claimableWork :: Q.Query Bool
  -- ^ Whether the queue holds work a claim could take.
  , statementsAck :: AckStatements
  -- ^ The pool's ack statements.
  }

-- | Assemble a pool's statements once. Batch size 1 is the single-job claim.
mkJobStatements
  :: forall payload
   . (QueuePayload payload)
  => SchemaName
  -> TableName
  -> Int
  -- ^ Batch size
  -> Int
  -- ^ Pool size
  -> NominalDiffTime
  -- ^ Visibility timeout
  -> UUID
  -- ^ Bound as the claim's @claimed_by@
  -> JobStatements
mkJobStatements schemaName tableName batchSize poolSize timeout workerId =
  JobStatements
    { claimBatchSize = batchSize
    , claimFor = \capacity -> IntMap.findWithDefault (renderClaim capacity) capacity claims
    , claimableWork = Claim.claimableWorkSQL schemaName tableName
    , statementsAck = mkAckStatements schemaName tableName
    }
  where
    admission = claimAdmissionFor @payload
    unseeded
      | Claim.admitRateLimited admission = col "unseeded" CBool
      | otherwise = pure False
    codec = (,) <$> jobRowCodec tableName <*> unseeded
    renderClaim capacity =
      Q.rows codec (Claim.claimJobsBatchedSQL schemaName tableName admission batchSize capacity timeout workerId)
    claims = IntMap.fromList [(capacity, renderClaim capacity) | capacity <- [1 .. poolSize]]

-- | The 'mkJobStatements' batch size of a claim that takes one job per batch.
singleJobBatchSize :: Int
singleJobBatchSize = 1

-- | The 'mkJobStatements' pool size that stages no claim statement. Each claim renders its own.
noStagedCapacities :: Int
noStagedCapacities = 0
