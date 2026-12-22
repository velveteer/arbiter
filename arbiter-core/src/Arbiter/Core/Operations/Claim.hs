{-# LANGUAGE AllowAmbiguousTypes #-}

-- | Claims, the statements a pool stages for them, and rows whose payload the type rejects.
module Arbiter.Core.Operations.Claim
  ( RejectedRow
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

import Data.Aeson (Value)
import Data.Bifunctor (first)
import Data.Coerce (coerce)
import Data.Either (partitionEithers)
import Data.Foldable (toList, traverse_)
import Data.Int (Int64)
import Data.IntMap qualified as IntMap
import Data.List (unfoldr)
import Data.List.NonEmpty (NonEmpty (..))
import Data.List.NonEmpty qualified as NE
import Data.Text (Text)
import Data.Time (NominalDiffTime)
import Data.Tuple (swap)
import Data.UUID.Types (UUID)
import Data.UUID.Types qualified as UUID
import UnliftIO (tryAny)

import Arbiter.Core.Codec (jobRowCodec)
import Arbiter.Core.Concurrency.Spec (HasConcurrency, concurrencyFor)
import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.Job.Types (JobPayload, JobRead, Stored, groupKey, mapPayload)
import Arbiter.Core.Job.Types qualified as JT
import Arbiter.Core.MonadArbiter (MonadArbiter)
import Arbiter.Core.MonadArbiter qualified as MA
import Arbiter.Core.Operations.Ack (AckStatements (..), mkAckStatements)
import Arbiter.Core.Operations.DLQ (moveToDLQ)
import Arbiter.Core.Operations.Rows (decodeRow)
import Arbiter.Core.Operations.Tree (TreeLocks (..))
import Arbiter.Core.RateLimit.Spec (HasRateLimit, rateLimitFor)
import Arbiter.Core.Selector (usesAnyPolicy)
import Arbiter.Core.Sql.Claim qualified as Claim
import Arbiter.Core.Sql.Query qualified as Q

-- | A claimed row its payload type rejected, with the decode error.
type RejectedRow payload = (JobRead (Stored payload), Text)

-- | Split the rows a claim holds into decoded jobs and rejected rows. The caller
-- dead-letters the rejected rows with 'deadLetterRejected'.
decodeClaimed
  :: forall payload
   . (JobPayload payload)
  => [JobRead (Stored Value)]
  -> ([JobRead payload], [RejectedRow payload])
decodeClaimed = swap . partitionEithers . map (decodeOne . mapPayload coerce)
  where
    decodeOne row = first (row,) (decodeRow row)

-- | Move a rejected row to the DLQ with its decode error.
-- Returns the number of rows moved. Zero means the claim was voided first.
deadLetterRejected :: (MonadArbiter m) => RejectedRow payload -> m Int64
deadLetterRejected (row, err) = do
  schemaName <- MA.getSchema
  moveToDLQ TakeLocks schemaName (JT.queueName row) err row

-- | The 'Claim.ClaimAdmission' for this payload type.
claimAdmissionFor :: forall payload. (HasConcurrency payload, HasRateLimit payload) => Claim.ClaimAdmission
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
   . (JobPayload payload, MonadArbiter m)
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
   . (JobPayload payload, MonadArbiter m)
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
    >>= deadLetterRest

-- | 'claimNextVisibleJobsAs' over a pool's staged statements. Returns the rejected rows
-- for 'deadLetterRejected'.
claimJobsCached
  :: forall m payload
   . (JobPayload payload, MonadArbiter m)
  => JobStatements
  -> Int
  -> m ([JobRead payload], [RejectedRow payload])
claimJobsCached statements maxJobs =
  decodeClaimed <$> MA.executeQueryPrepared (claimFor statements maxJobs)

-- | Whether the queue holds work a claim could take, over a pool's staged statements.
-- False when the check returns no row.
hasClaimableWork :: (MonadArbiter m) => JobStatements -> m Bool
hasClaimableWork statements = or <$> MA.executeQueryPrepared (claimableWork statements)

-- | Dead-letter a claim's rejected rows and keep the decoded jobs. A row whose move
-- fails stays claimed until its visibility timeout, so the next claim retries it.
deadLetterRest :: (MonadArbiter m) => (a, [RejectedRow payload]) -> m a
deadLetterRest (jobs, rejected) = jobs <$ traverse_ (tryAny . deadLetterRejected) rejected

-- | 'claimNextVisibleJobs' claiming at most @maxBatches@ batches of up to @batchSize@ jobs.
-- Each batch is one group, or ungrouped jobs batched together. Stamps the anonymous claimant.
claimNextVisibleJobsBatched
  :: forall m payload
   . (JobPayload payload, MonadArbiter m)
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
    >>= deadLetterRest

-- | 'claimNextVisibleJobsBatched' over a pool's staged statements.
claimJobsBatchedCached
  :: forall m payload
   . (JobPayload payload, MonadArbiter m)
  => JobStatements
  -> Int
  -> m ([NonEmpty (JobRead payload)], [RejectedRow payload])
claimJobsBatchedCached statements maxBatches
  | claimBatchSize statements < 1 = pure ([], [])
  | maxBatches < 1 = pure ([], [])
  | otherwise = do
      (jobs, rejected) <- decodeClaimed <$> MA.executeQueryPrepared (claimFor statements maxBatches)
      pure (concatMap (chunksOfNE (claimBatchSize statements)) (NE.groupAllWith groupKey jobs), rejected)

-- | Split a NonEmpty list into chunks of at most @size@ elements.
chunksOfNE :: Int -> NonEmpty a -> [NonEmpty a]
chunksOfNE size = unfoldr (fmap split . NE.nonEmpty) . toList
  where
    split (next :| more) = first (next :|) (splitAt (size - 1) more)

-- | A pool's statements, rendered once. A call binds only its parameters.
data JobStatements = JobStatements
  { claimBatchSize :: Int
  -- ^ Jobs per claim batch.
  , claimFor :: Int -> Q.Query (JobRead (Stored Value))
  -- ^ The claim at a capacity, with this pool's claimant bound.
  , claimableWork :: Q.Query Bool
  -- ^ Whether the queue holds work a claim could take.
  , statementsAck :: AckStatements
  -- ^ The pool's ack statements.
  }

-- | Assemble a pool's statements once. Batch size 1 is the single-job claim.
mkJobStatements
  :: forall payload
   . (JobPayload payload)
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
    codec = jobRowCodec tableName
    renderClaim capacity =
      Q.rows codec (Claim.claimJobsBatchedSQL schemaName tableName admission batchSize capacity timeout workerId)
    claims = IntMap.fromList [(capacity, renderClaim capacity) | capacity <- [1 .. poolSize]]

-- | The 'mkJobStatements' batch size of a claim that takes one job per batch.
singleJobBatchSize :: Int
singleJobBatchSize = 1

-- | The 'mkJobStatements' pool size that stages no claim statement. Each claim renders its own.
noStagedCapacities :: Int
noStagedCapacities = 0
