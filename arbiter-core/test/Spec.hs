{-# LANGUAGE DerivingVia #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}

module Main (main) where

import Control.Exception (SomeException, someExceptionContext, try)
import Control.Exception.Context (displayExceptionContext)
import Data.Aeson (FromJSON, ToJSON (..), Value (String), decode, encode)
import Data.Foldable (for_)
import Data.Functor.Contravariant (contramap)
import Data.Int (Int32, Int64)
import Data.List (isInfixOf)
import Data.Text (Text)
import Data.Text qualified as T
import Data.Time (NominalDiffTime, UTCTime (..), fromGregorian)
import Data.UUID.Types qualified as UUID
import GHC.Generics (Generic, Generically (..))
import Test.Hspec

import Arbiter.Core.Codec
  ( Col (..)
  , JobWriteSource (..)
  , ParamType (..)
  , SomeParam (..)
  , cScalar
  , codecColumns
  , jobCodec
  , jobRowCodec
  , workerRowWithHealthCodec
  , writeColumnNames
  )
import Arbiter.Core.Exceptions (displayEx, throwInternal, throwReleaseAfterLease)
import Arbiter.Core.Job.Dedup (DedupKey (..), dedupFromParts, dedupParts)
import Arbiter.Core.Job.Kind (Kinds (..), constructorKinds)
import Arbiter.Core.Job.Status (JobStatus (Ready), jobStatusFromText)
import Arbiter.Core.Job.Types (PayloadColumns (..), defaultJob)
import Arbiter.Core.Operations (FilterTable (..), buildWhereClause, statsRowCodec)
import Arbiter.Core.QueuePayload (QueuePayload (..), kindOf, kindsFor)
import Arbiter.Core.Selector (collectPolicies, runSelector)
import Arbiter.Core.Sql.Claim (ClaimAdmission (..), claimJobsBatchedSQL)
import Arbiter.Core.Sql.Jobs (JobFilter (..))
import Arbiter.Core.Sql.QQ (sql)
import Arbiter.Core.Sql.Query (Query (..), sepBy)
import Arbiter.Core.Sql.Stats (allQueueStatsSQL, getQueueStatsSQL)
import Arbiter.Core.Sql.Tree (lockJobTreesFromRootSQL)
import Arbiter.Core.Sql.Workers (workerColumnList)
import Arbiter.Core.Worker (WorkerHealth (Live), workerHealthFromText)
import Test.Arbiter.Core.Backoff qualified as Backoff
import Test.Arbiter.Core.Commit qualified as Commit

-- | A short tag per parameter. Tests assert the encoders and their order.
paramTags :: [SomeParam] -> [Text]
paramTags = map tag
  where
    tag (SomeParam paramType _) = case paramType of
      PScalar colType -> colTag colType
      PNullable colType -> colTag colType <> "?"
      PArray colType -> colTag colType <> "[]"
      PNullArray colType -> colTag colType <> "?[]"

colTag :: Col a -> Text
colTag CInt4 = "int4"
colTag CInt8 = "int8"
colTag CText = "text"
colTag CBool = "bool"
colTag CTimestamptz = "ts"
colTag CJsonb = "jsonb"
colTag CStored = "stored"
colTag CFloat8 = "float8"
colTag CUuid = "uuid"

-- | The JSONB values a set of parameters carries.
jsonParams :: [SomeParam] -> [Value]
jsonParams params = [value | SomeParam (PScalar CJsonb) value <- params]

-- | An insert source whose stored encoding is not the payload's own.
sentinelSource :: JobWriteSource KindPayload
sentinelSource =
  JobWriteSource
    { sourceJob = defaultJob (SendWelcome "alice")
    , sourceEncoded = String "sentinel"
    , sourceColumns =
        PayloadColumns
          { pcKind = Nothing
          , pcRateLimitKey = Nothing
          , pcRateLimitPrefix = Nothing
          , pcRateLimitCost = 1
          , pcConcurrencyKey = Nothing
          , pcConcurrencyPrefix = Nothing
          }
    , sourceParentId = Nothing
    , sourceParentState = Nothing
    , sourceSuspended = False
    }

-- | The text a set of parameters carries, for asserting on an escaped search term.
textParams :: [SomeParam] -> [Text]
textParams params = [term | SomeParam (PScalar CText) term <- params]

-- | One of every filter, in the order 'buildWhereClause' renders them.
allFilters :: [JobFilter payload]
allFilters =
  [ FilterClaimedBy UUID.nil
  , FilterKind "SendWelcome"
  , FilterPayloadText "term"
  , FilterErrorText "boom"
  , FilterRateLimitPrefix "smtp"
  , FilterConcurrencyPrefix "region"
  , FilterInsertedAfter epoch
  , FilterInsertedBefore epoch
  , FilterCompletedAfter epoch
  , FilterCompletedBefore epoch
  ]
  where
    epoch = UTCTime (fromGregorian 2026 8 30) 0

-- | A tagged sum labelled by constructor name.
data KindPayload
  = SendWelcome Text
  | SendReceipt Int32
  deriving stock (Eq, Generic, Show)
  deriving (FromJSON, ToJSON) via (Generically KindPayload)

instance QueuePayload KindPayload where
  jobKinds = constructorKinds

-- | A payload that takes every default.
newtype PlainPayload = PlainPayload Text
  deriving stock (Eq, Show)
  deriving newtype (FromJSON, ToJSON)

instance QueuePayload PlainPayload

-- | A payload labelling its constructors by something other than their names.
data RenamedPayload
  = RenamedA
  | RenamedB
  deriving stock (Bounded, Enum, Eq, Generic, Show)
  deriving (FromJSON, ToJSON) via (Generically RenamedPayload)

renamedTag :: RenamedPayload -> Text
renamedTag RenamedA = "a_lower"
renamedTag RenamedB = "b_lower"

instance QueuePayload RenamedPayload where
  jobKinds = Kinds {kindLabels = map renamedTag [minBound .. maxBound], kindLabel = Just . renamedTag}

-- | An envelope labelled from the sum it wraps.
newtype Envelope = Envelope {envelopeBody :: KindPayload}
  deriving stock (Eq, Show)
  deriving newtype (FromJSON, ToJSON)

instance QueuePayload Envelope where
  jobKinds = contramap envelopeBody constructorKinds

-- | The per-queue stats query over a declared label set.
statsSQL :: [Text] -> Query ()
statsSQL = getQueueStatsSQL "arbiter" "jobs"

sqlOf :: Query a -> Text
sqlOf = T.strip . qSql

squished :: Query a -> Text
squished = squish . qSql

squish :: Text -> Text
squish = T.unwords . T.words

-- | The batched claim statement under the given gates.
claimSQL :: ClaimAdmission -> Query ()
claimSQL admission = claimJobsBatchedSQL "arbiter" "jobs" admission claimBatchSize claimMaxBatches claimTimeoutSeconds UUID.nil

claimBatchSize :: Int
claimBatchSize = 10

claimMaxBatches :: Int
claimMaxBatches = 1

claimTimeoutSeconds :: NominalDiffTime
claimTimeoutSeconds = 60

rateLimitOnly, concurrencyOnly, bothGates, noGates :: ClaimAdmission
rateLimitOnly = ClaimAdmission {admitRateLimited = True, admitConcurrent = False}
concurrencyOnly = ClaimAdmission {admitRateLimited = False, admitConcurrent = True}
bothGates = ClaimAdmission {admitRateLimited = True, admitConcurrent = True}
noGates = ClaimAdmission {admitRateLimited = False, admitConcurrent = False}

main :: IO ()
main = hspec $ do
  Backoff.spec
  Commit.spec

  describe "DedupKey windows" $ do
    let stored = uncurry dedupFromParts . dedupParts . Just
        cases =
          [ ("rounds up to whole seconds", 0.5, 1)
          , ("keeps whole seconds", 86400, 86400)
          , ("raises zero to one second", 0, 1)
          , ("raises a negative window to one second", -5, 1)
          , ("lowers a very long window to 100 years", 1e20, 3_153_600_000)
          ]
    for_ cases $ \(name, given, kept) ->
      it name $ do
        stored (IgnoreWithin given "k") `shouldBe` Just (IgnoreWithin kept "k")
        decode (encode (IgnoreWithin given "k")) `shouldBe` Just (IgnoreWithin kept "k")

    it "refuses a window out of range in JSON" $ do
      let parsed secs = decode ("{\"key\":\"k\",\"strategy\":\"within\",\"windowSeconds\":" <> secs <> "}") :: Maybe DedupKey
      parsed "0" `shouldBe` Nothing
      parsed "3153600001" `shouldBe` Nothing
      parsed "9223372036854775807" `shouldBe` Nothing

  describe "job status decoding" $ do
    it "accepts a known status" $
      jobStatusFromText "ready" `shouldBe` Right Ready

    it "rejects an unknown SQL status" $
      jobStatusFromText "new_status" `shouldBe` Left "unknown job status: new_status"

  describe "exception rendering" $ do
    it "renders a caught exception without the backtrace base attaches" $ do
      caught <- try (throwInternal "arbiter listener: consumeInput failed") :: IO (Either SomeException ())
      either displayEx (const "") caught `shouldBe` "arbiter listener: consumeInput failed"

    it "collects no backtrace for a control-flow exception" $ do
      caught <- try throwReleaseAfterLease :: IO (Either SomeException ())
      either (displayExceptionContext . someExceptionContext) (const "") caught
        `shouldSatisfy` (not . isInfixOf "backtrace")

  describe "worker health decoding" $ do
    it "accepts known health text" $
      workerHealthFromText "live" `shouldBe` Right Live

    it "rejects unknown health text" $
      workerHealthFromText "new_health" `shouldBe` Left "unknown worker health: new_health"

  describe "payload kinds" $ do
    it "labels a job with its constructor name" $ do
      kindOf (SendWelcome "alice") `shouldBe` Just "SendWelcome"
      kindOf (SendReceipt 1) `shouldBe` Just "SendReceipt"

    it "collects every constructor, in declaration order" $
      kindsFor KindPayload `shouldBe` ["SendWelcome", "SendReceipt"]

    it "gives an empty instance no labels, limits or schedules" $ do
      kindOf (PlainPayload "x") `shouldBe` Nothing
      kindsFor (type PlainPayload) `shouldBe` []
      runSelector (PlainPayload "x") (rateLimitFor @PlainPayload) `shouldBe` Nothing
      collectPolicies (rateLimitFor @PlainPayload) `shouldBe` mempty
      rateLimitCost (PlainPayload "x") `shouldBe` 1
      runSelector (PlainPayload "x") (concurrencyFor @PlainPayload) `shouldBe` Nothing
      collectPolicies (concurrencyFor @PlainPayload) `shouldBe` mempty
      length (cronSchedules @PlainPayload) `shouldBe` 0

    it "takes both the label and the set from a hand-written instance" $ do
      kindOf RenamedA `shouldBe` Just "a_lower"
      map Just (kindsFor RenamedPayload) `shouldBe` map kindOf [minBound .. maxBound :: RenamedPayload]

    it "labels an envelope by the constructor of the body it wraps" $ do
      kindOf (Envelope (SendWelcome "alice")) `shouldBe` Just "SendWelcome"
      map Just (kindsFor (type Envelope)) `shouldBe` map (kindOf . Envelope) [SendWelcome "a", SendReceipt 1]

    it "writes the payload column from the encoding the caller built" $
      jsonParams (cScalar (jobCodec "jobs") sentinelSource) `shouldBe` [String "sentinel"]

    it "stores the label as a written column that reads back" $ do
      writeColumnNames `shouldSatisfy` elem "kind"
      codecColumns (jobRowCodec "jobs") `shouldSatisfy` elem "kind"

  describe "sql quasiquoter" $ do
    it "emits one placeholder per input hole, in order" $ do
      let jobId = 7 :: Int64
          att = 2 :: Int32
          query = [sql|UPDATE jobs SET a = #{att :: CInt4} WHERE id = #{jobId :: CInt8}|] :: Query ()
      sqlOf query `shouldBe` "UPDATE jobs SET a = ? WHERE id = ?"
      paramTags (qParams query) `shouldBe` ["int4", "int8"]

    it "reuses an in-scope identifier for each occurrence" $ do
      let jobId = 9 :: Int64
          att = 1 :: Int32
          query =
            [sql|WHERE id = #{jobId :: CInt8} AND attempts = #{att :: CInt4} AND parent_id = #{jobId :: CInt8}|]
              :: Query ()
      sqlOf query `shouldBe` "WHERE id = ? AND attempts = ? AND parent_id = ?"
      paramTags (qParams query) `shouldBe` ["int8", "int4", "int8"]

    it "picks nullable, array, and nullable-array encoders" $ do
      let maybeId = Just (1 :: Int64)
          counts = [2, 3] :: [Int32]
          names = [Nothing] :: [Maybe Text]
          query = [sql|#{maybeId :: Maybe CInt8} #{counts :: [CInt4]} #{names :: [Maybe CText]}|] :: Query ()
      paramTags (qParams query) `shouldBe` ["int8?", "int4[]", "text?[]"]

    it "interleaves the parameters of a ${} Query splice at its position" $ do
      let tbl = "jobs" :: Text
          xValue = 1 :: Int32
          yValue = 2 :: Int64
          inner = [sql|x = #{xValue :: CInt4}|] :: Query ()
          query = [sql|SELECT ${tbl} WHERE ${inner} AND y = #{yValue :: CInt8}|] :: Query ()
      sqlOf query `shouldBe` "SELECT jobs WHERE x = ? AND y = ?"
      paramTags (qParams query) `shouldBe` ["int4", "int8"]

    it "emits @{} alias names and builds a matching decoder" $ do
      let query =
            [sql|SELECT @{parent_id :: Maybe CInt8}, @{job_count :: CInt8} FROM jobs|]
              :: Query (Maybe Int64, Int64)
      sqlOf query `shouldBe` "SELECT parent_id, job_count FROM jobs"
      codecColumns (qDecode query) `shouldBe` ["parent_id", "job_count"]

    it "sepBy joins fragments and concatenates their parameters" $ do
      let groupKey = "grp" :: Text
          parentId = 3 :: Int64
          groupFragment = [sql|group_key = #{groupKey :: CText}|]
          parentFragment = [sql|parent_id = #{parentId :: CInt8}|]
          whereClause = sepBy " AND " [groupFragment, parentFragment]
      sqlOf whereClause `shouldBe` "group_key = ? AND parent_id = ?"
      paramTags (qParams whereClause) `shouldBe` ["text", "int8"]

  describe "statement shapes" $ do
    it "locks a named job's own subtree as well as its root's" $ do
      let rendered = squished (lockJobTreesFromRootSQL "arbiter" "jobs" [1, 2])
      rendered `shouldSatisfy` T.isInfixOf "WHERE id = ANY(?) OR id IN (SELECT id FROM roots)"

    it "moves the claim token on a rate-limited defer as well as an admit" $ do
      let rendered = squished (claimSQL rateLimitOnly)
      rendered `shouldSatisfy` T.isInfixOf "claim_seq = job.claim_seq + 1,"
      rendered `shouldSatisfy` (not . T.isInfixOf "WHEN verdict._admit THEN job.claim_seq + 1")

    it "always reserves groups, and ungrouped jobs up to a limit" $ do
      let reserving maxBatches key =
            T.isInfixOf ("pg_try_advisory_xact_lock(hashtext('arbiter_claim:\"arbiter\".\"" <> key) . squished $
              claimJobsBatchedSQL "arbiter" "jobs" bothGates 10 maxBatches claimTimeoutSeconds UUID.nil
      map (`reserving` "jobs_groups\"") [50, 51] `shouldBe` [True, True]
      map (`reserving` "jobs\"") [50, 51] `shouldBe` [True, False]

    it "reads a group head as two ordered runs" $ do
      let rendered = squished (claimSQL concurrencyOnly)
      rendered
        `shouldSatisfy` T.isInfixOf
          "AND job.attempts > 0 ORDER BY job.attempts DESC, job.priority ASC, job.id ASC LIMIT 1 ) UNION ALL ( SELECT job.xmin, job.xmax, job.claimed_by, job.concurrency_key, job.rate_limit_key, job.rate_limit_prefix, job.rate_limit_cost, job.attempts, job.priority, job.id"
      rendered
        `shouldSatisfy` T.isInfixOf "ORDER BY merged.attempts DESC, merged.priority ASC, merged.id ASC LIMIT 1 ) head WHERE"
      rendered `shouldSatisfy` (not . T.isInfixOf "ORDER BY head_batch.priority ASC, head_batch.id ASC")

    it "judges every gate in one materialized pass over the locked rows" $ do
      let rendered = squished (claimSQL bothGates)
      rendered `shouldSatisfy` T.isPrefixOf "WITH RECURSIVE "
      rendered `shouldSatisfy` T.isInfixOf "judged_walk AS ( SELECT 0::bigint AS ord"
      rendered `shouldSatisfy` T.isInfixOf "judged AS MATERIALIZED ("
      rendered `shouldSatisfy` T.isInfixOf "admitted AS ( SELECT id FROM judged WHERE conc_admit AND rl_admit )"
      rendered `shouldSatisfy` (not . T.isInfixOf "JOIN judged ")

    it "range-scans the ungrouped due branch by priority, without a redundant null test" $ do
      let rendered = squished (claimSQL noGates)
      rendered
        `shouldSatisfy` T.isInfixOf "AND NOT job.suspended AND job.priority = level.priority AND job.not_visible_until <= NOW()"
      rendered `shouldSatisfy` (not . T.isInfixOf "AND job.not_visible_until IS NOT NULL AND job.not_visible_until <= NOW()")

    it "probes the count table per candidate, never hashing it per claim" $ do
      let rendered = squished (claimSQL concurrencyOnly)
      rendered
        `shouldSatisfy` T.isInfixOf "OR counts.in_flight < COALESCE(policy.override_limit, policy.default_limit)) OFFSET 0 ))"

    it "binds the claimant, so one statement serves every claimer" $ do
      let rendered = squished (claimSQL noGates)
      rendered `shouldSatisfy` T.isInfixOf "claimed_by = ?::uuid"

    it "measures queue ages from clock_timestamp, so none of them can go negative" $ do
      let rendered = squished (statsSQL [])
      rendered `shouldSatisfy` T.isInfixOf "clock_timestamp() - MIN(last_attempted_at)"
      rendered `shouldSatisfy` T.isInfixOf "clock_timestamp() - MIN(GREATEST(inserted_at, not_visible_until, updated_at))"
      rendered `shouldSatisfy` (not . T.isInfixOf "NOW() - MIN(")

    it "renders each job filter against the column its table names" $ do
      let rendered = squished (buildWhereClause ArchiveTable allFilters)
      rendered
        `shouldBe` "WHERE claimed_by = ? AND kind = ? AND payload::text ILIKE ? ESCAPE '\\' \
                   \AND last_error ILIKE ? ESCAPE '\\' \
                   \AND rate_limit_prefix = ? AND concurrency_prefix = ? \
                   \AND inserted_at >= ? AND inserted_at < ? \
                   \AND completed_at >= ? AND completed_at < ?"
      paramTags (qParams (buildWhereClause ArchiveTable allFilters))
        `shouldBe` ["uuid", "text", "text", "text", "text", "text", "ts", "ts", "ts", "ts"]

    it "matches a payload search literally, so its wildcards are not pattern syntax" $ do
      let param = qParams (buildWhereClause MainTable [FilterPayloadText "50%_off"])
      textParams param `shouldBe` ["%50\\%\\_off%"]

    it "matches an error search literally, so its wildcards are not pattern syntax" $ do
      let param = qParams (buildWhereClause MainTable [FilterErrorText "50%_off"])
      textParams param `shouldBe` ["%50\\%\\_off%"]

    it "narrows nothing when no filter is given" $
      squished (buildWhereClause MainTable []) `shouldBe` ""

    it "rolls up depth by label over the rows the stats query already reads" $ do
      let rendered = squished (statsSQL (kindsFor KindPayload))
      rendered `shouldSatisfy` T.isInfixOf "GROUP BY GROUPING SETS ((), (kind))"
      rendered `shouldSatisfy` T.isInfixOf "jsonb_object_agg"
      -- One full pass. The rest are the per-group head lookups.
      T.count "FROM \"arbiter\".\"jobs\"" rendered - T.count "job.group_key = summary.group_key" rendered `shouldBe` 1

    it "rolls up only the labels the payload declares" $
      squished (statsSQL (kindsFor KindPayload))
        `shouldSatisfy` T.isInfixOf "CASE WHEN kind IN ('SendWelcome', 'SendReceipt') THEN kind END AS kind"

    it "counts the DLQ by label in one grouped pass" $ do
      let rendered = squished (statsSQL (kindsFor KindPayload))
      T.count "FROM \"arbiter\".\"jobs_dlq\"" rendered `shouldBe` 1
      rendered `shouldSatisfy` T.isInfixOf "AS dlq_count FROM \"arbiter\".\"jobs_dlq\" GROUP BY 1"

    it "counts every queue's DLQ from the index, without the per-label pass" $ do
      let rendered = squished (allQueueStatsSQL "arbiter" [("jobs", kindsFor KindPayload)])
      rendered `shouldSatisfy` T.isInfixOf "(SELECT COUNT(*)::int8 FROM \"arbiter\".\"jobs_dlq\") AS dlq_jobs"
      rendered `shouldSatisfy` (not . T.isInfixOf "dlq_by_kind")

    it "rolls up nothing for a payload that declares no label" $
      squished (statsSQL (kindsFor (type PlainPayload))) `shouldSatisfy` T.isInfixOf "NULL::text AS kind"

    it "selects the worker columns in codec order" $
      map (last . T.words) (T.splitOn "," workerColumnList) `shouldBe` codecColumns workerRowWithHealthCodec

    it "selects stats columns in the decoder's own order" $ do
      let cols = codecColumns statsRowCodec
          rendered = squished (statsSQL (kindsFor KindPayload))
          aliasAt column = T.length (fst (T.breakOn (" AS " <> column) rendered))
          positions = map aliasAt cols
      cols `shouldSatisfy` all (\column -> T.isInfixOf (" AS " <> column) rendered)
      positions `shouldSatisfy` \offsets -> and (zipWith (<) offsets (drop 1 offsets))
