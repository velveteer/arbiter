{-# LANGUAGE OverloadedStrings #-}

-- | The batch lifecycle under io-sim. The database is a row table implementing
-- the column contract of the statements the lifecycle drives. Generated plans
-- script the handler and outside actors, then IOSimPOR explores the schedules.
module Test.Arbiter.Worker.BatchSim (spec) where

import Arbiter.Core.Exceptions
  ( CommitUnanswered (..)
  , JobCancelBranchException (..)
  , JobCancelTreeException (..)
  , JobDeadLetterException (..)
  , JobException (..)
  , JobForceCancelled (..)
  , JobGoneException (..)
  , JobReleaseException (..)
  , JobRetryException (..)
  )
import Arbiter.Core.HighLevel (SetVisibilityResult (..))
import Arbiter.Core.Operations (cancelTokenBump)
import Control.Concurrent.Async (ExceptionInLinkedThread (..), async)
import Control.Concurrent.Class.MonadSTM (TVar, atomically, newTVarIO, readTVarIO, stateTVar)
import Control.Monad (unless, void, when)
import Control.Monad.Class.MonadAsync (concurrently_)
import Control.Monad.Class.MonadFork (MonadFork (..), MonadThread (..))
import Control.Monad.Class.MonadTest (exploreRaces)
import Control.Monad.Class.MonadThrow
  ( MonadCatch (..)
  , MonadMask (..)
  , MonadThrow (..)
  , SomeException
  , fromException
  , toException
  )
import Control.Monad.Class.MonadTime.SI (DiffTime, Time (..), addTime, getMonotonicTime)
import Control.Monad.Class.MonadTimer.SI (threadDelay)
import Control.Monad.IOSim (IOSim)
import Data.Foldable (for_, toList)
import Data.Int (Int64)
import Data.List (mapAccumL, partition)
import Data.List.NonEmpty (NonEmpty ((:|)))
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Maybe (catMaybes, fromMaybe, isJust, listToMaybe)
import Data.Set qualified as Set
import Data.Text (Text)
import Data.Time (NominalDiffTime)
import Test.Hspec (Spec, describe, it, runIO)
import Test.QuickCheck
  ( Gen
  , Property
  , checkCoverage
  , choose
  , conjoin
  , counterexample
  , cover
  , coverTable
  , elements
  , frequency
  , listOf
  , tabulate
  , vectorOf
  , (===)
  )

import Arbiter.Worker.Batch
import Arbiter.Worker.Heartbeat.Guard
import Test.Arbiter.Worker.Sim
  ( Recorder
  , escaped
  , explorePlans
  , exploreScenario
  , hangExtend
  , indexed
  , newRecorder
  , refuseExtend
  , scripted
  , startGuard
  )

-- ---------------------------------------------------------------------------
-- The row table
-- ---------------------------------------------------------------------------

data Holder = Us | Other
  deriving stock (Eq, Show)

-- | One queue row: the columns the lifecycle's statements read and write.
data Row = Row
  { rowSeq :: !Int
  , rowHolder :: !(Maybe Holder)
  , rowLease :: !(Maybe Time)
  , rowFlagged :: !Bool
  , rowAttempts :: !Int
  , rowSuspended :: !Bool
  }
  deriving stock (Eq, Show)

-- | A claimed job as this worker sees it: the row id and the claim token it holds.
data Job = Job
  { jobId :: Int64
  , jobSeq :: Int
  , jobAttempt :: Int
  -- ^ The attempt count this worker read at claim time.
  }
  deriving stock (Eq, Show)

type Rows s = TVar (IOSim s) (Map Int64 Row)

-- | A row write: this worker's, or the reaper's sweep.
data Op = Acked | Retried | Dlqed | Released | Deleted | Flagged | Swept | Spawned
  deriving stock (Eq, Show)

-- | An outside actor's move.
data Move
  = -- | A force-cancel: flag a live claim and bump its token, delete the rest, notify the holder.
    Flag Int64
  | -- | Another worker claims the row after its lease lapsed.
    Steal Int64
  | -- | The reaper deletes flagged rows whose lease lapsed.
    Sweep
  deriving stock (Eq, Show)

-- | What the scripted database answers an extend with. Consumed in order, the
-- last one repeats.
data ExtendReply = Extends | Refuses | Hangs
  deriving stock (Eq, Show)

-- | A terminal hook the lifecycle fired.
data Kind = SuccessK | CancelledK | UnavailableK Text | RetryK | DlqK
  deriving stock (Eq, Show)

data Ending = Returned | Threw String | Escaped String
  deriving stock (Eq, Show)

data Event
  = Reported Int64 Kind Time
  | ClaimReported Int64 Time
  | Landed Int64 Op Time
  | Acted Move Time
  | Ended Ending Time
  | Issued [Int64] Time
  | Logged [Int64] Text Time
  deriving stock (Eq, Show)

-- | The retry delay the model writes. The lifecycle only reports it.
modelBackoff :: NominalDiffTime
modelBackoff = 0

-- | The reason a handler gives when it throws a job gone itself. The lifecycle takes
-- its word: the row is left to wait out its lease.
handlerGone :: Text
handlerGone = "gone"

-- | What the model answers when a failure write finds no row.
unwrittenRetry, unwrittenDlq :: Text
unwrittenRetry = "no longer available for retry"
unwrittenDlq = "no longer available for the dead-letter queue"

-- | The pool's timeout, and the lease the row model hands out. Short, so a batch
-- whose extends fail outlives it.
leaseTimeout :: DiffTime
leaseTimeout = 3

-- | How long a statement takes. A signal can land while it runs.
statementLatency :: DiffTime
statementLatency = 0.01

-- | How long a flag's cancel waits for the extend that finds it.
recheckLag :: DiffTime
recheckLag = statementLatency

-- | How long a terminal hook takes. A signal can land after it fires.
reportLatency :: DiffTime
reportLatency = 0.005

-- | How long a retry parks a row.
retryPark :: DiffTime
retryPark = 60

-- | How long a plan waits after its batch, past every lease and move.
horizon :: DiffTime
horizon = 30

-- | A statement over the rows, at a time.
type Statement a = Time -> Map Int64 Row -> (a, Map Int64 Row)

-- | Run a statement over the rows. The write lands after the latency, at once.
statement :: Rows s -> Statement a -> IOSim s a
statement rows run = do
  threadDelay statementLatency
  now <- getMonotonicTime
  atomically (stateTVar rows (run now))

-- | Ack: delete the row the token still matches.
ackRow :: Job -> Statement Bool
ackRow job _ rows = case Map.lookup (jobId job) rows of
  Just row
    | rowSeq row == jobSeq job -> (True, Map.delete (jobId job) rows)
  _ -> (False, rows)

-- | Dead-letter: delete the row the token still matches.
dlqRow :: Job -> Statement Bool
dlqRow job _ rows = case Map.lookup (jobId job) rows of
  Just row | rowSeq row == jobSeq job -> (True, Map.delete (jobId job) rows)
  _ -> (False, rows)

-- | Retry: park the row and release the claim when the token matches.
retryRow :: Job -> Statement Bool
retryRow job now rows = case Map.lookup (jobId job) rows of
  Just row
    | rowSeq row == jobSeq job
    , not (rowSuspended row) ->
        (True, Map.insert (jobId job) row {rowHolder = Nothing, rowLease = Just (addTime retryPark now)} rows)
  _ -> (False, rows)

-- | Release the claim and hand back the attempt when the token matches and a claim is held.
releaseRow :: Job -> Statement Bool
releaseRow job _ rows = case Map.lookup (jobId job) rows of
  Just row
    | rowSeq row == jobSeq job
    , isJust (rowHolder row)
    , not (rowSuspended row) ->
        (True, Map.insert (jobId job) row {rowHolder = Nothing, rowAttempts = handedBack job row} rows)
  _ -> (False, rows)

-- | The attempt count a release leaves behind.
handedBack :: Job -> Row -> Int
handedBack job row = min (max (jobAttempt job - 1) (max (rowAttempts row - 1) 0)) (rowAttempts row)

-- | Spawn: settle the row suspended and end the claim when the token matches.
spawnRow :: Job -> Statement Bool
spawnRow job _ rows = case Map.lookup (jobId job) rows of
  Just row
    | rowSeq row == jobSeq job
    , not (rowSuspended row) ->
        ( True
        , Map.insert
            (jobId job)
            row
              { rowSeq = rowSeq row + 1
              , rowHolder = Nothing
              , rowLease = Nothing
              , rowSuspended = True
              , rowAttempts = handedBack job row
              }
            rows
        )
  _ -> (False, rows)

-- | The amount that a force-cancel flag adds to a row's token.
cancelBump :: Int
cancelBump = fromIntegral cancelTokenBump

-- | Delete a flagged row this worker holds under the flagged token.
deleteCancelledRow :: Job -> Statement Bool
deleteCancelledRow job _ rows = case Map.lookup (jobId job) rows of
  Just row
    | rowFlagged row
    , rowHolder row == Just Us
    , rowSeq row == jobSeq job + cancelBump ->
        (True, Map.delete (jobId job) rows)
  _ -> (False, rows)

-- | The heartbeat's reading of a row.
extendRow :: Job -> Statement (SetVisibilityResult Int64)
extendRow job now rows = case Map.lookup (jobId job) rows of
  Nothing -> (JobGone (jobId job), rows)
  Just row
    | rowFlagged row, rowHolder row == Just Us, rowSeq row == jobSeq job + cancelBump -> (JobCancelled (jobId job), rows)
    | rowSuspended row -> (JobSuspended (jobId job), rows)
    | rowSeq row /= jobSeq job -> (JobReclaimed (jobId job) (fromIntegral (jobSeq job)) (fromIntegral (rowSeq row)), rows)
    | otherwise ->
        (VisibilityExtended (jobId job), Map.insert (jobId job) row {rowLease = Just (addTime leaseTimeout now)} rows)

-- | The heartbeat's one statement over a batch.
extendRows :: [Job] -> Statement [SetVisibilityResult Int64]
extendRows jobs now table =
  let step acc job = let (result, acc') = extendRow job now acc in (acc', result)
      (table', results) = mapAccumL step table jobs
   in (results, table')

-- | A force-cancel over one row. The holder to notify, and the op that landed.
flagRow :: Int64 -> Statement (Maybe Holder, Maybe Op)
flagRow job now rows = case Map.lookup job rows of
  Just row
    | isJust (rowHolder row)
    , maybe False (> now) (rowLease row) ->
        ( (rowHolder row, Just Flagged)
        , Map.insert job row {rowFlagged = True, rowSeq = rowSeq row + if rowFlagged row then 0 else cancelBump} rows
        )
    | otherwise -> ((rowHolder row, Just Deleted), Map.delete job rows)
  Nothing -> ((Nothing, Nothing), rows)

-- | A tree or branch cancel. The batch is one tree, and the cancel deletes every row in
-- it, held or not.
cancelTreeRows :: Statement [Int64]
cancelTreeRows _ rows = (Map.keys rows, Map.empty)

-- | One job's failure write: the outcome it reports and the ops that landed.
failWrite :: Failure -> Job -> Statement (Either Text FailureOutcome, [(Int64, Op)])
failWrite (_, kind) job now rows
  | cancelsTree kind =
      let (deleted, rows') = cancelTreeRows now rows
       in ((Right (TreeCancelled deleted), [(gone, Deleted) | gone <- deleted]), rows')
  | kind == PermanentFailure = write Dlqed DeadLettered dlqRow unwrittenDlq
  | RetryAfterFailure delay <- kind = write Retried (Retrying delay) retryRow unwrittenRetry
  | otherwise = write Retried (Retrying modelBackoff) retryRow unwrittenRetry
  where
    write op outcome stmt reason =
      let (landed, rows') = stmt job now rows
       in ((if landed then Right outcome else Left reason, [(jobId job, op) | landed]), rows')

-- | The whole failure write, as the one transaction the pool runs for it.
failWrites :: Failure -> [Job] -> [Job] -> Statement ([(Job, Either Text FailureOutcome)], [(Int64, Op)])
failWrites failure unhandled unowned now rows =
  let (rows', failed) = mapAccumL onFail rows unhandled
      (rows'', cancelled) = mapAccumL onCancel rows' unowned
      onFail table job =
        let ((outcome, ops), table') = failWrite failure job now table
         in (table', ((job, outcome), ops))
      onCancel table _ =
        let (deleted, table') = cancelTreeRows now table
         in (table', [(gone, Deleted) | gone <- deleted])
      landings = concatMap snd failed <> concat cancelled
   in ((map fst failed, landings), rows'')

-- | The reaper's pass: delete every flagged row whose lease lapsed.
sweepRows :: Statement [Int64]
sweepRows now rows = (Map.keys swept, rows `Map.difference` swept)
  where
    swept = Map.filter (\row -> rowFlagged row && not (rowSuspended row) && maybe True (<= now) (rowLease row)) rows

-- | Another worker's claim, once the lease lapsed.
stealRow :: Int64 -> Statement Bool
stealRow job now rows = case Map.lookup job rows of
  Just row
    | not (rowFlagged row)
    , not (rowSuspended row) ->
        ( True
        , Map.insert
            job
            row
              { rowSeq = rowSeq row + 1
              , rowHolder = Just Other
              , rowLease = Just (addTime leaseTimeout now)
              , rowAttempts = rowAttempts row + 1
              }
            rows
        )
  _ -> (False, rows)

-- ---------------------------------------------------------------------------
-- The pool's side, over the row table
-- ---------------------------------------------------------------------------

-- | Run a job's row statement, recording the op when it lands. Whether it did.
landing :: Rows s -> Recorder s Event -> Op -> (Job -> Statement Bool) -> Job -> IOSim s Bool
landing rows recorder op run job = do
  done <- statement rows (run job)
  done <$ when done (recorder (Landed (jobId job) op))

-- | 'landing' over jobs, as the one statement the pool issues for them.
landedIds :: Rows s -> Recorder s Event -> Op -> (Job -> Statement Bool) -> [Job] -> IOSim s (Set.Set Int64)
landedIds rows recorder op run jobs = do
  landed <- statement rows bulk
  for_ landed $ \job -> recorder (Landed (jobId job) op)
  pure (Set.fromList (map jobId landed))
  where
    bulk now table =
      let step acc job = let (done, acc') = run job now acc in (acc', (job, done))
          (table', outcomes) = mapAccumL step table jobs
       in ([job | (job, True) <- outcomes], table')

-- | The ack inside the pool's transaction. Throws for a job held elsewhere.
ackOrGone :: Rows s -> Recorder s Event -> Job -> IOSim s ()
ackOrGone rows recorder job = do
  acked <- landing rows recorder Acked ackRow job
  unless acked (throwIO (JobGoneException reclaimedReason [jobId job]))

modelEffects :: Rows s -> Recorder s Event -> Effects (IOSim s) () Job () ()
modelEffects rows recorder =
  Effects
    { effectAmbient = ()
    , effectSpan = \body -> body id
    , effectAck = \() job _ -> ackOrGone rows recorder job
    , effectAckAll = \() pairs -> do
        let jobs = map fst pairs
        acked <- landedIds rows recorder Acked ackRow jobs
        pure (partition ((`Set.member` acked) . jobId) jobs)
    , effectFail = \() failure job -> failRow failure job
    , effectFailAll = \() failure unhandled unowned -> do
        (outcomes, landings) <- statement rows (failWrites failure unhandled unowned)
        for_ landings $ \(job, op) -> recorder (Landed job op)
        pure outcomes
    , effectDeleteCancelled = \() -> landedIds rows recorder Deleted deleteCancelledRow
    , effectRelease = \() _ -> landedIds rows recorder Released releaseRow
    , effectSpawn = \() job () -> do
        spawned <- landing rows recorder Spawned spawnRow job
        unless spawned (throwIO (JobGoneException reclaimedReason [jobId job]))
    , effectReport = \() -> \case
        Claimed job _ -> recorder (ClaimReported (jobId job))
        Succeeded job _ _ -> reported job SuccessK
        Failed job _ _ _ outcome -> reported job (kindOf outcome)
        Cancelled job _ -> reported job CancelledK
        Unavailable job reason -> reported job (UnavailableK reason)
    , effectLog = \_ jobs message -> recorder (Logged (map jobId jobs) message)
    }
  where
    reported job kind = recorder (Reported (jobId job) kind) >> threadDelay reportLatency
    failRow failure job = do
      (outcome, landings) <- statement rows (failWrite failure job)
      for_ landings $ \(gone, op) -> recorder (Landed gone op)
      pure outcome
    kindOf = \case
      Retrying _ -> RetryK
      DeadLettered -> DlqK
      TreeCancelled _ -> CancelledK

guardConfigFor
  :: Rows s -> Recorder s Event -> TVar (IOSim s) [ExtendReply] -> Maybe DiffTime -> GuardConfig (IOSim s) Job
guardConfigFor rows recorder script deadline =
  GuardConfig
    { configInterval = 1
    , configTimeout = leaseTimeout
    , configMaxDuration = deadline
    , configKey = jobId
    , configExtend = \jobs -> do
        recorder (Issued (map jobId jobs))
        reply <- atomically (stateTVar script (scripted Extends))
        case reply of
          Refuses -> refuseExtend
          Hangs -> hangExtend
          Extends -> statement rows (extendRows jobs)
    , configExtended = pure ()
    , configLog = \_ _ _ -> pure ()
    , configHeartbeat = \_ _ _ -> pure ()
    }

-- ---------------------------------------------------------------------------
-- Plans
-- ---------------------------------------------------------------------------

-- | A step of a batched handler. Job numbers index the batch.
data Step
  = AckOne Int
  | AckMany [Int]
  | FailOne FailureKind Int
  | ReleaseOne Int
  | SpawnOne Int
  | Sleep DiffTime
  | Throw Thrown
  | -- | Two steps on threads of their own. The handler waits for both.
    Both Step Step
  deriving stock (Show)

-- | What a handler throws.
data Thrown
  = ThrowRetryable
  | ThrowPermanent
  | ThrowTreeCancel
  | ThrowBranchCancel
  | ThrowGone Int
  | ThrowGoneAll
  | ThrowRelease
  | ThrowOther
  deriving stock (Eq, Show)

-- | The throw takes out rows this worker no longer owns, reporting none of them.
cancelsWholeTree :: Thrown -> Bool
cancelsWholeTree thrown = thrown `elem` [ThrowTreeCancel, ThrowBranchCancel]

-- | The plan's handler throws such a cancel.
throwsTreeCancel :: Plan -> Bool
throwsTreeCancel plan =
  any isTreeThrow (planSteps plan) || maybe False (either cancelsWholeTree (const False)) (planSingle plan)
  where
    isTreeThrow (Throw thrown) = cancelsWholeTree thrown
    isTreeThrow _ = False

data Plan = Plan
  { planJobs :: Int
  , planSingle :: Maybe (Either Thrown DiffTime)
  -- ^ Single mode: what the transaction does. Otherwise batched with 'planSteps'.
  , planSteps :: [Step]
  , planMoves :: [(DiffTime, Move)]
  , planReplies :: [ExtendReply]
  -- ^ What the guard's extends answer, in order.
  , planDeadline :: Maybe DiffTime
  }
  deriving stock (Show)

-- | The most actor moves in one plan.
maxPlanMoves :: Int
maxPlanMoves = 3

genPlan :: Gen Plan
genPlan = do
  single <- frequency [(1, Just <$> genSingle), (3, pure Nothing)]
  -- Single mode claims one job per batch.
  count <- maybe (choose (1, 3)) (const (pure 1)) single
  steps <- choose (0, 4) >>= (`vectorOf` genStep count)
  ending <- frequency [(2, pure []), (1, (: []) . Throw <$> genThrown count)]
  moves <- listOf (genMove count)
  replies <- choose (1, 3) >>= (`vectorOf` genReply)
  deadline <- frequency [(4, pure Nothing), (1, Just <$> elements [0.4, 1.5, 3])]
  pure
    Plan
      { planJobs = count
      , planSingle = single
      , planSteps = settleOnce (steps <> ending)
      , planMoves = take maxPlanMoves moves
      , planReplies = replies
      , planDeadline = deadline
      }
  where
    -- A handler settles each job at most once. Later steps naming a settled job are dropped.
    settleOnce = catMaybes . snd . mapAccumL keep Set.empty
      where
        keep seen step = case settles step of
          Just indexes
            | any (`Set.member` seen) indexes -> (seen, Nothing)
            | otherwise -> (Set.union seen (Set.fromList indexes), Just step)
          Nothing -> (seen, Just step)
    settles = \case
      AckOne index -> Just [index]
      AckMany indexes -> Just indexes
      FailOne _ index -> Just [index]
      ReleaseOne index -> Just [index]
      SpawnOne index -> Just [index]
      _ -> Nothing
    genSingle = frequency [(2, Right <$> elements [0.5, 2]), (1, Left <$> genThrown 1)]
    genStep count =
      frequency
        [ (3, AckOne <$> choose (1, count))
        , (1, AckMany . enumFromTo 1 <$> choose (1, count))
        ,
          ( 2
          , FailOne
              <$> elements [RetryFailure, RetryAfterFailure 30, PermanentFailure, TreeCancelFailure, BranchCancelFailure]
              <*> choose (1, count)
          )
        , (1, ReleaseOne <$> choose (1, count))
        , (2, SpawnOne <$> choose (1, count))
        , (3, Sleep <$> elements [0.005, 0.5, 1, 2.5])
        ]
    genThrown count =
      frequency
        [ (2, pure ThrowRetryable)
        , (1, pure ThrowPermanent)
        , (1, pure ThrowTreeCancel)
        , (1, pure ThrowBranchCancel)
        , (1, ThrowGone <$> choose (1, count))
        , (1, pure ThrowRelease)
        , (1, pure ThrowOther)
        ]
    genReply = frequency [(6, pure Extends), (2, pure Refuses), (1, pure Hangs)]
    genMove count =
      (,)
        <$> elements [0.005, 0.02, 0.25, 0.505, 0.75, 1.5, 3, 4.5]
        <*> frequency [(4, elements [Flag, Steal] <*> (fromIntegral <$> choose (1, count))), (1, pure Sweep)]

thrownException :: NonEmpty Job -> Thrown -> SomeException
thrownException jobs = \case
  ThrowRetryable -> toException (JobRetry (JobRetryException "transient" Nothing))
  ThrowPermanent -> toException (JobDeadLetter (JobDeadLetterException "permanent"))
  ThrowTreeCancel -> toException (JobCancelTree (JobCancelTreeException "cancel the tree"))
  ThrowBranchCancel -> toException (JobCancelBranch (JobCancelBranchException "cancel the branch"))
  ThrowGone index -> toException (JobGoneException handlerGone [jobId (toList jobs !! (index - 1))])
  ThrowGoneAll -> toException (JobGoneException handlerGone (map jobId (toList jobs)))
  ThrowRelease -> toException (JobReleaseException Nothing)
  ThrowOther -> toException (userError "handler crashed")

-- | Run a plan: claim the rows, run the batch as the pool does, let the actors
-- move, and wait past everything.
runPlan :: Plan -> IOSim s (Plan, [Event], Map Int64 Row)
runPlan plan = do
  exploreRaces
  (recorder, readEvents) <- newRecorder
  now <- getMonotonicTime
  let batch = claimedJob 1 :| [claimedJob (fromIntegral index) | index <- [2 .. planJobs plan]]
      claimedJob job = Job {jobId = job, jobSeq = 1, jobAttempt = 1}
      claimed =
        Map.fromList
          [ ( jobId job
            , Row
                { rowSeq = 1
                , rowHolder = Just Us
                , rowLease = Just (addTime leaseTimeout now)
                , rowFlagged = False
                , rowAttempts = jobAttempt job
                , rowSuspended = False
                }
            )
          | job <- toList batch
          ]
  rows <- newTVarIO claimed
  script <- newTVarIO (planReplies plan)
  guard <- startGuard (guardConfigFor rows recorder script (planDeadline plan))
  for_ (planMoves plan) $ \(delay, move) -> forkIO $ do
    threadDelay delay
    act rows recorder guard move
  worker (modelEffects rows recorder) guard (modeFor rows recorder batch plan) now batch recorder
  threadDelay horizon
  events <- readEvents
  table <- readTVarIO rows
  pure (plan, events, table)

-- | The worker thread: run the batch claimed at the time and record how it ended.
worker
  :: Effects (IOSim s) () Job () ()
  -> HeartbeatGuard (IOSim s) Job
  -> Mode (IOSim s) () Job () ()
  -> Time
  -> NonEmpty Job
  -> Recorder s Event
  -> IOSim s ()
worker effects guard mode claimedAt batch recorder = do
  handoff <- newHandoff guard claimedAt
  result <- try (interruptible (runBatch effects guard mode handoff batch))
  case result of
    Right () -> recorder (Ended Returned)
    Left exception -> recorder (Ended (ending exception))
  where
    ending exception
      | Just JobForceCancelled {} <- fromException exception = Threw "force-cancelled"
      | Just message <- escaped exception = Escaped message
      | otherwise = Threw (show exception)

act :: Rows s -> Recorder s Event -> HeartbeatGuard (IOSim s) Job -> Move -> IOSim s ()
act rows recorder guard move = case move of
  Flag job -> do
    (holder, _) <- statement rows (flagRow job)
    recorder (Acted move)
    -- The NOTIFY, as the holder's guard takes it.
    when (holder == Just Us) (recheck guard job)
  Steal job -> do
    stolen <- statement rows (stealRow job)
    when stolen (recorder (Acted move))
  Sweep -> do
    swept <- statement rows sweepRows
    recorder (Acted move)
    for_ swept $ \job -> recorder (Landed job Swept)

-- | Commit the first job with a transaction that runs a body, then commits.
commitFirst :: (Job -> IOSim s ()) -> (Job -> IOSim s ()) -> Mode (IOSim s) () Job () ()
commitFirst body commit (job :| _) callbacks =
  callbackCommit callbacks () job (\restore -> restore (body job) >> uninterruptibleMask_ (commit job))

-- | Single mode commits its job's transaction. Otherwise the handler runs the plan's steps.
modeFor :: Rows s -> Recorder s Event -> NonEmpty Job -> Plan -> Mode (IOSim s) () Job () ()
modeFor rows recorder jobs plan = case planSingle plan of
  Just single -> flip commitFirst (ackOrGone rows recorder) . const $ case single of
    Right runFor -> threadDelay runFor
    Left thrown -> throwIO (thrownException jobs thrown)
  Nothing -> \batch callbacks -> for_ (planSteps plan) (runStep batch callbacks)
  where
    runStep batch callbacks = \case
      AckOne index -> callbackAck callbacks () (pick batch index) Nothing
      AckMany indexes -> callbackAckAll callbacks () [(pick batch index, Nothing) | index <- indexes]
      FailOne kind index -> callbackFail callbacks () ("failed", kind) (pick batch index)
      ReleaseOne index -> callbackRelease callbacks () Nothing (pick batch index)
      SpawnOne index -> callbackSpawn callbacks () (pick batch index) ()
      Sleep delay -> threadDelay delay
      Throw thrown -> throwIO (thrownException batch thrown)
      Both one other -> concurrently_ (runStep batch callbacks one) (runStep batch callbacks other)
    pick batch index = toList batch !! (index - 1)

-- ---------------------------------------------------------------------------
-- Invariants
-- ---------------------------------------------------------------------------

-- | A plan, the events its run logged, and the rows it left.
type Result = (Plan, [Event], Map Int64 Row)

jobsOf :: Plan -> [Int64]
jobsOf plan = [fromIntegral index | index <- [1 .. planJobs plan]]

batchThrew :: [Event] -> Bool
batchThrew events = not (null [() | Ended (Threw _) _ <- events])

-- | The terminal hooks fired for a job, with their log indexes.
reportedKinds :: [Event] -> Int64 -> [(Int, Kind)]
reportedKinds events job = [(index, kind) | (index, Reported j kind _) <- zip [0 :: Int ..] events, j == job]

landedOp :: [Event] -> Int64 -> Op -> Bool
landedOp events job op = not (null [() | Landed j o _ <- events, j == job, o == op])

-- | The lifecycle logged @message@ against the job.
loggedFor :: [Event] -> Int64 -> Text -> Bool
loggedFor events job message = not (null [() | Logged ids m _ <- events, job `elem` ids, m == message])

-- | The handler returned and left the job unsettled. The lifecycle keeps the
-- claim and lets the lease lapse.
unfinalized :: [Event] -> Int64 -> Bool
unfinalized events job = not (batchThrew events) && null (reportedKinds events job) && not (landedOp events job Released)

judgePlan :: Result -> Property
judgePlan (plan, events, table) =
  tabulate "batch ending" [batchEnding]
    . tabulate "job outcome" (map jobOutcome jobs)
    . tabulate "moves that landed" [show move | Acted move _ <- events]
    $ conjoin
      [ counterexample "the batch ended with an async exception" (null [() | Ended (Escaped _) _ <- events])
      , counterexample "the batch never ended" (length [() | Ended _ _ <- events] === 1)
      , conjoin (map judgeJob jobs)
      ]
  where
    batchEnding = maybe "never ended" describeEnding (listToMaybe [end | Ended end _ <- events])
    describeEnding = \case
      Returned -> "returned"
      Threw reason -> "threw " <> reason
      Escaped reason -> "escaped " <> reason
    jobOutcome job = case reportsOf job of
      (_, kind) : _ -> show kind
      [] | landed job Released -> "released"
      [] | Map.notMember job table -> "unfinalized, row gone"
      [] -> "unfinalized, row kept"

    jobs = jobsOf plan
    endedAt = fromMaybe (Time 0) (listToMaybe [at | Ended _ at <- events])
    threw = batchThrew events
    reportsOf = reportedKinds events
    landed = landedOp events
    logged = loggedFor events
    moved job = not (null [() | Acted move _ <- events, target move == Just job])
    flagged job = not (null [() | Acted (Flag j) _ <- events, j == job])
    target (Flag j) = Just j
    target (Steal j) = Just j
    target Sweep = Nothing
    row job = Map.lookup job table
    treeCancelled = throwsTreeCancel plan
    stranded job = maybe False (\r -> rowHolder r == Just Us && maybe False (> endedAt) (rowLease r)) (row job)

    judgeJob job =
      conjoin
        [ counterexample ("job " <> show job <> " was reported more than once") (length reports <= 1)
        , counterexample ("job " <> show job <> " fired its claim hook more than once") (length claims <= 1)
        , counterexample ("job " <> show job <> " was reported without its claim hook first") $
            and [any (< index) claims | (index, _) <- reports]
        , counterexample ("job " <> show job <> " was reported successful without its ack landing") $
            SuccessK `notElem` kinds || landed job Acked || landed job Spawned
        , counterexample ("job " <> show job <> " was not reported after its ack landed") $
            not (landed job Acked) || SuccessK `elem` kinds
        , counterexample ("job " <> show job <> " was reported unavailable after its ack landed") $
            not (landed job Acked) || null [() | UnavailableK _ <- kinds]
        , counterexample ("job " <> show job <> " was reported retried without its retry landing") $
            RetryK `notElem` kinds || landed job Retried
        , counterexample ("job " <> show job <> " was reported dead-lettered without the move landing") $
            DlqK `notElem` kinds || landed job Dlqed
        , counterexample ("job " <> show job <> " was reported cancelled without a cancel") $
            CancelledK `notElem` kinds || moved job || landed job Deleted || landed job Flagged
        , counterexample ("job " <> show job <> " was reported unavailable without cause") $
            and [moved job || threw || reason == leaseExpiredReason || reason == handlerGone | UnavailableK reason <- kinds]
        , counterexample ("job " <> show job <> " was reported unavailable without its resolution's log") $
            and [logged job ("Job(s) " <> reason) | UnavailableK reason <- kinds, reason `elem` [unwrittenRetry, unwrittenDlq]]
        , counterexample ("job " <> show job <> " was reported but its row is still leased to this worker") $
            null reports || heldExplained
        , counterexample ("job " <> show job <> " was neither reported nor released after the batch threw") $
            not threw || not (null reports) || landed job Released
        , counterexample ("job " <> show job <> " was left unfinalized and its row is gone without a cancel") $
            not (unfinalized events job) || flagged job || treeCancelled || Map.member job table
        , counterexample ("job " <> show job <> " survived a tree cancel untouched") $
            not treeCancelled || not (unfinalized events job) || landed job Flagged || Map.notMember job table
        , counterexample ("job " <> show job <> " was left unfinalized and this worker no longer holds it") $
            not (unfinalized events job) || moved job || maybe False ((== Just Us) . rowHolder) (row job)
        , counterexample ("a statement carried job " <> show job <> " after the batch ended") $
            null [() | Issued carried at <- events, job `elem` carried, at > endedAt]
        , counterexample ("job " <> show job <> " is still leased to this worker although the batch threw") $
            not threw || heldExplained
        , counterexample ("job " <> show job <> " was released and also reported") $
            not (landed job Released) || threw || null reports
        , counterexample ("job " <> show job <> " was released but kept its attempt") $
            not (landed job Released) || moved job || maybe True ((== 0) . rowAttempts) (row job)
        , counterexample ("job " <> show job <> " spawned children but kept its attempt") $
            not (landed job Spawned) || moved job || maybe True ((== 0) . rowAttempts) (row job)
        , counterexample ("job " <> show job <> " was released but this worker still holds it") $
            not (landed job Released) || maybe True ((/= Just Us) . rowHolder) (row job)
        , counterexample ("a statement carried job " <> show job <> " after its outcome was reported") $
            null
              [ ()
              | (i, Issued carried at) <- indexed events
              , job `elem` carried
              , (reportIndex, reportAt) <- reportedAt
              , i > reportIndex
              , at > reportAt
              ]
        ]
      where
        reports = reportsOf job
        kinds = map snd reports
        -- A cancel flags the row it holds. The reaper reclaims it after the lease.
        cancelledAndFlagged = CancelledK `elem` kinds && maybe False rowFlagged (row job)
        heldExplained = UnavailableK handlerGone `elem` kinds || not (stranded job) || cancelledAndFlagged
        reportedAt = [(index, at) | (index, Reported j _ at) <- indexed events, j == job]
        claims = [index | (index, ClaimReported j _) <- indexed events, j == job]

-- | A force-cancel of one sibling lands after another sibling's ack commits.
ackThenSiblingCancel :: Plan
ackThenSiblingCancel = Plan 2 Nothing [Sleep 1, Sleep 0.5, AckMany [1]] [(1.5 - recheckLag, Flag 2)] [Extends] Nothing

-- | A stolen job's failure write finds no row, and a sibling's force-cancel lands
-- inside the statement that resolves why.
unwrittenThenSiblingCancel :: Plan
unwrittenThenSiblingCancel =
  Plan
    3
    Nothing
    [Sleep 1, Sleep 0.5, FailOne RetryFailure 3, Throw ThrowRetryable]
    [(1.5 - recheckLag / 2, Flag 2), (1.5 - recheckLag / 2, Steal 3), (1.5 - recheckLag / 2, Steal 3)]
    [Extends]
    Nothing

-- | A stolen job's failure write finds no row, and a sibling's force-cancel lands
-- past the settle nested inside the resolution.
unwrittenThenLateCancel :: Plan
unwrittenThenLateCancel =
  Plan 2 Nothing [Sleep 1, FailOne RetryFailure 2] [(0.5, Steal 2), (1.01 - recheckLag, Flag 1)] [Extends] Nothing

-- | A force-cancel of one sibling lands while the lifecycle reports the other's
-- spawn.
spawnThenForceCancel :: Plan
spawnThenForceCancel = Plan 2 Nothing [Sleep 1, Sleep 0.5, SpawnOne 1] [(1.5 - recheckLag, Flag 2)] [Extends] Nothing

-- | Two settles run together, and a force-cancel of another sibling lands inside the hooks
-- of the bulk ack.
concurrentAcksThenCancel :: Plan
concurrentAcksThenCancel =
  Plan 4 Nothing [Sleep 1, Sleep 0.5, Both (AckMany [1]) (AckMany [2, 3])] [(1.4925, Flag 4)] [Extends] Nothing

-- | Later callbacks cannot overwrite a job the handler already finalized.
repeatedCallbacksAfter :: Step -> Plan
repeatedCallbacksAfter first =
  Plan 1 Nothing [first, AckOne 1, AckMany [1], FailOne RetryFailure 1, ReleaseOne 1, SpawnOne 1] [] [Extends] Nothing

-- | The warnings a job's ignored callbacks log.
ignoredCallbackLogs :: [Text]
ignoredCallbackLogs =
  [ "Ignoring ack on a job its handler already finalized"
  , "Ignoring bulk settlement on jobs their handler already finalized"
  , "Ignoring failure on a job its handler already finalized"
  , "Ignoring release on a job its handler already finalized"
  , "Ignoring spawn on a job its handler already finalized"
  ]

-- | A stale guard signal names a job the handler already acked.
goneAfterSiblingAck :: Plan
goneAfterSiblingAck = Plan 2 Nothing [AckMany [2], Throw ThrowGoneAll] [] [Extends] Nothing

-- | The share of explored schedules in which the cancel lands after the spawn.
spawnInterruptedTarget :: Double
spawnInterruptedTarget = 5

-- | The share of plans that must leave a job unfinalized.
unfinalizedTarget :: Double
unfinalizedTarget = 10

-- | The share of explored schedules in which the cancel lands after the ack.
reportInterruptedTarget :: Double
reportInterruptedTarget = 20

-- | The share of explored schedules in which the cancel lands inside the resolution.
resolutionInterruptedTarget :: Double
resolutionInterruptedTarget = 5

-- | The share of explored schedules in which the cancel lands past the nested settle.
lateCancelTarget :: Double
lateCancelTarget = 5

reachedTag :: String
reachedTag = "reached"

missedTag :: String
missedTag = "missed"

-- | How many generated plans the lifecycle property explores.
planRuns :: Int
planRuns = 800

-- | Explore a scenario's schedules, requiring a share of them to reach the
-- interleaving it names.
scenario :: Plan -> String -> Double -> (Result -> Bool) -> Property
scenario plan label target reached =
  checkCoverage . coverTable label [(reachedTag, target)] $
    exploreScenario
      (\result -> tabulate label [if reached result then reachedTag else missedTag] (judgePlan result))
      (runPlan plan)

spec :: Spec
spec = describe "Batch simulation" $ do
  it "heartbeats jobs while their claim hook runs" $
    exploreScenario
      (\events -> [jobs | Issued jobs _ <- events, not (null jobs)] === [[1], [1]])
      (claimHookScenario Nothing Extends 2.5)
  it "bounds a blocked claim hook by the duration deadline" $
    exploreScenario
      ( \events ->
          conjoin
            [ map snd (reportedKinds events 1) === [RetryK]
            , [at < Time 1 | Ended _ at <- events] === [True]
            ]
      )
      (claimHookScenario (Just 0.5) Extends 10)
  it "reports success when the duration deadline passes during a commit" $
    exploreScenario (\events -> map snd (reportedKinds events 1) === [SuccessK]) (commitPastDeadlineScenario (pure ()))
  it "says that a job whose commit got no answer may have completed" $
    exploreScenario
      (\events -> map snd (reportedKinds events 1) === [UnavailableK "no answer, so the job may have completed"])
      (commitPastDeadlineScenario (throwIO (CommitUnanswered "no answer")))
  it "fences a blocked claim hook when renewal fails" $
    exploreScenario
      ( \events ->
          conjoin
            [ map snd (reportedKinds events 1) === [UnavailableK leaseExpiredReason]
            , [at < Time 4 | Ended _ at <- events] === [True]
            ]
      )
      (claimHookScenario Nothing Refuses 10)
  helper <- runIO (async (pure ()))
  let linkFailure = toException (ExceptionInLinkedThread helper (toException (userError "helper failed")))
  it "fails the batch when a linked async fails" $
    exploreScenario
      ( \events ->
          conjoin
            [ [map snd (reportedKinds events job) | job <- [1, 2]] === [[RetryK], [RetryK]]
            , [ending | Ended ending _ <- events] === [Returned]
            ]
      )
      (linkedScenario linkFailure [] (\failLinked -> forkIO (threadDelay 0.5 >> failLinked) >> threadDelay 2))
  it "keeps a force-cancel when a linked async fails as the handler unwinds" $
    exploreScenario
      ( \events ->
          conjoin
            [ map snd (reportedKinds events 1) === [CancelledK]
            , [op | Landed 2 op _ <- events] === [Released]
            , [message | Ended (Escaped message) _ <- events, message /= show linkFailure] === []
            ]
      )
      (linkedScenario linkFailure [(0.5, Flag 1)] (\failLinked -> threadDelay 2 `onException` forkIO failLinked))
  it "settles each job once when a linked async fails next to a force-cancel" $
    exploreScenario
      (\events -> [length (reportedKinds events job) + fromEnum (landedOp events job Released) | job <- [1, 2]] === [1, 1])
      (linkedScenario linkFailure [(0.5, Flag 1)] (\failLinked -> forkIO (threadDelay 0.52 >> failLinked) >> threadDelay 2))
  it "pairs claim hooks with the reports of a batch refused on arrival" $
    exploreScenario
      ( \events ->
          catMaybes [hookOf event | event <- events]
            === concat [[(j, Nothing), (j, Just (UnavailableK leaseExpiredReason))] | j <- [2, 1]]
      )
      expiredOnArrivalScenario
  for_
    [("acks", AckOne 1), ("spawns children", SpawnOne 1), ("fails", FailOne RetryFailure 1), ("is released", ReleaseOne 1)]
    $ \(label, first) ->
      it ("ignores every callback after a job " <> label) $
        exploreScenario
          ( \result@(_, events, _) ->
              conjoin
                [ judgePlan result
                , [message | Logged _ message _ <- events, message `elem` ignoredCallbackLogs] === ignoredCallbackLogs
                ]
          )
          (runPlan (repeatedCallbacksAfter first))
  it "preserves an acked sibling named by a stale gone signal" $
    exploreScenario
      ( \result@(_, events, _) ->
          conjoin
            [ judgePlan result
            , map snd (reportedKinds events 1) === [UnavailableK handlerGone]
            , map snd (reportedKinds events 2) === [SuccessK]
            ]
      )
      (runPlan goneAfterSiblingAck)
  it "reports an acked sibling when a force-cancel interrupts the report" $
    scenario ackThenSiblingCancel "the cancel landed after the ack" reportInterruptedTarget $ \(_, events, _) ->
      batchThrew events && SuccessK `elem` map snd (reportedKinds events 1)
  it "reports every acked sibling when a force-cancel interrupts concurrent settles" $
    scenario concurrentAcksThenCancel "the cancel landed after the acks" reportInterruptedTarget $ \(_, events, _) ->
      batchThrew events && all (\job -> landedOp events job Acked) [1, 2, 3]
  it "reports a stolen sibling when a force-cancel interrupts the resolution" $
    scenario unwrittenThenSiblingCancel "the cancel landed inside the resolution" resolutionInterruptedTarget $ \(_, events, _) ->
      batchThrew events && UnavailableK unwrittenRetry `elem` map snd (reportedKinds events 3)
  it "logs a stolen sibling's resolution when a force-cancel lands past its nested settle" $
    scenario unwrittenThenLateCancel "the cancel landed past the nested settle" lateCancelTarget $ \(_, events, _) ->
      batchThrew events && UnavailableK unwrittenRetry `elem` map snd (reportedKinds events 2)
  it "reports a spawned job when a force-cancel interrupts the report" $
    scenario spawnThenForceCancel "the cancel landed after the spawn" spawnInterruptedTarget $ \(_, events, _) ->
      batchThrew events && SuccessK `elem` map snd (reportedKinds events 1)
  it "keeps its invariants over generated plans"
    $ checkCoverage
    $ explorePlans
      planRuns
      ( \result@(plan, events, _) -> cover unfinalizedTarget (any (unfinalized events) (jobsOf plan)) "a job left unfinalized" (judgePlan result)
      )
      (runPlan <$> genPlan)

-- | A job's claim hook as 'Nothing', its terminal report as its kind.
hookOf :: Event -> Maybe (Int64, Maybe Kind)
hookOf = \case
  ClaimReported j _ -> Just (j, Nothing)
  Reported j kind _ -> Just (j, Just kind)
  _ -> Nothing

-- | A batch of two whose handler can have the failure of a linked async thrown at its thread.
-- As in the pool, the thread is masked outside the batch.
linkedScenario :: SomeException -> [(DiffTime, Move)] -> (IOSim s () -> IOSim s a) -> IOSim s [Event]
linkedScenario linkFailure moves handler = do
  exploreRaces
  (recorder, events) <- newRecorder
  let batch = Job 1 1 1 :| [Job 2 1 1]
  rows <-
    newTVarIO (Map.fromList [(jobId job, Row 1 (Just Us) (Just (Time leaseTimeout)) False 1 False) | job <- toList batch])
  script <- newTVarIO [Extends]
  guard <- startGuard (guardConfigFor rows recorder script Nothing)
  for_ moves $ \(delay, move) -> forkIO (threadDelay delay >> act rows recorder guard move)
  void . forkIO . mask_ $ do
    self <- myThreadId
    worker
      (modelEffects rows recorder)
      guard
      (\_ _ -> void (handler (throwTo self linkFailure)))
      (Time 0)
      batch
      recorder
  threadDelay horizon
  events

-- | The claim response arrives after the row's lease ran out.
expiredOnArrivalScenario :: IOSim s [Event]
expiredOnArrivalScenario = do
  exploreRaces
  (recorder, events) <- newRecorder
  rows <- newTVarIO Map.empty
  script <- newTVarIO [Extends]
  claimedAt <- getMonotonicTime
  threadDelay leaseTimeout
  guard <- startGuard (guardConfigFor rows recorder script Nothing)
  let batch = Job 1 1 1 :| [Job 2 1 1]
  worker
    (modelEffects rows recorder)
    guard
    (commitFirst (const (pure ())) (ackOrGone rows recorder))
    claimedAt
    batch
    recorder
  events

-- | A transaction whose commit is still in progress at the duration deadline, and then
-- ends as given.
commitPastDeadlineScenario :: IOSim s () -> IOSim s [Event]
commitPastDeadlineScenario ending = do
  exploreRaces
  (recorder, events) <- newRecorder
  rows <- newTVarIO (Map.singleton 1 (Row 1 (Just Us) (Just (Time leaseTimeout)) False 1 False))
  script <- newTVarIO [Extends]
  guard <- startGuard (guardConfigFor rows recorder script (Just 0.5))
  let commit job = ackOrGone rows recorder job >> threadDelay 1 >> ending
  worker (modelEffects rows recorder) guard (commitFirst (const (pure ())) commit) (Time 0) (Job 1 1 1 :| []) recorder
  events

-- | The claim hook runs before user processing but already owns a database lease.
claimHookScenario :: Maybe DiffTime -> ExtendReply -> DiffTime -> IOSim s [Event]
claimHookScenario deadline reply hookDelay = do
  exploreRaces
  (recorder, events) <- newRecorder
  rows <- newTVarIO (Map.singleton 1 (Row 1 (Just Us) (Just (Time leaseTimeout)) False 1 False))
  script <- newTVarIO [reply]
  guard <- startGuard (guardConfigFor rows recorder script deadline)
  let base = modelEffects rows recorder
      effects =
        base
          { effectReport = \ctx report -> case report of
              Claimed _ _ -> threadDelay hookDelay
              _ -> effectReport base ctx report
          }
  worker effects guard (commitFirst (const (pure ())) (ackOrGone rows recorder)) (Time 0) (Job 1 1 1 :| []) recorder
  events
