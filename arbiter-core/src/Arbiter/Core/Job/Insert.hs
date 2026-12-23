-- | What an insert did with a job.
module Arbiter.Core.Job.Insert
  ( InsertResult (..)
  , SkipReason (..)
  , insertedJob
  ) where

import Data.Time (UTCTime)

import Arbiter.Core.Job.Types (JobId, JobRead)

-- | What an insert did with one job.
data InsertResult payload
  = -- | The job is new in the queue.
    Inserted (JobRead payload)
  | -- | The job took the place of the queued job with its
    -- 'Arbiter.Core.Job.Dedup.ReplaceDuplicate' key, and keeps that job's id.
    Replaced (JobRead payload)
  | -- | The dedup key refused the job, and nothing was written for it.
    Skipped (SkipReason payload)
  deriving stock (Eq, Show)

-- | Why a dedup key refused a job.
data SkipReason payload
  = -- | The job with this id has the key. A 'Arbiter.Core.Job.Dedup.ReplaceDuplicate' key
    -- is refused only when that job cannot be replaced.
    HeldByJob (JobId payload)
  | -- | No queued job has the key, and its 'Arbiter.Core.Job.Dedup.IgnoreWithin' window is
    -- open until this time.
    HeldByWindow UTCTime
  | -- | The key was free again before its holder could be read. Another insert can succeed.
    HolderGone
  deriving stock (Eq, Show)

-- | The job an insert wrote, new or replaced.
insertedJob :: InsertResult payload -> Maybe (JobRead payload)
insertedJob result = case result of
  Inserted job -> Just job
  Replaced job -> Just job
  Skipped _ -> Nothing
