-- | The default instance of each per-payload feature class, for @DerivingVia@.
module Arbiter.Core.Defaults
  ( Defaults (..)
  ) where

-- | A payload type with no kind label, no rate limit, no concurrency cap and no cron
-- schedules. Derive the classes a payload does not set through it:
--
-- @
-- data EmailPayload = SendEmail Text
--   deriving (HasKind, HasRateLimit, HasConcurrency, HasCron) via (Defaults EmailPayload)
-- @
newtype Defaults payload = Defaults payload
