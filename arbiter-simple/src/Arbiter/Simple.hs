-- | Convenience re-exports for the @postgresql-simple@ backend.
--
-- @
-- import Arbiter.Core qualified as Arb
-- import Arbiter.Simple qualified as ArbS
-- import Control.Monad (void)
--
-- main :: IO ()
-- main = do
--   ArbS.withSimpleDb MyRegistry connStr \"arbiter\" Arb.defaultPoolConfig $ \\runDb ->
--     runDb $ void $ Arb.insertJob (Arb.defaultJob myPayload)
-- @
--
-- "Arbiter.Simple.MonadArbiter" has the primitives for an application's own instance.
module Arbiter.Simple
  ( -- * Re-exports
    module Arbiter.Simple.MonadArbiter
  , module Arbiter.Simple.SimpleDb
  ) where

import Arbiter.Simple.MonadArbiter
import Arbiter.Simple.SimpleDb
