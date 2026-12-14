-- | Run a worker in 'OrvilleDb' with its handlers and hooks written in the base monad:
--
-- @
-- import Arbiter.Orville.Worker qualified as ArbO
-- import Arbiter.Worker qualified as Worker
--
-- config <- Worker.manualWorkerConfig 5 (ArbO.orvilleBatchedHandler processJob)
-- let config' = config {Worker.observabilityHooks = ArbO.orvilleHooks appHooks}
-- Worker.runWorkerPoolsIn (ArbO.withOrvilleDb connStr (\\st -> runAppM st . ArbO.runOrvilleDb arbiterEnv)) config'
-- @
module Arbiter.Orville.Worker
  ( withOrvilleDb
  , orvilleBatchedHandler
  , orvilleHooks
  ) where

import Arbiter.Core.Job.Types (ObservabilityHooks, hoistObservabilityHooks)
import Arbiter.Worker (DbBracket)
import Arbiter.Worker.Config (BatchCallbacks, hoistBatchCallbacks)
import Control.Monad.Trans.Class (lift)
import Control.Monad.Trans.Reader (ReaderT (..))
import Data.ByteString (ByteString)
import Orville.PostgreSQL qualified as O

import Arbiter.Orville.OrvilleDb (OrvilleDb (..), runOrvilleDb, toOrvilleConnectionOptions)

-- | A 'DbBracket' that opens an Orville pool at the size the workers need and runs
-- their monad over it. Orville cannot close a pool. Its idle connections close after
-- the pool's idle timeout.
withOrvilleDb
  :: ByteString
  -- ^ PostgreSQL connection string
  -> (forall a. O.OrvilleState -> n a -> IO a)
  -- ^ Run the workers' monad over the pool's Orville state
  -> DbBracket n
withOrvilleDb connStr runWith poolCfg body = do
  pool <- O.createConnectionPool (toOrvilleConnectionOptions connStr poolCfg)
  body (runWith (O.newOrvilleState O.defaultErrorDetailLevel pool))

-- | A batched or manual handler written in the base monad. Its callbacks run in the
-- worker's own 'OrvilleDb' env, on the handler's connection and inside any
-- transaction the handler opens.
orvilleBatchedHandler
  :: (jobs -> BatchCallbacks m payload result -> m ())
  -> jobs
  -> BatchCallbacks (OrvilleDb registry m) payload result
  -> OrvilleDb registry m ()
orvilleBatchedHandler handler jobs callbacks =
  OrvilleDb . ReaderT $ \env ->
    handler jobs (hoistBatchCallbacks (runOrvilleDb env) callbacks)

-- | Hooks written in the base monad.
orvilleHooks :: (Monad m) => ObservabilityHooks m payload -> ObservabilityHooks (OrvilleDb registry m) payload
orvilleHooks = hoistObservabilityHooks lift
