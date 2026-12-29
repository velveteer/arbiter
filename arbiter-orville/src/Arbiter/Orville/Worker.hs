-- | Run a worker in 'OrvilleDb' with its handlers and hooks written in the base monad:
--
-- @
-- import Arbiter.Orville.Worker qualified as ArbO
-- import Arbiter.Worker qualified as Worker
--
-- config <- Worker.workerConfig 5 (ArbO.orvilleHandler processJob)
-- let config' = config {Worker.observabilityHooks = ArbO.orvilleHooks appHooks}
-- Worker.runWorkerPoolsIn (ArbO.withOrvilleDb connStr (\\st -> runAppM st . ArbO.runOrvilleDb arbiterEnv)) config'
-- @
module Arbiter.Orville.Worker
  ( withOrvilleDb
  , orvilleHandler
  , orvilleBatchedHandler
  , orvilleHooks
  ) where

import Arbiter.Core.Job.Types (ObservabilityHooks, hoistObservabilityHooks)
import Arbiter.Worker (DbBracket)
import Arbiter.Worker.Config (BatchCallbacks, Outcome, hoistBatchCallbacks, hoistOutcome)
import Control.Exception (bracket)
import Control.Monad.Trans.Class (lift)
import Control.Monad.Trans.Reader (ReaderT (..))
import Data.ByteString (ByteString)
import Orville.PostgreSQL qualified as O
import Orville.PostgreSQL.Raw.Connection (destroyIdleConnections)

import Arbiter.Orville.OrvilleDb (OrvilleDb (..), runOrvilleDb, toOrvilleConnectionOptions)

-- | A 'DbBracket' that opens an Orville pool at the size the workers need and runs
-- their monad over it. The pool's idle connections close when the body ends.
withOrvilleDb
  :: ByteString
  -- ^ PostgreSQL connection string
  -> (forall a. O.OrvilleState -> n a -> IO a)
  -- ^ Run the workers' monad over the pool's Orville state
  -> DbBracket n
withOrvilleDb connStr runWith poolCfg body =
  bracket (O.createConnectionPool (toOrvilleConnectionOptions connStr poolCfg)) destroyIdleConnections $ \pool ->
    body (runWith (O.newOrvilleState O.defaultErrorDetailLevel pool))

-- | A 'Arbiter.Worker.Config.workerConfig' handler written in the base monad. A
-- 'Arbiter.Worker.Config.Commit' action runs on the connection that acks the job.
orvilleHandler
  :: (Monad m)
  => (job -> m (Outcome m payload result))
  -> job
  -> OrvilleDb registry m (Outcome (OrvilleDb registry m) payload result)
orvilleHandler handler = lift . fmap (hoistOutcome lift) . handler

-- | A batched handler written in the base monad. Its callbacks run in the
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
