# arbiter-orville (orville-postgresql)

```haskell
-- Enqueue in the same Orville transaction as your own writes
O.withTransaction $ do
  O.insertEntity ordersTable order
  ArbO.runOrvilleDb @AppRegistry (ArbO.OrvilleEnv {ArbO.schema = "arbiter", ArbO.listener = Nothing}) $
    Arb.insertJob (Arb.defaultJob (ProcessOrder orderId))
```

```haskell
-- Workers: a DbBracket that opens the Orville pool at the size they need.
-- AppM needs MonadOrville and MonadUnliftIO.
import Arbiter.LibPQ (newLibPQListener)

withOrville :: ArbO.OrvilleEnv AppRegistry -> Worker.DbBracket (ArbO.OrvilleDb AppRegistry AppM)
withOrville arbiterEnv poolCfg body = do
  orvillePool <- O.createConnectionPool (ArbO.toOrvilleConnectionOptions connStr poolCfg)
  let orvilleState = O.newOrvilleState O.defaultErrorDetailLevel orvillePool
  body (runAppM orvilleState . ArbO.runOrvilleDb arbiterEnv)

main :: IO ()
main = do
  listen <- newLibPQListener connStr -- or listener = Nothing to poll
  let arbiterEnv = ArbO.OrvilleEnv {ArbO.schema = "arbiter", ArbO.listener = Just listen}
  Worker.runWorkerPoolsIn (withOrville arbiterEnv) workers
```

```haskell
import Arbiter.Orville.Worker (orvilleBatchedHandler, orvilleHooks)

-- A single-job handler runs in AppM inside the worker's Orville transaction.
-- runOrvilleDb adds only the schema. The insert uses AppM's connection and
-- commits or rolls back with the job.
processOrder :: ArbO.OrvilleEnv AppRegistry -> Arb.JobRead OrderPayload -> AppM ()
processOrder arbiterEnv job = case Arb.payload job of
  ProcessOrder orderId -> do
    recipient <- customerEmail orderId
    void $ ArbO.runOrvilleDb arbiterEnv $ Arb.insertJob (Arb.defaultJob (SendReceipt recipient orderId))

-- Batched and manual handlers, and hooks, written in AppM and adapted
-- processEmail :: Arb.JobRead EmailPayload -> Worker.BatchCallbacks AppM EmailPayload () -> AppM ()
config <- Worker.manualWorkerConfig 5 (orvilleBatchedHandler processEmail)
let emailPool = config {Worker.observabilityHooks = orvilleHooks appHooks}
```

To make `AppM` itself the `MonadArbiter` instance, see
[Writing a Backend](custom.md). Connection options:
[arbiter-orville Haddocks](https://arbiterq.dev/arbiter-orville/Arbiter-Orville.html).
