# arbiter-orville (orville-postgresql)

```haskell
-- Enqueue in the same Orville transaction as your own writes
O.withTransaction $ do
  O.insertEntity ordersTable order
  ArbO.runOrvilleDb @AppRegistry (ArbO.OrvilleEnv {ArbO.schema = "arbiter", ArbO.listener = Nothing}) $
    Arb.insertJob (Arb.defaultJob (ProcessOrder orderId))
```

```haskell
-- Workers: withOrvilleDb opens the Orville pool at the size they need.
-- AppM needs MonadOrville and MonadUnliftIO.
import Arbiter.LibPQ (newLibPQListener)
import Arbiter.Orville.Worker (withOrvilleDb)

runAppM :: O.OrvilleState -> AppM a -> IO a

-- AppM is the MonadArbiter instance (see Writing a Backend)
Worker.runWorkerPoolsIn (withOrvilleDb connStr runAppM) workers

-- AppM is not: the workers run in OrvilleDb over AppM
listen <- newLibPQListener connStr -- or listener = Nothing to poll
let arbiterEnv = ArbO.OrvilleEnv {ArbO.schema = "arbiter", ArbO.listener = Just listen}
Worker.runWorkerPoolsIn (withOrvilleDb connStr (\st -> runAppM st . ArbO.runOrvilleDb arbiterEnv)) workers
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

Handlers that call arbiter themselves: make `AppM` the `MonadArbiter` instance,
as [Writing a Backend](custom.md) shows. They then use the worker's env and
listener with no `runOrvilleDb`.

Connection options:
[arbiter-orville Haddocks](https://arbiterq.dev/arbiter-orville/Arbiter-Orville.html).
