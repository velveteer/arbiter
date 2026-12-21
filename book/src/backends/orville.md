# arbiter-orville (orville-postgresql)

```haskell
-- The schema arbiter uses. Define it once in your app.
arbiterEnv :: ArbO.OrvilleEnv AppRegistry
arbiterEnv = ArbO.toOrvilleEnv "arbiter"

-- Enqueue in the same Orville transaction as your own writes
O.withTransaction $ do
  O.insertEntity ordersTable order
  ArbO.runOrvilleDb arbiterEnv $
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
listen <- newLibPQListener connStr -- or use arbiterEnv itself to poll
let workerEnv = ArbO.withListener listen arbiterEnv
Worker.runWorkerPoolsIn (withOrvilleDb connStr (\st -> runAppM st . ArbO.runOrvilleDb workerEnv)) workers
```

```haskell
import Arbiter.Orville.Worker (orvilleBatchedHandler, orvilleHooks)

-- A single-job handler receives only the job. It runs in AppM inside the worker's
-- Orville transaction. To enqueue, it calls runOrvilleDb. The insert uses AppM's
-- connection and commits or rolls back with the job.
processOrder :: Arb.JobRead OrderPayload -> AppM ()
processOrder job = case Arb.payload job of
  ProcessOrder orderId -> do
    recipient <- customerEmail orderId
    void $ ArbO.runOrvilleDb arbiterEnv $ Arb.insertJob (Arb.defaultJob (SendReceipt recipient orderId))

-- Wire it with no adapter
orderPool <- Worker.transactionalWorkerConfig 5 processOrder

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
