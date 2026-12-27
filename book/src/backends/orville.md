# arbiter-orville (orville-postgresql)

The examples use this app monad and registry:

```haskell
import Arbiter.Core qualified as Arb
import Arbiter.Core.QueueRegistry (JobPayloadRegistry (..), Queue)
import Arbiter.LibPQ qualified as LibPQ
import Arbiter.Orville qualified as ArbO
import Arbiter.Orville.Worker qualified as ArbO
import Arbiter.Worker qualified as Worker
import Orville.PostgreSQL qualified as O

type AppRegistry =
  Registry "arbiter"
    '[ Queue "order_queue" OrderPayload
     , Queue "email_queue" EmailPayload
     ]

newtype AppM a = AppM (ReaderT O.OrvilleState IO a)
  deriving newtype
    ( Functor, Applicative, Monad, MonadIO, MonadUnliftIO
    , O.HasOrvilleState, O.MonadOrvilleControl, O.MonadOrville
    )

runAppM :: O.OrvilleState -> AppM a -> IO a
runAppM st (AppM action) = runReaderT action st
```

## Enqueue

`runArbiter` runs arbiter operations in `AppM`, on its current connection.

```haskell
arbiterEnv :: ArbO.OrvilleEnv AppRegistry
arbiterEnv = ArbO.toOrvilleEnv AppRegistry

-- AppM with arbiter operations
type App = ArbO.OrvilleDb AppRegistry AppM

runArbiter :: App a -> AppM a
runArbiter = ArbO.runOrvilleDb arbiterEnv

-- The order and its job commit together, or not at all
placeOrder :: Order -> AppM ()
placeOrder order = O.withTransaction $ do
  _ <- O.insertEntity ordersTable order
  void $ runArbiter $ Arb.insertJob (Arb.defaultJob (ProcessOrder (orderId order)))
```

## Handlers

Each handler receives only the job. A transactional handler runs in `AppM`, the others in
`App`. Orville operations work in both. `lift` runs an `AppM` action in `App`.

```haskell
-- Database work: runs in the worker's transaction and commits with the ack
processOrder :: Arb.JobRead OrderPayload -> AppM ()
processOrder job = case Arb.payload job of
  ProcessOrder oid -> do
    recipient <- customerEmail oid
    void $ runArbiter $ Arb.insertJob (Arb.defaultJob (SendReceipt recipient oid))

-- External calls: runs outside a transaction. Commit runs its action with the ack.
processEmail :: Worker.OutcomeHandler App EmailPayload
processEmail job = do
  result <- liftIO $ sendEmail (Arb.payload job)
  pure $ either Worker.Retry (\() -> Worker.Commit (lift (recordSent job))) result
```

## Run the Workers

```haskell
main :: IO ()
main = do
  orders <- Worker.transactionalWorkerConfig 5 processOrder
  emails <- Worker.workerConfig 5 processEmail

  -- Wakes workers on insert. Without a listener they poll.
  listener <- LibPQ.newLibPQListener connStr
  let workerEnv = ArbO.withListener listener arbiterEnv

  -- Opens an Orville pool sized for the workers
  Worker.runWorkerPoolsIn
    (ArbO.withOrvilleDb connStr (\st -> runAppM st . ArbO.runOrvilleDb workerEnv))
    (orders, emails)
```

Adapters for handlers and hooks already written in `AppM`:

| Config | Adapter |
| --- | --- |
| `workerConfig` | `ArbO.orvilleHandler` |
| `batchedWorkerConfig` | `ArbO.orvilleBatchedHandler` |
| `observabilityHooks` | `ArbO.orvilleHooks` |

## Without `OrvilleDb`

To call arbiter in `AppM` directly, give `AppM` a `MonadArbiter` instance, as
[Writing a Backend](custom.md) shows. Then write every handler in `AppM`, with no `runArbiter`, `lift` or adapters:

```haskell
orders <- Worker.transactionalWorkerConfig 5 processOrder
emails <- Worker.workerConfig 5 processEmail
Worker.runWorkerPoolsIn (ArbO.withOrvilleDb connStr runAppM) (orders, emails)
```

Haddocks: [`Arbiter.Orville`](https://arbiterq.dev/arbiter-orville/Arbiter-Orville.html),
[`Arbiter.Orville.Worker`](https://arbiterq.dev/arbiter-orville/Arbiter-Orville-Worker.html).
