# Batched Handlers

`batchedWorkerConfig workers batchSize handler` passes up to `batchSize` jobs
per call. A grouped batch holds one group.

Score a batch of images in one model call, ack them in one statement:

```haskell
config <- Worker.batchedWorkerConfig 10 5 batchHandler

batchHandler
  :: NonEmpty (Arb.JobRead ImagePayload)
  -> Worker.BatchCallbacks (ArbS.SimpleDb AppRegistry IO) ImagePayload Score
  -> ArbS.SimpleDb AppRegistry IO ()
batchHandler jobs cbs = do
  scores <- liftIO $ scoreImages (Arb.payload <$> toList jobs)
  Worker.ackAllWith cbs (zip (toList jobs) scores)
```

Each callback commits on its own. To commit an ack with your own writes, wrap
both in `withDbTransaction`:

```haskell
batchHandler jobs cbs =
  for_ jobs $ \job -> do
    score <- liftIO $ scoreImage (Arb.payload job)
    Arb.withDbTransaction $ do
      recordCharge (Arb.payload job)
      Worker.ackWith cbs job score
```

Inside an outer transaction a callback is a savepoint:

```haskell
Arb.withDbTransaction $ do
  Worker.ack cbs job  -- savepoint released, onJobSuccess fires
  updateLedger        -- throws: the ack rolls back
```

The worker counts the job as settled and stops renewing it. It is redelivered
after its lease expires, and `onJobSuccess` can fire again. Let the exception
escape the handler. A second settle of the same job is ignored with a
warning. Put once-only effects in the transaction, not the hook.

| Callback | Effect |
| --- | --- |
| `ack`, `ackAll` | complete, no result |
| `ackWith`, `ackAllWith` | complete and store the [result](../features/results.md) |
| `failRetry`, `failRetryAfter`, `failPermanent`, `cancelBranch`, `cancelTree`, `nack`, `nackAfter` | see [Error Handling](../features/error-handling.md) |
| `spawn` | insert children and suspend the job. See [runtime spawning](../features/job-trees.md#spawning-children-at-runtime) |

`hoistBatchCallbacks` runs the callbacks from another monad. The morphism must
keep the worker's connection and schema. [arbiter-orville](../backends/orville.md)
provides `orvilleBatchedHandler`.

Callback signatures: [`BatchCallbacks` Haddocks](https://arbiterq.dev/arbiter-worker/Arbiter-Worker-Config.html#t:BatchCallbacks).
