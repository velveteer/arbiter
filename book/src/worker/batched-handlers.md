# Batched Handlers

```haskell
-- Score up to 5 images in one model call, ack them in one statement
config <- Worker.batchedWorkerConfig 10 5 batchHandler

batchHandler
  :: NonEmpty (Arb.JobRead ImagePayload)
  -> Worker.BatchCallbacks (ArbS.SimpleDb AppRegistry IO) ImagePayload Score
  -> ArbS.SimpleDb AppRegistry IO ()
batchHandler jobs cbs = do
  scores <- liftIO $ scoreImages (Arb.payload <$> toList jobs)
  Worker.ackAllWith cbs (zip (toList jobs) scores)

-- Commit each ack with your own writes
batchHandler jobs cbs =
  for_ jobs $ \job -> do
    score <- liftIO $ scoreImage (Arb.payload job)
    Arb.withDbTransaction $ do
      saveScore (Arb.payload job) score
      Worker.ackWith cbs job score

-- Other callbacks
Worker.ack cbs job
Worker.failRetry cbs job "vendor timeout"
Worker.failPermanentAll cbs rejected "bad input" -- one transaction
Worker.nack cbs job                              -- give it back, attempt not spent
Worker.spawn cbs job children                    -- see Job Trees
```

> [!IMPORTANT]
> An ack inside a transaction that later rolls back has already fired
> `onJobSuccess`. The job is redelivered and the hook fires again. Put
> once-only effects in the transaction, not in a hook.

> [!IMPORTANT]
> A job the handler returns without settling is redelivered after its lease
> expires, with the attempt spent.

> [!NOTE]
> If a result passed to `ackAllWith` throws, no job in the call is acked.

Orville handlers: `orvilleBatchedHandler` in [arbiter-orville](../backends/orville.md).
Every callback: [`BatchCallbacks` Haddocks](https://arbiterq.dev/arbiter-worker/Arbiter-Worker-Config.html#t:BatchCallbacks).
