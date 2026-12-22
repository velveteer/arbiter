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
```

Each callback matches an [outcome](configuration.md#outcomes):

```haskell
Worker.ack cbs job                            -- done
Worker.ackWith cbs job score                  -- Done
Worker.spawn cbs job children                 -- Spawn
Worker.retry cbs job "timeout"                -- Retry
Worker.retryAfter cbs job 30 "busy"           -- RetryAfter
Worker.deadLetter cbs job "bad input"         -- DeadLetter
Worker.cancelTree cbs job "stop"              -- CancelTree
Worker.cancelBranch cbs job "stop"            -- CancelBranch
Worker.releaseAfter cbs job 60                -- ReleaseAfter
Worker.releaseAfterLease cbs job              -- run again when the lease ends, attempt not spent

-- Many jobs in one transaction
Worker.ackAll cbs accepted
Worker.ackAllWith cbs (zip accepted scores)   -- if a score throws, acks none of them
Worker.retryAll cbs busy "busy"
Worker.deadLetterAll cbs rejected "bad input"
```

> [!IMPORTANT]
> An ack inside a transaction that later rolls back has already fired
> `onJobSuccess`. The job is redelivered and the hook fires again. Put
> once-only effects in the transaction, not in a hook.

> [!IMPORTANT]
> A job the handler returns without settling is redelivered after its lease
> expires, with the attempt spent.

Orville handlers: `orvilleBatchedHandler` in [arbiter-orville](../backends/orville.md).
Every callback: [`BatchCallbacks` Haddocks](https://arbiterq.dev/arbiter-worker/Arbiter-Worker-Config.html#t:BatchCallbacks).
