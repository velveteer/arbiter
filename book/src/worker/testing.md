# Testing

```haskell
import Arbiter.Worker.Testing qualified as Testing

it "sends one welcome email" $ do
  config <- Worker.workerConfig 1 processEmail
  -- runDb and signUp are your own code
  runDb $ do
    signUp "alice@example.com"

    -- What did the code enqueue?
    queued <- Testing.enqueuedJobs @EmailPayload
    liftIO $ map Arb.payload queued `shouldBe` [SendWelcome "alice@example.com" "Alice"]

    -- Run it with the real handler
    settled <- Testing.drainQueue config
    liftIO $ map snd settled `shouldBe` [Testing.Completed]
```

```haskell
-- How each job ended, in order
[(job, Testing.Completed)]
[(parent, Testing.Spawned), (child, Testing.Completed), (parent, Testing.Completed)]
[(job, Testing.Retrying 30)]
[(job, Testing.DeadLettered "bad input")]
[(job, Testing.Cancelled "upstream gone")]

-- A scheduled job and a job in backoff stay in the queue. Make one visible, then drain again.
_ <- Arb.promoteJob @EmailPayload (Arb.primaryKey job)
settled <- Testing.drainQueue config
```

- Needs a real database. Takes any config.
- Also runs the jobs that a handler enqueues or spawns.
- A job over its rate limit can end a drain early.

API: [`Arbiter.Worker.Testing` Haddocks](https://arbiterq.dev/arbiter-worker/Arbiter-Worker-Testing.html).
