# Backoff Strategies

Set the backoff on the job:

```haskell
Arb.defaultJob payload & Arb.setBackoff (Just (Arb.exponentialBackoff 30 2 3600))  -- 30s, 60s, 120s, cap 1h
Arb.defaultJob payload & Arb.setBackoff (Just (Arb.linearBackoff 30 600))          -- +30s/attempt, cap 10m
Arb.defaultJob payload & Arb.setBackoff (Just (Arb.constantBackoff 60))            -- always 60s

Arb.withJitter Arb.EqualJitter backoff  -- delay/2 + random(0, delay/2) (default)
Arb.withJitter Arb.FullJitter backoff   -- random(0, delay)
Arb.withJitter Arb.NoJitter backoff
```

## Failing a Job From a Handler

```haskell
-- workerConfig
pure (Worker.Retry "timeout")            -- wait for the job's backoff
pure (Worker.RetryAfter 30 "busy")       -- wait 30 seconds
pure (Worker.DeadLetter "no such user")  -- no wait, and the job's group continues

-- transactionalWorkerConfig
Arb.throwRetryableAfter 30 "busy"

-- Batched: a throw fails every job that is not settled, so fail one job with its callback
Worker.retryAfter cbs job 30 "busy"
```

## A Group That Must Not Wait Long

```haskell
-- A job that waits for a retry holds its group. This one waits 6 seconds at most.
Arb.defaultJob payload
  & Arb.setGroupKey (Just accountId)
  & Arb.setBackoff (Just (Arb.constantBackoff 2))
  & Arb.setMaxAttempts (Just 4)
```

- Default: `exponentialBackoff 5 2 86400`. With the default 10 attempts, a job goes to
  the DLQ after about 32 minutes of waiting, 43 at most.
- No backoff waits more than one year.
- A retry from the DLQ or the archive keeps the job's backoff.
