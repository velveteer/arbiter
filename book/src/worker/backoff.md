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

- Default: `exponentialBackoff 5 2.5 86400` with `EqualJitter`. The first retry
  waits 2.5 to 5 seconds. With the default 10 attempts, a job goes to the DLQ after
  about 2.6 hours of waiting, and 3.5 hours at most.
- A grouped job holds its group while it waits. Call `failPermanent` on a job that
  cannot succeed, so that its group continues. Set a shorter backoff or fewer attempts
  when the group must not wait for hours.
- The first failure is attempt 1.
- Exponential and linear waits stop growing at the cap. No backoff waits more than one year.
- The job keeps its backoff when it is retried from the DLQ or enqueued again from
  the archive.
- `nack` skips the backoff and redelivers after the lease. `nackAfter` and
  `failRetryAfter` take their own delay. See [Error Handling](../features/error-handling.md).
- For a delay that depends on the error, call `failRetryAfter` on that job. A
  single-job handler can also throw `throwRetryableAfter`. In a batched handler, a
  throw fails every job that is not yet completed.
