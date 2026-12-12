# Backoff Strategies

```haskell
config {Worker.backoffStrategy = Worker.exponentialBackoff 2.0 3600}  -- base^attempts, cap 1h
config {Worker.backoffStrategy = Worker.linearBackoff 30 600}         -- +30s/attempt, cap 10m
config {Worker.backoffStrategy = Worker.constantBackoff 60}           -- always 60s
config {Worker.backoffStrategy = Worker.Custom (\n -> fromIntegral n * 15)}

config {Worker.jitter = Worker.EqualJitter}  -- delay/2 + random(0, delay/2) (default)
config {Worker.jitter = Worker.FullJitter}   -- random(0, delay)
config {Worker.jitter = Worker.NoJitter}
```

- Default: `exponentialBackoff 2 1048576` with `EqualJitter`. The first retry
  waits 1 to 2 seconds.
- The first failure is attempt 1.
- `nack` skips the backoff and redelivers after the lease. `nackAfter` and
  `failRetryAfter` take their own delay. See [Error Handling](../features/error-handling.md).
