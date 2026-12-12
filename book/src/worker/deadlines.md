# Leases and Deadlines

```haskell
-- A report calls a slow vendor API: give it five minutes, then fail and retry
config <- Worker.transactionalWorkerConfig 4 processReport
let reportConfig = config {Worker.maxJobDuration = Just 300}

-- Defaults
config {Worker.visibilityTimeout = 60}     -- lease length
config {Worker.jobHeartbeatInterval = 30}  -- lease renewal, below visibilityTimeout
config {Worker.maxJobDuration = Nothing}   -- no handler time limit
```

> [!IMPORTANT]
> Without `maxJobDuration`, a hung handler holds its job and renews its lease
> for the life of the process.

The worker also stops a handler, with no retry and `onJobUnavailable`, when
another worker reclaims its row or its lease expires after failed renewals.
With the database gone, that happens one `visibilityTimeout` after the last
renewal.
