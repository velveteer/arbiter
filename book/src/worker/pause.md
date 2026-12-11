# Pausing Work

A pause stops new claims. In-flight jobs finish.

```haskell
-- Hold the email queue during a vendor outage
_ <- Arb.setQueuePaused "email_queue" True
_ <- Arb.setQueuePaused "email_queue" False

-- Pause one pool, by the id from Worker.workerId
_ <- Arb.setWorkerPaused poolId True

-- Hold one job, or every claimable job below a tree root
_ <- Arb.suspendJob @EmailPayload jobId
_ <- Arb.resumeJob @EmailPayload jobId
_ <- Arb.pauseChildren @PipelinePayload rootId
_ <- Arb.resumeChildren @PipelinePayload rootId
```

Each returns the number of rows changed. `pauseChildren` skips in-flight and
delayed jobs. `resumeChildren` leaves a finalizer suspended while its children
are queued.

With [`LISTEN/NOTIFY`](wakeups.md) a pause lands at once. Without it, at the
next worker heartbeat. The [REST API and admin UI](../rest-api.md) expose the
same controls.
