# Pausing Work

```haskell
import Arbiter.Core.Admin qualified as Admin

-- Hold the email queue during a vendor outage
_ <- Admin.setQueuePaused @EmailPayload True
_ <- Admin.setQueuePaused @EmailPayload False

-- Pause one pool
_ <- Admin.setWorkerPaused (Worker.workerId emailConfig) True

-- Hold one job, or every claimable job under a parent
_ <- Arb.suspendJob @EmailPayload jobId
_ <- Arb.resumeJob @EmailPayload jobId
_ <- Arb.pauseChildren @PipelinePayload rootId
_ <- Arb.resumeChildren @PipelinePayload rootId
```

- A pause stops new claims. In-flight jobs finish.
- Each call returns the number of rows changed.
- `pauseChildren` skips in-flight and delayed jobs. `resumeChildren` leaves a
  finalizer suspended while its children are queued.
- With [`LISTEN/NOTIFY`](wakeups.md) a pause lands at once. Without it, at the
  next worker heartbeat.

The [REST API and admin UI](../rest-api.md) expose the same controls.
