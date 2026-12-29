# Pausing Work

```haskell
import Arbiter.Core.Admin qualified as Admin

-- Hold the email queue during a vendor outage
_ <- Admin.setQueuePaused EmailPayload True
_ <- Admin.setQueuePaused EmailPayload False

-- Pause one worker
_ <- Admin.setWorkerPaused (Worker.workerId emailConfig) True

-- Find one user's jobs and hold them
jobs <- Admin.listJobsFiltered EmailPayload [Admin.FilterGroupKey "user-42"] 50 0  -- limit, offset
for_ jobs $ \job -> Arb.suspendJob (Arb.primaryKey job)
for_ jobs $ \job -> Arb.resumeJob (Arb.primaryKey job)

-- Hold every claimable job under a parent
_ <- Arb.pauseChildren (Arb.primaryKey parent)
_ <- Arb.resumeChildren (Arb.primaryKey parent)
```

- A pause stops new claims. In-flight jobs finish.
- Each call returns the number of rows changed.
- `pauseChildren` skips in-flight and delayed jobs. `resumeChildren` leaves a
  parent suspended while its children are queued.
- A paused worker that loses its database connection is still paused when it
  reconnects. A restarted process gets a new worker id and is not paused. Pause the
  queue for a pause that lasts.
- With [`LISTEN/NOTIFY`](wakeups.md) a pause lands at once. Without it, at the
  next worker heartbeat.

## Cancelling and Rescheduling

```haskell
-- The job comes from insertJob, a handler or an Admin list
let jobId = Arb.primaryKey job

_ <- Arb.cancelJob jobId         -- delete one job, 0 when it has children
_ <- Arb.cancelJobCascade jobId  -- delete a job and its descendants
_ <- Arb.forceCancelJob jobId    -- the same, and stop running handlers now
_ <- Arb.forceCancelGroup EmailPayload "user-42"

_ <- Arb.promoteJob jobId        -- run a delayed job now
_ <- Arb.rescheduleJob jobId runAt

-- From a plain number. Nothing checks that it is from this queue.
let jobId = Arb.JobId 42 :: Arb.JobId EmailPayload
```

- After `cancelJob` or `cancelJobCascade`, a running handler stops after its next lease renewal.
- `promoteJob` and `rescheduleJob` return 0 for a running job.

The [REST API and admin UI](../rest-api.md) expose the same controls.
