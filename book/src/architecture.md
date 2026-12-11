# Architecture

Every worker pool claims jobs from PostgreSQL. There is no broker and no leader.

Delivery is at least once. A handler can run more than once for one job. Side
effects outside its transaction must tolerate a repeat.

<svg class="arb-diagram" viewBox="0 0 760 300" role="img" aria-label="A job moves from queued to in flight. From there it is acked, retried back to queued, or dead-lettered."><defs><marker id="arb-arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M 0 0 L 10 5 L 0 10 z" fill="currentColor"/></marker></defs><g class="arb-node"><rect x="20" y="120" width="160" height="56" rx="8"/><text x="100" y="144">Queued</text><text x="100" y="162" class="arb-sub">visible now or later</text></g><g class="arb-node arb-active"><rect x="290" y="120" width="180" height="56" rx="8"/><text x="380" y="144">In flight</text><text x="380" y="162" class="arb-sub">hidden, heartbeating</text></g><g class="arb-node"><rect x="580" y="120" width="160" height="56" rx="8"/><text x="660" y="144">Acked</text><text x="660" y="162" class="arb-sub">archived if enabled</text></g><g class="arb-node"><rect x="290" y="16" width="180" height="48" rx="8"/><text x="380" y="45">Retry, after backoff</text></g><g class="arb-node arb-terminal"><rect x="290" y="232" width="180" height="48" rx="8"/><text x="380" y="261">Dead-letter queue</text></g><g class="arb-edge"><path d="M 180 148 L 282 148" marker-end="url(#arb-arrow)"/><text x="231" y="139">claim</text><path d="M 470 148 L 572 148" marker-end="url(#arb-arrow)"/><text x="521" y="139">success</text><path d="M 380 120 L 380 72" marker-end="url(#arb-arrow)"/><text x="392" y="100" text-anchor="start">retryable</text><path d="M 290 40 L 100 40 L 100 112" marker-end="url(#arb-arrow)"/><path d="M 380 176 L 380 224" marker-end="url(#arb-arrow)"/><text x="398" y="199" text-anchor="start">attempts spent, or permanent</text><path d="M 290 256 L 60 256 L 60 184" marker-end="url(#arb-arrow)" stroke-dasharray="4 4"/><text x="175" y="273">retry from the DLQ</text><path d="M 300 176 C 250 212, 200 212, 155 182" marker-end="url(#arb-arrow)"/><text x="228" y="216">lease expired, or nack</text></g></svg>

## Lifecycle

Under `transactionalWorkerConfig`:

1. **Claim.** The dispatcher claims visible jobs in per-group order, spends an
   attempt on each, and hides each for its lease.
2. **Admission.** In the same statement, a job with an empty rate-limit bucket
   is parked until it refills, and a job whose concurrency key is at its limit
   is skipped. Limits hold across every pool, process and
   [REST](rest-api.md) client.
3. **Run.** The handler runs in a transaction. Its writes, its result and the
   ack commit together. A heartbeat extends the lease.

| Outcome | Job |
| --- | --- |
| The handler returns | acked |
| It throws, attempts left | rolled back, retried after backoff |
| It throws permanently, or on its last attempt | rolled back, moved to the DLQ |
| It nacks | attempt refunded, visible after the lease or the delay |
| Another worker reclaimed it after its lease expired | the heartbeat or ack throws and the worker drops it |

`manualWorkerConfig` and `batchedWorkerConfig` run no transaction. The handler
settles each job through callbacks.

## Group Ordering

A group key runs one job or batch at a time. Different groups, and jobs with no
group key, run concurrently. Within a group, jobs run in insertion order within
priority, and a retrying job stays first.

| A job in the group is | Later jobs in the group |
| --- | --- |
| in flight | wait |
| in backoff after a failure | wait |
| parked by `throwRetryableAfter` | wait |
| parked by a rate limit | wait |
| nacked with a delay after an earlier failure | wait |
| nacked with a delay on its first attempt | run |
| scheduled for later at insert | run |
