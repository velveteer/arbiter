# Backend Integration

Pick the adapter for your database library. Arbiter joins its connections and transactions.

| Library | Adapter | Worker bracket | Handlers receive |
| --- | --- | --- | --- |
| postgresql-simple | [arbiter-simple](simple.md) | `ArbS.withSimpleDb` | a `Connection` |
| hasql | [arbiter-hasql](hasql.md) | `ArbH.withHasqlDb` | a `Hasql.Connection` |
| orville-postgresql | [arbiter-orville](orville.md) | `withOrvilleDb` | no connection, only the job. They run in your monad |
| anything else | [your own](custom.md) | | |

## Benchmarks

Jobs/sec with `arbiter-hasql`, prepared claims, PostgreSQL 18, GHC 9.14.1, Apple M5 Pro.
Single-job mode / batched mode (batch size 10). One pool is 10 workers and one dispatcher.

**Pre-loaded queue** (1M jobs, 4 pools):

| Queue | Single | Batched |
|-------|--------|---------|
| ungrouped | 16,129 | 63,372 |
| ungrouped, dormant | 16,150 | 49,888 (ready jobs ran out before the trial ended) |
| 50k groups | 10,169 | 48,108 |
| 50k groups, scheduled + backoff | 1,673 | 22,524 |
| 50k groups, dormant | 10,428 | 47,216 |

*scheduled + backoff*: a fifth of jobs scheduled seconds out, a fifth failing once into backoff. *dormant*: half the backlog parked 30 days out.

**Steady state** (10 producers inserting continuously, 4 pools):

| Queue | Single | Batched |
|-------|--------|---------|
| ungrouped | 14,429 | 17,658 |
| ungrouped, OpenTelemetry on | 14,382 | |
| 5k groups | 7,261 | 18,759 |
| 5k groups, scheduled + backoff | 3,607 | 14,004 |

**Group size and skew** (300k jobs, 4 pools):

| Groups | Single | Batched | Group triggers, µs/job |
|--------|--------|---------|------------------------|
| 1 job/group | 10,859 | 8,286 | 226 / 226 |
| 10 jobs/group | 12,342 | 56,478 | 214 / 26 |
| 100 jobs/group | 11,669 | 44,635 | 225 / 74 |
| 1,000 jobs/group | 10,143 | 54,013 | 354 / 42 |
| 10,000 jobs/group | 10,127 | 50,472 | 344 / 41 |
| 80/20 skew, 1k groups, 10 hot | 12,332 | 40,622 | 206 / 38 |

**Admission gating** (steady state, 10 producers, 256 keys):

| | no gate | rate limit | concurrency | both |
|---|---|---|---|---|
| ungrouped, single, 1 pool | 2,975 | 2,612 | 1,592 | 1,304 |
| ungrouped, single, 4 pools | 6,516 | 5,865 | 4,004 | 4,010 |
| ungrouped, batched, 1 pool | 12,772 | 9,545 | 6,647 | 5,612 |
| 5k groups, single, 1 pool | 1,470 | 1,296 | 1,392 | 1,231 |
| 5k groups, single, 4 pools | 2,859 | 2,834 | 3,042 | 2,624 |
| 5k groups, batched, 1 pool | 7,194 | 6,454 | 5,868 | 4,354 |
