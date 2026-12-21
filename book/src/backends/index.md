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
| ungrouped | 16,140 | 63,990 |
| ungrouped, dormant | 16,156 | 49,926 (ready jobs ran out before the trial ended) |
| 50k groups | 10,095 | 48,892 |
| 50k groups, scheduled + backoff | 1,685 | 22,831 |
| 50k groups, dormant | 10,518 | 48,068 |

*scheduled + backoff*: a fifth of jobs scheduled seconds out, a fifth failing once into backoff. *dormant*: half the backlog parked 30 days out.

**Steady state** (10 producers inserting continuously, 4 pools):

| Queue | Single | Batched |
|-------|--------|---------|
| ungrouped | 13,891 | 17,922 |
| ungrouped, OpenTelemetry on | 13,824 | |
| 5k groups | 7,178 | 18,981 |
| 5k groups, scheduled + backoff | 1,815 | 15,261 |

**Group size and skew** (300k jobs, 4 pools):

| Groups | Single | Batched | Group triggers, µs/job |
|--------|--------|---------|------------------------|
| 1 job/group | 10,980 | 8,146 | 247 / 219 |
| 10 jobs/group | 11,525 | 49,946 | 229 / 28 |
| 100 jobs/group | 11,357 | 44,560 | 226 / 74 |
| 1,000 jobs/group | 9,532 | 53,740 | 435 / 42 |
| 10,000 jobs/group | 10,174 | 50,789 | 343 / 40 |
| 80/20 skew, 1k groups, 10 hot | 12,047 | 40,899 | 210 / 38 |

**Admission gating** (steady state, 10 producers, 256 keys):

| | no gate | rate limit | concurrency | both |
|---|---|---|---|---|
| ungrouped, single, 1 pool | 3,506 | 2,967 | 1,559 | 1,312 |
| ungrouped, single, 4 pools | 6,313 | 6,126 | 4,416 | 3,912 |
| ungrouped, batched, 1 pool | 11,899 | 8,947 | 7,673 | 5,507 |
| 5k groups, single, 1 pool | 1,426 | 799 | 694 | 627 |
| 5k groups, single, 4 pools | 2,829 | 1,733 | 1,500 | 1,321 |
| 5k groups, batched, 1 pool | 7,206 | 4,527 | 3,613 | 3,233 |
