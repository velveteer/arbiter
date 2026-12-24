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
| ungrouped | 22,559 | 79,608 |
| ungrouped, dormant | 22,304 | 79,319 |
| 50k groups | 15,366 | 69,105 |
| 50k groups, scheduled + backoff | 2,791 | 36,217 |
| 50k groups, dormant | 15,751 | 66,534 |

*scheduled + backoff*: a fifth of jobs scheduled seconds out, a fifth failing once into backoff. *dormant*: 1M more jobs parked 30 days out.

**Steady state** (10 producers keep 50k jobs waiting, 4 pools):

| Queue | Single | Batched |
|-------|--------|---------|
| ungrouped | 20,968 | 67,220 |
| ungrouped, OpenTelemetry on | 20,004 | |
| 5k groups | 11,939 | 54,891 |
| 5k groups, scheduled + backoff | 7,858 | 19,123 |

**Group size and skew** (1M jobs, 4 pools):

| Groups | Single | Batched | Group triggers, µs/job |
|--------|--------|---------|------------------------|
| 1 job/group | 14,865 | 9,920 | 182 / 179 |
| 10 jobs/group | 15,546 | 65,558 | 172 / 17 |
| 100 jobs/group | 15,718 | 72,685 | 165 / 16 |
| 1,000 jobs/group | 16,528 | 70,451 | 156 / 33 |
| 10,000 jobs/group | 14,333 | 72,678 | 360 / 24 |
| 80/20 skew, 1k groups, 10 hot | 17,091 | 66,091 | 143 / 34 |

**Admission gating** (steady state, 10 producers keep 50k jobs waiting, 256 keys, average of two runs):

| | no gate | rate limit | concurrency | both |
|---|---|---|---|---|
| ungrouped, single, 1 pool | 12,662 | 9,612 | 7,573 | 6,303 |
| ungrouped, single, 4 pools | 20,772 | 18,158 | 15,012 | 14,275 |
| ungrouped, batched, 1 pool | 38,645 | 24,579 | 21,455 | 15,211 |
| 5k groups, single, 1 pool | 6,117 | 5,219 | 4,535 | 4,387 |
| 5k groups, single, 4 pools | 11,638 | 10,602 | 9,764 | 9,709 |
| 5k groups, batched, 1 pool | 25,141 | 16,826 | 14,768 | 11,039 |
