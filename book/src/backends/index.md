# Backend Integration

Pick the adapter for your database library. Arbiter joins its connections and transactions.

| Library | Adapter | Worker bracket | SQL in a handler |
| --- | --- | --- | --- |
| postgresql-simple | [arbiter-simple](simple.md) | `ArbS.withSimpleDb` | `ArbS.withConn` gives a `Connection` |
| hasql | [arbiter-hasql](hasql.md) | `ArbH.withHasqlDb` | `ArbH.withConn` gives a `Hasql.Connection` |
| orville-postgresql | [arbiter-orville](orville.md) | `withOrvilleDb` | Orville calls in your monad |
| anything else | [your own](custom.md) | | |

## Benchmarks

Jobs/sec with `arbiter-hasql`, prepared claims, PostgreSQL 18, GHC 9.14.1, Apple M5 Pro.
Single-job mode / batched mode (batch size 10). One pool is 10 workers and one dispatcher.

**Pre-loaded queue** (1M jobs, 4 pools):

| Queue | Single | Batched |
|-------|--------|---------|
| ungrouped | 24,905 | 85,743 |
| ungrouped, dormant | 24,715 | 84,609 |
| 50k groups | 14,609 | 66,664 |
| 50k groups, scheduled + backoff | 2,854 | 34,097 |
| 50k groups, dormant | 14,736 | 64,562 |

*scheduled + backoff*: a fifth of jobs scheduled seconds out, a fifth failing once into backoff. *dormant*: 1M more jobs parked 30 days out.

**Steady state** (10 producers keep 50k jobs waiting, 4 pools):

| Queue | Single | Batched |
|-------|--------|---------|
| ungrouped | 23,426 | 75,083 |
| ungrouped, OpenTelemetry on | 22,163 | |
| 5k groups | 12,061 | 56,259 |
| 5k groups, scheduled + backoff | 8,225 | 18,994 |

**Group size and skew** (1M jobs, 4 pools):

| Groups | Single | Batched | Group triggers, µs/job |
|--------|--------|---------|------------------------|
| 1 job/group | 15,109 | 10,315 | 186 / 180 |
| 10 jobs/group | 15,729 | 65,029 | 171 / 17 |
| 100 jobs/group | 16,068 | 73,226 | 165 / 16 |
| 1,000 jobs/group | 16,699 | 70,372 | 161 / 31 |
| 10,000 jobs/group | 14,045 | 70,456 | 345 / 26 |
| 80/20 skew, 1k groups, 10 hot | 16,491 | 64,641 | 138 / 35 |

**Admission gating** (steady state, 10 producers keep 50k jobs waiting, 256 keys, average of two runs):

| | no gate | rate limit | concurrency | both |
|---|---|---|---|---|
| ungrouped, single, 1 pool | 13,413 | 9,839 | 8,955 | 7,501 |
| ungrouped, single, 4 pools | 23,260 | 19,830 | 16,988 | 15,050 |
| ungrouped, batched, 1 pool | 40,039 | 24,908 | 21,659 | 15,476 |
| 5k groups, single, 1 pool | 5,709 | 4,879 | 4,844 | 4,443 |
| 5k groups, single, 4 pools | 10,698 | 9,591 | 9,277 | 9,154 |
| 5k groups, batched, 1 pool | 24,476 | 16,809 | 14,610 | 10,988 |
