# OpenTelemetry

Spans and W3C trace-context propagation are built in. `arbiter-otel` adds
metrics, gauges, and OTel log records over OTLP:

```haskell
import Arbiter.Otel qualified as Otel

main :: IO ()
main = Otel.withTelemetryFromEnv $ \tel ->
  Otel.runWorkerPoolsIn tel (ArbS.withSimpleDb (Proxy @AppRegistry) connStr "arbiter") (emailCfg, imageCfg)
```

`Otel.runWorkerPoolsIn`, `Otel.runWorkerPools` and `Otel.runSelectedWorkerPools`
take the handle first and otherwise match the `Arbiter.Worker` functions. Each
instruments the pools and runs the gauges. The gauges take one pool connection,
which `Otel.runWorkerPoolsIn` adds to the pool it opens. Size a pool you open
yourself one above `poolConfigForWorkers`. Install the handle once per process.

Standard `OTEL_*` variables configure the SDK. `OTEL_SDK_DISABLED=true` turns
it off. Logs go to OTel and to the configured log destination, with the job
trace, id, queue, and attempt.

With providers the application already built, swap the first line:

```haskell
let providers =
      Otel.defaultExternalProviders
        { Otel.externalMeterProvider = Just appMeterProvider
        , Otel.externalGaugeRefresh = 30 -- the meter provider's export interval
        }
main = Otel.withExternalTelemetry providers $ \tel -> do
```

For another pool runner, use `instrumentPools` and `withGauges`.

## Traces

| Span | Opened by | Links to |
| --- | --- | --- |
| `publish <queue>` | an insert | the caller's span |
| `process <queue>` | a claim | the job's `publish` span, across processes |

A REST enqueue joins the request trace under `newOpenTelemetryWaiMiddleware`.
Both spans carry the [payload kind](features/kinds.md) as `arbiter.job.kind`.
Manual span helpers: [`Arbiter.Core.Trace`](https://arbiterq.dev/arbiter-core/Arbiter-Core-Trace.html).

## Metrics

Job activity, queue depth, admission, reaper activity, and Arbiter table
health (tuples, size, vacuum age, xid age). Use postgres_exporter or the
Collector's `postgresql` receiver for the rest of the database. Instruments:
[`Arbiter.Otel.MetricNames`](https://arbiterq.dev/arbiter-otel/Arbiter-Otel-MetricNames.html).

Metrics leave over OTLP. Scrape a collector. `OTEL_METRICS_EXPORTER=prometheus`
turns metrics off. Queue and table gauges rescan once per
`OTEL_METRIC_EXPORT_INTERVAL` (default 60s). One replica scans and every
replica exports the reading.

| Aggregate across replicas with | Metrics |
| --- | --- |
| `max` | queue, worker, admission and table gauges, `arbiter.gauges.age` |
| `min` | `arbiter.pg.database.reachable` |
| `sum` | job, admission and maintenance counters, handler duration |

Queue is `messaging_destination_name`, table is `db_collection_name`:

```promql
# Backlog not draining
max by (messaging_destination_name) (arbiter_queue_oldest_ready_age_seconds)

# Ready work with no workers. sum adds the active and paused series.
(max by (messaging_destination_name) (arbiter_queue_depth{arbiter_job_status=~"ready|blocked"}) > 0)
  and on (messaging_destination_name) (sum by (messaging_destination_name) (arbiter_workers) == 0)
```

Every shipped rule, with thresholds:
[`arbiter-otel/deploy/observability/grafana/provisioning/alerting/arbiter.yaml`](https://github.com/velveteer/arbiter/blob/main/arbiter-otel/deploy/observability/grafana/provisioning/alerting/arbiter.yaml).

## Local Stack

```bash
arbiter-demo/run-local.sh   # demo at http://localhost:8000, Grafana at /dash
```

Same stack as the [live demo](https://demo.arbiterq.dev/), with a second
dashboard from postgres_exporter.
