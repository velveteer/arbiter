# OpenTelemetry

Spans and W3C trace-context propagation are built in. `arbiter-otel` adds
metrics, gauges, and OTel log records over OTLP:

```haskell
import Arbiter.Otel qualified as Otel

main :: IO ()
main = do
  let workers = [namedWorkerPool emailCfg, namedWorkerPool imageCfg]
  poolCfg <- poolConfigForWorkers workers
  env <- createSimpleEnvWithConfig (Proxy @AppRegistry) connStr "arbiter" poolCfg

  runSimpleDb env $ Otel.runWorkerPools workers
```

`Otel.runWorkerPools` replaces `runWorkerPools` with the same arguments. It
installs the SDK, instruments the pools, and starts the gauges. Call it once
per process.

Standard `OTEL_*` variables configure the SDK. `OTEL_SDK_DISABLED=true` turns
it off. Logs go to OTel and to the configured log destination, with the job
trace, id, queue, and attempt.

To own the telemetry handle, open it with a bracket such as `withTelemetry`,
or with `withExternalTelemetry` for providers your application owns.
`withTelemetryFromEnv` honors `OTEL_SDK_DISABLED`. Its
`ExternalProviders` names the meter and logger providers and the gauge refresh
interval, which should match the meter provider's export interval.
Pass the handle and the gauge loop's base log config to `runWorkerPoolsWith`.
For another pool runner, apply `instrumentPools` to the pools and wrap the
runner in `withGauges`.

## Traces

An enqueue opens a `publish <queue>` producer span and stores its trace
context on the job. A claim starts a `process <queue>` consumer span linked to
it, across processes and for jobs a handler enqueues.
A REST API enqueue joins the request trace under `newOpenTelemetryWaiMiddleware`
(`hs-opentelemetry-instrumentation-wai`).

Both spans carry the [payload kind](features/kinds.md) as `arbiter.job.kind`.

`Arbiter.Core.Trace` annotates the active span, opens a producer span, and runs
an action under a job's stored trace context.

## Metrics

`arbiter-otel` reports job activity, queue depth, admission policies, reaper
activity, and Arbiter table health: dead and live tuples, size, vacuum age, and
transaction-id age. The rest of the database is left to a database exporter,
such as
[postgres_exporter](https://github.com/prometheus-community/postgres_exporter)
or the OpenTelemetry Collector's `postgresql` receiver.
[`Arbiter.Otel.MetricNames`](https://arbiterq.dev/arbiter-otel/Arbiter-Otel-MetricNames.html)
lists each instrument with its type, unit, and attributes.

The queue attribute is `messaging.destination.name` and the table attribute is
`db.collection.name`, per the semantic conventions. Others are under `arbiter.`.

Admission metrics are keyed by `arbiter.policy.prefix`. The admitted counter
and the keys and limit gauges also carry `arbiter.policy.kind`, `rate_limit` or
`concurrency`. The in-flight and busiest-key gauges carry
`arbiter.policy.prefix` only. The tokens gauge adds `arbiter.statistic`, `min`
or `avg`.

`arbiter.job.kind` on `arbiter.queue.depth_by_kind`, the job counters, and
handler duration is one of the payload's `kindsFor` labels, or absent.

Prometheus renders the dots as underscores: `messaging_destination_name`.

One replica scans per interval and the rest export that reading.

| Aggregate across replicas with | Metrics |
| --- | --- |
| `max` | queue, worker, admission and table gauges, `arbiter.gauges.age` |
| `min` | `arbiter.pg.database.reachable` |
| `sum` | job, admission and maintenance counters, handler duration |

Queue and table gauges scan once per `OTEL_METRIC_EXPORT_INTERVAL`
(default 60s), or once per the `externalGaugeRefresh` passed to
`withExternalTelemetry`.

## Prometheus

Metrics leave over OTLP. Scrape an OTel collector.
`OTEL_METRICS_EXPORTER=prometheus` turns metrics off.

## Local Stack

`arbiter-demo/run-local.sh` runs the demo against Grafana's
[LGTM stack](https://github.com/grafana/docker-otel-lgtm) at
http://localhost:8000, dashboard at /dash. The
[live demo](https://demo.arbiterq.dev/) runs the same stack. The dashboard and
alert rules expect metrics over OTLP through a collector. The stack also runs
postgres_exporter, scraped by the bundled collector, for a second dashboard on
the database.
