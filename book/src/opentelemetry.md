# OpenTelemetry

```haskell
import Arbiter.Otel qualified as Otel

-- Metrics, gauges, spans and logs over OTLP
main :: IO ()
main = Otel.withTelemetryFromEnv $ \tel ->
  Otel.runWorkerPoolsIn tel (ArbS.withSimpleDb (Proxy @AppRegistry) connStr "arbiter") workers

-- Your app already owns the providers
main :: IO ()
main = Otel.withExternalTelemetry providers $ \tel ->
  Otel.runWorkerPoolsIn tel (ArbS.withSimpleDb (Proxy @AppRegistry) connStr "arbiter") workers
  where
    providers =
      Otel.defaultExternalProviders
        { Otel.externalMeterProvider = Just appMeterProvider
        , Otel.externalLoggerProvider = Just appLoggerProvider
        , Otel.externalGaugeRefresh = 30 -- match the meter provider's export interval
        }

-- Your own env, its pool sized for the workers and the gauge loop
poolCfg <- Otel.poolConfigForWorkers workers
env <- ArbS.createSimpleEnvWithConfig (Proxy @AppRegistry) connStr "arbiter" poolCfg
ArbS.runSimpleDb env $
  Otel.withGauges tel logCfg (Worker.runWorkerPools (Otel.instrumentPools tel workers))
```

```bash
OTEL_EXPORTER_OTLP_ENDPOINT=http://collector:4318
OTEL_SERVICE_NAME=email-worker
OTEL_SDK_DISABLED=true            # all off
OTEL_METRIC_EXPORT_INTERVAL=60000 # export and gauge rescan, ms
OTEL_METRICS_EXPORTER=none        # metrics off
```

> [!IMPORTANT]
> The gauge loop takes one pool connection. Size a pool you open yourself with
> `Otel.poolConfigForWorkers`.

## Traces

- `publish <queue>` is a child of the span that enqueued the job.
- `process <queue>` links to each job's `publish` span, up to 128 per batch, across processes.
- A REST enqueue joins the request trace under `newOpenTelemetryWaiMiddleware`.

## Metrics

Every replica exports the same gauge reading. Combine replicas with `max`, not
`sum`:

```promql
# Backlog not draining
max by (messaging_destination_name) (arbiter_queue_oldest_ready_age_seconds)

# Ready work with no workers
(max by (messaging_destination_name) (arbiter_queue_depth{arbiter_job_status=~"ready|blocked"}) > 0)
  and on (messaging_destination_name) (sum by (messaging_destination_name) (arbiter_workers) == 0)
```

Names and attributes: [`Arbiter.Otel.MetricNames`](https://arbiterq.dev/arbiter-otel/Arbiter-Otel-MetricNames.html).
Alert rules: [`arbiter.yaml`](https://github.com/velveteer/arbiter/blob/main/arbiter-otel/deploy/observability/grafana/provisioning/alerting/arbiter.yaml).

```bash
arbiter-demo/run-local.sh   # demo at http://localhost:8000, Grafana at /dash
```
