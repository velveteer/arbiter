# Liveness Probes

```yaml
# Fail the pod when no pool has touched its file in 5 minutes
livenessProbe:
  exec:
    command: ["sh", "-c", "find ${TMPDIR:-/tmp}/arbiter-worker-* -mmin -5 | grep -q ."]
  initialDelaySeconds: 30
  periodSeconds: 60
```

- Each worker heartbeat touches `livenessFile`. The default is
  `arbiter-worker-<uuid>` in the system temp directory. `Nothing` writes none.
- Keep `grep -q .`. `find` alone exits 0 with no match.
- A glob passes while any one file is fresh. With several pools in one process,
  set each pool's `livenessFile` to a fixed path and probe each.

For HTTP probes, the [REST API](../rest-api.md) serves `GET health` (readiness,
queries the database) and `GET health/live` (liveness, does not).
