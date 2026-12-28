# Liveness Probes

```yaml
# Fail the pod when no pool has touched its file in 5 minutes
livenessProbe:
  exec:
    command: ["sh", "-c", "find ${TMPDIR:-/tmp}/arbiter-worker-* -mmin -5 | grep -q ."]
  initialDelaySeconds: 30
  periodSeconds: 60
```

```haskell
-- Several pools in one process: give each a fixed path and probe each file. The glob above
-- passes while any one file is fresh.
emails {Worker.livenessFile = Just "/tmp/arbiter-emails"}
images {Worker.livenessFile = Just "/tmp/arbiter-images"}

config {Worker.livenessFile = Nothing}  -- no file
```

- Each worker heartbeat touches the file.
- Keep `grep -q .`. `find` alone exits 0 with no match.

```yaml
# With the REST API
readinessProbe:  # queries the database
  httpGet: {path: /arbiter/api/health, port: 8080}
livenessProbe:   # does not
  httpGet: {path: /arbiter/api/health/live, port: 8080}
```
