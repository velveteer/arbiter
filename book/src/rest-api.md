# REST API and Admin UI

```haskell
import Arbiter.Servant qualified as Servant
import Arbiter.Servant.UI qualified as ServantUI
import Network.Wai.Handler.Warp (run)

-- API at /api, dashboard at /
ArbS.withSimpleDb (Proxy @AppRegistry) connStr "arbiter" Arb.defaultPoolConfig $ \runDb -> do
  config <- Servant.createArbiterServer runDb
  run 8080 (ServantUI.arbiterAppWithAdmin @AppRegistry config)
  -- or the API alone: Servant.runArbiterAPI 8080 config
```

> [!IMPORTANT]
> The routes have no authentication. Put them behind middleware or an
> authenticating proxy.

Inside your own Servant app:

```haskell
-- Dashboard at /arbiter/, API at /arbiter/api/
type MyAPI =
  "api" :> MyBusinessRoutes
    :<|> "arbiter" :> (Servant.ArbiterAPI AppRegistry :<|> ServantUI.AdminUI)

server = myHandlers :<|> (Servant.arbiterServer config :<|> ServantUI.adminUIServer)
```

## Enqueue from Any Language

```bash
curl -X POST http://localhost:8080/api/queues/email_queue/jobs \
  -H 'Content-Type: application/json' \
  -d '{"payload": {"tag": "SendWelcome", "contents": ["alice@example.com", "Alice"]},
       "groupKey": "user-42",
       "priority": 0,
       "notVisibleUntil": "2027-01-15T09:00:00Z",
       "dedupKey": {"key": "welcome-alice", "strategy": "ignore"},
       "maxAttempts": 10,
       "archiveFor": 86400}'

# Many at once
curl -X POST http://localhost:8080/api/queues/email_queue/jobs/batch \
  -H 'Content-Type: application/json' -d '{"jobs": [...]}'
```

Only `payload` is required.

## OpenAPI

```haskell
import Arbiter.Servant.OpenApi (OpenApiAPI, openApiServer)

-- GET /openapi.json. OpenApiAPI goes before AdminUI, which matches every path.
type MyApp = Servant.ArbiterAPI AppRegistry :<|> OpenApiAPI :<|> ServantUI.AdminUI

run 8080 $
  serve (Proxy @MyApp)
    (Servant.arbiterServer config :<|> openApiServer @AppRegistry "1.0.0" :<|> ServantUI.adminUIServer)

-- Payloads and results need ToSchema
data EmailPayload = SendWelcome Text Text | SendReceipt Text Int
  deriving stock (Generic)
  deriving anyclass (ToJSON, FromJSON, ToSchema)
```

## Operate Jobs

```http
# Retry a dead-lettered job with a corrected payload. An empty body reruns the stored one.
POST /api/queues/email_queue/dlq/12/retry
Content-Type: application/json

{"payload": {"tag": "SendWelcome", "contents": ["alice@example.com", "Alice"]}}

# Push a job later
POST /api/queues/email_queue/jobs/41/reschedule
Content-Type: application/json

{"runAt": "2027-01-15T09:00:00Z"}
```

## Consume over HTTP

```http
# Lease up to 5 jobs for 60 seconds
POST /api/queues/image_queue/claim
{"maxJobs": 5, "leaseSeconds": 60}

# Finish one, with the claimSeq and claimedBy the claim returned
POST /api/queues/image_queue/jobs/41/ack
{"claimSeq": 7, "claimedBy": "0f5e...c31", "result": {"sharpness": 0.92, "sizeBytes": 48213}}

# Need more time
POST /api/queues/image_queue/jobs/41/extend
{"claimSeq": 7, "claimedBy": "0f5e...c31", "leaseSeconds": 120}

# Give it back without spending the attempt
POST /api/queues/image_queue/jobs/41/nack
{"claimSeq": 7, "claimedBy": "0f5e...c31"}
```

> [!IMPORTANT]
> The server does not renew an HTTP lease. Call `extend` before it expires or
> another consumer claims the job.

## Maintenance

With no worker pools running, run the [reaper pass](worker/maintenance.md)
from cron:

```bash
*/5 * * * * curl -fsS -X POST http://arbiter:8080/api/maintenance
# {"ops": {"sweep-stale-workers": 2, "purge-archives": 140}, "failed": []}
```

## Endpoints

Per queue, under `/api/queues/:queue/`:

| Method | Path | Does |
|--------|------|------|
| `GET` | `jobs` | List jobs. `payload` searches the payload |
| `POST` | `jobs` | Insert a job |
| `POST` | `jobs/batch` | Insert many |
| `GET` | `jobs/:id` | Get a job |
| `DELETE` | `jobs/:id` | Delete a job and its descendants |
| `POST` | `jobs/:id/force-cancel` | Delete and interrupt the running handler |
| `POST` | `jobs/:id/promote` | Make a delayed job visible now |
| `POST` | `jobs/:id/reschedule` | Set when it becomes visible |
| `POST` | `jobs/:id/move-to-dlq` | Dead-letter it |
| `POST` | `claim` | Lease visible jobs |
| `POST` | `jobs/:id/ack` | Complete a leased job |
| `POST` | `jobs/:id/nack` | Give a leased job back |
| `POST` | `jobs/:id/extend` | Extend a lease |
| `POST` | `jobs/:id/suspend` | Suspend |
| `POST` | `jobs/:id/resume` | Resume |
| `POST` | `jobs/:id/pause-children` | Suspend its descendants |
| `POST` | `jobs/:id/resume-children` | Resume its descendants |
| `GET` | `dlq` | List DLQ. `payload` and `error` search |
| `POST` | `dlq/:id/retry` | Retry, optionally with a new payload |
| `DELETE` | `dlq/:id` | Delete an entry |
| `POST` | `dlq/batch-delete` | Delete many |
| `POST` | `dlq/batch-retry` | Retry many |
| `POST` | `dlq/retry-matching` | Retry what the `dlq` filters match |
| `GET` | `archive` | List archived jobs |
| `POST` | `archive/:id/reenqueue` | Enqueue again, optionally with a new payload |
| `DELETE` | `archive/:id` | Delete an entry |
| `POST` | `archive/batch-delete` | Delete many |
| `GET` | `stats` | Queue statistics |
| `GET` | `kinds` | Declared kind labels |
| `GET` | `groups` | Open groups, largest first |
| `GET` | `details` | Pause state and DLQ retention |
| `POST` | `pause` | Pause the queue |
| `POST` | `resume` | Resume the queue |
| `PUT` | `dlq-retention` | Set DLQ retention. `{"retentionSeconds": null}` keeps entries |

Global, under `/api/`:

| Method | Path | Does |
|--------|------|------|
| `GET` | `queues` | Registered queues |
| `GET` | `queues/stats` | Statistics for every queue |
| `GET` | `events/stream` | SSE. Needs `enableEventStreaming` in the [migration config](quick-start.md#migrations) |
| `GET` | `cron/schedules` | Cron schedules |
| `PATCH` | `cron/schedules/:name` | Override expression, overlap, time zone or enabled |
| `POST` | `cron/schedules/:name/run` | Run once now |
| `GET` | `workers` | Registered workers |
| `POST` | `workers/:id/pause` | Pause a worker |
| `POST` | `workers/:id/resume` | Resume a worker |
| `GET` | `rate-limits` | Policies with bucket stats |
| `GET` | `rate-limits/:prefix/buckets` | Per-key buckets |
| `PATCH` | `rate-limits/:prefix` | Set or clear an override |
| `POST` | `rate-limits/:prefix/reset` | Reset buckets |
| `POST` | `rate-limits/:prefix/buckets/:key/tokens` | Add tokens to a bucket |
| `POST` | `rate-limits/prune` | Delete idle full buckets |
| `GET` | `concurrency` | Policies with in-flight stats |
| `GET` | `concurrency/:prefix/keys` | Per-key in-flight counts |
| `PATCH` | `concurrency/:prefix` | Set or clear an override limit |
| `POST` | `concurrency/reconcile` | Repair in-flight counts |
| `POST` | `concurrency/prune` | Delete drained keys |
| `POST` | `maintenance` | Run one maintenance pass |
| `GET` | `health` | Readiness. 503 when the database is down |
| `GET` | `health/live` | Liveness. No database query |
