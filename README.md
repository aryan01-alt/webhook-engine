# Webhook Delivery Engine

[![CI](https://github.com/aryan01-alt/webhook-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/aryan01-alt/webhook-engine/actions/workflows/ci.yml)
[![Architecture diagram](https://gitdiagram.com/diagram-badge.svg)](https://gitdiagram.com/aryan01-alt/webhook-engine?utm_source=readme&utm_medium=badge)

A fault-tolerant, **at-least-once** webhook delivery engine. Clients send events to one API; the engine reliably delivers them, signed, to many customer endpoints, with retries, a dead-letter queue, replay, per-endpoint isolation and horizontal worker scaling.

**Stack:** Node.js 20+, TypeScript, Fastify, PostgreSQL 16, Redis 7, BullMQ, Docker Compose, GitHub Actions, k6, Vitest.

## Highlights

- Idempotent ingestion (`Idempotency-Key`), so retried client requests never fan out twice
- Stripe-style HMAC-SHA256 signatures with replay protection
- Exponential backoff with jitter, `Retry-After` support, retryable vs. permanent failure classification
- Dead-letter queue, single retry and bulk replay APIs
- Per-endpoint concurrency limit (Redis Lua semaphore) and per-endpoint circuit breaker
- Per-API-key ingress rate limiting (Redis-backed, `429` + `Retry-After`, fails open if Redis is down)
- SSRF guard, AES-256-GCM encrypted signing secrets, disabled redirects, request timeouts
- Crash-safe: Postgres is the source of truth and a sweeper heals lost queue jobs
- Prometheus metrics, health/readiness probes, graceful shutdown
- Live demo stack: provisioned Grafana dashboard plus a built-in delivery inspector UI (`/inspector`)
- Chaos-tested (worker kills, Redis flush, receiver outages) with zero lost events

---

## Architecture

```mermaid
flowchart LR
  C[Client] -->|POST /v1/events| API[Fastify API]
  API -->|1. event + deliveries, one tx| PG[(PostgreSQL)]
  API -->|2. enqueue after commit| R[(Redis / BullMQ)]
  R --> W[Workers x N]
  W -->|HMAC-signed POST| EP[Customer endpoint]
  W -->|attempts + status| PG
  W -->|retries exhausted| DLQ[(Dead-letter queue)]
  W -.->|sweeper re-enqueues stale pending| R
  API -.->|/metrics| PROM[Prometheus]
  W -.->|/metrics| PROM
```

Each worker also takes a per-endpoint concurrency slot (a Redis Lua semaphore) before sending, and runs the SSRF check on the target URL. Both are described in the lifecycle below.

### Request and delivery lifecycle

1. **Ingestion (`POST /v1/events`).** The client sends `Authorization: Bearer <api_key>`, an `Idempotency-Key`, and `{ type, payload }`. The API hashes the key (SHA-256) to find the tenant, then runs one Postgres transaction:
   - Requests over `RATE_LIMIT_PER_SEC` for that API key are rejected with `429` and `Retry-After` before any database work happens.
   - Insert into `events` with `ON CONFLICT (tenant_id, idempotency_key) DO NOTHING`.
   - On a duplicate key, return `200` with `duplicate: true, deliveries: 0` and do **not** fan out again.
   - On a new event, insert one `deliveries` row (`pending`) for every active endpoint subscribed to the type (or `*`).
2. **Post-commit enqueue.** After commit, the API enqueues each `deliveryId` into BullMQ with `jobId = deliveryId`. If Redis is down at that moment, the commit still stands and the worker **sweeper** re-enqueues stale `pending` deliveries later. The `jobId` makes duplicate enqueues collapse into one job.
3. **Concurrency gate and delivery.** A worker picks up a job. If the endpoint has been disabled since the job was queued (circuit breaker tripped, or endpoint deleted), nothing is sent: the delivery goes straight to `dead` with `last_error = 'endpoint disabled'`, burns no attempt, and can be replayed after the endpoint is re-enabled. Otherwise the worker acquires a slot with an atomic Lua script on `ep:inflight:<endpoint_id>` (cap `MAX_ENDPOINT_CONCURRENCY`, default 5, with a safety TTL). If the endpoint is at its cap, the worker calls `job.moveToDelayed(...)` and throws `DelayedError`, which frees the worker slot immediately instead of sleeping. With a slot held, the worker decrypts the endpoint secret, runs the SSRF check, signs `<timestamp>.<raw body>`, POSTs, and records a row in `delivery_attempts`. A `finally` block releases the slot.
4. **Outcomes.**
   - **2xx:** mark `delivered`, set `delivered_at`, reset `consecutive_failures`.
   - **Retryable failure** (5xx, 408, 429, network error): increment `consecutive_failures` (the endpoint auto-disables at `BREAKER_THRESHOLD`) and let BullMQ retry with jittered exponential backoff, honoring `Retry-After`.
   - **Permanent 4xx or retries exhausted:** mark `dead`, store `last_error`, push to `deliveries-dlq`. Recover with `POST /v1/deliveries/:id/retry` or `POST /v1/deliveries/replay`.

### Components

| Component | Role |
| --- | --- |
| **Fastify API** (`src/api/server.ts`) | Auth, Zod validation, 256 KB body limit, ingestion, endpoint CRUD, DLQ inspection and replay |
| **PostgreSQL** (`migrations/`) | Source of truth: tenants, endpoints, events, deliveries, attempt history, circuit-breaker counters |
| **Redis + BullMQ** (`src/queue.ts`) | Job queue, delayed jobs, stall detection, DLQ, and the per-endpoint semaphore |
| **Worker** (`src/worker/worker.ts`) | Delivery, retries, circuit breaker, sweeper, metrics server, graceful shutdown |
| **undici** | HTTP client with explicit header/body timeouts and redirects disabled |
| **prom-client** (`src/metrics.ts`) | Counters, gauges and histograms for ingestion, delivery outcomes, latency, queue depth, DLQ size |
| **Docker Compose** | Postgres, Redis, one-shot `migrate`, API, scaled workers, mock receiver, optional Prometheus/Grafana |

### Module map

The diagram above shows runtime data flow. This table shows how the source files depend on each other. For an interactive, clickable version of the full dependency graph, see the [generated architecture diagram](https://gitdiagram.com/aryan01-alt/webhook-engine?utm_source=readme&utm_medium=badge).

| Module | Responsibility | Depends on |
| --- | --- | --- |
| `src/api/server.ts` | Fastify routes: auth, ingestion, endpoint CRUD, DLQ retry/replay, `/health` `/ready` `/metrics` | `db`, `queue`, `crypto`, `ssrf`, `metrics`, `config` |
| `src/worker/worker.ts` | Delivery processor, retry/backoff wiring, circuit breaker, per-endpoint semaphore, sweeper, worker metrics server | `queue`, `db`, `crypto`, `signing`, `ssrf`, `backoff`, `metrics`, `config` |
| `src/db.ts` | Postgres pool and `tx()` transaction helper | `config` |
| `src/queue.ts` | BullMQ `deliveries` queue, `deliveries-dlq`, enqueue and requeue helpers | `config` |
| `src/crypto.ts` | AES-256-GCM secret encryption, API key hashing, token generation | `config` |
| `src/signing.ts` | HMAC-SHA256 `sign` and constant-time `verify` | none (pure) |
| `src/ssrf.ts` | Blocks private, loopback, link-local and IPv4-mapped IPv6 targets | `config` |
| `src/backoff.ts` | Jittered exponential backoff, `Retry-After` parsing, retryable-status classification | none (pure) |
| `src/metrics.ts` | Prometheus registry, counters, histogram, queue and DLQ gauges | `queue` |
| `src/migrate.ts` | Applies `migrations/*.sql` once each, in order | `db` |
| `public/inspector.html` | Single-file inspector UI served at `/inspector` (delivery list, attempt timeline, retry/replay, test-event sender) | none (talks to `/v1`) |
| `src/seed-demo.ts`, `src/demo-traffic.ts` | Demo tenant with healthy, always-500 and always-410 endpoints, and a steady traffic generator | `db`, `crypto` |
| `src/config.ts` | Environment configuration and production safety checks | none |

`signing.ts` and `backoff.ts` have no dependencies on purpose, so they are trivial to unit test.

---

## Quick start

```bash
docker compose up --build -d
docker compose run --rm api node dist/seed.js http://mock-receiver:4000/hook
```

Save the printed `api_key` (and `signing_secret` if you want to verify signatures):

```bash
export API_KEY="<api_key from seed output>"        # bash / zsh
# PowerShell: $API_KEY = "<api_key from seed output>"
```

Send an event, then send it again to see idempotency:

```bash
curl -i -X POST http://localhost:3000/v1/events \
  -H "Authorization: Bearer $API_KEY" \
  -H "Idempotency-Key: order-1001" \
  -H "Content-Type: application/json" \
  -d '{"type":"order.created","payload":{"id":1001}}'
# 1st call: 202 Accepted     2nd call: 200 OK with "duplicate": true, "deliveries": 0
```

Scale workers:

```bash
docker compose up -d --scale worker=5
```

Develop on the host with only Postgres and Redis in Docker:

```bash
docker compose up -d postgres redis
npm ci && npm run typecheck && npm run migrate && npm run seed
npm run dev:api                 # terminal 1
npm run dev:worker              # terminal 2
npm run dev:mock                # terminal 3
```

---

## Observability and inspector demo

One command starts the whole system plus Prometheus, Grafana and the inspector, so a visitor can see **per-delivery state** (inspector) next to **aggregate metrics** (Grafana).

```bash
# 1. Start everything. Demo-friendly retries: 4 attempts, 2 s base backoff, a flaky healthy endpoint.
MAX_ATTEMPTS=4 BACKOFF_BASE_MS=2000 FAIL_RATE=0.2 docker compose --profile obs up --build -d

# 2. Create a demo tenant with three endpoints (prints the API key)
docker compose run --rm api node dist/seed-demo.js http://mock-receiver:4000

# 3. Generate steady traffic for 5 minutes (about 5 events/s)
docker compose run --rm -e API_KEY=<api_key> -e BASE_URL=http://api:3000 -e RATE=5 -e DURATION=300 api node dist/demo-traffic.js
```

| URL | What it is |
| --- | --- |
| <http://localhost:3000>/inspector | Delivery inspector. Paste the API key from step 2 |
| <http://localhost:3001> | Grafana, opens the **Webhook Delivery Engine** dashboard (anonymous viewer) |
| <http://localhost:9090> | Prometheus |

The demo tenant has three endpoints, all served by the mock receiver, so every state shows up:

| Endpoint | Subscribes to | Behaviour | What you see |
| --- | --- | --- | --- |
| `/hook` | all events | healthy (flaky if `FAIL_RATE` > 0) | `delivered`, with some retries |
| `/fail` | `demo.fail` | always HTTP 500 | attempts with growing delays, then `dead` + DLQ |
| `/gone` | `demo.gone` | always HTTP 410 | permanent failure: `dead` after the first attempt |

An event of type `demo.fail` fans out to **two** deliveries (`/hook` succeeds, `/fail` dies), which makes fan-out and per-endpoint isolation visible.

**Inspector.** Delivery list with status filters and 3 s auto-refresh; click a row for its attempt timeline (HTTP status, latency, error, response snippet); retry one dead delivery or replay all dead deliveries for its endpoint; send test events with fresh idempotency keys. Everything from customer servers (response snippets, errors) is rendered as plain text, never HTML, and the page is served with a strict Content-Security-Policy.

**Grafana dashboard** (provisioned from `ops/grafana/`, no manual setup):

| Panel | Metric / query |
| --- | --- |
| Events ingested /s, new vs duplicate | `rate(events_ingested_total[1m])` by `duplicate` |
| Delivery attempts by outcome /s | `rate(deliveries_total[1m])` by `outcome` |
| Attempt success rate | delivered / all HTTP attempts, 5 m |
| Delivery latency p50 / p95 / p99 | `histogram_quantile` over `delivery_latency_seconds_bucket` |
| Queue depth by state | `max by (state) (queue_jobs)` |
| Dead-letter queue size | `max(dlq_size)` |
| Workers up, CPU, memory | `up{job="worker"}`, `process_cpu_seconds_total`, `process_resident_memory_bytes` |

`queue_jobs` and `dlq_size` are Redis-wide gauges that the API and every worker all expose, so the dashboard uses `max`, not `sum`, to avoid multiplying them by the process count.

> **Demo only.** Anonymous Grafana access, the default admin password, and unauthenticated `/metrics` and `/inspector` are for local demos. Behind a real deployment, put them behind your proxy's auth (set `GRAFANA_ADMIN_PASSWORD`, disable anonymous access).

---

## Configuration

| Variable | Default | Purpose |
| --- | --- | --- |
| `DATABASE_URL` | `postgres://postgres:dev@localhost:5432/webhooks` | Postgres connection |
| `REDIS_URL` | `redis://localhost:6379` | Redis connection |
| `SECRET_ENC_KEY` | none (required in production) | 32-byte hex key for AES-256-GCM encryption of signing secrets. Generate with `openssl rand -hex 32` |
| `MAX_ATTEMPTS` | `8` | Delivery attempts before a delivery is marked `dead` |
| `BACKOFF_BASE_MS` / `BACKOFF_CAP_MS` | `5000` / 6 h | Backoff base and ceiling |
| `WORKER_CONCURRENCY` | `20` | Concurrent jobs per worker process |
| `MAX_ENDPOINT_CONCURRENCY` | `5` | In-flight deliveries allowed per endpoint |
| `REQUEST_TIMEOUT_MS` | `10000` | Header and body timeout for outbound requests |
| `BREAKER_THRESHOLD` | `50` | Consecutive failed attempts before an endpoint is auto-disabled |
| `SWEEP_INTERVAL_MS` | `30000` | How often the sweeper re-enqueues stale pending deliveries |
| `RATE_LIMIT_PER_SEC` | `1000` | Per-API-key ingress rate limit on `/v1` in requests/second (fails open if Redis is unavailable) |
| `ALLOW_PRIVATE_TARGETS` | `false` | **Development only.** Disables the SSRF guard so workers can reach `mock-receiver` |

### Production checklist

- Set a real `SECRET_ENC_KEY` and keep it out of version control.
- Keep `ALLOW_PRIVATE_TARGETS=false` (the app refuses to start in production otherwise).
- Run Postgres and Redis with persistence and backups; Redis loss is recoverable via the sweeper, Postgres loss is not.
- Put the API behind TLS, and tune `RATE_LIMIT_PER_SEC` (per API key, default 1000) to your expected traffic.

---

## API reference

| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/v1/endpoints` | Register a URL and `event_types` (`*` = all). The signing secret is returned **once** |
| `GET` | `/v1/endpoints` | List endpoints, active status, `consecutive_failures` |
| `DELETE` | `/v1/endpoints/:id` | Deactivate an endpoint |
| `POST` | `/v1/endpoints/:id/enable` | Re-enable and reset the failure counter after the breaker trips |
| `POST` | `/v1/events` | Ingest an event (`Idempotency-Key` required): `202` new, `200` duplicate |
| `GET` | `/v1/deliveries` | Filter by `status` (`pending`, `delivered`, `dead`), `endpoint_id`, `limit` |
| `GET` | `/v1/deliveries/:id/attempts` | Attempt history: status code, latency, response snippet, error |
| `POST` | `/v1/deliveries/:id/retry` | Requeue one `dead` delivery |
| `POST` | `/v1/deliveries/replay` | Bulk replay `dead` deliveries for `{ endpoint_id, from? }` |
| `GET` | `/health`, `/ready`, `/metrics` | Liveness, Postgres + Redis readiness, Prometheus metrics |
| `GET` | `/inspector` | Inspector UI (static page; the user pastes their API key, which it sends only to `/v1`) |

---

## Verifying signatures (for webhook receivers)

Each delivery carries:

- `X-Webhook-Id`: stable delivery UUID. **Use it to deduplicate**, because delivery is at-least-once.
- `X-Webhook-Timestamp`: Unix seconds.
- `X-Webhook-Signature`: `t=<unix>,v1=<hex>` where `<hex>` = `HMAC-SHA256(secret, "<t>.<raw body>")`.

Minimal receiver in Node.js (verify against the **raw** body, not re-serialized JSON):

```ts
import crypto from "node:crypto";

export function verify(secret: string, header: string, rawBody: string, toleranceSec = 300): boolean {
  const parts = Object.fromEntries(header.split(",").map((p) => p.split("=") as [string, string]));
  const t = Number(parts.t);
  if (!Number.isFinite(t) || !parts.v1) return false;
  if (Math.abs(Date.now() / 1000 - t) > toleranceSec) return false;      // replay protection
  const expected = crypto.createHmac("sha256", secret).update(`${t}.${rawBody}`).digest();
  const given = Buffer.from(parts.v1, "hex");
  return given.length === expected.length && crypto.timingSafeEqual(given, expected);
}
```

The engine's own implementation is `src/signing.ts`.

---

## Results

All runs used `FAIL_RATE=0` unless noted.

### Throughput

| Scenario | Result | Analysis |
| --- | --- | --- |
| Ingestion (k6, `POST /v1/events`) | **402.5 req/s**, 0% failed, **p95 = 134 ms** (threshold `< 200 ms`) | Single run, independent of worker count |
| Delivery, 1 worker (20 slots) | **218.6 deliveries/s** | Baseline, receiver latency 50 ms |
| Delivery, 5 workers (100 slots) | **315.7 deliveries/s** | **1.44x for 5x the workers** |
| Delivery, slow receiver (500 ms) | **37.3 deliveries/s** | Matches Little's Law, see below |

**Why 5 workers gave only 1.44x.** Throughput is bounded by `concurrency / latency` (Little's Law). With a 50 ms receiver, 100 slots could in theory sustain about 2,000 deliveries/s, yet only 315.7/s was observed. The workers were therefore not the limit. The bottleneck was shared infrastructure: every attempt performs several Postgres writes (an insert into `delivery_attempts` plus updates to `deliveries` and `endpoints`) and all traffic hits a single mock-receiver process. Batching attempt logging or moving it off the hot path is the next optimization.

**Why the slow receiver caps at about 40/s.** One worker has 20 slots and each delivery holds a slot for 0.5 s, so the ceiling is `20 / 0.5 s = 40/s`. Observed 37.3/s. This is also the failure mode that motivated per-endpoint limits: without them, one slow customer can occupy every slot.

### Per-endpoint isolation

`MAX_ENDPOINT_CONCURRENCY` stops a slow endpoint from monopolizing worker slots; jobs that hit the cap are delayed rather than blocking a slot.

| Scenario | Fast endpoint (10 ms) | Slow endpoint (500 ms) | Errors / duplicates |
| --- | --- | --- | --- |
| Limiter on, mixed load | **64.6 deliveries/s** | 41.3 deliveries/s | 0 / 0 |

Known limitation: all jobs share one BullMQ queue, so a large backlog for one endpoint can still make workers pop and re-delay jobs. Per-endpoint or per-tenant queues are the next step if strict queue-level isolation is required.

### Chaos testing

Scenarios run under steady load: worker kill and restart, all-workers outage, Redis restart, Redis `FLUSHALL`, receiver outage, a poison endpoint returning 500 (to the DLQ), and replay after recovery.

- **Zero lost events.** Every ingested event had its expected `deliveries` rows, and the `pending` backlog drained to 0 once infrastructure and endpoints recovered.
- **At-least-once in practice.** Occasional duplicate 2xx attempts occurred around crashes and sweeper recovery. The worker skips deliveries already marked `delivered`, but a crash between the receiver's 2xx and the database write can still produce a repeat, which is why receivers must deduplicate on `X-Webhook-Id`.

Reproduce the reconciliation check:

```sql
SELECT count(*) AS events FROM events;
SELECT status, count(*) FROM deliveries GROUP BY status ORDER BY status;
SELECT count(*) AS still_pending FROM deliveries WHERE status = 'pending';   -- must reach 0
```

---

## Design decisions and trade-offs

- **At-least-once, not exactly-once.** A worker can crash after the endpoint returns 2xx but before the database records it, and there is no atomic commit across an external HTTP call and a local write. The honest contract is at-least-once plus receiver-side deduplication on `X-Webhook-Id`.
- **Idempotent ingestion.** `UNIQUE (tenant_id, idempotency_key)` with `ON CONFLICT DO NOTHING` makes client retries safe, and fan-out happens in the same transaction as the event insert.
- **Post-commit enqueue plus sweeper (instead of a transactional outbox).** Postgres is the source of truth; Redis is treated as disposable. Committing first, then enqueuing, keeps ingestion simple, and the sweeper plus `jobId = deliveryId` heals any gap. The cost is up to `SWEEP_INTERVAL_MS` of delay after a Redis outage. A transactional outbox with a polling relay is the upgrade path if that delay or sweeper polling becomes unacceptable.
- **Retry classification.** Network errors, 5xx, 408 and 429 are retried with jittered exponential backoff (honoring `Retry-After`); other 4xx go straight to the DLQ so retries are not wasted on permanent errors.
- **Delay, don't sleep.** When an endpoint is at its concurrency cap, the job is rescheduled with `moveToDelayed` so the worker slot stays available for other endpoints.
- **Circuit breaker.** Endpoints that fail `BREAKER_THRESHOLD` times in a row are disabled and must be re-enabled explicitly, which protects workers and the customer's server from endless retries. Jobs already queued for a disabled endpoint are not sent; they end as `dead` and are replayed with `POST /v1/endpoints/:id/enable` followed by the retry or replay API.
- **Security.** Secrets are encrypted at rest (AES-256-GCM), signatures use a timestamp against replay, outbound URLs are checked against private/loopback/link-local ranges at registration and before every send, redirects are disabled, and all outbound calls have timeouts. Ingestion is rate limited per API key, and `SECRET_ENC_KEY` is validated at startup (exactly 64 hex characters) so a malformed key fails fast instead of crashing on the first encryption.

### Known limitations and roadmap

- DNS rebinding: the SSRF guard resolves the hostname before sending, leaving a small TOCTOU window. Fix: pin the resolved IP in the undici connector.
- Single shared queue (see isolation note above).
- Rate limiting is one fixed per-key limit (`RATE_LIMIT_PER_SEC`); there are no per-tenant quotas, plans or burst tiers.
- Single active signing secret per endpoint; dual-secret rotation (`v1=<sig1>,v1=<sig2>`) is not implemented.
- Transactional outbox as a replacement for the sweeper.

---

## Testing and CI

```bash
npm run typecheck
npm test                    # alias for test:unit (fast, needs no services)
npm run test:unit           # backoff, signing, SSRF
npm run test:integration    # builds, then runs end-to-end tests (needs Postgres + Redis)
npm run test:all            # both
```

| File | Covers |
| --- | --- |
| `tests/backoff.test.ts` | Exponential growth, jitter bounds, cap, status classification, `Retry-After` parsing |
| `tests/signing.test.ts` | Valid signature, tampered body, wrong secret, replay window, malformed header |
| `tests/ssrf.test.ts` | Private/loopback/link-local/IPv4-mapped IPv6 blocking, scheme rules (forces the guard on, so a local `ALLOW_PRIVATE_TARGETS=true` cannot break it) |
| `tests/integration.test.ts` | Against live Postgres and Redis, with a real API, worker and receiver: idempotency and signature verification; retry exhaustion to `dead` and the DLQ; per-endpoint concurrency cap; per-API-key rate limiting (`429` + `Retry-After`, rejected requests never reach Postgres, other keys unaffected); disabled endpoints are never sent to, go `dead`, and replay after re-enable |

The integration tests need Postgres and Redis reachable via `DATABASE_URL` and `REDIS_URL`, and stop any Compose `worker` containers so they do not steal test jobs.

**Load test (k6):**

```bash
k6 run -e API_KEY="$API_KEY" -e BASE_URL="http://localhost:3000" load-tests/ingest.js
```

```powershell
# k6 in Docker on Windows (PowerShell)
docker run --rm -i --add-host=host.docker.internal:host-gateway `
  -v "${PWD}\load-tests:/scripts" `
  -e API_KEY="$API_KEY" `
  -e BASE_URL="http://host.docker.internal:3000" `
  grafana/k6 run /scripts/ingest.js
```

**CI** (`.github/workflows/ci.yml`) runs typecheck, migrations, tests against `postgres:16` and `redis:7` service containers, and `docker compose build` on every push and pull request.

**Observability.** See [Observability and inspector demo](#observability-and-inspector-demo) for the full stack. The API exposes `/metrics` on port 3000. Workers expose `/metrics` on port 9100 inside the Compose network (replicas cannot share a host port; Prometheus discovers them via DNS). Key series: `events_ingested_total`, `deliveries_total{outcome}`, `delivery_latency_seconds`, `queue_jobs{state}`, `dlq_size`. Start the optional stack with `docker compose --profile obs up -d`.

---

## Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| All deliveries stay `pending` after a Redis flush or worker restart | BullMQ keys were lost, or a worker crashed mid-job | Make sure workers are running; the sweeper re-enqueues stale `pending` deliveries. Check `SELECT count(*) FROM deliveries WHERE status = 'pending'` drains to 0 |
| An endpoint stopped receiving events (`is_active = false`) | Circuit breaker tripped after `BREAKER_THRESHOLD` consecutive failures | Check `consecutive_failures` via `GET /v1/endpoints`, fix the receiver, `POST /v1/endpoints/:id/enable`, then retry or replay dead deliveries |
| `violates foreign key constraint "delivery_attempts_delivery_id_fkey"` when cleaning test data | Child rows still exist | `TRUNCATE delivery_attempts, deliveries, events;` before deleting endpoints or tenants |
| `Timed out waiting for http://127.0.0.1:3100/health` in integration tests | Missing `DATABASE_URL`/`REDIS_URL`, or `dist/` not built; on Windows, `npx.cmd` spawning hides startup errors | Set both URLs, run `npm run build`, and spawn `process.execPath` against `dist/*.js` with `stdio: "pipe"` so errors are visible |
| `Connect Timeout` / `ENOTFOUND` for a second receiver container | Receiver is on a different Docker network than the workers, or started without `node dist/mock-receiver.js` | Attach it to the workers' network and override the command |
| Deliveries are slow after benchmarking | `LATENCY_MS: "500"` left in `docker-compose.yml` | Set it back to `"50"` and run `docker compose up -d --build --scale worker=3` |
