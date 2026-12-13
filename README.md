# Webhook Delivery Engine

Fault-tolerant, at-least-once webhook delivery. Node.js + TypeScript, Fastify, PostgreSQL, Redis, BullMQ.

```mermaid
flowchart LR
  C[Client] -->|POST /v1/events + Idempotency-Key| API
  API -->|1 tx: event + deliveries| PG[(Postgres)]
  API -->|2 enqueue after commit| R[(Redis / BullMQ)]
  SW[Sweeper in workers] -->|re-enqueue stale pending| R
  R --> W1[Worker 1] & W2[Worker 2] & W3[Worker N]
  W1 & W2 & W3 -->|HMAC-signed POST| EP[Customer endpoint]
  W1 & W2 & W3 -->|attempt log, status| PG
  W1 & W2 & W3 -->|retries exhausted| DLQ[(DLQ)]
```

## Quick start

```bash
docker compose up --build -d                      # postgres, redis, migrate, api, 3 workers, mock receiver
docker compose run --rm api node dist/seed.js http://mock-receiver:4000/hook   # prints api_key + signing_secret
export KEY=sk_...                                  # from the seed output

curl -i -X POST localhost:3000/v1/events \
  -H "Authorization: Bearer $KEY" -H "Idempotency-Key: order-1001" -H "content-type: application/json" \
  -d '{"type":"order.created","payload":{"id":1001}}'
# repeat the same call: 200 + "duplicate": true, no second delivery

docker compose logs -f worker mock-receiver        # watch retries (mock fails 30% of requests)
curl -H "Authorization: Bearer $KEY" "localhost:3000/v1/deliveries?status=dead"
```

Scale workers: `docker compose up -d --scale worker=5`.

Local dev without Docker for the app: `docker compose up -d postgres redis`, `cp .env.example .env`, `npm i`, `npm run migrate && npm run seed`, then `npm run dev:api`, `npm run dev:worker`, `npm run dev:mock` in separate terminals.

## API

| Method | Path | Purpose |

| POST | `/v1/endpoints` | register URL + event types (`*` = all). Signing secret returned **once** |
| GET/DELETE | `/v1/endpoints[/:id]` | list / deactivate |
| POST | `/v1/endpoints/:id/enable` | re-enable after circuit breaker trips |
| POST | `/v1/events` | ingest (`Idempotency-Key` required) → 202, or 200 if duplicate |
| GET | `/v1/deliveries?status=dead` | inspect deliveries / DLQ |
| GET | `/v1/deliveries/:id/attempts` | full attempt history |
| POST | `/v1/deliveries/:id/retry` | requeue one dead delivery |
| POST | `/v1/deliveries/replay` | bulk replay dead deliveries for an endpoint `{endpoint_id, from?}` |
| GET | `/health` `/ready` `/metrics` | ops |

## Verifying signatures (receivers)

Headers: `X-Webhook-Id` (stable per delivery, use it to dedupe), `X-Webhook-Timestamp`, `X-Webhook-Signature: t=<unix>,v1=<hex>`.
Signature = HMAC-SHA256(secret, `"<t>.<raw body>"`). See `src/signing.ts#verify` (constant-time compare + 5 min replay window).

## Design decisions

- **At-least-once, not exactly-once.** Workers can crash after the endpoint returned 2xx but before we record it. Receivers must dedupe on `X-Webhook-Id`. The mock receiver demonstrates this.
- **Idempotent ingestion** via `UNIQUE (tenant_id, idempotency_key)` + `ON CONFLICT DO NOTHING`; fan-out happens in the same transaction as the event insert.
- **Dual-write handling.** Postgres is the source of truth. Enqueue happens after commit; a sweeper (in every worker) re-enqueues `pending` deliveries. `jobId = deliveryId` makes this safe. Upgrade path: transactional outbox.
- **Retries.** Exponential backoff with equal jitter, capped; honors `Retry-After`. Retry network errors, 5xx, 408, 429; other 4xx go straight to DLQ.
- **DLQ.** Final failures are written to the `deliveries-dlq` queue and marked `dead` in Postgres; replay via API.
- **Circuit breaker.** Endpoints auto-disable after `BREAKER_THRESHOLD` consecutive failed attempts (affects future fan-out; re-enable via API).
- **Security.** Secrets AES-256-GCM encrypted at rest; SSRF guard on registration and before each send; redirects disabled; request timeouts; payload size cap.
- **Known gaps / stretch goals:** DNS-rebinding pinning (see note in `src/ssrf.ts`), per-endpoint concurrency limits, transactional outbox, dual-secret rotation, integration tests with Testcontainers, tenant rate limiting.

## Testing & load

`npm test` (unit: signing, backoff, SSRF). Load: `k6 run -e API_KEY=$KEY load-tests/ingest.js`.
Record your results here:

| Workers | Ingest req/s | p95 ingest latency | Deliveries/s | DLQ after chaos |

| 1 | | | | |
| 5 | | | | |

Chaos checklist: `docker compose kill redis` mid-load then restart; `docker compose kill worker` mid-load; afterwards confirm `SELECT count(*) FROM deliveries WHERE status='pending'` drains to 0 and every event has its deliveries.

Metrics: `events_ingested_total`, `deliveries_total{outcome}`, `delivery_latency_seconds`, `queue_jobs{state}`, `dlq_size` (API `:3000/metrics`, workers `:9100/metrics`; `docker compose --profile obs up` adds Prometheus).
