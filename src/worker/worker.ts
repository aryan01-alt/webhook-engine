import http from "node:http";
import { Worker, UnrecoverableError, DelayedError, type Job } from "bullmq";
import { request } from "undici";
import pino from "pino";
import { config } from "../config.js";
import { pool } from "../db.js";
import { connection, deliveryQueue, dlq, enqueueDelivery } from "../queue.js";
import { decrypt } from "../crypto.js";
import { sign } from "../signing.js";
import { assertSafeUrl } from "../ssrf.js";
import { computeBackoff, isRetryableStatus, parseRetryAfter } from "../backoff.js";
import { deliveriesTotal, deliveryLatency, registry } from "../metrics.js";
const log = pino({ name: "worker" });
class RetryableError extends Error {
  constructor(msg: string, public retryAfterMs?: number) { super(msg); }
}
const ACQUIRE_SLOT_LUA = `
  local cur = redis.call('INCR', KEYS[1])
  if cur == 1 then redis.call('PEXPIRE', KEYS[1], ARGV[2]) end
  if cur > tonumber(ARGV[1]) then
    redis.call('DECR', KEYS[1])
    return 0
  end
  return 1
`;
const RELEASE_SLOT_LUA = `
  local cur = redis.call('DECR', KEYS[1])
  if cur <= 0 then redis.call('DEL', KEYS[1]) end
  return cur
`;
async function logAttempt(deliveryId: string, attemptNo: number, f: {
  status?: number; latency?: number; snippet?: string; error?: string;
}) {
  await pool.query(
    `INSERT INTO delivery_attempts (delivery_id, attempt_no, status_code, latency_ms, response_snippet, error)
     VALUES ($1,$2,$3,$4,$5,$6)`,
    [deliveryId, attemptNo, f.status ?? null, f.latency ?? null, f.snippet ?? null, f.error ?? null]);
  await pool.query(`UPDATE deliveries SET attempt_count=$2, last_error=$3 WHERE id=$1`, [deliveryId, attemptNo, f.error ?? null]);
}
async function recordEndpointOutcome(endpointId: string, ok: boolean) {
  if (ok) {
    await pool.query(`UPDATE endpoints SET consecutive_failures=0 WHERE id=$1 AND consecutive_failures>0`, [endpointId]);
  } else {
    await pool.query(
      `UPDATE endpoints SET consecutive_failures=consecutive_failures+1,
         is_active = CASE WHEN consecutive_failures+1 >= $2 THEN false ELSE is_active END
       WHERE id=$1`, [endpointId, config.breakerThreshold]);
  }
}
async function processDelivery(job: Job<{ deliveryId: string }>, token?: string) {
  const { rows } = await pool.query(
    `SELECT d.id, d.status, d.endpoint_id, e.id AS event_id, e.type, e.payload, e.created_at,
            ep.url, ep.secret_enc, ep.is_active
     FROM deliveries d JOIN events e ON e.id=d.event_id JOIN endpoints ep ON ep.id=d.endpoint_id
     WHERE d.id=$1`, [job.data.deliveryId]);
  const d = rows[0];
  if (!d) throw new UnrecoverableError("delivery not found");
  if (d.status === "delivered") return;        // idempotent on stalled-job redelivery
  if (d.status === "dead") return;
  if (!d.is_active) {
    deliveriesTotal.inc({ outcome: "skipped_disabled" });
    throw new UnrecoverableError("endpoint disabled");
  }
  const slotKey = `ep:inflight:${d.endpoint_id}`;
  const slotTtlMs = config.requestTimeoutMs * 2 + 5000;
  const acquired = await connection.eval(ACQUIRE_SLOT_LUA, 1, slotKey, config.maxEndpointConcurrency, slotTtlMs);
  if (acquired !== 1) {
    await job.moveToDelayed(Date.now() + 150 + Math.floor(Math.random() * 100), token);
    throw new DelayedError();
  }
  try {
    const attemptNo = job.attemptsMade + 1;
    const body = JSON.stringify({ id: d.event_id, type: d.type, created_at: d.created_at, data: d.payload });
    const ts = Math.floor(Date.now() / 1000);
    const started = Date.now();
    try {
      await assertSafeUrl(d.url);
    } catch (e) {
      await logAttempt(d.id, attemptNo, { error: `ssrf_blocked: ${(e as Error).message}` });
      throw new UnrecoverableError(`blocked target: ${(e as Error).message}`);
    }
    let res;
    try {
      res = await request(d.url, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "user-agent": "webhook-engine/0.1",
          "x-webhook-id": d.id,                       // receivers dedupe on this
          "x-webhook-timestamp": String(ts),
          "x-webhook-signature": sign(decrypt(d.secret_enc), ts, body),
        },
        body,
        headersTimeout: config.requestTimeoutMs,
        bodyTimeout: config.requestTimeoutMs,
        maxRedirections: 0,                           // never follow redirects (SSRF)
      });
    } catch (e) {
      const msg = (e as Error).message;
      await logAttempt(d.id, attemptNo, { latency: Date.now() - started, error: `network: ${msg}` });
      deliveriesTotal.inc({ outcome: "network_error" });
      await recordEndpointOutcome(d.endpoint_id, false);
      throw new RetryableError(`network: ${msg}`);
    }
    const latency = Date.now() - started;
    deliveryLatency.observe(latency / 1000);
    const snippet = (await res.body.text().catch(() => "")).slice(0, 500);
    const code = res.statusCode;
    await logAttempt(d.id, attemptNo, { status: code, latency, snippet, error: code >= 300 ? `http_${code}` : undefined });
    if (code >= 200 && code < 300) {
      await pool.query(`UPDATE deliveries SET status='delivered', delivered_at=now(), last_error=NULL WHERE id=$1`, [d.id]);
      await recordEndpointOutcome(d.endpoint_id, true);
      deliveriesTotal.inc({ outcome: "delivered" });
      return;
    }
    await recordEndpointOutcome(d.endpoint_id, false);
    if (!isRetryableStatus(code)) {
      deliveriesTotal.inc({ outcome: "permanent_failure" });
      throw new UnrecoverableError(`non-retryable ${code}`);
    }
    deliveriesTotal.inc({ outcome: "retryable_failure" });
    const ra = parseRetryAfter(Array.isArray(res.headers["retry-after"]) ? res.headers["retry-after"][0] : res.headers["retry-after"]);
    throw new RetryableError(`retryable ${code}`, ra);
  } finally {
    await connection.eval(RELEASE_SLOT_LUA, 1, slotKey).catch(() => {});
  }
}
const worker = new Worker("deliveries", processDelivery, {
  connection,
  concurrency: config.workerConcurrency,
  settings: {
    backoffStrategy: (attemptsMade: number, _type?: string, err?: Error) =>
      err instanceof RetryableError && err.retryAfterMs !== undefined
        ? Math.min(err.retryAfterMs, config.backoffCapMs)
        : computeBackoff(attemptsMade, config.backoffBaseMs, config.backoffCapMs),
  },
});
worker.on("failed", async (job, err) => {
  if (!job) return;
  const final = err instanceof UnrecoverableError || job.attemptsMade >= (job.opts.attempts ?? 1);
  log.warn({ deliveryId: job.data.deliveryId, attempt: job.attemptsMade, final, err: err.message }, "delivery failed");
  if (!final) return;
  await dlq.add("dead", { deliveryId: job.data.deliveryId, error: err.message }, { removeOnComplete: false });
  await pool.query(`UPDATE deliveries SET status='dead', last_error=$2 WHERE id=$1`, [job.data.deliveryId, err.message]);
  deliveriesTotal.inc({ outcome: "dead" });
});
worker.on("error", (err) => log.error({ err }, "worker error"));
async function sweep() {
  try {
    const { rows } = await pool.query(
      `SELECT id FROM deliveries WHERE status='pending' AND created_at < now() - interval '30 seconds'
       ORDER BY created_at LIMIT 500`);
    for (const r of rows) await enqueueDelivery(r.id);
    if (rows.length) log.info({ count: rows.length }, "sweeper checked pending deliveries");
  } catch (err) { log.error({ err }, "sweeper failed"); }
}
const sweeper = setInterval(sweep, config.sweepIntervalMs);
const metricsServer = http.createServer(async (req, res) => {
  if (req.url === "/metrics") {
    res.setHeader("content-type", registry.contentType);
    res.end(await registry.metrics());
  } else { res.statusCode = 404; res.end(); }
}).listen(config.metricsPort);
async function shutdown() {
  log.info("shutting down: waiting for in-flight jobs");
  clearInterval(sweeper);
  await worker.close();
  metricsServer.close();
  await deliveryQueue.close();
  await dlq.close();
  await pool.end();
  connection.disconnect();
  process.exit(0);
}
process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
log.info({ concurrency: config.workerConcurrency, maxEndpointConcurrency: config.maxEndpointConcurrency }, "worker started");