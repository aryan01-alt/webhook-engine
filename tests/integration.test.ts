import http from "node:http";
import { spawn, spawnSync, type ChildProcess } from "node:child_process";
import { describe, it, expect, beforeAll, afterAll, beforeEach } from "vitest";
import { pool } from "../src/db.js";
import { connection, deliveryQueue, dlq } from "../src/queue.js";
import { encrypt, randomToken, sha256 } from "../src/crypto.js";
import { verify } from "../src/signing.js";
const API_PORT = 3100;
const API_URL = `http://127.0.0.1:${API_PORT}`;
async function waitForHealth(url: string, getLogs: () => string, timeoutMs = 15_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(`${url}/health`);
      if (res.ok) return;
    } catch {}
    await new Promise((r) => setTimeout(r, 150));
  }
  throw new Error(`Timed out waiting for ${url}/health\nLogs:\n${getLogs()}`);
}
async function waitUntil(fn: () => Promise<boolean>, timeoutMs = 12_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await fn()) return;
    await new Promise((r) => setTimeout(r, 100));
  }
  throw new Error("Timed out waiting for condition");
}
describe("end-to-end integration (Postgres + Redis + API + Worker)", () => {
  let apiProc: ChildProcess;
  let workerProc: ChildProcess;
  let receiverServer: http.Server;
  let receiverPort = 0;
  let mode: "ok" | "fail500" | "slow" = "ok";
  let receivedHeaders: http.IncomingHttpHeaders[] = [];
  let receivedBodies: string[] = [];
  let activeInFlight = 0;
  let maxObservedInFlight = 0;
  let apiKey = "";
  let tenantId = "";
  const logs: string[] = [];
  const appendLog = (source: string, chunk: Buffer | null) => {
    if (!chunk) return;
    logs.push(`[${source}] ${chunk.toString("utf8")}`);
    if (logs.length > 100) logs.shift();
  };
  beforeAll(async () => {
    const build = spawnSync(process.execPath, ["node_modules/typescript/bin/tsc", "-p", "tsconfig.json"], {
      stdio: "pipe",
      encoding: "utf8",
    });
    if (build.status !== 0) {
      throw new Error(`tsc build failed:\n${build.stdout}\n${build.stderr}`);
    }
    receiverServer = http.createServer((req, res) => {
      activeInFlight++;
      maxObservedInFlight = Math.max(maxObservedInFlight, activeInFlight);
      let raw = "";
      req.on("data", (chunk) => (raw += chunk));
      req.on("end", async () => {
        try {
          receivedHeaders.push(req.headers);
          receivedBodies.push(raw);
          if (mode === "slow") {
            await new Promise((r) => setTimeout(r, 300));
          } else if (mode === "fail500") {
            res.writeHead(500, { "content-type": "application/json" });
            res.end(JSON.stringify({ error: "downstream_down" }));
            return;
          }
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: true }));
        } finally {
          activeInFlight--;
        }
      });
    });
    await new Promise<void>((resolve) => receiverServer.listen(0, "127.0.0.1", resolve));
    receiverPort = (receiverServer.address() as { port: number }).port;
    const childEnv = {
      ...process.env,
      DATABASE_URL: process.env.DATABASE_URL ?? "postgres://postgres:dev@localhost:5432/webhooks",
      REDIS_URL: process.env.REDIS_URL ?? "redis://localhost:6379",
      PORT: String(API_PORT),
      METRICS_PORT: "9201",
      ALLOW_PRIVATE_TARGETS: "true",
      MAX_ATTEMPTS: "2",
      BACKOFF_BASE_MS: "50",
      BACKOFF_CAP_MS: "200",
      WORKER_CONCURRENCY: "10",
      MAX_ENDPOINT_CONCURRENCY: "2",
      SWEEP_INTERVAL_MS: "60000",
    };
    apiProc = spawn(process.execPath, ["dist/api/server.js"], { env: childEnv, stdio: "pipe" });
    workerProc = spawn(process.execPath, ["dist/worker/worker.js"], { env: childEnv, stdio: "pipe" });
    apiProc.stdout?.on("data", (c) => appendLog("api:out", c));
    apiProc.stderr?.on("data", (c) => appendLog("api:err", c));
    workerProc.stdout?.on("data", (c) => appendLog("worker:out", c));
    workerProc.stderr?.on("data", (c) => appendLog("worker:err", c));
    await waitForHealth(API_URL, () => logs.join(""));
  }, 30_000);
  afterAll(async () => {
    apiProc?.kill("SIGTERM");
    workerProc?.kill("SIGTERM");
    receiverServer?.close();
    await deliveryQueue.close();
    await dlq.close();
    await pool.end();
    connection.disconnect();
  });
  beforeEach(async () => {
    mode = "ok";
    receivedHeaders = [];
    receivedBodies = [];
    activeInFlight = 0;
    maxObservedInFlight = 0;
    await pool.query("TRUNCATE delivery_attempts, deliveries, events, endpoints, tenants CASCADE");
    await deliveryQueue.obliterate({ force: true });
    await dlq.obliterate({ force: true });
    apiKey = randomToken("sk");
    const t = await pool.query(`INSERT INTO tenants (name, api_key_hash) VALUES ('test',$1) RETURNING id`, [sha256(apiKey)]);
    tenantId = t.rows[0].id;
  });
  it("deduplicates duplicate Idempotency-Key and delivers HMAC-signed payload once", async () => {
    const secret = randomToken("whsec");
    await pool.query(
      `INSERT INTO endpoints (tenant_id, url, secret_enc, event_types) VALUES ($1,$2,$3,ARRAY['order.created'])`,
      [tenantId, `http://127.0.0.1:${receiverPort}/hook`, encrypt(secret)]);
    const payload = { type: "order.created", payload: { orderId: "ord_123", amount: 4999 } };
    const r1 = await fetch(`${API_URL}/v1/events`, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${apiKey}`,
        "Content-Type": "application/json",
        "Idempotency-Key": "idem-key-1",
      },
      body: JSON.stringify(payload),
    });
    expect(r1.status).toBe(202);
    const b1 = (await r1.json()) as { id: string; duplicate: boolean; deliveries: number };
    expect(b1.duplicate).toBe(false);
    expect(b1.deliveries).toBe(1);
    const r2 = await fetch(`${API_URL}/v1/events`, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${apiKey}`,
        "Content-Type": "application/json",
        "Idempotency-Key": "idem-key-1",
      },
      body: JSON.stringify(payload),
    });
    expect(r2.status).toBe(200);
    const b2 = (await r2.json()) as { id: string; duplicate: boolean; deliveries: number };
    expect(b2.id).toBe(b1.id);
    expect(b2.duplicate).toBe(true);
    expect(b2.deliveries).toBe(0);
    await waitUntil(async () => receivedBodies.length === 1);
    expect(receivedBodies).toHaveLength(1);
    const sig = receivedHeaders[0]!["x-webhook-signature"] as string;
    expect(verify(secret, sig, receivedBodies[0]!)).toBe(true);
    const { rows } = await pool.query(`SELECT status, attempt_count FROM deliveries WHERE event_id=$1`, [b1.id]);
    expect(rows[0]).toEqual({ status: "delivered", attempt_count: 1 });
  });
  it("retries failing endpoint up to MAX_ATTEMPTS and moves delivery to DLQ", async () => {
    mode = "fail500";
    const secret = randomToken("whsec");
    await pool.query(
      `INSERT INTO endpoints (tenant_id, url, secret_enc, event_types) VALUES ($1,$2,$3,ARRAY['*'])`,
      [tenantId, `http://127.0.0.1:${receiverPort}/hook`, encrypt(secret)]);
    const res = await fetch(`${API_URL}/v1/events`, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${apiKey}`,
        "Content-Type": "application/json",
        "Idempotency-Key": "idem-fail-1",
      },
      body: JSON.stringify({ type: "invoice.failed", payload: { id: "inv_9" } }),
    });
    expect(res.status).toBe(202);
    await waitUntil(async () => {
      const { rows } = await pool.query(`SELECT status, attempt_count FROM deliveries`);
      return rows[0]?.status === "dead" && rows[0]?.attempt_count === 2;
    });
    const attempts = await pool.query(`SELECT status_code FROM delivery_attempts ORDER BY attempt_no`);
    expect(attempts.rows).toEqual([{ status_code: 500 }, { status_code: 500 }]);
    const dlqCounts = await dlq.getJobCounts("wait", "completed", "delayed");
    expect((dlqCounts.wait ?? 0) + (dlqCounts.completed ?? 0)).toBe(1);
  });
  it("enforces MAX_ENDPOINT_CONCURRENCY cap per endpoint", async () => {
    mode = "slow";
    const secret = randomToken("whsec");
    await pool.query(
      `INSERT INTO endpoints (tenant_id, url, secret_enc, event_types) VALUES ($1,$2,$3,ARRAY['*'])`,
      [tenantId, `http://127.0.0.1:${receiverPort}/hook`, encrypt(secret)]);
    await Promise.all(
      Array.from({ length: 6 }, (_, i) =>
        fetch(`${API_URL}/v1/events`, {
          method: "POST",
          headers: {
            Authorization: `Bearer ${apiKey}`,
            "Content-Type": "application/json",
            "Idempotency-Key": `idem-conc-${i}`,
          },
          body: JSON.stringify({ type: "batch.item", payload: { i } }),
        })
      )
    );
    await waitUntil(async () => {
      const { rows } = await pool.query(`SELECT count(*)::int AS c FROM deliveries WHERE status='delivered'`);
      return rows[0].c === 6;
    }, 15_000);
    expect(maxObservedInFlight).toBeLessThanOrEqual(2);
    expect(maxObservedInFlight).toBeGreaterThanOrEqual(1);
  });
});