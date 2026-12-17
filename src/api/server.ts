import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import Fastify, { type FastifyReply, type FastifyRequest } from "fastify";
import rateLimit from "@fastify/rate-limit";
import { Redis } from "ioredis";
import { z, ZodError } from "zod";
import { config } from "../config.js";
import { pool, tx } from "../db.js";
import { connection, enqueueDelivery, requeue } from "../queue.js";
import { encrypt, randomToken, sha256 } from "../crypto.js";
import { assertSafeUrl } from "../ssrf.js";
import { eventsIngested, registry } from "../metrics.js";
declare module "fastify" {
  interface FastifyRequest { tenantId: string }
}
const app = Fastify({ logger: true, bodyLimit: config.maxPayloadBytes });
app.decorateRequest("tenantId", "");
const rlRedis = new Redis(config.redisUrl, { connectTimeout: 500, maxRetriesPerRequest: 1 });
rlRedis.on("error", () => {});
app.setErrorHandler((err: any, _req, reply) => {
  if (err instanceof ZodError) return reply.code(400).send({ error: "validation_error", issues: err.issues });
  if (err.statusCode && err.statusCode < 500) return reply.code(err.statusCode).send({ error: err.message });
  app.log.error(err);
  return reply.code(500).send({ error: "internal_error" });
});
app.get("/health", async () => ({ ok: true }));
app.get("/ready", async (_req, reply) => {
  try {
    await pool.query("SELECT 1");
    await connection.ping();
    return { ready: true };
  } catch {
    return reply.code(503).send({ ready: false });
  }
});
app.get("/metrics", async (_req, reply) => reply.type(registry.contentType).send(await registry.metrics()));
const inspectorPath = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../../public/inspector.html");
let inspectorHtml: string | null = null;
try { inspectorHtml = fs.readFileSync(inspectorPath, "utf8"); } catch { app.log.warn({ inspectorPath }, "inspector.html not found; /inspector disabled"); }
app.get("/inspector", async (_req, reply) => {
  if (!inspectorHtml) return reply.code(404).send({ error: "inspector_not_installed" });
  return reply
    .header("content-security-policy",
      "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'")
    .header("x-content-type-options", "nosniff")
    .header("cache-control", "no-store")
    .type("text/html; charset=utf-8")
    .send(inspectorHtml);
});
async function auth(req: FastifyRequest, reply: FastifyReply) {
  const m = /^Bearer (.+)$/.exec(req.headers.authorization ?? "");
  const row = m && (await pool.query("SELECT id FROM tenants WHERE api_key_hash=$1", [sha256(m[1]!)])).rows[0];
  if (!row) return reply.code(401).send({ error: "unauthorized" });
  req.tenantId = row.id;
}
app.register(async (v1) => {
  await v1.register(rateLimit, {
    global: true,
    max: config.rateLimitPerSec,
    timeWindow: 1000,
    redis: rlRedis,
    nameSpace: "rl:ingress:",
    skipOnError: true,
    keyGenerator: (req) => (req.headers.authorization ? sha256(req.headers.authorization) : req.ip),
  });
  v1.addHook("preHandler", auth);
  const EndpointBody = z.object({
    url: z.string().url().max(2048),
    event_types: z.array(z.string().min(1).max(100)).min(1).max(50),
  });
  v1.post("/endpoints", async (req, reply) => {
    const body = EndpointBody.parse(req.body);
    try { await assertSafeUrl(body.url); } catch (e) { return reply.code(400).send({ error: (e as Error).message }); }
    const secret = randomToken("whsec");
    const { rows } = await pool.query(
      `INSERT INTO endpoints (tenant_id, url, secret_enc, event_types) VALUES ($1,$2,$3,$4)
       RETURNING id, url, event_types, is_active`,
      [req.tenantId, body.url, encrypt(secret), body.event_types]);
    return reply.code(201).send({ ...rows[0], secret }); // secret is shown exactly once
  });
  v1.get("/endpoints", async (req) =>
    (await pool.query(
      `SELECT id, url, event_types, is_active, consecutive_failures FROM endpoints WHERE tenant_id=$1 ORDER BY created_at`,
      [req.tenantId])).rows);
  v1.delete("/endpoints/:id", async (req, reply) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(req.params);
    const r = await pool.query(`UPDATE endpoints SET is_active=false WHERE id=$1 AND tenant_id=$2`, [id, req.tenantId]);
    return r.rowCount ? reply.code(204).send() : reply.code(404).send({ error: "not_found" });
  });
  v1.post("/endpoints/:id/enable", async (req, reply) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(req.params);
    const r = await pool.query(
      `UPDATE endpoints SET is_active=true, consecutive_failures=0 WHERE id=$1 AND tenant_id=$2`, [id, req.tenantId]);
    return r.rowCount ? { ok: true } : reply.code(404).send({ error: "not_found" });
  });
  const EventBody = z.object({
    type: z.string().min(1).max(100),
    payload: z.record(z.string(), z.unknown()),
  });
  v1.post("/events", async (req, reply) => {
    const body = EventBody.parse(req.body);
    const key = req.headers["idempotency-key"];
    if (typeof key !== "string" || !key || key.length > 255)
      return reply.code(400).send({ error: "Idempotency-Key header (1-255 chars) is required" });
    const result = await tx(async (c) => {
      const ins = await c.query(
        `INSERT INTO events (tenant_id, type, payload, idempotency_key) VALUES ($1,$2,$3,$4)
         ON CONFLICT (tenant_id, idempotency_key) DO NOTHING RETURNING id`,
        [req.tenantId, body.type, body.payload, key]);
      if (ins.rowCount === 0) {
        const ex = await c.query(`SELECT id FROM events WHERE tenant_id=$1 AND idempotency_key=$2`, [req.tenantId, key]);
        return { eventId: ex.rows[0].id as string, duplicate: true, deliveryIds: [] as string[] };
      }
      const eventId = ins.rows[0].id as string;
      const d = await c.query(
        `INSERT INTO deliveries (event_id, endpoint_id)
         SELECT $1, id FROM endpoints
         WHERE tenant_id=$2 AND is_active AND ($3 = ANY(event_types) OR '*' = ANY(event_types))
         RETURNING id`, [eventId, req.tenantId, body.type]);
      return { eventId, duplicate: false, deliveryIds: d.rows.map((r) => r.id as string) };
    });
    try {
      await Promise.all(result.deliveryIds.map((id) => enqueueDelivery(id)));
    } catch (err) {
      req.log.error({ err }, "enqueue failed; sweeper will recover");
    }
    eventsIngested.inc({ duplicate: String(result.duplicate) });
    return reply.code(result.duplicate ? 200 : 202)
      .send({ id: result.eventId, duplicate: result.duplicate, deliveries: result.deliveryIds.length });
  });
  v1.get("/deliveries", async (req) => {
    const q = z.object({
      status: z.enum(["pending", "delivered", "dead"]).optional(),
      endpoint_id: z.string().uuid().optional(),
      limit: z.coerce.number().int().min(1).max(200).default(50),
    }).parse(req.query);
    return (await pool.query(
      `SELECT d.id, d.event_id, e.type AS event_type, d.endpoint_id, d.status, d.attempt_count, d.last_error, d.created_at, d.delivered_at
       FROM deliveries d JOIN events e ON e.id = d.event_id
       WHERE e.tenant_id=$1 AND ($2::text IS NULL OR d.status=$2) AND ($3::uuid IS NULL OR d.endpoint_id=$3)
       ORDER BY d.created_at DESC LIMIT $4`,
      [req.tenantId, q.status ?? null, q.endpoint_id ?? null, q.limit])).rows;
  });
  v1.get("/deliveries/:id/attempts", async (req, reply) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(req.params);
    const { rows } = await pool.query(
      `SELECT a.attempt_no, a.status_code, a.latency_ms, a.response_snippet, a.error, a.created_at
       FROM delivery_attempts a JOIN deliveries d ON d.id=a.delivery_id JOIN events e ON e.id=d.event_id
       WHERE a.delivery_id=$1 AND e.tenant_id=$2 ORDER BY a.attempt_no, a.id`, [id, req.tenantId]);
    return rows.length ? rows : reply.code(404).send({ error: "not_found" });
  });
  v1.post("/deliveries/:id/retry", async (req, reply) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(req.params);
    const r = await pool.query(
      `UPDATE deliveries d SET status='pending', attempt_count=0, last_error=NULL
       FROM events e WHERE d.id=$1 AND e.id=d.event_id AND e.tenant_id=$2 AND d.status='dead' RETURNING d.id`,
      [id, req.tenantId]);
    if (!r.rowCount) return reply.code(404).send({ error: "not_found_or_not_dead" });
    await requeue(id);
    return reply.code(202).send({ requeued: 1 });
  });
  v1.post("/deliveries/replay", async (req, reply) => {
    const body = z.object({
      endpoint_id: z.string().uuid(),
      from: z.string().datetime().optional(),
    }).parse(req.body);
    const r = await pool.query(
      `UPDATE deliveries d SET status='pending', attempt_count=0, last_error=NULL
       FROM events e WHERE e.id=d.event_id AND e.tenant_id=$1 AND d.endpoint_id=$2
         AND d.status='dead' AND ($3::timestamptz IS NULL OR d.created_at >= $3) RETURNING d.id`,
      [req.tenantId, body.endpoint_id, body.from ?? null]);
    for (const row of r.rows) await requeue(row.id);
    return reply.code(202).send({ requeued: r.rowCount });
  });
}, { prefix: "/v1" });
const shutdown = async () => {
  await app.close();
  await pool.end();
  rlRedis.disconnect();
  connection.disconnect();
  process.exit(0);
};
process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
await app.listen({ port: config.port, host: "0.0.0.0" });