import { pool } from "./db.js";
import { encrypt, randomToken, sha256 } from "./crypto.js";
const base = (process.argv[2] ?? "http://mock-receiver:4000").replace(/\/$/, "");
const apiKey = randomToken("sk");
const t = await pool.query(`INSERT INTO tenants (name, api_key_hash) VALUES ('demo',$1) RETURNING id`, [sha256(apiKey)]);
const endpoints = [
  { path: "/hook", types: ["*"], note: "healthy: gets every event (flaky if FAIL_RATE > 0)" },
  { path: "/fail", types: ["demo.fail"], note: "always 500: retries with backoff, then dead" },
  { path: "/gone", types: ["demo.gone"], note: "always 410: permanent failure, dead immediately" },
];
for (const e of endpoints) {
  await pool.query(`INSERT INTO endpoints (tenant_id, url, secret_enc, event_types) VALUES ($1,$2,$3,$4)`,
    [t.rows[0].id, base + e.path, encrypt(randomToken("whsec")), e.types]);
}
console.log(JSON.stringify({ api_key: apiKey, endpoints: endpoints.map((e) => ({ url: base + e.path, event_types: e.types, behaviour: e.note })) }, null, 2));
await pool.end();