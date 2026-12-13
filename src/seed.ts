// Creates a demo tenant + one endpoint and prints the credentials. Usage: npm run seed [endpointUrl]
import { pool } from "./db.js";
import { encrypt, randomToken, sha256 } from "./crypto.js";

const url = process.argv[2] ?? "http://localhost:4000/hook";
const apiKey = randomToken("sk");
const secret = randomToken("whsec");

const t = await pool.query(`INSERT INTO tenants (name, api_key_hash) VALUES ('demo',$1) RETURNING id`, [sha256(apiKey)]);
await pool.query(`INSERT INTO endpoints (tenant_id, url, secret_enc, event_types) VALUES ($1,$2,$3,ARRAY['*'])`,
  [t.rows[0].id, url, encrypt(secret)]);

console.log(JSON.stringify({ api_key: apiKey, endpoint_url: url, signing_secret: secret }, null, 2));
await pool.end();
