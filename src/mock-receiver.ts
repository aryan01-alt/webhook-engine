import http from "node:http";
import { verify } from "./signing.js";
const failRate = Number(process.env.FAIL_RATE ?? 0.3);
const latency = Number(process.env.LATENCY_MS ?? 50);
const secret = process.env.WEBHOOK_SECRET;
const seen = new Set<string>();
let ok = 0, failed = 0, dupes = 0;
http.createServer((req, res) => {
  const chunks: Buffer[] = [];
  req.on("data", (c) => chunks.push(c));
  req.on("end", () => setTimeout(() => {
    const body = Buffer.concat(chunks).toString();
    if (secret && !verify(secret, String(req.headers["x-webhook-signature"] ?? ""), body)) {
      res.statusCode = 401; return res.end("bad signature");
    }
    const route = req.url ?? "";
    if (route.startsWith("/gone")) { failed++; res.statusCode = 410; return res.end("gone (permanent)"); }
    if (route.startsWith("/fail")) { failed++; res.statusCode = 500; return res.end("always failing"); }
    if (Math.random() < failRate) { failed++; res.statusCode = 503; return res.end("simulated failure"); }
    const id = String(req.headers["x-webhook-id"]);
    if (seen.has(id)) dupes++; else seen.add(id);
    ok++;
    console.log(`ok=${ok} failed=${failed} dupes=${dupes} unique=${seen.size}`);
    res.statusCode = 200; res.end("ok");
  }, latency));
}).listen(4000, () => console.log(`mock receiver :4000 failRate=${failRate}`));