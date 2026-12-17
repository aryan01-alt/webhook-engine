const base = process.env.BASE_URL ?? "http://localhost:3000";
const key = process.env.API_KEY;
const rate = Number(process.env.RATE ?? 5);
const duration = Number(process.env.DURATION ?? 120);
if (!key) { console.error("API_KEY is required"); process.exit(1); }
const pick = () => { const r = Math.random(); return r < 0.85 ? "order.created" : r < 0.93 ? "demo.fail" : "demo.gone"; };
const counts: Record<string, number> = {};
const run = Date.now();
let n = 0;
async function send() {
  const i = n++;
  try {
    const res = await fetch(`${base}/v1/events`, {
      method: "POST",
      headers: { authorization: `Bearer ${key}`, "content-type": "application/json", "idempotency-key": `demo-${run}-${i}` },
      body: JSON.stringify({ type: pick(), payload: { n: i, amount: Math.round(Math.random() * 10000) } }),
    });
    counts[res.status] = (counts[res.status] ?? 0) + 1;
  } catch { counts.error = (counts.error ?? 0) + 1; }
}
const timer = setInterval(() => { for (let k = 0; k < rate; k++) void send(); }, 1000);
const report = setInterval(() => console.log(`sent=${n}`, counts), 5000);
setTimeout(() => { clearInterval(timer); clearInterval(report); console.log("done", { sent: n, ...counts }); }, duration * 1000);