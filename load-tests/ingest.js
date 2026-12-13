// k6 run -e API_KEY=sk_... load-tests/ingest.js
import http from "k6/http";
import { check } from "k6";

export const options = {
  stages: [{ duration: "1m", target: 200 }, { duration: "3m", target: 200 }, { duration: "30s", target: 0 }],
  thresholds: { http_req_duration: ["p(95)<200"], http_req_failed: ["rate<0.01"] },
};

export default function () {
  const key = `${__VU}-${__ITER}-${Date.now()}`;
  const r = http.post(
    `${__ENV.BASE_URL || "http://localhost:3000"}/v1/events`,
    JSON.stringify({ type: "order.created", payload: { order: key, amount: 4200 } }),
    { headers: { "Content-Type": "application/json", "Idempotency-Key": key, Authorization: `Bearer ${__ENV.API_KEY}` } },
  );
  check(r, { "accepted (202)": (res) => res.status === 202 });
}
