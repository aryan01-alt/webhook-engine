import client from "prom-client";
import { deliveryQueue, dlq } from "./queue.js";

export const registry = new client.Registry();
client.collectDefaultMetrics({ register: registry });

export const eventsIngested = new client.Counter({
  name: "events_ingested_total", help: "Events accepted", labelNames: ["duplicate"], registers: [registry],
});
export const deliveriesTotal = new client.Counter({
  name: "deliveries_total", help: "Delivery attempt outcomes", labelNames: ["outcome"], registers: [registry],
});
export const deliveryLatency = new client.Histogram({
  name: "delivery_latency_seconds", help: "Endpoint response time",
  buckets: [0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10], registers: [registry],
});
new client.Gauge({
  name: "queue_jobs", help: "BullMQ jobs by state", labelNames: ["state"], registers: [registry],
  async collect() {
    const c = await deliveryQueue.getJobCounts("waiting", "active", "delayed", "failed");
    for (const [state, n] of Object.entries(c)) this.set({ state }, n);
  },
});
new client.Gauge({
  name: "dlq_size", help: "Jobs in the dead-letter queue", registers: [registry],
  async collect() { this.set(await dlq.count()); },
});
