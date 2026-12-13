import { Queue } from "bullmq";
import { Redis } from "ioredis";
import { config } from "./config.js";

export const connection = new Redis(config.redisUrl, { maxRetriesPerRequest: null });
export const deliveryQueue = new Queue("deliveries", { connection });
export const dlq = new Queue("deliveries-dlq", { connection });

/** jobId = deliveryId, so duplicate enqueues (API + sweeper) collapse into one job. */
export function enqueueDelivery(deliveryId: string) {
  return deliveryQueue.add("deliver", { deliveryId }, {
    jobId: deliveryId,
    attempts: config.maxAttempts,
    backoff: { type: "custom" },
    removeOnComplete: 1000,
    removeOnFail: 1000,
  });
}

/** Manual retry / replay: clear any stale job with the same id first. */
export async function requeue(deliveryId: string) {
  const old = await deliveryQueue.getJob(deliveryId);
  if (old) { try { await old.remove(); } catch { /* active job: let it finish */ } }
  return enqueueDelivery(deliveryId);
}
