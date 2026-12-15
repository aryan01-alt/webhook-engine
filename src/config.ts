const env = process.env;
export const config = {
  databaseUrl: env.DATABASE_URL ?? "postgres://postgres:dev@localhost:5432/webhooks",
  redisUrl: env.REDIS_URL ?? "redis://localhost:6379",
  port: Number(env.PORT ?? 3000),
  metricsPort: Number(env.METRICS_PORT ?? 9100),
  encKey: env.SECRET_ENC_KEY || "0".repeat(64),
  maxAttempts: Number(env.MAX_ATTEMPTS ?? 8),
  backoffBaseMs: Number(env.BACKOFF_BASE_MS ?? 5000),
  backoffCapMs: Number(env.BACKOFF_CAP_MS ?? 6 * 60 * 60 * 1000),
  workerConcurrency: Number(env.WORKER_CONCURRENCY ?? 20),
  maxEndpointConcurrency: Number(env.MAX_ENDPOINT_CONCURRENCY ?? 5),
  requestTimeoutMs: Number(env.REQUEST_TIMEOUT_MS ?? 10_000),
  allowPrivateTargets: env.ALLOW_PRIVATE_TARGETS === "true",
  breakerThreshold: Number(env.BREAKER_THRESHOLD ?? 50),
  sweepIntervalMs: Number(env.SWEEP_INTERVAL_MS ?? 30_000),
  rateLimitPerSec: Number(env.RATE_LIMIT_PER_SEC ?? 1000),
  maxPayloadBytes: 256 * 1024,
};
if (!/^[0-9a-fA-F]{64}$/.test(config.encKey)) {
  throw new Error(
    "SECRET_ENC_KEY must be exactly 64 hex characters (32 bytes). Generate one with: openssl rand -hex 32"
  );
}
if (env.NODE_ENV === "production") {
  if (!env.SECRET_ENC_KEY) throw new Error("SECRET_ENC_KEY is required in production");
  if (config.allowPrivateTargets) throw new Error("ALLOW_PRIVATE_TARGETS must be false in production");
}