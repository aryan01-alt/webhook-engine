/** Exponential backoff with "equal jitter": delay in [exp/2, exp]. attempt is 1-based. */
export function computeBackoff(attempt: number, baseMs: number, capMs: number, rand = Math.random): number {
  const exp = Math.min(capMs, baseMs * 2 ** (attempt - 1));
  return Math.floor(exp / 2 + rand() * (exp / 2));
}

/** Retry-After can be seconds or an HTTP date. Returns ms or undefined. */
export function parseRetryAfter(value: string | undefined, now = Date.now()): number | undefined {
  if (!value) return undefined;
  const secs = Number(value);
  if (Number.isFinite(secs)) return Math.max(0, secs * 1000);
  const date = Date.parse(value);
  return Number.isNaN(date) ? undefined : Math.max(0, date - now);
}

/** Retry network errors, 5xx, 408, 429. Everything else 4xx is permanent. */
export function isRetryableStatus(code: number): boolean {
  return code >= 500 || code === 408 || code === 429;
}
