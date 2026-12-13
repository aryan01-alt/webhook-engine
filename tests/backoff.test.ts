import { describe, expect, it } from "vitest";
import { computeBackoff, isRetryableStatus, parseRetryAfter } from "../src/backoff.js";

describe("backoff", () => {
  it("grows exponentially (no jitter at rand=1)", () => {
    expect([1, 2, 3, 4].map((n) => computeBackoff(n, 5000, 1e9, () => 1))).toEqual([5000, 10000, 20000, 40000]);
  });
  it("applies equal jitter bounds", () => {
    expect(computeBackoff(3, 5000, 1e9, () => 0)).toBe(10000);
    expect(computeBackoff(3, 5000, 1e9, () => 1)).toBe(20000);
  });
  it("respects the cap", () => {
    expect(computeBackoff(20, 5000, 60000, () => 1)).toBe(60000);
  });
  it("classifies statuses", () => {
    for (const c of [500, 502, 503, 408, 429]) expect(isRetryableStatus(c)).toBe(true);
    for (const c of [400, 401, 403, 404, 410]) expect(isRetryableStatus(c)).toBe(false);
  });
  it("parses Retry-After", () => {
    expect(parseRetryAfter("30")).toBe(30000);
    expect(parseRetryAfter(undefined)).toBeUndefined();
    expect(parseRetryAfter(new Date(10_000).toUTCString(), 0)).toBe(10000);
  });
});
