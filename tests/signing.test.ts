import { describe, expect, it } from "vitest";
import { sign, verify } from "../src/signing.js";

describe("hmac signing", () => {
  const secret = "whsec_test", body = '{"a":1}';
  const now = 1_700_000_000;
  it("verifies a valid signature", () => {
    expect(verify(secret, sign(secret, now, body), body, 300, now * 1000)).toBe(true);
  });
  it("rejects a tampered body", () => {
    expect(verify(secret, sign(secret, now, body), '{"a":2}', 300, now * 1000)).toBe(false);
  });
  it("rejects a wrong secret", () => {
    expect(verify("other", sign(secret, now, body), body, 300, now * 1000)).toBe(false);
  });
  it("rejects replays outside the tolerance window", () => {
    expect(verify(secret, sign(secret, now, body), body, 300, (now + 301) * 1000)).toBe(false);
  });
  it("rejects malformed headers", () => {
    expect(verify(secret, "garbage", body)).toBe(false);
  });
});
