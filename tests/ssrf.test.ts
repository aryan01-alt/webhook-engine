import { beforeAll, describe, expect, it } from "vitest";
import { config } from "../src/config.js";
import { assertSafeUrl } from "../src/ssrf.js";

// These tests assert the guard is ON, regardless of the developer's shell (e.g. ALLOW_PRIVATE_TARGETS=true).
beforeAll(() => { config.allowPrivateTargets = false; });

describe("ssrf guard", () => {
  for (const u of ["https://127.0.0.1/x", "https://10.1.2.3/x", "https://169.254.169.254/latest/meta-data",
    "https://192.168.0.5/", "https://[::1]/", "https://[::ffff:127.0.0.1]/"])
    it(`blocks ${u}`, async () => { await expect(assertSafeUrl(u)).rejects.toThrow(); });
  it("blocks non-http schemes", async () => { await expect(assertSafeUrl("file:///etc/passwd")).rejects.toThrow(); });
  it("requires https", async () => { await expect(assertSafeUrl("http://93.184.216.34/")).rejects.toThrow(); });
  it("allows a public IP over https", async () => { await expect(assertSafeUrl("https://93.184.216.34/")).resolves.toBeUndefined(); });
});
