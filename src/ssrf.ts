import dns from "node:dns/promises";
import net from "node:net";
import { config } from "./config.js";

const blocked = new net.BlockList();
for (const [addr, bits] of [
  ["0.0.0.0", 8], ["10.0.0.0", 8], ["100.64.0.0", 10], ["127.0.0.0", 8],
  ["169.254.0.0", 16], ["172.16.0.0", 12], ["192.168.0.0", 16], ["224.0.0.0", 4],
] as const) blocked.addSubnet(addr, bits, "ipv4");
for (const [addr, bits] of [["::1", 128], ["fc00::", 7], ["fe80::", 10]] as const)
  blocked.addSubnet(addr, bits, "ipv6");

function isBlockedIp(ip: string): boolean {
  let addr = ip.toLowerCase();
  // IPv4-mapped IPv6, either dotted (::ffff:1.2.3.4) or hex (::ffff:7f00:1, as URL() normalizes it)
  const hex = /^::ffff:([0-9a-f]{1,4}):([0-9a-f]{1,4})$/.exec(addr);
  if (hex) {
    const hi = parseInt(hex[1]!, 16), lo = parseInt(hex[2]!, 16);
    addr = `${hi >> 8}.${hi & 255}.${lo >> 8}.${lo & 255}`;
  } else if (addr.startsWith("::ffff:")) addr = addr.slice(7);
  return blocked.check(addr, net.isIP(addr) === 6 ? "ipv6" : "ipv4");
}

/**
 * Rejects URLs that resolve to private/internal addresses.
 * NOTE: resolving here and again at connect time leaves a DNS-rebinding window;
 * for full protection, pin the resolved IP in the HTTP client's `connect.lookup`.
 */
export async function assertSafeUrl(raw: string): Promise<void> {
  let u: URL;
  try { u = new URL(raw); } catch { throw new Error("invalid URL"); }
  if (u.protocol !== "https:" && u.protocol !== "http:") throw new Error("only http(s) URLs allowed");
  if (config.allowPrivateTargets) return;
  if (u.protocol !== "https:") throw new Error("https required");
  const host = u.hostname.replace(/^\[|\]$/g, "");
  const addrs = await dns.lookup(host, { all: true });
  if (addrs.length === 0) throw new Error("host does not resolve");
  for (const a of addrs) if (isBlockedIp(a.address)) throw new Error(`target resolves to blocked address ${a.address}`);
}
