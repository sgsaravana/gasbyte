import { lookup } from "node:dns/promises";
import { BlockList, isIP } from "node:net";
import { ConnectorError } from "./errors.ts";

/** Non-retryable policy rejection for a blocked outbound target. */
export class BlockedTargetError extends ConnectorError {
  constructor(message: string) {
    super("config", message, { retryable: false });
    this.name = "BlockedTargetError";
  }
}

const BLOCKED_IPV4 = new BlockList();
for (const [subnet, prefix] of [
  ["0.0.0.0", 8],
  ["10.0.0.0", 8],
  ["100.64.0.0", 10],
  ["127.0.0.0", 8],
  ["169.254.0.0", 16],
  ["172.16.0.0", 12],
  ["192.0.0.0", 24],
  ["192.0.2.0", 24],
  ["192.168.0.0", 16],
  ["198.18.0.0", 15],
  ["198.51.100.0", 24],
  ["203.0.113.0", 24],
  ["224.0.0.0", 4],
  ["240.0.0.0", 4],
] as const) {
  BLOCKED_IPV4.addSubnet(subnet, prefix, "ipv4");
}

const BLOCKED_IPV6 = new BlockList();
for (const [subnet, prefix] of [
  ["::", 128],
  ["::1", 128],
  ["64:ff9b::", 96],
  ["64:ff9b:1::", 48],
  ["100::", 64],
  ["2001::", 32],
  ["2001:2::", 48],
  ["2001:db8::", 32],
  ["2002::", 16],
  ["fc00::", 7],
  ["fe80::", 10],
  ["ff00::", 8],
] as const) {
  BLOCKED_IPV6.addSubnet(subnet, prefix, "ipv6");
}

function normalizeHost(address: string): string {
  let value = address.trim();
  if (value.startsWith("[")) {
    const end = value.indexOf("]");
    if (end !== -1) value = value.slice(1, end);
  }
  const zone = value.indexOf("%");
  if (zone !== -1) value = value.slice(0, zone);
  return value.toLowerCase();
}

export function isBlockedAddress(address: string): boolean {
  const value = normalizeHost(address);
  const mapped = value.startsWith("::ffff:") ? value.slice("::ffff:".length) : value;
  if (isIP(mapped) === 4) return BLOCKED_IPV4.check(mapped, "ipv4");
  const family = isIP(value);
  if (family === 4) return BLOCKED_IPV4.check(value, "ipv4");
  if (family === 6) return BLOCKED_IPV6.check(value, "ipv6");
  return true;
}

export function sameOrigin(a: URL | string, b: URL | string): boolean {
  const left = a instanceof URL ? a : new URL(a);
  const right = b instanceof URL ? b : new URL(b);
  return left.protocol === right.protocol && left.host === right.host;
}

/** Operator-controlled opt-in for HTTP connectors that target internal services. */
export function connectorAllowsPrivateNetwork(env: NodeJS.ProcessEnv = process.env): boolean {
  const raw = (env.GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK ?? "").trim().toLowerCase();
  return ["1", "true", "yes", "on"].includes(raw);
}

export async function assertSafeOutboundUrl(
  rawUrl: string | URL,
  options: { allowPrivateNetwork?: boolean; label?: string } = {},
): Promise<URL> {
  const label = options.label ?? "url";
  let url: URL;
  try {
    url = rawUrl instanceof URL ? new URL(rawUrl.toString()) : new URL(rawUrl);
  } catch {
    throw new BlockedTargetError(`${label} is not a valid URL`);
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    throw new BlockedTargetError(`${label} must be http(s)`);
  }
  if (options.allowPrivateNetwork) return url;

  const host = normalizeHost(url.hostname);
  if (isIP(host) !== 0) {
    if (isBlockedAddress(host)) throw new BlockedTargetError(`blocked private ${label} address ${host}`);
    return url;
  }
  let addresses: Array<{ address: string }>;
  try {
    addresses = await lookup(host, { all: true, verbatim: true });
  } catch {
    throw new ConnectorError("transient", `${label} host ${host} did not resolve`);
  }
  if (addresses.length === 0) throw new ConnectorError("transient", `${label} host ${host} did not resolve`);
  for (const entry of addresses) {
    if (isBlockedAddress(entry.address)) {
      throw new BlockedTargetError(`blocked private ${label} address ${entry.address}`);
    }
  }
  return url;
}
