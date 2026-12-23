import { createHash, timingSafeEqual } from "node:crypto";
import { BlockList, isIP } from "node:net";
import type { Db } from "../db/client.ts";
import { findTokenByHash, touchApiToken } from "../db/repo.ts";

export type Role = "viewer" | "editor" | "admin";
export type AuthMode = "token" | "proxy" | "none";

export interface AuthContext {
  role: Role;
  actor: string;
  tokenId?: string;
}

declare module "fastify" {
  interface FastifyRequest {
    auth: AuthContext | null;
  }
}

export interface AuthConfig {
  mode: AuthMode;
  /** Header carrying the authenticated identity when mode is proxy. */
  header: string;
  /** Peers allowed to supply the identity header. */
  trustedProxies: ProxyAllowlist;
  adminPrincipals: string[];
  editorPrincipals: string[];
  defaultRole: Role;
  /** Accept bearer tokens in addition to the proxy identity. */
  allowToken: boolean;
  signOutUrl: string | null;
}

const RANK: Record<Role, number> = { viewer: 1, editor: 2, admin: 3 };
const MODES: AuthMode[] = ["token", "proxy", "none"];
const DEFAULT_HEADER = "X-Auth-Request-Email";
const HEADER_PATTERN = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;
const DEFAULT_TOKEN_TOUCH_INTERVAL_MS = 60_000;
const TOKEN_TOUCH_MAX_ENTRIES = 10_000;
const lastTokenTouch = new Map<string, number>();

/** Interval between `last_used_at` writes per token; <= 0 touches on every request. */
export function tokenTouchIntervalMs(env: NodeJS.ProcessEnv = process.env): number {
  const raw = env.GASBYTE_TOKEN_TOUCH_INTERVAL_MS;
  if (raw === undefined || raw.trim() === "") return DEFAULT_TOKEN_TOUCH_INTERVAL_MS;
  const parsed = Number(raw);
  if (!Number.isFinite(parsed)) return DEFAULT_TOKEN_TOUCH_INTERVAL_MS;
  if (parsed <= 0) return 0;
  return parsed;
}

function shouldTouchToken(id: string, now: number): boolean {
  const interval = tokenTouchIntervalMs();
  if (interval <= 0) return true;
  const last = lastTokenTouch.get(id);
  if (last !== undefined && now - last < interval) return false;
  lastTokenTouch.delete(id);
  lastTokenTouch.set(id, now);
  if (lastTokenTouch.size > TOKEN_TOUCH_MAX_ENTRIES) {
    const cutoff = now - interval;
    for (const [key, timestamp] of lastTokenTouch) {
      if (lastTokenTouch.size <= TOKEN_TOUCH_MAX_ENTRIES) break;
      if (timestamp <= cutoff) lastTokenTouch.delete(key);
    }
    while (lastTokenTouch.size > TOKEN_TOUCH_MAX_ENTRIES) {
      const oldest = lastTokenTouch.keys().next().value;
      if (oldest === undefined) break;
      lastTokenTouch.delete(oldest);
    }
  }
  return true;
}

export function hashToken(token: string): string {
  return createHash("sha256").update(token).digest("hex");
}

export function can(role: Role, required: Role): boolean {
  return RANK[role] >= RANK[required];
}

function constantTimeEqual(expected: string, provided: string): boolean {
  const a = Buffer.from(expected);
  const b = Buffer.from(provided);
  if (a.length !== b.length) return false;
  return timingSafeEqual(a, b);
}

function normalizePeerAddress(address: string): string {
  let value = address.trim();
  if (value.startsWith("[")) {
    const end = value.indexOf("]");
    if (end !== -1) value = value.slice(1, end);
  }
  const zone = value.indexOf("%");
  if (zone !== -1) value = value.slice(0, zone);
  if (value.startsWith("::ffff:")) {
    const mapped = value.slice(7);
    if (isIP(mapped) === 4) return mapped;
  }
  return value;
}

/** CIDR/IP allowlist for the reverse proxy that injects the identity header. */
export class ProxyAllowlist {
  readonly allowAll: boolean;
  private readonly list = new BlockList();

  constructor(entries: string[]) {
    this.allowAll = entries.some((entry) => entry.trim() === "*");
    for (const rawEntry of entries) {
      const entry = rawEntry.trim();
      if (!entry || entry === "*") continue;
      const slash = entry.lastIndexOf("/");
      const address = normalizePeerAddress(slash === -1 ? entry : entry.slice(0, slash));
      const family = isIP(address);
      if (family === 0) {
        throw new Error(`GASBYTE_AUTH_TRUSTED_PROXIES contains an invalid address: "${entry}"`);
      }
      const type = family === 4 ? "ipv4" : "ipv6";
      if (slash === -1) {
        this.list.addAddress(address, type);
        continue;
      }
      const prefix = Number(entry.slice(slash + 1));
      const max = family === 4 ? 32 : 128;
      if (!Number.isInteger(prefix) || prefix < 0 || prefix > max) {
        throw new Error(`GASBYTE_AUTH_TRUSTED_PROXIES contains an invalid prefix: "${entry}"`);
      }
      this.list.addSubnet(address, prefix, type);
    }
  }

  allows(address: string | undefined): boolean {
    if (this.allowAll) return true;
    if (!address) return false;
    const peer = normalizePeerAddress(address);
    const family = isIP(peer);
    if (family === 0) return false;
    return this.list.check(peer, family === 4 ? "ipv4" : "ipv6");
  }
}

function parseRole(value: string | undefined, name: string): Role {
  const role = (value ?? "viewer").trim().toLowerCase();
  if (role !== "viewer" && role !== "editor" && role !== "admin") {
    throw new Error(`${name} must be viewer, editor, or admin`);
  }
  return role;
}

function parseBoolean(value: string | undefined, fallback: boolean, name: string): boolean {
  if (value === undefined || value.trim() === "") return fallback;
  const normalized = value.trim().toLowerCase();
  if (["1", "true", "yes", "on"].includes(normalized)) return true;
  if (["0", "false", "no", "off"].includes(normalized)) return false;
  throw new Error(`${name} must be true or false`);
}

export function parsePrincipalList(value: string | undefined): string[] {
  if (!value) return [];
  return value
    .split(/[\s,]+/)
    .map((entry) => entry.trim().toLowerCase())
    .filter((entry) => entry.length > 0);
}

function parseSignOutUrl(value: string | undefined): string | null {
  if (!value || value.trim() === "") return null;
  let url: URL;
  try {
    url = new URL(value.trim());
  } catch {
    throw new Error("GASBYTE_AUTH_SIGN_OUT_URL must be an absolute http(s) URL");
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    throw new Error("GASBYTE_AUTH_SIGN_OUT_URL must be an absolute http(s) URL");
  }
  return url.toString();
}

/** Environment-driven auth settings shared by the API process. */
export function authConfigFromEnv(env: NodeJS.ProcessEnv = process.env): AuthConfig {
  const modeValue = (env.GASBYTE_AUTH_MODE ?? "token").trim().toLowerCase();
  if (!MODES.includes(modeValue as AuthMode)) {
    throw new Error(`GASBYTE_AUTH_MODE must be one of ${MODES.join(", ")}`);
  }
  const mode = modeValue as AuthMode;

  const header = (env.GASBYTE_AUTH_HEADER ?? DEFAULT_HEADER).trim();
  if (!HEADER_PATTERN.test(header)) {
    throw new Error("GASBYTE_AUTH_HEADER must be a valid HTTP header name");
  }

  const proxyEntries = parsePrincipalList(env.GASBYTE_AUTH_TRUSTED_PROXIES);
  if (mode === "proxy" && proxyEntries.length === 0) {
    throw new Error(
      "GASBYTE_AUTH_TRUSTED_PROXIES is required when GASBYTE_AUTH_MODE=proxy; list the ingress/proxy CIDRs or use * on a trusted network",
    );
  }

  return {
    mode,
    header,
    trustedProxies: new ProxyAllowlist(proxyEntries),
    adminPrincipals: parsePrincipalList(env.GASBYTE_AUTH_ADMIN_EMAILS),
    editorPrincipals: parsePrincipalList(env.GASBYTE_AUTH_EDITOR_EMAILS),
    defaultRole: parseRole(env.GASBYTE_AUTH_DEFAULT_ROLE, "GASBYTE_AUTH_DEFAULT_ROLE"),
    allowToken: parseBoolean(env.GASBYTE_AUTH_ALLOW_TOKEN, false, "GASBYTE_AUTH_ALLOW_TOKEN"),
    signOutUrl: parseSignOutUrl(env.GASBYTE_AUTH_SIGN_OUT_URL),
  };
}

/** Deterministic default used by embedders and tests that do not supply auth settings. */
export function tokenAuthConfig(): AuthConfig {
  return authConfigFromEnv({});
}

/**
 * Extract the identity from a proxy-injected header. Google IAP prefixes the
 * email with `accounts.google.com:`; other proxies send the bare principal.
 */
export function principalFromHeader(value: string | string[] | undefined): string | null {
  const raw = Array.isArray(value) ? value[0] : value;
  if (!raw) return null;
  const first = raw.split(",")[0]?.trim();
  if (!first) return null;
  const principal = /^accounts\.google\.com:/i.test(first) ? first.slice("accounts.google.com:".length).trim() : first;
  return principal.toLowerCase() || null;
}

/** Match exact principals or glob patterns such as `*@example.com`. */
export function principalMatches(pattern: string, principal: string): boolean {
  const candidate = pattern.trim().toLowerCase();
  if (!candidate) return false;
  if (!candidate.includes("*")) return candidate === principal;
  const escaped = candidate.replace(/[.+?^${}()|[\]\\]/g, "\\$&").replace(/\*/g, ".*");
  return new RegExp(`^${escaped}$`).test(principal);
}

export function roleForPrincipal(config: AuthConfig, principal: string): Role {
  if (config.adminPrincipals.some((pattern) => principalMatches(pattern, principal))) return "admin";
  if (config.editorPrincipals.some((pattern) => principalMatches(pattern, principal))) return "editor";
  return config.defaultRole;
}

export async function authenticate(
  db: Db,
  envToken: string | undefined,
  token: string | undefined,
): Promise<AuthContext | null> {
  if (!token) return null;
  if (envToken && constantTimeEqual(envToken, token)) {
    return { role: "admin", actor: "env-token" };
  }
  const row = await findTokenByHash(db, hashToken(token));
  if (!row) return null;
  if (shouldTouchToken(row.id, Date.now())) {
    const marker = lastTokenTouch.get(row.id);
    void touchApiToken(db, row.id).catch(() => {
      if (lastTokenTouch.get(row.id) === marker) lastTokenTouch.delete(row.id);
    });
  }
  return { role: row.role, actor: `token:${row.name}`, tokenId: row.id };
}

export interface RequestAuthInput {
  bearerToken?: string;
  remoteAddress?: string;
  identityHeader?: string | string[];
}

export interface RequestAuthResult {
  auth: AuthContext | null;
  error?: string;
}

/**
 * Resolve the caller for a request. Proxy mode trusts the identity header only
 * when the peer is a configured proxy; token mode preserves bearer behavior.
 */
export async function authenticateRequest(
  db: Db,
  envToken: string | undefined,
  config: AuthConfig,
  input: RequestAuthInput,
): Promise<RequestAuthResult> {
  if (config.mode === "none") {
    return { auth: { role: "admin", actor: "anonymous" } };
  }

  if (config.mode === "proxy") {
    if (config.allowToken && input.bearerToken) {
      const tokenAuth = await authenticate(db, envToken, input.bearerToken);
      if (tokenAuth) return { auth: tokenAuth };
    }
    if (!config.trustedProxies.allows(input.remoteAddress)) {
      return { auth: null, error: "request did not arrive through a trusted authentication proxy" };
    }
    const principal = principalFromHeader(input.identityHeader);
    if (!principal) {
      return { auth: null, error: `missing ${config.header} from authentication proxy` };
    }
    return { auth: { role: roleForPrincipal(config, principal), actor: principal } };
  }

  const auth = await authenticate(db, envToken, input.bearerToken);
  return auth ? { auth } : { auth: null, error: "invalid or missing API token" };
}

/**
 * Central route policy: admin-only operational endpoints, read-only for viewers,
 * everything else mutating requires editor.
 */
export function requiredRole(method: string, url: string): Role {
  const path = url.split("?")[0] ?? url;
  if (path.startsWith("/api/tokens") || path.startsWith("/api/audit") || path.startsWith("/api/backup")) {
    return "admin";
  }
  if (method === "GET" || method === "HEAD") return "viewer";
  // Editors may reference secrets in sources, but only admins manage the secrets themselves.
  if (path === "/api/secrets" || path.startsWith("/api/secrets/")) return "admin";
  // Transform models execute arbitrary SQL with destination credentials.
  if (
    /^\/api\/connections\/[^/]+\/transforms(?:\/run)?$/.test(path) ||
    /^\/api\/transforms\/[^/]+$/.test(path)
  ) {
    return "admin";
  }
  return "editor";
}
