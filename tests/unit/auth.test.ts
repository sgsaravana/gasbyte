import { describe, expect, it } from "bun:test";
import type { Db } from "../../src/db/client.ts";
import { SecretBox } from "../../src/core/crypto.ts";
import { mysqlConnectionOptions } from "../../src/connectors/mysql/common.ts";
import {
  ProxyAllowlist,
  authConfigFromEnv,
  authenticateRequest,
  principalFromHeader,
  principalMatches,
  roleForPrincipal,
} from "../../src/api/auth.ts";

const db = {} as Db;

describe("auth configuration", () => {
  it("defaults to token mode", () => {
    const config = authConfigFromEnv({});
    expect(config.mode).toBe("token");
    expect(config.header).toBe("X-Auth-Request-Email");
    expect(config.defaultRole).toBe("viewer");
    expect(config.allowToken).toBe(false);
  });

  it("reads proxy mode settings from the environment", () => {
    const config = authConfigFromEnv({
      GASBYTE_AUTH_MODE: "proxy",
      GASBYTE_AUTH_HEADER: "X-Goog-Authenticated-User-Email",
      GASBYTE_AUTH_TRUSTED_PROXIES: "10.0.0.0/8, ::1/128",
      GASBYTE_AUTH_ADMIN_EMAILS: "alice@example.com",
      GASBYTE_AUTH_EDITOR_EMAILS: "*@example.com, bob@other.test",
      GASBYTE_AUTH_DEFAULT_ROLE: "viewer",
      GASBYTE_AUTH_ALLOW_TOKEN: "true",
      GASBYTE_AUTH_SIGN_OUT_URL: "https://sso.example.com/oauth2/sign_out",
    });
    expect(config.mode).toBe("proxy");
    expect(config.header).toBe("X-Goog-Authenticated-User-Email");
    expect(config.allowToken).toBe(true);
    expect(config.signOutUrl).toBe("https://sso.example.com/oauth2/sign_out");
    expect(config.trustedProxies.allows("10.2.3.4")).toBe(true);
    expect(config.trustedProxies.allows("::1")).toBe(true);
    expect(config.trustedProxies.allows("192.0.2.1")).toBe(false);
    expect(roleForPrincipal(config, "alice@example.com")).toBe("admin");
    expect(roleForPrincipal(config, "carol@example.com")).toBe("editor");
    expect(roleForPrincipal(config, "bob@other.test")).toBe("editor");
    expect(roleForPrincipal(config, "dave@other.test")).toBe("viewer");
  });

  it("requires trusted proxies in proxy mode", () => {
    expect(() => authConfigFromEnv({ GASBYTE_AUTH_MODE: "proxy" })).toThrow(/TRUSTED_PROXIES/);
  });

  it("rejects invalid values", () => {
    expect(() => authConfigFromEnv({ GASBYTE_AUTH_MODE: "oauth" })).toThrow(/AUTH_MODE/);
    expect(() =>
      authConfigFromEnv({ GASBYTE_AUTH_MODE: "proxy", GASBYTE_AUTH_TRUSTED_PROXIES: "not-an-ip" }),
    ).toThrow(/TRUSTED_PROXIES/);
    expect(() =>
      authConfigFromEnv({ GASBYTE_AUTH_MODE: "proxy", GASBYTE_AUTH_TRUSTED_PROXIES: "10.0.0.0/33" }),
    ).toThrow(/TRUSTED_PROXIES/);
    expect(() => authConfigFromEnv({ GASBYTE_AUTH_DEFAULT_ROLE: "owner" })).toThrow(/DEFAULT_ROLE/);
    expect(() => authConfigFromEnv({ GASBYTE_AUTH_ALLOW_TOKEN: "maybe" })).toThrow(/ALLOW_TOKEN/);
    expect(() => authConfigFromEnv({ GASBYTE_AUTH_SIGN_OUT_URL: "javascript:alert(1)" })).toThrow(/SIGN_OUT_URL/);
  });
});

describe("proxy identities", () => {
  it("parses Google IAP and plain identities", () => {
    expect(principalFromHeader("accounts.google.com:Alice@Example.com")).toBe("alice@example.com");
    expect(principalFromHeader("bob@example.com, carol@example.com")).toBe("bob@example.com");
    expect(principalFromHeader(undefined)).toBeNull();
  });

  it("matches exact principals and globs", () => {
    expect(principalMatches("alice@example.com", "alice@example.com")).toBe(true);
    expect(principalMatches("*@example.com", "alice@example.com")).toBe(true);
    expect(principalMatches("*@example.com", "alice@other.test")).toBe(false);
    expect(principalMatches("ops+*@example.com", "ops+oncall@example.com")).toBe(true);
    expect(principalMatches("", "alice@example.com")).toBe(false);
  });

  it("handles IPv4, IPv6, and mapped addresses in the proxy allowlist", () => {
    const list = new ProxyAllowlist(["127.0.0.0/8", "::1/128", "10.1.2.3"]);
    expect(list.allows("127.0.0.1")).toBe(true);
    expect(list.allows("::ffff:127.0.0.1")).toBe(true);
    expect(list.allows("[::1]")).toBe(true);
    expect(list.allows("10.1.2.3")).toBe(true);
    expect(list.allows("10.1.2.4")).toBe(false);
    expect(list.allows(undefined)).toBe(false);
    expect(new ProxyAllowlist(["*"]).allows("203.0.113.9")).toBe(true);
  });
});

describe("request authentication", () => {
  const proxyConfig = authConfigFromEnv({
    GASBYTE_AUTH_MODE: "proxy",
    GASBYTE_AUTH_TRUSTED_PROXIES: "127.0.0.1/32",
    GASBYTE_AUTH_ADMIN_EMAILS: "admin@example.com",
    GASBYTE_AUTH_EDITOR_EMAILS: "*@example.com",
  });

  it("accepts a trusted proxy identity and maps its role", async () => {
    const admin = await authenticateRequest(db, undefined, proxyConfig, {
      remoteAddress: "127.0.0.1",
      identityHeader: "accounts.google.com:admin@example.com",
    });
    expect(admin.auth).toEqual({ role: "admin", actor: "admin@example.com" });

    const editor = await authenticateRequest(db, undefined, proxyConfig, {
      remoteAddress: "127.0.0.1",
      identityHeader: "user@example.com",
    });
    expect(editor.auth?.role).toBe("editor");
  });

  it("rejects untrusted peers and missing identity headers", async () => {
    const untrusted = await authenticateRequest(db, undefined, proxyConfig, {
      remoteAddress: "203.0.113.9",
      identityHeader: "admin@example.com",
    });
    expect(untrusted.auth).toBeNull();
    expect(untrusted.error).toMatch(/trusted authentication proxy/);

    const missing = await authenticateRequest(db, undefined, proxyConfig, { remoteAddress: "127.0.0.1" });
    expect(missing.auth).toBeNull();
    expect(missing.error).toMatch(/X-Auth-Request-Email/);
  });

  it("only accepts bearer tokens in proxy mode when enabled", async () => {
    const denied = await authenticateRequest(db, "env-token", proxyConfig, {
      bearerToken: "env-token",
      remoteAddress: "203.0.113.9",
    });
    expect(denied.auth).toBeNull();

    const allowedConfig = authConfigFromEnv({
      GASBYTE_AUTH_MODE: "proxy",
      GASBYTE_AUTH_TRUSTED_PROXIES: "127.0.0.1/32",
      GASBYTE_AUTH_ALLOW_TOKEN: "true",
    });
    const allowed = await authenticateRequest(db, "env-token", allowedConfig, {
      bearerToken: "env-token",
      remoteAddress: "203.0.113.9",
    });
    expect(allowed.auth).toEqual({ role: "admin", actor: "env-token" });
  });

  it("rejects the shipped placeholder encryption key", () => {
    expect(() =>
      SecretBox.fromEnvironment({
        env: {
          GASBYTE_SECRET_KEY: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        },
        dataDir: "/tmp/unused-gasbyte-test",
      }),
    ).toThrow(/example value/);
  });

  it("enforces TLS certificate verification when SSL is enabled", () => {
    const options = mysqlConnectionOptions({
      host: "127.0.0.1",
      database: "app",
      user: "reader",
      ssl: true,
    });
    expect(options.ssl).toEqual({ rejectUnauthorized: true });

    const ca = "-----BEGIN CERTIFICATE-----\nprivate-ca\n-----END CERTIFICATE-----";
    const withCa = mysqlConnectionOptions({
      host: "127.0.0.1",
      database: "app",
      user: "reader",
      ssl: true,
      ssl_ca: `\n${ca}\n`,
    });
    expect(withCa.ssl).toEqual({ rejectUnauthorized: true, ca });

    const caOnly = mysqlConnectionOptions({
      host: "127.0.0.1",
      database: "app",
      user: "reader",
      ssl_ca: ca,
    });
    expect(caOnly.ssl).toEqual({ rejectUnauthorized: true, ca });
  });

  it("preserves token and disabled modes", async () => {
    const tokenConfig = authConfigFromEnv({});
    expect(
      (await authenticateRequest(db, "env-token", tokenConfig, { bearerToken: "env-token" })).auth,
    ).toEqual({ role: "admin", actor: "env-token" });
    const missingToken = await authenticateRequest(db, undefined, tokenConfig, {});
    expect(missingToken.auth).toBeNull();
    expect(missingToken.error).toMatch(/API token/);

    const noneConfig = authConfigFromEnv({ GASBYTE_AUTH_MODE: "none" });
    expect((await authenticateRequest(db, "env-token", noneConfig, {})).auth).toEqual({
      role: "admin",
      actor: "anonymous",
    });
  });
});
