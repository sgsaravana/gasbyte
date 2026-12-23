import { afterAll, beforeAll, beforeEach, describe, expect, it } from "bun:test";
import type { FastifyInstance } from "fastify";
import type { Db } from "../../src/db/client.ts";
import type { TestEnv } from "../helpers/env.ts";
import { startEnv } from "../helpers/env.ts";
import { buildServer } from "../../src/api/server.ts";
import { hashToken, requiredRole } from "../../src/api/auth.ts";
import { auditActionName, isAuditExempt } from "../../src/api/audit.ts";
import { flushAuditUpdates } from "../../src/api/audit-buffer.ts";
import { createApiToken } from "../../src/db/repo.ts";

let env: TestEnv;
let app: FastifyInstance;
const token = "audit-token";
const viewerToken = "audit-viewer-token";
const editorToken = "audit-editor-token";
const auth = { authorization: `Bearer ${token}` };
const viewerAuth = { authorization: `Bearer ${viewerToken}` };
const editorAuth = { authorization: `Bearer ${editorToken}` };

interface AuditRecord {
  id: number;
  actor: string;
  role: string | null;
  auth_mode: string | null;
  action: string;
  object_type: string | null;
  object_id: string | null;
  detail: unknown;
  method: string | null;
  path: string | null;
  status: number | null;
  request_id: string | null;
  duration_ms: number | null;
}

async function auditRows(): Promise<AuditRecord[]> {
  await flushAuditUpdates(env.db);
  return (await env.db.query<AuditRecord>("select * from audit_log order by id")).rows;
}

type ApiMethod = "GET" | "POST" | "PUT" | "PATCH" | "DELETE";

const PROBE_UUID = "00000000-0000-4000-8000-000000000000";

/** Every route Fastify registered, excluding the automatic HEAD companion. */
function registeredApiRoutes(): { method: ApiMethod; path: string }[] {
  const routes: { method: ApiMethod; path: string }[] = [];
  const stack: string[] = [];
  for (const line of app.printRoutes({ commonPrefix: false }).split("\n")) {
    const branch = line.match(/^(.*?)(?:├──|└──)\s+(\S+)(?:\s+\(([^)]+)\))?\s*$/);
    if (!branch) continue;
    // One nesting level is four prefix characters ("│   " or "    ").
    const depth = Math.floor(branch[1]!.length / 4);
    const segment = branch[2]!;
    const path = depth === 0 ? segment : `${stack[depth - 1] ?? ""}${segment}`;
    stack.length = depth + 1;
    stack[depth] = path;
    if (!branch[3]) continue;
    for (const candidate of branch[3].split(",")) {
      const method = candidate.trim();
      if (method === "GET" || method === "POST" || method === "PUT" || method === "PATCH" || method === "DELETE") {
        routes.push({ method, path });
      }
    }
  }
  return routes;
}

/** Replace path parameters with values that make every handler fail fast. */
function probeUrl(path: string): string {
  return path
    .replace(/:id/g, PROBE_UUID)
    .replace(/:name/g, "probe")
    .replace(/:key/g, "probe")
    .replace(/:namespace/g, "public")
    .replace(/:stream/g, "events");
}

function probe(method: ApiMethod, path: string, headers: Record<string, string>) {
  return app.inject({
    method,
    url: probeUrl(path),
    headers,
    ...(method === "GET" ? {} : { payload: {} }),
  });
}

describe("audit logging", () => {
  beforeAll(async () => {
    env = await startEnv();
    await createApiToken(env.db, env.workspace.id, {
      name: "audit-viewer",
      role: "viewer",
      tokenHash: hashToken(viewerToken),
    });
    await createApiToken(env.db, env.workspace.id, {
      name: "audit-editor",
      role: "editor",
      tokenHash: hashToken(editorToken),
    });
    app = await buildServer({
      db: env.db,
      secretBox: env.secretBox,
      workspaceId: env.workspace.id,
      apiToken: token,
      logger: false,
      webRoot: "/nonexistent",
    });
  }, 120_000);

  beforeEach(async () => {
    await env.db.query("delete from audit_log");
  });

  afterAll(async () => {
    await app?.close();
    await env?.stop();
  });

  it("audits a successful read with actor, role, mode, path, and status", async () => {
    const response = await app.inject({ method: "GET", url: "/api/connections", headers: auth });
    expect(response.statusCode).toBe(200);

    const rows = await auditRows();
    const row = rows.find((record) => record.action === "connection.list")!;
    expect(row).toMatchObject({
      actor: "env-token",
      role: "admin",
      auth_mode: "token",
      method: "GET",
      path: "/api/connections",
      status: 200,
      object_type: "connection",
    });
    expect(row.request_id).toBeTruthy();
    expect(row.duration_ms).toBeGreaterThanOrEqual(0);
  });

  it("audits authentication failures", async () => {
    const response = await app.inject({ method: "GET", url: "/api/connections" });
    expect(response.statusCode).toBe(401);

    const rows = await auditRows();
    expect(rows.find((row) => row.status === 401)).toMatchObject({
      actor: "anonymous",
      role: null,
      auth_mode: "token",
      action: "connection.list",
      method: "GET",
      path: "/api/connections",
    });
  });

  it("audits authorization denials", async () => {
    const response = await app.inject({ method: "GET", url: "/api/tokens", headers: viewerAuth });
    expect(response.statusCode).toBe(403);

    const rows = await auditRows();
    expect(rows.find((row) => row.status === 403)).toMatchObject({
      actor: "token:audit-viewer",
      role: "viewer",
      auth_mode: "token",
      action: "token.list",
      path: "/api/tokens",
    });
  });

  it("enriches a mutation with its semantic action without a duplicate row", async () => {
    const response = await app.inject({
      method: "POST",
      url: "/api/sources",
      headers: auth,
      payload: { name: "audit-source", connector: "source-postgres", config: { url: env.url, schemas: ["src"] } },
    });
    expect(response.statusCode).toBe(201);
    const source = JSON.parse(response.body) as { source: { id: string } };

    const rows = await auditRows();
    const matching = rows.filter((row) => row.method === "POST" && row.path === "/api/sources");
    expect(matching).toHaveLength(1);
    expect(matching[0]).toMatchObject({
      action: "source.create",
      object_type: "source",
      object_id: source.source.id,
      actor: "env-token",
      role: "admin",
      status: 201,
    });
  });

  it("audits failed mutations with the failed status", async () => {
    const response = await app.inject({
      method: "POST",
      url: "/api/sources",
      headers: auth,
      payload: { connector: "source-postgres", config: {} },
    });
    expect(response.statusCode).toBe(400);

    const rows = await auditRows();
    const matching = rows.filter((row) => row.method === "POST" && row.path === "/api/sources");
    expect(matching).toHaveLength(1);
    expect(matching[0]).toMatchObject({ action: "source.create", status: 400 });
  });

  it("redacts sensitive query values and does not store secret values", async () => {
    await app.inject({ method: "GET", url: "/api/connections?token=query-secret", headers: auth });
    await app.inject({
      method: "POST",
      url: "/api/secrets",
      headers: auth,
      payload: { name: "audit-secret", value: "body-secret-value", kind: "string" },
    });
    const rotated = await app.inject({
      method: "PATCH",
      url: "/api/secrets/audit-secret",
      headers: auth,
      payload: { value: "rotated-secret-value" },
    });
    expect(rotated.statusCode).toBe(200);

    const rows = await auditRows();
    const secretUpdate = rows.find(
      (row) => row.action === "secret.update" && row.object_id === "audit-secret",
    );
    expect(secretUpdate?.detail).toEqual({ fields: ["value"] });
    const read = rows.find((row) => row.path === "/api/connections")!;
    expect(JSON.stringify(read.detail)).toContain("[redacted]");
    expect(JSON.stringify(read.detail)).not.toContain("query-secret");
    expect(JSON.stringify(rows)).not.toContain("body-secret-value");
    expect(JSON.stringify(rows)).not.toContain("rotated-secret-value");
  });

  it("supports filtered and paginated audit queries", async () => {
    await app.inject({ method: "GET", url: "/api/connections", headers: auth });
    await app.inject({ method: "GET", url: "/api/connections", headers: auth });
    await app.inject({ method: "GET", url: "/api/connections", headers: auth });

    const first = await app.inject({
      method: "GET",
      url: "/api/audit?action=connection.list&limit=2&offset=0",
      headers: auth,
    });
    expect(first.statusCode).toBe(200);
    const firstPage = JSON.parse(first.body) as { audit: AuditRecord[]; has_more: boolean; next_offset: number };
    expect(firstPage.audit).toHaveLength(2);
    expect(firstPage.has_more).toBe(true);
    expect(firstPage.next_offset).toBe(2);

    const second = await app.inject({
      method: "GET",
      url: `/api/audit?action=connection.list&limit=2&offset=${firstPage.next_offset}`,
      headers: auth,
    });
    const secondPage = JSON.parse(second.body) as { audit: AuditRecord[]; has_more: boolean };
    expect(secondPage.audit).toHaveLength(1);
    expect(secondPage.has_more).toBe(false);

    const denied = await app.inject({ method: "GET", url: "/api/audit", headers: viewerAuth });
    expect(denied.statusCode).toBe(403);
  });

  it("lists audit filter options and matches multiple actors and actions", async () => {
    await app.inject({ method: "GET", url: "/api/connections", headers: auth });
    await app.inject({ method: "GET", url: "/api/audit", headers: viewerAuth });

    const optionsResponse = await app.inject({
      method: "GET",
      url: "/api/audit/filters",
      headers: auth,
    });
    expect(optionsResponse.statusCode).toBe(200);
    const options = JSON.parse(optionsResponse.body) as { actors: string[]; actions: string[] };
    expect(options.actors).toEqual(expect.arrayContaining(["env-token", "token:audit-viewer"]));
    expect(options.actions).toEqual(expect.arrayContaining(["connection.list", "audit.list"]));

    const params = new URLSearchParams({ limit: "50" });
    params.append("actor", "env-token");
    params.append("actor", "token:audit-viewer");
    params.append("action", "connection.list");
    params.append("action", "audit.list");
    const multi = await app.inject({
      method: "GET",
      url: `/api/audit?${params.toString()}`,
      headers: auth,
    });
    expect(multi.statusCode).toBe(200);
    const page = JSON.parse(multi.body) as { audit: AuditRecord[] };
    expect(page.audit.length).toBeGreaterThan(0);
    expect(
      page.audit.every((row) => ["env-token", "token:audit-viewer"].includes(row.actor)),
    ).toBe(true);
    expect(
      page.audit.every((row) => ["connection.list", "audit.list"].includes(row.action)),
    ).toBe(true);

    const denied = await app.inject({
      method: "GET",
      url: "/api/audit/filters",
      headers: viewerAuth,
    });
    expect(denied.statusCode).toBe(403);
  });

  it("exempts health, readiness, and metrics from request auditing", async () => {
    await app.inject({ method: "GET", url: "/api/health" });
    await app.inject({ method: "GET", url: "/api/ready" });
    await app.inject({ method: "GET", url: "/api/metrics", headers: auth });
    expect(await auditRows()).toHaveLength(0);
  });

  it("fails closed when a mutation cannot be audited", async () => {
    const failingDb = new Proxy(env.db, {
      get(target, property, receiver) {
        if (property === "query") {
          return async (text: string, values: unknown[] = []) => {
            if (text.includes("insert into audit_log")) throw new Error("audit unavailable");
            return target.query(text, values);
          };
        }
        return Reflect.get(target, property, receiver);
      },
    }) as Db;
    const failingApp = await buildServer({
      db: failingDb,
      secretBox: env.secretBox,
      workspaceId: env.workspace.id,
      apiToken: token,
      logger: false,
      webRoot: "/nonexistent",
    });
    try {
      const response = await failingApp.inject({
        method: "POST",
        url: "/api/sources",
        headers: auth,
        payload: { name: "audit-blocked", connector: "source-postgres", config: { url: env.url } },
      });
      expect(response.statusCode).toBe(503);
      const created = await env.db.query("select 1 from sources where name = 'audit-blocked'");
      expect(created.rows).toHaveLength(0);
    } finally {
      await failingApp.close();
    }
  });

  it("emits exactly one semantic audit record for every registered API route", async () => {
    const routes = registeredApiRoutes();
    expect(routes.length).toBeGreaterThanOrEqual(60);

    for (const { method, path } of routes) {
      if (isAuditExempt(path)) continue;
      await env.db.query("delete from audit_log");
      const response = await probe(method, path, auth);
      const rows = await auditRows();

      expect({ method, path, count: rows.length }).toEqual({ method, path, count: 1 });
      expect({ method, path, action: rows[0]!.action }).toEqual({
        method,
        path,
        action: auditActionName(method, path),
      });
      expect(rows[0]!.action).not.toMatch(/^api\.(read|request|update|delete)$/);
      expect(rows[0]!.path).toBe(path);
      expect(rows[0]!.status).toBe(response.statusCode);
    }
  });

  it("lets editors use secrets in sources but requires admin for managing them, Singer, private webhooks, and redacts viewer configs", async () => {
    const secret = await app.inject({
      method: "POST",
      url: "/api/secrets",
      headers: auth,
      payload: { key: "hook-url", value: "https://example.test/hook" },
    });
    expect(secret.statusCode).toBe(201);

    const editorSecretSource = await app.inject({
      method: "POST",
      url: "/api/sources",
      headers: editorAuth,
      payload: {
        name: "editor-secret-source",
        connector: "source-postgres",
        config: { url: "secret://hook-url", schemas: ["src"] },
      },
    });
    expect(editorSecretSource.statusCode).toBe(201);
    expect(editorSecretSource.body).not.toContain("https://example.test/hook");

    const editorSecretSourceUpdate = await app.inject({
      method: "PUT",
      url: `/api/sources/${(JSON.parse(editorSecretSource.body) as { source: { id: string } }).source.id}`,
      headers: editorAuth,
      payload: {
        name: "editor-secret-source-renamed",
        connector: "source-postgres",
        config: { url: "secret://hook-url", schemas: ["src"] },
      },
    });
    expect(editorSecretSourceUpdate.statusCode).toBe(200);

    const editorSecretWrites = [
      { method: "POST", url: "/api/secrets", payload: { key: "editor-key", value: "x" } },
      { method: "PATCH", url: "/api/secrets/hook-url", payload: { value: "x" } },
      { method: "DELETE", url: "/api/secrets/hook-url" },
      { method: "DELETE", url: "/api/%73ecrets/hook-url" },
    ] as const;
    for (const write of editorSecretWrites) {
      const response = await app.inject({ ...write, headers: editorAuth });
      expect({ ...write, status: response.statusCode }).toEqual({ ...write, status: 403 });
    }

    const editorSecretDestination = await app.inject({
      method: "POST",
      url: "/api/destinations",
      headers: editorAuth,
      payload: {
        name: "editor-secret-destination",
        connector: "destination-postgres",
        config: { url: "secret://hook-url" },
      },
    });
    expect(editorSecretDestination.statusCode).toBe(403);

    const editorSecretDestinationCheck = await app.inject({
      method: "POST",
      url: "/api/connectors/destination-postgres/check",
      headers: editorAuth,
      payload: { config: { url: "secret://hook-url" } },
    });
    expect(editorSecretDestinationCheck.statusCode).toBe(403);

    const editorSecretCheck = await app.inject({
      method: "POST",
      url: "/api/connectors/source-http/check",
      headers: editorAuth,
      payload: {
        config: {
          base_url: "http://127.0.0.1:1",
          auth: { type: "bearer", token: "secret://hook-url" },
          streams: [{ name: "x", path: "/x", records: "$[*]" }],
        },
      },
    });
    expect(editorSecretCheck.statusCode).toBe(200);

    const editorTriggerSecret = await app.inject({
      method: "POST",
      url: "/api/triggers",
      headers: editorAuth,
      payload: { name: "editor-secret-trigger", url: "secret://hook-url" },
    });
    expect(editorTriggerSecret.statusCode).toBe(403);

    const adminTriggerSecret = await app.inject({
      method: "POST",
      url: "/api/triggers",
      headers: auth,
      payload: { name: "admin-secret-trigger", url: "secret://hook-url" },
    });
    expect(adminTriggerSecret.statusCode).toBe(201);

    const editorTokenSecretTrigger = await app.inject({
      method: "POST",
      url: "/api/triggers",
      headers: editorAuth,
      payload: {
        name: "editor-token-secret-trigger",
        url: "https://example.test/hook",
        config: { token: { secret: "hook-url" } },
      },
    });
    expect(editorTokenSecretTrigger.statusCode).toBe(403);

    const editorPrivateTrigger = await app.inject({
      method: "POST",
      url: "/api/triggers",
      headers: editorAuth,
      payload: {
        name: "editor-private-trigger",
        url: "https://example.test/hook",
        allow_private_network: true,
      },
    });
    expect(editorPrivateTrigger.statusCode).toBe(403);

    const adminPrivateTrigger = await app.inject({
      method: "POST",
      url: "/api/triggers",
      headers: auth,
      payload: {
        name: "admin-private-trigger",
        url: "https://example.test/hook",
        allow_private_network: true,
      },
    });
    expect(adminPrivateTrigger.statusCode).toBe(201);

    const editorSinger = await app.inject({
      method: "POST",
      url: "/api/sources",
      headers: editorAuth,
      payload: { name: "editor-singer", connector: "source-singer", config: { command: "/bin/true" } },
    });
    expect(editorSinger.statusCode).toBe(403);

    const inlineSource = await app.inject({
      method: "POST",
      url: "/api/sources",
      headers: auth,
      payload: {
        name: "inline-credentials-source",
        connector: "source-postgres",
        config: {
          url: "postgres://reader:supersecret@db.example.test:5432/app",
          schemas: ["src"],
        },
      },
    });
    expect(inlineSource.statusCode).toBe(201);

    const viewerList = await app.inject({ method: "GET", url: "/api/sources", headers: viewerAuth });
    expect(viewerList.statusCode).toBe(200);
    expect(viewerList.body).not.toContain("supersecret");
    expect(viewerList.body).toContain("[REDACTED]");

    const adminList = await app.inject({ method: "GET", url: "/api/sources", headers: auth });
    expect(adminList.body).toContain("supersecret");
  });

  it("enforces viewer, editor, and admin roles on every registered API route", async () => {
    const routes = registeredApiRoutes();
    expect(routes.length).toBeGreaterThanOrEqual(60);

    for (const { method, path } of routes) {
      // Public inbound webhooks authenticate with their own bearer token, not API roles.
      if (path.startsWith("/api/inbound/")) continue;
      const adminRoute = requiredRole(method, path) === "admin";
      const viewerResponse = await probe(method, path, viewerAuth);
      const editorResponse = await probe(method, path, editorAuth);
      const adminResponse = await probe(method, path, auth);

      expect({ method, path, viewerDenied: viewerResponse.statusCode === 403 }).toEqual({
        method,
        path,
        viewerDenied: method !== "GET" || adminRoute,
      });
      expect({ method, path, editorDenied: editorResponse.statusCode === 403 }).toEqual({
        method,
        path,
        editorDenied: adminRoute,
      });
      expect({ method, path, adminDenied: adminResponse.statusCode === 403 }).toEqual({
        method,
        path,
        adminDenied: false,
      });
    }
  });
});
