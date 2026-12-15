import { afterAll, beforeAll, beforeEach, describe, expect, it } from "bun:test";
import type { FastifyInstance } from "fastify";
import type { TestEnv } from "../helpers/env.ts";
import { startEnv } from "../helpers/env.ts";
import { buildServer } from "../../src/api/server.ts";
import { hashToken } from "../../src/api/auth.ts";
import { createApiToken } from "../../src/db/repo.ts";

let env: TestEnv;
let app: FastifyInstance;
const adminToken = "p2-api-admin-token";
const auth = { authorization: `Bearer ${adminToken}` };

describe("API runtime efficiency", () => {
  beforeAll(async () => {
    env = await startEnv();
    app = await buildServer({
      db: env.db,
      secretBox: env.secretBox,
      workspaceId: env.workspace.id,
      apiToken: adminToken,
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

  it("flushes pending audit completions before serving GET /api/audit", async () => {
    const response = await app.inject({ method: "GET", url: "/api/connections", headers: auth });
    expect(response.statusCode).toBe(200);

    const auditResponse = await app.inject({
      method: "GET",
      url: "/api/audit?action=connection.list",
      headers: auth,
    });
    expect(auditResponse.statusCode).toBe(200);
    const page = JSON.parse(auditResponse.body) as {
      audit: Array<{ action: string; status: number | null; duration_ms: number | null }>;
    };
    const row = page.audit.find((record) => record.action === "connection.list");
    expect(row).toMatchObject({ status: 200 });
    expect(row?.duration_ms).toBeGreaterThanOrEqual(0);
  });

  it("throttles last_used_at updates per token", async () => {
    const previousInterval = process.env.GASBYTE_TOKEN_TOUCH_INTERVAL_MS;
    process.env.GASBYTE_TOKEN_TOUCH_INTERVAL_MS = "60000";
    try {
      const tokenValue = "throttle-token";
      const created = await createApiToken(env.db, env.workspace.id, {
        name: "throttle-token",
        role: "viewer",
        tokenHash: hashToken(tokenValue),
      });
      const tokenHeaders = { authorization: `Bearer ${tokenValue}` };
      const firstResponse = await app.inject({
        method: "GET",
        url: "/api/connections",
        headers: tokenHeaders,
      });
      expect(firstResponse.statusCode).toBe(200);

      let touched = false;
      for (let attempt = 0; attempt < 100; attempt += 1) {
        const row = await env.db.query<{ touched: boolean }>(
          "select last_used_at is not null as touched from api_tokens where id = $1",
          [created.id],
        );
        if (row.rows[0]?.touched) {
          touched = true;
          break;
        }
        await Bun.sleep(10);
      }
      expect(touched).toBe(true);

      await env.db.query(
        "update api_tokens set last_used_at = timestamptz '2000-01-01T00:00:00Z' where id = $1",
        [created.id],
      );
      const secondResponse = await app.inject({
        method: "GET",
        url: "/api/connections",
        headers: tokenHeaders,
      });
      expect(secondResponse.statusCode).toBe(200);
      await Bun.sleep(50);
      const row = await env.db.query<{ epoch: number }>(
        "select extract(epoch from last_used_at)::float8 as epoch from api_tokens where id = $1",
        [created.id],
      );
      expect(row.rows[0]?.epoch).toBe(946_684_800);

      const secondValue = "throttle-token-other";
      const other = await createApiToken(env.db, env.workspace.id, {
        name: "throttle-token-other",
        role: "viewer",
        tokenHash: hashToken(secondValue),
      });
      const otherResponse = await app.inject({
        method: "GET",
        url: "/api/connections",
        headers: { authorization: `Bearer ${secondValue}` },
      });
      expect(otherResponse.statusCode).toBe(200);
      let otherTouched = false;
      for (let attempt = 0; attempt < 100; attempt += 1) {
        const otherRow = await env.db.query<{ touched: boolean }>(
          "select last_used_at is not null as touched from api_tokens where id = $1",
          [other.id],
        );
        if (otherRow.rows[0]?.touched) {
          otherTouched = true;
          break;
        }
        await Bun.sleep(10);
      }
      expect(otherTouched).toBe(true);
    } finally {
      if (previousInterval === undefined) delete process.env.GASBYTE_TOKEN_TOUCH_INTERVAL_MS;
      else process.env.GASBYTE_TOKEN_TOUCH_INTERVAL_MS = previousInterval;
    }
  });

  it("returns 504 when an inline connector check exceeds the API timeout", async () => {
    const previousPrivateNetwork = process.env.GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK;
    process.env.GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK = "true";
    const received = Promise.withResolvers<void>();
    const finished = Promise.withResolvers<void>();
    const server = Bun.serve({
      port: 0,
      async fetch() {
        received.resolve();
        await Bun.sleep(250);
        finished.resolve();
        return Response.json({ data: [] });
      },
    });
    const timeoutApp = await buildServer({
      db: env.db,
      secretBox: env.secretBox,
      workspaceId: env.workspace.id,
      apiToken: adminToken,
      logger: false,
      webRoot: "/nonexistent",
      inlineWork: { timeoutMs: 50 },
    });
    try {
      const response = await timeoutApp.inject({
        method: "POST",
        url: "/api/connectors/source-http/check",
        headers: auth,
        payload: {
          config: {
            base_url: `http://127.0.0.1:${server.port}`,
            streams: [{ name: "events", path: "/events", records: "$.data[*]" }],
            timeout_ms: 5_000,
          },
        },
      });
      expect(response.statusCode).toBe(504);
      const body = JSON.parse(response.body) as { error: string; class?: string };
      expect(body.class).toBe("transient");

      await received.promise;
      await finished.promise;
    } finally {
      await timeoutApp.close();
      await server.stop(true);
      if (previousPrivateNetwork === undefined) delete process.env.GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK;
      else process.env.GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK = previousPrivateNetwork;
    }
  });
});
