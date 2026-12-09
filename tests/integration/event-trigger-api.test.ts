import { afterAll, beforeAll, beforeEach, describe, expect, it } from "bun:test";
import type { FastifyInstance } from "fastify";
import type { TestEnv } from "../helpers/env.ts";
import { createPgEndpoints, startEnv } from "../helpers/env.ts";
import { buildServer } from "../../src/api/server.ts";
import { createConnectionFromSelection } from "../../src/runtime/connections.ts";
import { emitEvent } from "../../src/db/event-repo.ts";
import { dispatchDueDeliveries } from "../../src/runtime/event-dispatcher.ts";

const ADMIN_TOKEN = "phase2-admin-token";

interface TriggerResponse {
  trigger: {
    id: string;
    name: string;
    enabled: boolean;
    used_by?: number;
    events: string[];
  };
}

interface BindingResponse {
  bindings: Array<{
    trigger_id: string;
    events: string[];
    filters?: Record<string, unknown>;
    payload?: {
      message_key?: string;
      templates?: Record<string, unknown>;
      vars?: Record<string, unknown>;
    };
    enabled: boolean;
  }>;
}

interface DeliveryResponse {
  deliveries: Array<{ id: string; status: string; attempts: number }>;
  total: number;
}

interface TokenResponse {
  token: string;
}

function json<T>(response: { body: string }): T {
  return JSON.parse(response.body) as T;
}

let env: TestEnv;
let api: FastifyInstance;
let connectionId: string;

describe("event trigger API", () => {
  beforeAll(async () => {
    env = await startEnv();
    const endpoints = await createPgEndpoints(env);
    const bundle = await createConnectionFromSelection(
      { db: env.db, secretBox: env.secretBox },
      env.workspace.id,
      {
        name: "phase2-pipeline",
        source: endpoints.source.id,
        destination: endpoints.destination.id,
        streams: [{ namespace: "src", stream: "items", read: "full_refresh", write: "append" }],
      },
    );
    connectionId = bundle.connection.id;
    api = await buildServer({
      db: env.db,
      secretBox: env.secretBox,
      workspaceId: env.workspace.id,
      apiToken: ADMIN_TOKEN,
      logger: false,
      webRoot: "/nonexistent",
    });
  }, 120_000);

  beforeEach(async () => {
    await env.db.query("delete from event_deliveries");
    await env.db.query("delete from connection_triggers");
    await env.db.query("delete from event_log");
    await env.db.query("delete from alert_channels");
    await env.db.query("delete from inbound_requests");
    await env.db.query("delete from inbound_triggers");
    await env.db.query("delete from attempts");
    await env.db.query("delete from jobs");
  });

  afterAll(async () => {
    await api?.close();
    await env?.stop();
  });

  async function create(overrides: Record<string, unknown> = {}): Promise<TriggerResponse["trigger"]> {
    const response = await api.inject({
      method: "POST",
      url: "/api/triggers",
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
      payload: {
        name: `trigger-${Math.random().toString(36).slice(2, 8)}`,
        url: "https://example.test/hook",
        ...overrides,
      },
    });
    expect(response.statusCode).toBe(201);
    return json<TriggerResponse>(response).trigger;
  }

  it("creates, lists, updates, reads, and deletes a trigger", async () => {
    const trigger = await create({
      description: "operations hook",
      config: { query: { source: "gasbyte" }, headers: { "X-Env": "test" } },
      payload_format: "cloudevents",
      max_attempts: 5,
      timeout_ms: 5_000,
    });
    expect(trigger.events).toEqual([]);

    const listed = await api.inject({
      method: "GET",
      url: "/api/triggers",
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
    });
    expect(listed.statusCode).toBe(200);
    const listedTriggers = json<{ triggers: TriggerResponse["trigger"][] }>(listed).triggers;
    expect(listedTriggers).toHaveLength(1);
    expect(listedTriggers[0]?.used_by).toBe(0);

    const patched = await api.inject({
      method: "PATCH",
      url: `/api/triggers/${trigger.id}`,
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
      payload: { name: "renamed", enabled: false },
    });
    expect(patched.statusCode).toBe(200);
    expect(json<TriggerResponse>(patched).trigger.name).toBe("renamed");
    expect(json<TriggerResponse>(patched).trigger.enabled).toBe(false);

    const read = await api.inject({
      method: "GET",
      url: `/api/triggers/${trigger.id}`,
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
    });
    expect(read.statusCode).toBe(200);
    const readBody = json<{ usage: unknown[] }>(read);
    expect(readBody.usage).toHaveLength(0);

    const deleted = await api.inject({
      method: "DELETE",
      url: `/api/triggers/${trigger.id}`,
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
    });
    expect(deleted.statusCode).toBe(204);
  });

  it("validates URLs, secrets, templates, and event patterns", async () => {
    const badUrl = await api.inject({
      method: "POST",
      url: "/api/triggers",
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
      payload: { name: "bad-url", url: "ftp://example.test/hook" },
    });
    expect(badUrl.statusCode).toBe(400);

    const missingUrlSecret = await api.inject({
      method: "POST",
      url: "/api/triggers",
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
      payload: { name: "missing-url-secret", url: "secret://missing-secret" },
    });
    expect(missingUrlSecret.statusCode).toBe(400);

    const missingTokenSecret = await api.inject({
      method: "POST",
      url: "/api/triggers",
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
      payload: {
        name: "missing-token-secret",
        url: "https://example.test/hook",
        config: { token: { secret: "missing-token" } },
      },
    });
    expect(missingTokenSecret.statusCode).toBe(400);

    const missingTemplate = await api.inject({
      method: "POST",
      url: "/api/triggers",
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
      payload: {
        name: "missing-template",
        url: "https://example.test/hook",
        config: { payload: { mode: "template" } },
      },
    });
    expect(missingTemplate.statusCode).toBe(400);
  });

  it("creates and validates object storage triggers", async () => {
    const created = await api.inject({
      method: "POST",
      url: "/api/triggers",
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
      payload: {
        name: "archive-hook",
        kind: "object_storage",
        url: "s3://archive/events",
        config: { region: "us-east-1", compression: "gzip", prefix: "daily" },
      },
    });
    expect(created.statusCode).toBe(201);
    const trigger = json<{ trigger: { kind: string; url: string } }>(created).trigger;
    expect(trigger.kind).toBe("object_storage");
    expect(trigger.url).toBe("s3://archive/events");

    const badUrl = await api.inject({
      method: "POST",
      url: "/api/triggers",
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
      payload: {
        name: "bad-storage-url",
        kind: "object_storage",
        url: "https://example.test/hook",
        config: {},
      },
    });
    expect(badUrl.statusCode).toBe(400);

    const badCompression = await api.inject({
      method: "POST",
      url: "/api/triggers",
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
      payload: {
        name: "bad-compression",
        kind: "object_storage",
        url: "s3://archive/events",
        config: { compression: "zip" },
      },
    });
    expect(badCompression.statusCode).toBe(400);

    const badCredentials = await api.inject({
      method: "POST",
      url: "/api/triggers",
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
      payload: {
        name: "bad-credentials",
        kind: "object_storage",
        url: "gcs://archive/events",
        config: { credentials_json: "{" },
      },
    });
    expect(badCredentials.statusCode).toBe(400);

    const missingSecret = await api.inject({
      method: "POST",
      url: "/api/triggers",
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
      payload: {
        name: "missing-storage-secret",
        kind: "object_storage",
        url: "s3://archive/events",
        config: { access_key_id: "secret://missing-access-key" },
      },
    });
    expect(missingSecret.statusCode).toBe(400);
  });

  it("manages connection bindings and exposes usage", async () => {
    const trigger = await create();
    const put = await api.inject({
      method: "PUT",
      url: `/api/connections/${connectionId}/triggers`,
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
      payload: {
        bindings: [
          {
            trigger_id: trigger.id,
            events: ["sync.started", "sync.failed"],
            payload: {
              message_key: "message",
              templates: {
                "sync.started": "{{connection.name}} started",
                "sync.failed": "{{connection.name}} failed: {{error.message}}",
              },
              vars: { env: "prod" },
            },
          },
        ],
      },
    });
    expect(put.statusCode).toBe(200);
    const putBody = json<BindingResponse>(put);
    expect(putBody.bindings).toHaveLength(1);
    expect(putBody.bindings[0]!.events).toEqual(["sync.started", "sync.failed"]);
    expect(putBody.bindings[0]!.payload?.templates?.["sync.failed"]).toBe(
      "{{connection.name}} failed: {{error.message}}",
    );
    expect(putBody.bindings[0]!.payload?.vars).toEqual({ env: "prod" });
    expect(putBody.bindings[0]!.payload?.message_key).toBe("message");

    const listed = await api.inject({
      method: "GET",
      url: `/api/connections/${connectionId}/triggers`,
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
    });
    expect(listed.statusCode).toBe(200);
    expect(json<BindingResponse>(listed).bindings).toHaveLength(1);

    const usage = await api.inject({
      method: "GET",
      url: `/api/triggers/${trigger.id}/connections`,
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
    });
    expect(usage.statusCode).toBe(200);
    expect(json<{ connections: unknown[] }>(usage).connections).toHaveLength(1);

    const badBinding = await api.inject({
      method: "PUT",
      url: `/api/connections/${connectionId}/triggers`,
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
      payload: { bindings: [{ trigger_id: "11111111-1111-1111-1111-111111111111", events: ["sync.failed"] }] },
    });
    expect(badBinding.statusCode).toBe(400);

    const badPattern = await api.inject({
      method: "PUT",
      url: `/api/connections/${connectionId}/triggers`,
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
      payload: { bindings: [{ trigger_id: trigger.id, events: ["sync.nope"] }] },
    });
    expect(badPattern.statusCode).toBe(400);

    const badPayload = await api.inject({
      method: "PUT",
      url: `/api/connections/${connectionId}/triggers`,
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
      payload: {
        bindings: [
          {
            trigger_id: trigger.id,
            events: ["sync.failed"],
            payload: { templates: { "sync.nope": "not a real event" } },
          },
        ],
      },
    });
    expect(badPayload.statusCode).toBe(400);

    const badMessageKey = await api.inject({
      method: "PUT",
      url: `/api/connections/${connectionId}/triggers`,
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
      payload: {
        bindings: [
          {
            trigger_id: trigger.id,
            events: ["sync.failed"],
            payload: { message_key: "not a key" },
          },
        ],
      },
    });
    expect(badMessageKey.statusCode).toBe(400);

    const deleted = await api.inject({
      method: "DELETE",
      url: `/api/triggers/${trigger.id}`,
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
    });
    expect(deleted.statusCode).toBe(204);
    const afterDelete = await api.inject({
      method: "GET",
      url: `/api/connections/${connectionId}/triggers`,
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
    });
    expect(json<BindingResponse>(afterDelete).bindings).toHaveLength(0);

    const triggerActions = await env.db.query<{ action: string }>(
      `select action from audit_log
       where object_id = $1 and action in ('trigger.create', 'trigger.delete')
       order by id`,
      [trigger.id],
    );
    expect(triggerActions.rows.map((row) => row.action)).toEqual(["trigger.create", "trigger.delete"]);
    const bindingActions = await env.db.query<{ action: string }>(
      `select action from audit_log
       where object_id = $1 and action = 'connection.triggers.update'`,
      [connectionId],
    );
    expect(bindingActions.rows.length).toBeGreaterThanOrEqual(1);
  });

  it("filters bound events by stream, error class, and payload", async () => {
    const trigger = await create();
    const put = await api.inject({
      method: "PUT",
      url: `/api/connections/${connectionId}/triggers`,
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
      payload: {
        bindings: [
          {
            trigger_id: trigger.id,
            events: ["sync.failed"],
            filters: {
              streams: ["orders"],
              error_classes: ["source"],
              payload: { "error.retryable": true },
            },
          },
        ],
      },
    });
    expect(put.statusCode).toBe(200);
    expect(json<BindingResponse>(put).bindings[0]?.filters).toEqual({
      streams: ["orders"],
      error_classes: ["source"],
      payload: { "error.retryable": true },
    });

    expect(
      await emitEvent(env.db, {
        type: "sync.failed",
        workspaceId: env.workspace.id,
        connectionId,
        data: {
          streams: [{ namespace: "src", stream: "orders" }],
          error: { class: "source", retryable: true },
        },
      }),
    ).toBe(1);
    expect(
      await emitEvent(env.db, {
        type: "sync.failed",
        workspaceId: env.workspace.id,
        connectionId,
        data: {
          streams: [{ namespace: "src", stream: "invoices" }],
          error: { class: "source", retryable: true },
        },
      }),
    ).toBe(0);
    expect(
      await emitEvent(env.db, {
        type: "sync.failed",
        workspaceId: env.workspace.id,
        connectionId,
        data: {
          streams: [{ namespace: "src", stream: "orders" }],
          error: { class: "destination", retryable: true },
        },
      }),
    ).toBe(0);
    expect(
      await emitEvent(env.db, {
        type: "sync.failed",
        workspaceId: env.workspace.id,
        connectionId,
        data: {
          streams: [{ namespace: "src", stream: "orders" }],
          error: { class: "source", retryable: false },
        },
      }),
    ).toBe(0);
  });

  it("creates and authenticates inbound webhooks with idempotency and rate limits", async () => {
    const created = await api.inject({
      method: "POST",
      url: `/api/connections/${connectionId}/inbound-triggers`,
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
      payload: { name: "inbound-test", rate_limit_per_minute: 2 },
    });
    expect(created.statusCode).toBe(201);
    const createdBody = json<{ inbound: { id: string; name: string }; token: string }>(created);
    expect(createdBody.inbound.name).toBe("inbound-test");
    expect(createdBody.token).toMatch(/^inb_/);

    const first = await api.inject({
      method: "POST",
      url: "/api/inbound/inbound-test",
      headers: {
        authorization: `Bearer ${createdBody.token}`,
        "idempotency-key": "phase5-key-1",
      },
    });
    expect(first.statusCode).toBe(202);
    const firstBody = json<{ job_id: string; existing: boolean }>(first);
    expect(firstBody.job_id).toBeTruthy();

    const repeated = await api.inject({
      method: "POST",
      url: "/api/inbound/inbound-test",
      headers: {
        authorization: `Bearer ${createdBody.token}`,
        "idempotency-key": "phase5-key-1",
      },
    });
    expect(repeated.statusCode).toBe(200);
    expect(json<{ job_id: string; existing: boolean }>(repeated)).toEqual({
      job_id: firstBody.job_id,
      existing: true,
    });

    const second = await api.inject({
      method: "POST",
      url: "/api/inbound/inbound-test",
      headers: { authorization: `Bearer ${createdBody.token}`, "idempotency-key": "phase5-key-2" },
    });
    expect(second.statusCode).toBe(202);
    const limited = await api.inject({
      method: "POST",
      url: "/api/inbound/inbound-test",
      headers: { authorization: `Bearer ${createdBody.token}`, "idempotency-key": "phase5-key-3" },
    });
    expect(limited.statusCode).toBe(429);
    expect(limited.headers["retry-after"]).toBe("60");

    const invalid = await api.inject({
      method: "POST",
      url: "/api/inbound/inbound-test",
      headers: { authorization: "Bearer wrong-token", "idempotency-key": "phase5-key-4" },
    });
    expect(invalid.statusCode).toBe(401);

    const listed = await api.inject({
      method: "GET",
      url: `/api/connections/${connectionId}/inbound-triggers`,
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
    });
    expect(json<{ inbound: unknown[] }>(listed).inbound).toHaveLength(1);

    const disabled = await api.inject({
      method: "PATCH",
      url: `/api/inbound-triggers/${createdBody.inbound.id}`,
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
      payload: { enabled: false },
    });
    expect(disabled.statusCode).toBe(200);
    const afterDisable = await api.inject({
      method: "POST",
      url: "/api/inbound/inbound-test",
      headers: { authorization: `Bearer ${createdBody.token}`, "idempotency-key": "phase5-key-5" },
    });
    expect(afterDisable.statusCode).toBe(404);

    const actions = await env.db.query<{ action: string }>(
      `select action from audit_log
       where object_id = $1 or object_id = $2
       order by id`,
      [createdBody.inbound.id, "inbound-test"],
    );
    expect(actions.rows.map((row) => row.action)).toContain("inbound.create");
    expect(actions.rows.map((row) => row.action)).toContain("inbound.trigger");
    expect(actions.rows.map((row) => row.action)).toContain("inbound.disable");
  }, 60_000);

  it("tests, lists, and replays deliveries", async () => {
    const received: string[] = [];
    const server = Bun.serve({
      port: 0,
      async fetch(request) {
        received.push(request.url);
        return new Response("fail", { status: 500 });
      },
    });
    try {
      const trigger = await create({
        url: `http://127.0.0.1:${server.port}/hook`,
        allow_private_network: true,
        max_attempts: 1,
      });
      await api.inject({
        method: "PUT",
        url: `/api/connections/${connectionId}/triggers`,
        headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
        payload: { bindings: [{ trigger_id: trigger.id, events: ["sync.failed"] }] },
      });
      await emitEvent(env.db, {
        type: "sync.failed",
        workspaceId: env.workspace.id,
        connectionId,
        data: { connection: { id: connectionId } },
      });
      await dispatchDueDeliveries({ db: env.db, secretBox: env.secretBox });

      const listed = await api.inject({
        method: "GET",
        url: `/api/triggers/${trigger.id}/deliveries?status=dead`,
        headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
      });
      expect(listed.statusCode).toBe(200);
      const deliveries = json<DeliveryResponse>(listed);
      expect(deliveries.total).toBe(1);
      expect(deliveries.deliveries[0]!.status).toBe("dead");

      const replay = await api.inject({
        method: "POST",
        url: `/api/triggers/${trigger.id}/deliveries/${deliveries.deliveries[0]!.id}/replay`,
        headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
      });
      expect(replay.statusCode).toBe(200);

      const pending = await api.inject({
        method: "GET",
        url: `/api/triggers/${trigger.id}/deliveries?status=pending`,
        headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
      });
      expect(json<DeliveryResponse>(pending).total).toBe(1);

      const tested = await api.inject({
        method: "POST",
        url: `/api/triggers/${trigger.id}/test`,
        headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
      });
      expect(tested.statusCode).toBe(200);
      const testBody = json<{ ok: boolean; status_code: number }>(tested);
      expect(testBody.ok).toBe(false);
      expect(testBody.status_code).toBe(500);
      expect(received).toHaveLength(2);
    } finally {
      server.stop(true);
    }
  }, 60_000);

  it("returns event types and enforces roles", async () => {
    const eventTypes = await api.inject({
      method: "GET",
      url: "/api/event-types",
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
    });
    expect(eventTypes.statusCode).toBe(200);
    const types = json<{ events: Array<{ type: string }> }>(eventTypes).events.map((event) => event.type);
    expect(types).toContain("sync.started");
    expect(types).toContain("sync.failed");
    expect(types).toContain("quality.failed");

    const viewer = await api.inject({
      method: "POST",
      url: "/api/tokens",
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
      payload: { name: "phase2-viewer", role: "viewer" },
    });
    expect(viewer.statusCode).toBe(201);
    const viewerToken = json<TokenResponse>(viewer).token;

    const editor = await api.inject({
      method: "POST",
      url: "/api/tokens",
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
      payload: { name: "phase2-editor", role: "editor" },
    });
    expect(editor.statusCode).toBe(201);
    const editorToken = json<TokenResponse>(editor).token;

    const viewerList = await api.inject({
      method: "GET",
      url: "/api/triggers",
      headers: { authorization: `Bearer ${viewerToken}` },
    });
    expect(viewerList.statusCode).toBe(200);

    const viewerCreate = await api.inject({
      method: "POST",
      url: "/api/triggers",
      headers: { authorization: `Bearer ${viewerToken}` },
      payload: { name: "viewer-trigger", url: "https://example.test/hook" },
    });
    expect(viewerCreate.statusCode).toBe(403);

    const editorCreate = await api.inject({
      method: "POST",
      url: "/api/triggers",
      headers: { authorization: `Bearer ${editorToken}` },
      payload: { name: "editor-trigger", url: "https://example.test/hook" },
    });
    expect(editorCreate.statusCode).toBe(201);
  });
});
