import { createHmac } from "node:crypto";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "bun:test";
import type { TestEnv } from "../helpers/env.ts";
import { createPgEndpoints, seedItems, startEnv } from "../helpers/env.ts";
import { createConnectionFromSelection } from "../../src/runtime/connections.ts";
import { buildServer } from "../../src/api/server.ts";
import { enqueueJob } from "../../src/db/queue.ts";
import { processNextJob } from "../../src/runtime/worker.ts";
import { putSecret } from "../../src/db/repo.ts";
import {
  createTrigger,
  emitEvent,
  listDeliveries,
  listTriggers,
  replaceConnectionBindings,
} from "../../src/db/event-repo.ts";
import { dispatchDueDeliveries } from "../../src/runtime/event-dispatcher.ts";
import { formatDuration } from "../../src/core/duration.ts";

interface Received {
  rawBody: string;
  body: Record<string, unknown>;
  headers: Headers;
  url: string;
}

interface Receiver {
  url: string;
  received: Received[];
  stop: () => void;
}

function startReceiver(respond: (call: number) => Response = () => new Response("ok")): Receiver {
  const received: Received[] = [];
  const server = Bun.serve({
    port: 0,
    async fetch(request) {
      const rawBody = await request.text();
      received.push({
        rawBody,
        body: JSON.parse(rawBody) as Record<string, unknown>,
        headers: request.headers,
        url: request.url,
      });
      return respond(received.length);
    },
  });
  return {
    url: `http://127.0.0.1:${server.port}/hook`,
    received,
    stop: () => server.stop(true),
  };
}

let env: TestEnv;
let connectionId: string;

describe("event triggers", () => {
  beforeAll(async () => {
    env = await startEnv();
    await seedItems(env, 3, 0);
    const endpoints = await createPgEndpoints(env);
    const bundle = await createConnectionFromSelection(
      { db: env.db, secretBox: env.secretBox },
      env.workspace.id,
      {
        name: "trigger-pipeline",
        source: endpoints.source.id,
        destination: endpoints.destination.id,
        streams: [{ namespace: "src", stream: "items", read: "full_refresh", write: "append" }],
      },
    );
    connectionId = bundle.connection.id;
  }, 120_000);

  beforeEach(async () => {
    await env.db.query("delete from event_deliveries");
    await env.db.query("delete from connection_triggers");
    await env.db.query("delete from event_log");
    await env.db.query("delete from alert_channels");
    await env.db.query("delete from attempts");
    await env.db.query("delete from jobs");
  });

  afterAll(async () => {
    await env?.stop();
  });

  it("emits start and success events for a bound trigger", async () => {
    const receiver = startReceiver();
    try {
      const trigger = await createTrigger(env.db, env.workspace.id, {
        name: "lifecycle",
        url: receiver.url,
        events: [],
        payload_format: "legacy_alert",
        allow_private_network: true,
      });
      await replaceConnectionBindings(env.db, env.workspace.id, connectionId, [
        { trigger_id: trigger.id, events: ["sync.started", "sync.succeeded"] },
      ]);

      const { job } = await enqueueJob(env.db, env.workspace.id, connectionId);
      const processed = await processNextJob({
        db: env.db,
        secretBox: env.secretBox,
        logToConsole: false,
      });
      expect(processed.jobId).toBe(job.id);
      expect(processed.status).toBe("succeeded");

      const dispatched = await dispatchDueDeliveries({ db: env.db, secretBox: env.secretBox });
      expect(dispatched.delivered).toBe(2);
      expect(receiver.received.map((entry) => entry.body.event).sort()).toEqual([
        "sync.started",
        "sync_succeeded",
      ]);

      const types = (
        await env.db.query<{ type: string }>("select type from event_log order by occurred_at, id")
      ).rows.map((row) => row.type);
      expect(types).toContain("sync.queued");
      expect(types).toContain("sync.started");
      expect(types).toContain("sync.succeeded");

      const succeeded = receiver.received.find((entry) => entry.body.event === "sync_succeeded");
      const succeededJob = succeeded?.body.job as
        | { duration_ms?: number; duration?: string }
        | undefined;
      expect(typeof succeededJob?.duration_ms).toBe("number");
      expect(succeededJob!.duration_ms).toBeGreaterThanOrEqual(0);
      expect(succeededJob?.duration).toBe(formatDuration(succeededJob!.duration_ms!));
    } finally {
      receiver.stop();
    }
  }, 120_000);

  it("filters by connection binding and event", async () => {
    const trigger = await createTrigger(env.db, env.workspace.id, {
      name: "start-only",
      url: "http://127.0.0.1:9/hook",
      events: [],
      allow_private_network: true,
    });
    await replaceConnectionBindings(env.db, env.workspace.id, connectionId, [
      { trigger_id: trigger.id, events: ["sync.started"] },
    ]);

    expect(
      await emitEvent(env.db, {
        type: "sync.started",
        workspaceId: env.workspace.id,
        connectionId,
        data: { connection: { id: connectionId } },
      }),
    ).toBe(1);
    expect(
      await emitEvent(env.db, {
        type: "sync.succeeded",
        workspaceId: env.workspace.id,
        connectionId,
        data: { connection: { id: connectionId } },
      }),
    ).toBe(0);
  });

  it("keeps legacy workspace-wide behavior until the first binding", async () => {
    const trigger = await createTrigger(env.db, env.workspace.id, {
      name: "legacy",
      url: "http://127.0.0.1:9/hook",
      events: ["job_failed"],
      payload_format: "legacy_alert",
      allow_private_network: true,
    });

    expect(
      await emitEvent(env.db, {
        type: "sync.failed",
        workspaceId: env.workspace.id,
        connectionId,
        data: { connection: { id: connectionId } },
      }),
    ).toBe(1);

    await replaceConnectionBindings(env.db, env.workspace.id, connectionId, [
      { trigger_id: trigger.id, events: ["sync.succeeded"] },
    ]);

    expect(
      await emitEvent(env.db, {
        type: "sync.failed",
        workspaceId: env.workspace.id,
        connectionId,
        data: { connection: { id: connectionId } },
      }),
    ).toBe(0);
    expect(
      await emitEvent(env.db, {
        type: "sync.succeeded",
        workspaceId: env.workspace.id,
        connectionId,
        data: { connection: { id: connectionId } },
      }),
    ).toBe(1);
  });

  it("retries with token, query, and signed headers", async () => {
    const signingSecret = `whsec_${Buffer.from("trigger-test-signing").toString("base64")}`;
    await putSecret(env.db, env.workspace.id, "hook-token", "Hook token", env.secretBox.encrypt("tok_123"), "string");
    await putSecret(env.db, env.workspace.id, "hook-signing", "Hook signing secret", env.secretBox.encrypt(signingSecret), "string");

    const receiver = startReceiver((call) =>
      call === 1 ? new Response("try again", { status: 500 }) : new Response("ok"),
    );
    try {
      const trigger = await createTrigger(env.db, env.workspace.id, {
        name: "retry-hook",
        url: receiver.url,
        events: [],
        payload_format: "cloudevents",
        config: {
          token: { secret: "hook-token" },
          query: { source: "gasbyte" },
          headers: { "X-Environment": "test" },
        },
        secret_name: "hook-signing",
        allow_private_network: true,
        max_attempts: 3,
      });
      await replaceConnectionBindings(env.db, env.workspace.id, connectionId, [
        { trigger_id: trigger.id, events: ["sync.failed"] },
      ]);

      await emitEvent(env.db, {
        type: "sync.failed",
        workspaceId: env.workspace.id,
        connectionId,
        data: { connection: { id: connectionId }, error: { class: "source", message: "boom" } },
      });

      const first = await dispatchDueDeliveries({ db: env.db, secretBox: env.secretBox });
      expect(first.retried).toBe(1);
      expect(receiver.received).toHaveLength(1);
      const [retry] = (await listDeliveries(env.db, env.workspace.id)).deliveries;
      expect(retry?.status).toBe("failed");
      expect(retry?.attempts).toBe(1);

      await env.db.query("update event_deliveries set next_attempt_at = now()");
      const second = await dispatchDueDeliveries({ db: env.db, secretBox: env.secretBox });
      expect(second.delivered).toBe(1);
      expect(receiver.received).toHaveLength(2);

      const delivered = receiver.received[1]!;
      expect(new URL(delivered.url).searchParams.get("source")).toBe("gasbyte");
      expect(delivered.headers.get("authorization")).toBe("Bearer tok_123");
      expect(delivered.headers.get("x-environment")).toBe("test");
      expect(delivered.headers.get("x-gasbyte-event")).toBe("sync.failed");

      const eventId = delivered.headers.get("webhook-id")!;
      const timestamp = delivered.headers.get("webhook-timestamp")!;
      const expected = createHmac("sha256", Buffer.from(signingSecret.slice("whsec_".length), "base64"))
        .update(`${eventId}.${timestamp}.${delivered.rawBody}`)
        .digest("base64");
      expect(delivered.headers.get("webhook-signature")).toBe(`v1,${expected}`);
    } finally {
      receiver.stop();
    }
  }, 60_000);

  it("blocks private targets unless the trigger opts in", async () => {
    const trigger = await createTrigger(env.db, env.workspace.id, {
      name: "ssrf-blocked",
      url: "http://127.0.0.1:9/hook",
      events: [],
      allow_private_network: false,
    });
    await replaceConnectionBindings(env.db, env.workspace.id, connectionId, [
      { trigger_id: trigger.id, events: ["sync.failed"] },
    ]);
    await emitEvent(env.db, {
      type: "sync.failed",
      workspaceId: env.workspace.id,
      connectionId,
      data: { connection: { id: connectionId } },
    });

    const dispatched = await dispatchDueDeliveries({ db: env.db, secretBox: env.secretBox });
    expect(dispatched.dead).toBe(1);
    const [delivery] = (await listDeliveries(env.db, env.workspace.id)).deliveries;
    expect(delivery?.status).toBe("dead");
    expect(delivery?.last_error).toContain("blocked private");
  });

  it("emits retry and terminal failure events", async () => {
    await enqueueJob(env.db, env.workspace.id, connectionId);
    expect((await processNextJob({ db: env.db, secretBox: env.secretBox, logToConsole: false })).status).toBe(
      "succeeded",
    );
    await env.db.query("delete from event_deliveries");
    await env.db.query("delete from event_log");

    await env.db.query(`
      create or replace function dest.reject_event_retry() returns trigger language plpgsql as $$
      begin
        raise exception 'forced transient failure' using errcode = '40001';
      end $$;
      drop trigger if exists reject_event_retry on dest.items;
      create trigger reject_event_retry before insert on dest.items
        for each row execute function dest.reject_event_retry();
    `);

    try {
      await env.db.query("insert into src.items (name, amount) values ('retry-row', 1.5)");
      const trigger = await createTrigger(env.db, env.workspace.id, {
        name: "retry-events",
        url: "http://127.0.0.1:9/hook",
        events: [],
        payload_format: "legacy_alert",
        allow_private_network: true,
      });
      await replaceConnectionBindings(env.db, env.workspace.id, connectionId, [
        { trigger_id: trigger.id, events: ["sync.retrying", "sync.failed"] },
      ]);

      const { job } = await enqueueJob(env.db, env.workspace.id, connectionId);
      await env.db.query("update jobs set max_attempts = 2 where id = $1", [job.id]);
      const first = await processNextJob({ db: env.db, secretBox: env.secretBox, logToConsole: false });
      expect(first.status).toBe("failed");
      expect(
        (await env.db.query<{ status: string }>("select status from jobs where id = $1", [job.id])).rows[0]?.status,
      ).toBe("pending");

      await env.db.query("update jobs set visible_at = now() where id = $1", [job.id]);
      const second = await processNextJob({ db: env.db, secretBox: env.secretBox, logToConsole: false });
      expect(second.status).toBe("failed");
      expect(
        (await env.db.query<{ status: string }>("select status from jobs where id = $1", [job.id])).rows[0]?.status,
      ).toBe("failed");

      const events = (
        await env.db.query<{ type: string; data: Record<string, unknown> }>(
          `select type, data from event_log
           where type in ('sync.retrying', 'sync.failed')
           order by occurred_at, id`,
        )
      ).rows;
      expect(events.map((row) => row.type)).toEqual(["sync.retrying", "sync.failed"]);
      const failedData = events[1]!.data as { reason?: string; error?: { retryable?: boolean } };
      expect(failedData.reason).toBe("max_attempts");
      expect(failedData.error?.retryable).toBe(true);
    } finally {
      await env.db.query("drop trigger if exists reject_event_retry on dest.items");
      await env.db.query("drop function if exists dest.reject_event_retry()");
    }
  }, 120_000);

  it("keeps the legacy alerts API working", async () => {
    const api = await buildServer({
      db: env.db,
      secretBox: env.secretBox,
      workspaceId: env.workspace.id,
      apiToken: "event-trigger-test-token",
      logger: false,
      webRoot: "/nonexistent",
    });
    try {
      const created = await api.inject({
        method: "POST",
        url: "/api/alerts",
        headers: { authorization: "Bearer event-trigger-test-token" },
        payload: {
          name: "legacy-api-hook",
          url: "https://example.test/hook",
          events: ["job_failed"],
        },
      });
      expect(created.statusCode).toBe(201);
      const createdBody = created.json() as { channel: { id: string; payload_format: string } };
      const channel = createdBody.channel;
      expect(channel.payload_format).toBe("legacy_alert");

      const listed = await api.inject({
        method: "GET",
        url: "/api/alerts",
        headers: { authorization: "Bearer event-trigger-test-token" },
      });
      const listedBody = listed.json() as { channels: unknown[] };
      expect(listedBody.channels).toHaveLength(1);

      const deleted = await api.inject({
        method: "DELETE",
        url: `/api/alerts/${channel.id}`,
        headers: { authorization: "Bearer event-trigger-test-token" },
      });
      expect(deleted.statusCode).toBe(204);
    } finally {
      await api.close();
    }
  });

  it("disables a trigger after a 410 response", async () => {
    const receiver = startReceiver(() => new Response("gone", { status: 410 }));
    try {
      const trigger = await createTrigger(env.db, env.workspace.id, {
        name: "gone-hook",
        url: receiver.url,
        events: [],
        allow_private_network: true,
      });
      await replaceConnectionBindings(env.db, env.workspace.id, connectionId, [
        { trigger_id: trigger.id, events: ["sync.failed"] },
      ]);
      await emitEvent(env.db, {
        type: "sync.failed",
        workspaceId: env.workspace.id,
        connectionId,
        data: { connection: { id: connectionId } },
      });

      const dispatched = await dispatchDueDeliveries({ db: env.db, secretBox: env.secretBox });
      expect(dispatched.dead).toBe(1);
      const [stored] = await listTriggers(env.db, env.workspace.id);
      expect(stored?.enabled).toBe(false);
      expect(stored?.disabled_reason).toContain("410");
      const disabledEvent = await env.db.query<{ type: string }>(
        "select type from event_log where type = 'trigger.disabled'",
      );
      expect(disabledEvent.rows).toHaveLength(1);
    } finally {
      receiver.stop();
    }
  }, 60_000);
});
