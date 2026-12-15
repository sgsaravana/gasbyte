import { afterAll, beforeAll, beforeEach, describe, expect, it } from "bun:test";
import type { FastifyInstance } from "fastify";
import type { TestEnv } from "../helpers/env.ts";
import { createPgEndpoints, startEnv } from "../helpers/env.ts";
import { buildServer } from "../../src/api/server.ts";
import { createConnectionFromSelection } from "../../src/runtime/connections.ts";

const ADMIN_TOKEN = "phase2-admin-token";

function json<T>(response: { body: string }): T {
  return JSON.parse(response.body) as T;
}

interface CreatedTrigger {
  inbound: { id: string; name: string };
  token: string;
}

interface InboundResponse {
  job_id?: string;
  existing?: boolean;
  error?: string;
}

let env: TestEnv;
let api: FastifyInstance;
let connectionId: string;

describe("inbound webhook atomicity", () => {
  beforeAll(async () => {
    env = await startEnv();
    const endpoints = await createPgEndpoints(env);
    const bundle = await createConnectionFromSelection(
      { db: env.db, secretBox: env.secretBox },
      env.workspace.id,
      {
        name: "p1-inbound-pipeline",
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
    await env.db.query("delete from event_log");
    await env.db.query("delete from inbound_requests");
    await env.db.query("delete from inbound_triggers");
    await env.db.query("delete from jobs");
  });

  afterAll(async () => {
    await api?.close();
    await env?.stop();
  });

  async function createTrigger(name: string, rateLimit: number): Promise<CreatedTrigger> {
    const response = await api.inject({
      method: "POST",
      url: `/api/connections/${connectionId}/inbound-triggers`,
      headers: { authorization: `Bearer ${ADMIN_TOKEN}` },
      payload: { name, rate_limit_per_minute: rateLimit },
    });
    expect(response.statusCode).toBe(201);
    return json<CreatedTrigger>(response);
  }

  it("deduplicates parallel requests with the same idempotency key", async () => {
    const trigger = await createTrigger("p1-dedupe", 60);
    const responses = await Promise.all(
      Array.from({ length: 8 }, () =>
        api.inject({
          method: "POST",
          url: "/api/inbound/p1-dedupe",
          headers: {
            authorization: `Bearer ${trigger.token}`,
            "idempotency-key": "same-key",
          },
        }),
      ),
    );

    const statuses = responses.map((response) => response.statusCode).sort();
    expect(statuses.filter((status) => status === 202)).toHaveLength(1);
    expect(statuses.every((status) => status === 202 || status === 200 || status === 409)).toBe(true);
    const jobIds = new Set(
      responses
        .filter((response) => response.statusCode !== 409)
        .map((response) => json<InboundResponse>(response).job_id),
    );
    expect(jobIds.size).toBe(1);
    const [jobId] = [...jobIds];
    expect(jobId).toBeTruthy();

    const requests = await env.db.query<{ job_id: string }>(
      "select job_id from inbound_requests where inbound_id = $1",
      [trigger.inbound.id],
    );
    expect(requests.rows).toHaveLength(1);
    expect(requests.rows[0]?.job_id).toBe(jobId);

    const jobs = await env.db.query<{ id: string }>("select id from jobs");
    expect(jobs.rows).toHaveLength(1);
    expect(jobs.rows[0]?.id).toBe(jobId);

    const events = await env.db.query<{ n: number }>(
      "select count(*)::int as n from event_log where type = 'sync.queued' and job_id = $1",
      [jobId],
    );
    expect(events.rows[0]?.n).toBe(1);
  }, 60_000);

  it("enforces the rate limit atomically under concurrent distinct requests", async () => {
    const limit = 3;
    const trigger = await createTrigger("p1-ratelimit", limit);
    const responses = await Promise.all(
      Array.from({ length: 12 }, (_, index) =>
        api.inject({
          method: "POST",
          url: "/api/inbound/p1-ratelimit",
          headers: {
            authorization: `Bearer ${trigger.token}`,
            "idempotency-key": `key-${index}`,
          },
        }),
      ),
    );

    const accepted = responses.filter((response) => response.statusCode === 202);
    const limited = responses.filter((response) => response.statusCode === 429);
    expect(accepted).toHaveLength(limit);
    expect(limited).toHaveLength(12 - limit);
    for (const response of limited) {
      expect(response.headers["retry-after"]).toBe("60");
    }

    const requests = await env.db.query<{ idempotency_key: string }>(
      "select idempotency_key from inbound_requests where inbound_id = $1",
      [trigger.inbound.id],
    );
    expect(requests.rows).toHaveLength(limit);
    const recordedKeys = new Set(requests.rows.map((row) => row.idempotency_key));
    for (const response of accepted) {
      const index = responses.indexOf(response);
      expect(recordedKeys.has(`key-${index}`)).toBe(true);
    }
    for (const response of limited) {
      const index = responses.indexOf(response);
      expect(recordedKeys.has(`key-${index}`)).toBe(false);
    }

    const firstAccepted = accepted[0]!;
    const firstIndex = responses.indexOf(firstAccepted);
    const replay = await api.inject({
      method: "POST",
      url: "/api/inbound/p1-ratelimit",
      headers: {
        authorization: `Bearer ${trigger.token}`,
        "idempotency-key": `key-${firstIndex}`,
      },
    });
    expect(replay.statusCode).toBe(200);
    expect(json<InboundResponse>(replay)).toEqual({
      job_id: json<InboundResponse>(firstAccepted).job_id,
      existing: true,
    });
  }, 60_000);
});
