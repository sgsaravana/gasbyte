import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import type { TestEnv } from "../helpers/env.ts";
import { startEnv } from "../helpers/env.ts";
import type { ConfiguredStream, ConnectorContext, JsonObject, RecordMessage } from "../../src/core/types.ts";
import { destinationPostgres } from "../../src/connectors/destination-postgres.ts";

let env: TestEnv;

const stream: ConfiguredStream = {
  name: "events",
  namespace: "src",
  jsonSchema: {
    type: "object",
    properties: {
      id: { type: "integer" },
      payload: { type: "object" },
      tags: { type: "array" },
      updated_at: { type: "string", format: "date-time" },
    },
  },
  primaryKey: [["id"]],
  cursor: "updated_at",
  selectedFields: null,
  isResumable: true,
  hashedFields: [],
  deleteMode: "soft",
  syncMode: { read: "full_refresh", write: "append_deduped" },
};

const ctx: ConnectorContext = {
  signal: new AbortController().signal,
  logger: () => {},
  batchSize: 2,
};

function config(): JsonObject {
  return { url: env.url, schema: "dest_json" };
}

function record(id: number, emittedAt: string, payload: JsonObject): RecordMessage {
  return {
    stream: stream.name,
    namespace: stream.namespace,
    emittedAt,
    data: {
      id,
      payload,
      tags: ["x", "y"],
      updated_at: emittedAt,
    },
  };
}

describe("Postgres destination set-based writes", () => {
  beforeAll(async () => {
    env = await startEnv();
  }, 120_000);

  afterAll(async () => {
    await destinationPostgres.finishStream?.(config(), stream, ctx).catch(() => undefined);
    await env?.stop();
  });

  it("writes JSON columns, deduplicates, and records history", async () => {
    await destinationPostgres.beginStream(config(), stream, ctx);
    await destinationPostgres.writeBatch(
      config(),
      stream,
      [record(1, "2026-01-01T00:00:00Z", { a: 1 }), record(2, "2026-01-01T00:00:00Z", { a: 2 })],
      ctx,
    );
    await destinationPostgres.writeBatch(
      config(),
      stream,
      [record(1, "2026-01-02T00:00:00Z", { a: 10 })],
      ctx,
    );

    const rows = await env.db.query<{ id: number; payload: string; tags: string; deleted: boolean }>(
      `select id::int as id, payload->>'a' as payload, tags->>1 as tags, _deleted as deleted
       from dest_json.events
       order by id`,
    );
    expect(rows.rows).toEqual([
      { id: 1, payload: "10", tags: "y", deleted: false },
      { id: 2, payload: "2", tags: "y", deleted: false },
    ]);

    const history = await env.db.query<{ n: string }>("select count(*)::text as n from dest_json.events__history");
    expect(history.rows[0]?.n).toBe("3");
  }, 120_000);

  it("supports the legacy write path when set-based writes are disabled", async () => {
    const legacy: JsonObject = { url: env.url, schema: "dest_legacy", set_based_writes: false };
    await destinationPostgres.beginStream(legacy, stream, ctx);
    await destinationPostgres.writeBatch(
      legacy,
      stream,
      [record(1, "2026-01-01T00:00:00Z", { a: 7 })],
      ctx,
    );
    const row = await env.db.query<{ payload: string }>(
      "select payload->>'a' as payload from dest_legacy.events where id = 1",
    );
    expect(row.rows[0]?.payload).toBe("7");
    await destinationPostgres.finishStream?.(legacy, stream, ctx);
  }, 120_000);
});
