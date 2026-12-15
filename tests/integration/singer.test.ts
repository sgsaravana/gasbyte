import { describe, expect, it } from "bun:test";
import { fileURLToPath } from "node:url";
import { sourceSinger } from "../../src/connectors/source-singer.ts";
import { certifySource } from "../../src/cdk/certify.ts";
import { buildConfiguredStream } from "../../src/core/catalog.ts";
import type { ConfiguredStream, JsonObject, StreamState } from "../../src/core/types.ts";
import { streamKey } from "../../src/core/types.ts";

const fixture = fileURLToPath(new URL("../fixtures/fake-tap.ts", import.meta.url));

function tapConfig(extra: JsonObject = {}): JsonObject {
  return {
    command: process.execPath,
    args: [fixture],
    tap_config: { start: 1, count: 3 },
    namespace: "singer",
    ...extra,
  };
}

async function firstStream(): Promise<ConfiguredStream> {
  const catalog = await sourceSinger.discover(tapConfig());
  const discovered = catalog.streams[0]!;
  return buildConfiguredStream({
    discovered,
    syncMode: { read: "full_refresh", write: "append" },
    cursor: null,
    primaryKeys: ["id"],
  });
}

async function collect(stream: ConfiguredStream, states = new Map<string, StreamState>()) {
  const ids: number[] = [];
  const stateValues: unknown[] = [];
  for await (const batch of sourceSinger.read(tapConfig(), [stream], states, {
    signal: new AbortController().signal,
    logger: () => {},
    batchSize: 2,
  })) {
    for (const record of batch.records) ids.push(Number(record.data.id));
    if (batch.state) stateValues.push(batch.state.data);
  }
  return { ids, stateValues };
}

describe("Singer tap adapter", () => {
  it("discovers SCHEMA streams with keys and cursors", async () => {
    const catalog = await sourceSinger.discover(tapConfig());
    expect(catalog.streams).toHaveLength(1);
    const stream = catalog.streams[0]!;
    expect(stream.name).toBe("users");
    expect(stream.namespace).toBe("singer");
    expect(stream.primaryKey).toEqual([["id"]]);
    expect(stream.cursorFields).toEqual(["updated_at"]);
  }, 60_000);

  it("reads records and resumes from STATE", async () => {
    const stream = await firstStream();
    const first = await collect(stream);
    expect(first.ids).toEqual([1, 2, 3]);
    expect(first.stateValues).toEqual([{ last_id: 4 }]);

    const states = new Map<string, StreamState>([
      [streamKey(stream.namespace, stream.name), { version: 1, data: { last_id: 4 } }],
    ]);
    const second = await collect(stream, states);
    expect(second.ids).toEqual([4, 5, 6]);
    expect(second.stateValues).toEqual([{ last_id: 7 }]);
  }, 60_000);

  it("passes certification", async () => {
    const result = await certifySource(sourceSinger, tapConfig(), { maxBatches: 5 });
    expect(result.ok).toBe(true);
    expect(result.checks.find((check) => check.name === "incremental-state")?.ok).toBe(true);
  }, 60_000);

  it("does not inherit worker secrets in the tap environment", async () => {
    const previous = {
      token: process.env.GASBYTE_API_TOKEN,
      key: process.env.GASBYTE_SECRET_KEY,
      db: process.env.DATABASE_URL,
    };
    process.env.GASBYTE_API_TOKEN = "worker-api-secret";
    process.env.GASBYTE_SECRET_KEY = "worker-secret-key";
    process.env.DATABASE_URL = "postgres://user:worker-db-secret@db/app";
    const script = [
      'if (process.env.GASBYTE_API_TOKEN || process.env.GASBYTE_SECRET_KEY || process.env.DATABASE_URL) process.exit(7);',
      'if (process.env.TAP_VISIBLE !== "yes") process.exit(8);',
      'console.log(JSON.stringify({ type: "SCHEMA", stream: "envcheck", schema: { properties: { id: { type: "string" } } }, key_properties: ["id"] }));',
    ].join(" ");
    try {
      const catalog = await sourceSinger.discover({
        command: process.execPath,
        args: ["-e", script],
        env: { TAP_VISIBLE: "yes" },
        tap_config: {},
        namespace: "singer",
        timeout_ms: 10_000,
      });
      expect(catalog.streams.map((stream) => stream.name)).toEqual(["envcheck"]);
    } finally {
      for (const [key, value] of [
        ["GASBYTE_API_TOKEN", previous.token],
        ["GASBYTE_SECRET_KEY", previous.key],
        ["DATABASE_URL", previous.db],
      ] as const) {
        if (value === undefined) delete process.env[key];
        else process.env[key] = value;
      }
    }
  }, 60_000);

  it("returns a clean failure for a missing tap", async () => {
    const result = await sourceSinger.check({
      command: "/nonexistent/tap",
      args: [],
      tap_config: {},
      namespace: "singer",
    });
    expect(result.status).toBe("FAILED");
    expect(result.message.length).toBeGreaterThan(0);
  }, 60_000);
});
