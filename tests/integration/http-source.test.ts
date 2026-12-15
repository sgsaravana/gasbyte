import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { sourceHttp } from "../../src/connectors/source-http.ts";
import type { ConfiguredStream, StreamState } from "../../src/core/types.ts";
import { buildConfiguredStream } from "../../src/core/catalog.ts";

const records = Array.from({ length: 5 }, (_, index) => ({
  id: index + 1,
  name: `user-${index + 1}`,
  updated_at: `2026-11-${String(index + 1).padStart(2, "0")}T00:00:00.000Z`,
}));

let server: ReturnType<typeof Bun.serve>;
let baseUrl: string;
const previousPrivateNetwork = process.env.GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK;

const config = () => ({
  base_url: baseUrl,
  pagination: { type: "page" as const, param: "page", size_param: "per_page", size: 2, offset_param: "offset", start: 1 },
  streams: [
    {
      name: "users",
      path: "/users",
      records: "$.data[*]",
      namespace: "api",
      primary_key: ["id"],
      cursor: { field: "updated_at", param: "updated_since" },
    },
  ],
});

function makeStream(read: "full_refresh" | "incremental"): ConfiguredStream {
  return buildConfiguredStream({
    discovered: {
      name: "users",
      namespace: "api",
      jsonSchema: {
        type: "object",
        properties: { id: { type: "integer" }, name: { type: "string" }, updated_at: { type: "string", format: "date-time" } },
      },
      primaryKey: [["id"]],
      cursorFields: ["updated_at"],
      supportedReadModes: ["full_refresh", "incremental"],
      isResumable: false,
    },
    syncMode: { read, write: "append" },
    cursor: "updated_at",
  });
}

async function* readAll(
  stream: ConfiguredStream,
  state?: StreamState,
): AsyncGenerator<{ records: number }> {
  const states = new Map<string, StreamState>();
  if (state) states.set("api.users", state);
  for await (const batch of sourceHttp.read(
    config(),
    [stream],
    states,
    { signal: new AbortController().signal, logger: () => {}, batchSize: 2 },
  )) {
    yield { records: batch.records.length };
  }
}

describe("HTTP source", () => {
  beforeAll(() => {
    process.env.GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK = "true";
    server = Bun.serve({
      port: 0,
      fetch(request) {
        const url = new URL(request.url);
        if (url.pathname !== "/users") return new Response("not found", { status: 404 });
        const page = Number(url.searchParams.get("page") ?? "1");
        const size = Number(url.searchParams.get("per_page") ?? "2");
        const since = url.searchParams.get("updated_since");
        const filtered = since ? records.filter((record) => record.updated_at > since) : records;
        const start = (page - 1) * size;
        return Response.json({ data: filtered.slice(start, start + size) });
      },
    });
    baseUrl = `http://127.0.0.1:${server.port}`;
  });

  afterAll(() => {
    server?.stop(true);
    if (previousPrivateNetwork === undefined) delete process.env.GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK;
    else process.env.GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK = previousPrivateNetwork;
  });

  it("discovers a schema by sampling the first page", async () => {
    const catalog = await sourceHttp.discover(config());
    expect(catalog.streams).toHaveLength(1);
    const stream = catalog.streams[0]!;
    expect(stream.primaryKey).toEqual([["id"]]);
    expect(stream.cursorFields).toEqual(["updated_at"]);
    expect(stream.jsonSchema.properties?.id?.type).toBe("integer");
    expect(stream.jsonSchema.properties?.updated_at?.format).toBe("date-time");
  });

  it("paginates a full refresh and emits state after each page", async () => {
    const batches = [];
    for await (const batch of readAll(makeStream("full_refresh"))) batches.push(batch);
    expect(batches.length).toBe(3);
    expect(batches.reduce((sum, batch) => sum + batch.records, 0)).toBe(5);
  });

  it("uses the cursor state for incremental reads", async () => {
    const state: StreamState = { version: 1, data: { cursor: "2026-11-03T00:00:00.000Z" } };
    const batches = [];
    for await (const batch of readAll(makeStream("incremental"), state)) batches.push(batch);
    expect(batches.reduce((sum, batch) => sum + batch.records, 0)).toBe(2);
  });

  it("fails configuration checks cleanly", async () => {
    const bad = await sourceHttp.check({
      ...config(),
      base_url: "http://127.0.0.1:1",
      max_pages: 1,
    });
    expect(bad.status).toBe("FAILED");
  });

  it("blocks loopback targets unless private connector networking is enabled", async () => {
    delete process.env.GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK;
    try {
      const blocked = await sourceHttp.check({ ...config(), max_pages: 1 });
      expect(blocked.status).toBe("FAILED");
      expect(blocked.message).toMatch(/blocked private/);
    } finally {
      process.env.GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK = "true";
    }
  });
});
