import { describe, expect, it } from "bun:test";
import { gunzipSync } from "node:zlib";
import type {
  ConfiguredStream,
  ConnectorContext,
  ConnectorSpec,
  JsonObject,
  RecordMessage,
} from "../../src/core/types.ts";
import {
  createObjectStorageDestination,
  normalizePrefix,
  serializeRecords,
  streamPrefix,
  type ObjectStorageConfig,
  type ObjectStore,
} from "../../src/connectors/object-storage.ts";
import { destinationGcs, parseGcsConfig } from "../../src/connectors/destination-gcs.ts";
import { destinationS3, parseS3Config } from "../../src/connectors/destination-s3.ts";
import { getDestinationConnector } from "../../src/connectors/registry.ts";

const spec: ConnectorSpec = {
  name: "destination-test-object",
  actorType: "destination",
  version: "0.1.0",
  protocolVersion: "0.1",
  connectionSpecification: { type: "object", properties: { bucket: { type: "string" } } },
  capabilities: { writeModes: ["append", "overwrite"] },
};

class FakeStore implements ObjectStore {
  puts: Array<{ key: string; body: Buffer; contentType: string; encoding?: string }> = [];
  deleted: string[] = [];

  async check(): Promise<void> {}

  async put(key: string, body: Buffer, contentType: string, encoding?: string): Promise<void> {
    this.puts.push({ key, body, contentType, encoding });
  }

  async deletePrefix(prefix: string): Promise<void> {
    this.deleted.push(prefix);
  }
}

function stream(overrides: Partial<ConfiguredStream> = {}): ConfiguredStream {
  return {
    name: "orders",
    namespace: "src",
    jsonSchema: {
      type: "object",
      properties: { id: { type: "integer" }, name: { type: "string" } },
    },
    primaryKey: [["id"]],
    cursor: null,
    selectedFields: null,
    isResumable: true,
    hashedFields: [],
    deleteMode: "soft",
    syncMode: { read: "full_refresh", write: "append" },
    ...overrides,
  };
}

function record(id: number, name: string, deleted = false): RecordMessage {
  return {
    stream: "orders",
    namespace: "src",
    emittedAt: "2026-01-01T00:00:00.000Z",
    data: { id, name },
    ...(deleted ? { meta: { deleted: true } } : {}),
  };
}

const ctx: ConnectorContext = {
  signal: new AbortController().signal,
  logger: () => {},
  batchSize: 100,
};

function testDestination(store: FakeStore) {
  return createObjectStorageDestination<ObjectStorageConfig>({
    spec,
    parseConfig: (config: JsonObject) => ({
      bucket: String(config.bucket),
      prefix: typeof config.prefix === "string" ? config.prefix : "",
      compression: config.compression === "gzip" ? "gzip" : "none",
    }),
    createStore: () => store,
  });
}

describe("object-storage destination", () => {
  it("normalizes prefixes and builds stream paths", () => {
    expect(normalizePrefix("/exports/")).toBe("exports");
    expect(streamPrefix({ bucket: "b", prefix: "/exports/", compression: "none" }, stream())).toBe(
      "exports/src/orders/",
    );
  });

  it("serializes selected fields, metadata, and tombstones as JSONL", () => {
    const text = serializeRecords(stream({ selectedFields: ["id"] }), [record(1, "one"), record(2, "two", true)]);
    const rows = text.trim().split("\n").map((line) => JSON.parse(line));
    expect(rows[0]).toEqual({
      id: 1,
      _extracted_at: "2026-01-01T00:00:00.000Z",
      _deleted: false,
    });
    expect(rows[1]).toMatchObject({
      id: 2,
      _deleted: true,
      _meta: { deleted: true },
    });
  });

  it("writes one JSONL object per batch", async () => {
    const store = new FakeStore();
    const destination = testDestination(store);
    await destination.beginStream({ bucket: "b", prefix: "exports" }, stream(), ctx);
    await destination.writeBatch({ bucket: "b" }, stream(), [record(1, "one")], ctx);

    expect(store.puts).toHaveLength(1);
    expect(store.puts[0]!.key).toMatch(/^exports\/src\/orders\/[0-9a-f-]+\/00000000\.jsonl$/);
    expect(store.puts[0]!.contentType).toBe("application/x-ndjson");
    expect(JSON.parse(store.puts[0]!.body.toString())).toMatchObject({ id: 1, name: "one" });
  });

  it("gzip-compresses objects", async () => {
    const store = new FakeStore();
    const destination = testDestination(store);
    await destination.beginStream({ bucket: "b", compression: "gzip" }, stream(), ctx);
    await destination.writeBatch({ bucket: "b" }, stream(), [record(1, "one")], ctx);

    expect(store.puts[0]!.key).toMatch(/\/00000000\.jsonl\.gz$/);
    expect(store.puts[0]!.contentType).toBe("application/gzip");
    expect(store.puts[0]!.encoding).toBe("gzip");
    expect(JSON.parse(gunzipSync(store.puts[0]!.body).toString())).toMatchObject({ id: 1 });
  });

  it("clears the stream prefix for overwrite and clearStream", async () => {
    const store = new FakeStore();
    const destination = testDestination(store);
    await destination.beginStream(
      { bucket: "b", prefix: "exports" },
      stream({ syncMode: { read: "full_refresh", write: "overwrite" } }),
      ctx,
    );
    expect(store.deleted).toEqual(["exports/src/orders/"]);

    await destination.clearStream!({ bucket: "b", prefix: "exports" }, stream(), ctx);
    expect(store.deleted).toEqual(["exports/src/orders/", "exports/src/orders/"]);
  });

  it("rejects deduplicated write modes", async () => {
    const destination = testDestination(new FakeStore());
    await expect(
      destination.beginStream(
        { bucket: "b" },
        stream({ syncMode: { read: "full_refresh", write: "append_deduped" } }),
        ctx,
      ),
    ).rejects.toThrow("append and overwrite");
  });
});

describe("S3 and GCS destinations", () => {
  it("are registered with append and overwrite modes", () => {
    expect(getDestinationConnector("destination-s3")).toBe(destinationS3);
    expect(getDestinationConnector("destination-gcs")).toBe(destinationGcs);
    expect(destinationS3.spec.capabilities.writeModes).toEqual(["append", "overwrite"]);
    expect(destinationGcs.spec.capabilities.writeModes).toEqual(["append", "overwrite"]);
  });

  it("applies configuration defaults", () => {
    expect(parseS3Config({ bucket: "bucket" })).toMatchObject({
      region: "us-east-1",
      compression: "none",
      force_path_style: false,
    });
    expect(parseGcsConfig({ bucket: "bucket" })).toMatchObject({ compression: "none" });
  });

  it("rejects malformed GCS credentials", () => {
    expect(() => parseGcsConfig({ bucket: "bucket", credentials_json: "{" })).toThrow(
      "credentials_json is not valid JSON",
    );
  });
});
