import { describe, expect, it } from "bun:test";
import { randomBytes } from "node:crypto";
import { SecretBox, collectSecretValues, redact, resolveSecretRefs } from "../../src/core/crypto.ts";
import {
  buildConfiguredStream,
  destinationStream,
  diffCatalog,
  jsonSchemaToSqlType,
  normalizeColumnRenames,
  renameRecordData,
  sqlIdentifier,
  validateConfiguredStream,
} from "../../src/core/catalog.ts";
import { toJsonValue, stableHash } from "../../src/core/json.ts";
import { classifyError, ConnectorError } from "../../src/core/errors.ts";
import { decodeMessage, encodeMessage, decodeMessages } from "../../src/protocol/messages.ts";
import type { Catalog, ConfiguredStream, StreamSchema } from "../../src/core/types.ts";

function discovered(overrides: Partial<StreamSchema> = {}): StreamSchema {
  return {
    name: "users",
    namespace: "public",
    jsonSchema: {
      type: "object",
      properties: {
        id: { type: "integer" },
        email: { type: "string" },
        updated_at: { type: "string", format: "date-time" },
      },
    },
    primaryKey: [["id"]],
    cursorFields: ["updated_at"],
    supportedReadModes: ["full_refresh", "incremental"],
    isResumable: true,
    ...overrides,
  };
}

describe("secret box", () => {
  it("round-trips and rejects a different key", () => {
    const box = SecretBox.withKey(randomBytes(32));
    const encrypted = box.encrypt("postgres://user:pa55@host/db");
    expect(box.decrypt(encrypted)).toBe("postgres://user:pa55@host/db");
    const other = SecretBox.withKey(randomBytes(32));
    expect(() => other.decrypt(encrypted)).toThrow();
  });

  it("resolves secret refs recursively and fails loudly when absent", () => {
    const resolved = resolveSecretRefs(
      { a: "secret://one", nested: { b: ["x", "secret://two"] } },
      (name) => (name === "one" ? "1" : name === "two" ? "2" : null),
    );
    expect(resolved).toEqual({ a: "1", nested: { b: ["x", "2"] } });
    expect(() => resolveSecretRefs({ a: "secret://missing" }, () => null)).toThrow(ConnectorError);
  });

  it("redacts exact secret values and obvious assignments", () => {
    const text = 'connect password="hunter22" with hunter22 and token: "abc"';
    const redacted = redact(text, ["hunter22"]);
    expect(redacted).not.toContain("hunter22");
    expect(redacted).toContain("[REDACTED]");
  });

  it("collects candidate secret values", () => {
    expect(collectSecretValues({ url: "secret://db", nested: { x: "plain" } })).toEqual(["plain"]);
  });
});

describe("error classification", () => {
  it("treats Postgres client connection loss as transient and retryable", () => {
    for (const message of [
      "Client has encountered a connection error and is not queryable",
      "Client was closed and is not queryable",
      "Connection terminated unexpectedly",
      "terminating connection due to administrator command",
    ]) {
      expect(classifyError(new Error(message))).toEqual({
        errorClass: "transient",
        retryable: true,
        message,
      });
    }
  });

  it("keeps authentication failures non-retryable", () => {
    const error = Object.assign(new Error("password authentication failed"), { code: "28P01" });
    expect(classifyError(error)).toMatchObject({ errorClass: "config", retryable: false });
  });
});

describe("catalog validation", () => {
  it("requires a cursor for incremental", () => {
    expect(() =>
      buildConfiguredStream({ discovered: discovered(), syncMode: { read: "incremental", write: "append" } }),
    ).toThrow(/cursor/);
  });

  it("requires a primary key for deduped modes", () => {
    expect(() =>
      buildConfiguredStream({
        discovered: discovered({ primaryKey: [] }),
        syncMode: { read: "full_refresh", write: "append_deduped" },
      }),
    ).toThrow(/primary key/);
  });

  it("rejects deselecting the cursor or primary key", () => {
    const stream: ConfiguredStream = {
      name: "users",
      namespace: "public",
      jsonSchema: discovered().jsonSchema,
      primaryKey: [["id"]],
      cursor: "updated_at",
      selectedFields: ["email"],
      isResumable: true,
      syncMode: { read: "incremental", write: "append" },
    };
    expect(() => validateConfiguredStream(stream)).toThrow(/cursor field must remain selected/);
  });

  it("maps JSON schema to conservative SQL types", () => {
    expect(jsonSchemaToSqlType({ type: "integer" })).toBe("bigint");
    expect(jsonSchemaToSqlType({ type: "string", format: "date-time" })).toBe("timestamptz");
    expect(jsonSchemaToSqlType({ type: "object" })).toBe("jsonb");
  });

  it("quotes identifiers safely", () => {
    expect(sqlIdentifier('weird"name')).toBe('"weird""name"');
    expect(() => sqlIdentifier("nul\u0000")).toThrow();
  });

  it("normalizes column renames and derives the destination stream", () => {
    const stream = buildConfiguredStream({
      discovered: discovered(),
      syncMode: { read: "incremental", write: "append" },
      cursor: "updated_at",
      primaryKeys: ["id"],
      selectedFields: ["id", "email", "updated_at"],
      columnRenames: { id: " user_id ", email: "email", updated_at: "synced_at" },
    });
    expect(stream.columnRenames).toEqual({ id: "user_id", updated_at: "synced_at" });
    expect(normalizeColumnRenames({ id: "id" })).toEqual({});

    const destination = destinationStream(stream);
    expect(Object.keys(destination.jsonSchema.properties ?? {})).toEqual(["user_id", "email", "synced_at"]);
    expect(destination.selectedFields).toEqual(["user_id", "email", "synced_at"]);
    expect(destination.primaryKey).toEqual([["user_id"]]);
    expect(destination.cursor).toBe("synced_at");
    expect(destination.columnRenames).toEqual({});

    const narrowed = destinationStream({
      ...stream,
      selectedFields: ["id"],
      columnRenames: { id: "email" },
    });
    expect(Object.keys(narrowed.jsonSchema.properties ?? {})).toEqual(["email"]);
    expect(narrowed.jsonSchema.properties?.email).toEqual({ type: "integer" });
    expect(narrowed.selectedFields).toEqual(["email"]);
  });

  it("renames record keys without mutating or copying unchanged records", () => {
    const renamed = renameRecordData({ id: 7, email: "a@example.com" }, { id: "user_id" });
    expect(renamed).toEqual({ user_id: 7, email: "a@example.com" });

    const unchanged = { id: 7, email: "a@example.com" };
    expect(renameRecordData(unchanged, {})).toBe(unchanged);
    expect(renameRecordData(unchanged, { missing: "other" })).toBe(unchanged);
  });

  it("rejects unsafe or conflicting destination column names", () => {
    const build = (columnRenames: Record<string, string>, selectedFields: string[] | null = null) =>
      buildConfiguredStream({
        discovered: discovered(),
        syncMode: { read: "full_refresh", write: "append" },
        selectedFields,
        columnRenames,
      });

    expect(() => build({ missing: "other" })).toThrow(/does not exist/);
    expect(() => build({ id: "user-id" })).toThrow(/must start with a letter or underscore/);
    expect(() => build({ id: "_meta" })).toThrow(/reserved/);
    expect(() => build({ id: "_META" })).toThrow(/reserved/);
    expect(() => build({ id: "email" })).toThrow(/both write destination column/);
    expect(() => build({ id: "Email" })).toThrow(/both write destination column/);
    expect(() => build({ email: "mail" }, ["id"])).toThrow(/must remain selected/);
  });
});

describe("catalog diff", () => {
  it("detects additions, removals and breaking changes", () => {
    const before: Catalog = {
      streams: [
        discovered(),
        discovered({ name: "orders", primaryKey: [["id"]], cursorFields: ["updated_at"] }),
      ],
    };
    const after: Catalog = {
      streams: [
        discovered({
          jsonSchema: {
            type: "object",
            properties: {
              id: { type: "integer" },
              email: { type: "string" },
              updated_at: { type: "string", format: "date-time" },
              created_at: { type: "string", format: "date-time" },
            },
          },
          primaryKey: [["id", "email"]],
        }),
        discovered({ name: "payments" }),
      ],
    };
    const diff = diffCatalog(before, after, [
      {
        name: "users",
        namespace: "public",
        jsonSchema: discovered().jsonSchema,
        primaryKey: [["id"]],
        cursor: "updated_at",
        selectedFields: null,
        isResumable: true,
        syncMode: { read: "incremental", write: "append" },
      },
    ]);
    const kinds = diff.changes.map((change) => change.kind);
    expect(kinds).toContain("field_added");
    expect(kinds).toContain("stream_removed");
    expect(kinds).toContain("stream_added");
    expect(kinds).toContain("primary_key_changed");
    expect(diff.breaking).toBe(true);
  });
});

describe("json helpers", () => {
  it("normalizes non-JSON values", () => {
    expect(toJsonValue(10n)).toBe("10");
    expect(toJsonValue(new Date("2026-01-01T00:00:00.000Z"))).toBe("2026-01-01T00:00:00.000Z");
    expect(toJsonValue(Buffer.from("hi"))).toBe("aGk=");
    expect(toJsonValue(Number.POSITIVE_INFINITY)).toBeNull();
  });

  it("hashes deterministically regardless of key order", () => {
    expect(stableHash({ a: 1, b: 2 })).toBe(stableHash({ b: 2, a: 1 }));
  });
});

describe("protocol codec", () => {
  it("round-trips records and state", () => {
    const record = {
      type: "RECORD" as const,
      protocol_version: "0.1",
      stream: "users",
      namespace: "public",
      data: { id: 1, email: "a@b.c" },
      emitted_at: "2026-11-30T00:00:00.000Z",
    };
    expect(decodeMessage(encodeMessage(record))).toEqual(record);
    const state = {
      type: "STATE" as const,
      protocol_version: "0.1",
      stream: "users",
      namespace: "public",
      version: 1,
      data: { cursor: "2026-11-30T00:00:00.000Z" },
      partition_id: "p1",
      seq: 3,
    };
    expect(decodeMessage(encodeMessage(state))).toEqual(state);
  });

  it("rejects malformed envelopes", () => {
    expect(() => decodeMessage('{"type":"NOPE"}')).toThrow();
    expect(() => decodeMessage("not json")).toThrow();
    const messages = decodeMessages(
      `${encodeMessage({ type: "LOG", protocol_version: "0.1", level: "INFO", message: "hi" })}\n`,
    );
    expect(messages).toHaveLength(1);
  });
});
