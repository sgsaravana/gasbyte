import { describe, expect, it } from "bun:test";
import { validateConfiguredStream } from "../../src/core/catalog.ts";
import { ConnectorError } from "../../src/core/errors.ts";
import type { ConfiguredStream, SyncMode } from "../../src/core/types.ts";

function cdcStream(
  write: SyncMode["write"],
  overrides: Partial<ConfiguredStream> = {},
): ConfiguredStream {
  return {
    name: "events",
    namespace: "public",
    jsonSchema: {
      type: "object",
      properties: { id: { type: "integer" }, name: { type: "string" } },
      required: ["id"],
    },
    primaryKey: [["id"]],
    cursor: null,
    selectedFields: null,
    columnRenames: {},
    isResumable: true,
    syncMode: { read: "cdc", write },
    ...overrides,
  };
}

describe("CDC stream validation", () => {
  it("rejects non-deduplicated write modes for CDC", () => {
    for (const write of ["append", "overwrite"] as const) {
      let error: unknown;
      try {
        validateConfiguredStream(cdcStream(write));
      } catch (caught) {
        error = caught;
      }
      expect(error).toBeInstanceOf(ConnectorError);
      expect((error as ConnectorError).errorClass).toBe("config");
      expect((error as ConnectorError).message).toBe(
        "stream events: CDC requires a deduplicated write mode (append_deduped or overwrite_deduped)",
      );
    }
  });

  it("accepts both deduplicated write modes for CDC", () => {
    expect(() => validateConfiguredStream(cdcStream("append_deduped"))).not.toThrow();
    expect(() => validateConfiguredStream(cdcStream("overwrite_deduped"))).not.toThrow();
  });

  it("still requires a primary key for CDC", () => {
    expect(() =>
      validateConfiguredStream(cdcStream("append_deduped", { primaryKey: [] })),
    ).toThrow("stream events: CDC requires a primary key");
  });
});
