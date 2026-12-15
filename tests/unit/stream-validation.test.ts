import { describe, expect, it } from "bun:test";
import {
  normalizeSelectedFields,
  splitFields,
  togglePrimaryKeyField,
  validateCatalogChoice,
  validateColumnMapping,
  validateStreamSettings,
  type StreamValidationInput,
} from "../../web/src/stream-validation.ts";

function input(overrides: Partial<StreamValidationInput> = {}): StreamValidationInput {
  return {
    read: "full_refresh",
    write: "append",
    cursor: "",
    pk: "id",
    supportedReadModes: ["full_refresh", "incremental"],
    fields: ["id", "name", "updated_at"],
    ...overrides,
  };
}

describe("stream validation", () => {
  it("requires a cursor for incremental reads without waiting for save", () => {
    const errors = validateStreamSettings(input({ read: "incremental" }));
    expect(errors).toContain("Incremental read requires a cursor field.");
    expect(validateStreamSettings(input({ read: "incremental", cursor: "updated_at" }))).toEqual([]);
  });

  it("requires a primary key for CDC and deduplicated writes", () => {
    expect(validateStreamSettings(input({ read: "cdc", pk: "" }))).toContain("CDC requires a primary key.");
    expect(
      validateStreamSettings(input({ write: "append_deduped", pk: "" })),
    ).toContain("Deduplicated writes require a primary key.");
    expect(
      validateStreamSettings(input({ read: "cdc", write: "append_deduped", pk: "id", supportedReadModes: ["cdc"] })),
    ).toEqual([]);
  });

  it("requires a deduplicated write mode for CDC", () => {
    for (const write of ["append", "overwrite"]) {
      expect(
        validateStreamSettings(
          input({ read: "cdc", write, pk: "id", supportedReadModes: ["cdc"] }),
        ),
      ).toContain("CDC requires a deduplicated write mode.");
    }
    expect(
      validateStreamSettings(
        input({ read: "cdc", write: "overwrite_deduped", pk: "id", supportedReadModes: ["cdc"] }),
      ),
    ).toEqual([]);
  });

  it("rejects unsupported read modes and unknown fields", () => {
    expect(
      validateStreamSettings(input({ read: "cdc" })),
    ).toContain('Read mode "cdc" is not supported by this source.');
    expect(
      validateStreamSettings(input({ read: "incremental", cursor: "missing" })),
    ).toContain('Cursor "missing" is not in the stream schema.');
    expect(validateStreamSettings(input({ pk: "id,missing" }))).toContain(
      "Primary key field not in the stream schema: missing.",
    );
  });

  it("validates discovered stream choices against their supported modes", () => {
    const stream = {
      name: "items",
      namespace: "public",
      jsonSchema: { properties: { id: { type: "integer" }, updated_at: { type: "string" } } },
      primaryKey: [["id"]],
      cursorFields: ["updated_at"],
      supportedReadModes: ["full_refresh", "incremental"],
    };
    expect(validateCatalogChoice(stream, { read: "cdc", write: "append_deduped", cursor: "", pk: "id" })).toContain(
      'Read mode "cdc" is not supported by this source.',
    );
    expect(
      validateCatalogChoice(stream, { read: "incremental", write: "append", cursor: "updated_at", pk: "id" }),
    ).toEqual([]);
  });

  it("splits comma-separated key fields", () => {
    expect(splitFields(" id, tenant ,, ")).toEqual(["id", "tenant"]);
  });

  it("toggles composite primary key fields", () => {
    expect(togglePrimaryKeyField("", "id")).toBe("id");
    expect(togglePrimaryKeyField("id", "tenant")).toBe("id,tenant");
    expect(togglePrimaryKeyField("id,tenant", "id")).toBe("tenant");
  });

  it("validates destination column names and collisions", () => {
    const base = {
      fields: ["id", "name", "updated_at"],
      selected: ["id", "name", "updated_at"],
      names: { id: "id", name: "name", updated_at: "updated_at" },
      required: ["id"],
    };
    expect(validateColumnMapping(base)).toEqual([]);
    expect(validateColumnMapping({ ...base, selected: [] })).toContain("Select at least one column to sync.");
    expect(validateColumnMapping({ ...base, selected: ["name"] })).toContain(
      "Required column must stay selected: id.",
    );
    expect(validateColumnMapping({ ...base, names: { ...base.names, id: "user-id" } })[0]).toContain(
      'Destination column for "id"',
    );
    expect(validateColumnMapping({ ...base, names: { ...base.names, id: "_meta" } })).toContain(
      'Destination column "_meta" is reserved.',
    );
    expect(validateColumnMapping({ ...base, names: { ...base.names, name: "id" } })).toContain(
      '"id" and "name" would both write destination column "id".',
    );
    expect(validateColumnMapping({ ...base, names: { ...base.names, name: "ID" } })[0]).toContain(
      "would both write destination column",
    );
  });

  it("normalizes an all-fields selection to null", () => {
    expect(normalizeSelectedFields(null, ["id", "name"])).toBeNull();
    expect(normalizeSelectedFields(["id", "name"], ["id", "name"])).toBeNull();
    expect(normalizeSelectedFields(["id"], ["id", "name"])).toEqual(["id"]);
    expect(normalizeSelectedFields(["removed"], ["id", "name"])).toEqual([]);
  });
});
