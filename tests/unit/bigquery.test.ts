import { describe, expect, it } from "bun:test";
import type { ConfiguredStream } from "../../src/core/types.ts";
import {
  bigQueryTableId,
  bigQueryType,
  deleteKeysSql,
  destinationTableName,
  fieldsForTable,
  keyJson,
  mergeSql,
  parseBigQueryConfig,
  qualifiedBigQueryTable,
  sqlLiteral,
} from "../../src/connectors/bigquery/common.ts";
import { destinationBigQuery } from "../../src/connectors/destination-bigquery.ts";
import { getDestinationConnector } from "../../src/connectors/registry.ts";

function stream(overrides: Partial<ConfiguredStream> = {}): ConfiguredStream {
  return {
    name: "orders",
    namespace: "src",
    jsonSchema: {
      type: "object",
      properties: {
        id: { type: "integer" },
        name: { type: "string" },
        total: { type: "number" },
        active: { type: "boolean" },
        payload: { type: "object" },
        updated_at: { type: "string", format: "date-time" },
      },
    },
    primaryKey: [["id"]],
    cursor: "updated_at",
    selectedFields: null,
    isResumable: true,
    syncMode: { read: "incremental", write: "append_deduped" },
    ...overrides,
  };
}

const config = parseBigQueryConfig({ project_id: "demo-project", dataset: "analytics", prefix: "src_" });

describe("BigQuery destination helpers", () => {
  it("maps JSON schema types to BigQuery types", () => {
    expect(bigQueryType({ type: "integer" })).toBe("INT64");
    expect(bigQueryType({ type: "number" })).toBe("FLOAT64");
    expect(bigQueryType({ type: "boolean" })).toBe("BOOL");
    expect(bigQueryType({ type: "object" })).toBe("JSON");
    expect(bigQueryType({ type: "array" })).toBe("JSON");
    expect(bigQueryType({ type: "string", format: "date-time" })).toBe("TIMESTAMP");
    expect(bigQueryType({ type: "string", format: "date" })).toBe("DATE");
    expect(bigQueryType({ type: "string", format: "time" })).toBe("TIME");
    expect(bigQueryType({ type: "string", format: "binary" })).toBe("STRING");
    expect(bigQueryType({ type: ["integer", "null"] })).toBe("INT64");
  });

  it("builds table names and qualified references", () => {
    expect(bigQueryTableId(config, "Orders")).toBe("src_orders");
    expect(destinationTableName({ project_id: "p", dataset: "d" }, "events")).toEqual({
      schema: "d",
      table: "events",
    });
    expect(qualifiedBigQueryTable(config, "orders")).toBe("`demo-project`.`analytics`.`orders`");
  });

  it("includes metadata fields for typed and history tables", () => {
    const typed = fieldsForTable(stream(), "typed").map((field) => field.name);
    expect(typed).toEqual(["id", "name", "total", "active", "payload", "updated_at", "_extracted_at", "_meta", "_deleted", "_deleted_at"]);
    const history = fieldsForTable(stream(), "history").map((field) => field.name);
    expect(history).toEqual(["id", "name", "total", "active", "payload", "updated_at", "_extracted_at"]);
    expect(fieldsForTable(stream(), "raw").map((field) => field.type)).toEqual(["STRING", "TIMESTAMP", "JSON"]);
  });

  it("builds safe SQL literals", () => {
    expect(sqlLiteral("O'Hare", { type: "string" })).toBe("'O\\'Hare'");
    expect(sqlLiteral(42, { type: "integer" })).toBe("CAST('42' AS INT64)");
    expect(sqlLiteral(null, { type: "integer" })).toBe("CAST(NULL AS INT64)");
    expect(sqlLiteral({ a: 1 }, { type: "object" })).toBe("JSON '{\"a\":1}'");
    expect(sqlLiteral("2026-01-01T00:00:00Z", { type: "string", format: "date-time" })).toBe(
      "TIMESTAMP '2026-01-01T00:00:00Z'",
    );
  });

  it("builds a merge statement and key predicates", () => {
    const rows = [
      {
        id: 1,
        name: "one",
        total: 10.5,
        active: true,
        payload: "{\"x\":1}",
        updated_at: "2026-01-01T00:00:00Z",
        _extracted_at: "2026-01-01T00:00:00Z",
        _meta: "{}",
        _deleted: false,
        _deleted_at: null,
      },
    ];
    const sql = mergeSql(config, stream(), "src_orders", rows, ["id"]);
    expect(sql).toContain("MERGE `demo-project`.`analytics`.`src_orders` T");
    expect(sql).toContain("ON T.`id` = S.`id`");
    expect(sql).toContain("WHEN MATCHED THEN UPDATE SET");
    expect(sql).toContain("WHEN NOT MATCHED THEN INSERT");
    expect(sql).toContain("JSON '{}'");
    expect(deleteKeysSql(config, "src_orders", ["id"])).toContain(
      "TO_JSON_STRING(STRUCT(CAST(`id` AS STRING) AS `id`)) IN UNNEST(@keys)",
    );
    expect(keyJson(["a", "b"], { a: 1, b: "x" })).toBe('{"a":"1","b":"x"}');
  });
});

describe("BigQuery destination connector", () => {
  it("is registered with the expected write modes", () => {
    expect(destinationBigQuery.spec.name).toBe("destination-bigquery");
    expect(destinationBigQuery.spec.actorType).toBe("destination");
    expect(destinationBigQuery.spec.capabilities.writeModes).toEqual([
      "append",
      "overwrite",
      "append_deduped",
      "overwrite_deduped",
    ]);
    expect(getDestinationConnector("destination-bigquery")).toBe(destinationBigQuery);
  });

  it("requires project_id and dataset", () => {
    expect(() => parseBigQueryConfig({ dataset: "d" })).toThrow();
    expect(() => parseBigQueryConfig({ project_id: "p" })).toThrow();
  });
});
