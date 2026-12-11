import { describe, expect, it } from "bun:test";
import { BigQueryInt, BigQueryTimestamp } from "@google-cloud/bigquery";
import type { ConfiguredStream } from "../../src/core/types.ts";
import {
  bigQueryFilterLiteral,
  bigQueryJsonSchema,
  bigQueryTableId,
  bigQueryType,
  bigQueryValue,
  deleteKeysSql,
  destinationTableName,
  fieldsForTable,
  insertJsonSql,
  insertRowBatches,
  jsonRowBatches,
  jsonRowSourceSql,
  keyJson,
  mergeJsonSql,
  mergeSql,
  mergeSqlBatches,
  parseBigQueryConfig,
  qualifiedBigQueryTable,
  sqlLiteral,
} from "../../src/connectors/bigquery/common.ts";
import { destinationBigQuery } from "../../src/connectors/destination-bigquery.ts";
import { sourceBigQuery } from "../../src/connectors/source-bigquery.ts";
import { getDestinationConnector, getSourceConnector } from "../../src/connectors/registry.ts";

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
    expect(sqlLiteral({ a: 1 }, { type: "object" })).toBe(
      "PARSE_JSON('{\"a\":1}', wide_number_mode => 'round')",
    );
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
    expect(sql).toContain("PARSE_JSON('{}', wide_number_mode => 'round')");
    expect(deleteKeysSql(config, "src_orders", ["id"])).toContain(
      "TO_JSON_STRING(STRUCT(CAST(`id` AS STRING) AS `id`)) IN UNNEST(@keys)",
    );
    expect(keyJson(["a", "b"], { a: 1, b: "x" })).toBe('{"a":"1","b":"x"}');
  });

  it("builds set-based insert and merge SQL from JSON rows", () => {
    const typed = fieldsForTable(stream(), "typed");
    const insert = insertJsonSql(config, "src_orders", typed);
    expect(insert).toContain("INSERT INTO `demo-project`.`analytics`.`src_orders`");
    expect(insert).toContain("FROM UNNEST(@rows) AS row");
    expect(insert).toContain("SAFE_CAST(JSON_VALUE(row, '$.id') AS INT64)");
    expect(insert).toContain("PARSE_JSON(JSON_VALUE(row, '$.payload'), wide_number_mode => 'round')");
    expect(insert).toContain("PARSE_JSON(JSON_VALUE(row, '$._meta'), wide_number_mode => 'round')");
    expect(insert).toContain("SAFE_CAST(JSON_VALUE(row, '$._extracted_at') AS TIMESTAMP)");

    const raw = insertJsonSql(config, "_raw_orders", fieldsForTable(stream(), "raw"));
    expect(raw).toContain("PARSE_JSON(JSON_VALUE(row, '$._data'), wide_number_mode => 'round')");

    const source = jsonRowSourceSql(typed);
    expect(source).toContain("SELECT");
    expect(source).not.toContain("WHERE");

    const merge = mergeJsonSql(config, stream(), "src_orders", ["id"]);
    expect(merge).toContain("MERGE `demo-project`.`analytics`.`src_orders` T");
    expect(merge).toContain("USING (");
    expect(merge).toContain("FROM UNNEST(@rows) AS row");
    expect(merge).toContain("ON T.`id` = S.`id`");
    expect(merge).toContain("WHEN MATCHED THEN UPDATE SET");
  });

  it("splits JSON row batches by the encoded request size", () => {
    const rows = Array.from({ length: 5 }, (_, id) => ({ id, payload: "x".repeat(100) }));
    const batches = jsonRowBatches(rows, 280);
    expect(batches.flat()).toHaveLength(5);
    expect(batches.map((batch) => batch.length)).toEqual([2, 2, 1]);
    for (const batch of batches) {
      expect(Buffer.byteLength(JSON.stringify(batch))).toBeLessThanOrEqual(280);
    }

    const quoted = Array.from({ length: 2 }, () => ({ payload: '"'.repeat(100) }));
    expect(jsonRowBatches(quoted, 430).map((batch) => batch.length)).toEqual([1, 1]);
  });

  it("splits streaming inserts so every request stays under the payload limit", () => {
    const rows = Array.from({ length: 5 }, (_, id) => ({ id, payload: "x".repeat(100) }));
    const batches = insertRowBatches(rows, 250);
    expect(batches.length).toBeGreaterThan(1);
    expect(batches.flat()).toHaveLength(rows.length);
    for (const batch of batches) {
      const bytes = batch.reduce((total, row) => total + Buffer.byteLength(JSON.stringify(row)), 0);
      expect(bytes).toBeLessThanOrEqual(250);
    }

    const oversized = [{ payload: "x".repeat(300) }];
    expect(insertRowBatches(oversized, 100)).toEqual([oversized]);
  });

  it("splits merge rows so every statement stays under the query limit", () => {
    const rows = Array.from({ length: 200 }, (_, id) => ({
      id,
      name: `row-${id}-${"x".repeat(8_000)}`,
      total: id,
      active: true,
      payload: { id },
      updated_at: "2026-01-01T00:00:00Z",
      _extracted_at: "2026-01-01T00:00:00Z",
      _meta: "{}",
      _deleted: false,
      _deleted_at: null,
    }));
    const statements = mergeSqlBatches(config, stream(), "src_orders", rows, ["id"], 100_000);
    expect(statements.length).toBeGreaterThan(1);
    expect(statements.every((sql) => sql.length <= 100_000)).toBe(true);
    const mergedRows = statements.reduce((count, sql) => count + (sql.match(/^SELECT /gm)?.length ?? 0), 0);
    expect(mergedRows).toBe(rows.length);
    expect(mergeSqlBatches(config, stream(), "src_orders", rows.slice(0, 2), ["id"])).toHaveLength(1);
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

describe("BigQuery source helpers", () => {
  it("maps INFORMATION_SCHEMA columns to portable JSON schemas", () => {
    expect(bigQueryJsonSchema({ data_type: "INT64", is_nullable: "NO" })).toEqual({
      type: "integer",
      "x-bigquery-type": "INT64",
    });
    expect(bigQueryJsonSchema({ data_type: "TIMESTAMP", is_nullable: "YES" })).toEqual({
      type: ["string", "null"],
      format: "date-time",
      "x-bigquery-type": "TIMESTAMP",
    });
    expect(bigQueryJsonSchema({ data_type: "DATETIME", is_nullable: "NO" })).toEqual({
      type: "string",
      format: "date-time",
      "x-bigquery-type": "DATETIME",
    });
    expect(bigQueryJsonSchema({ data_type: "BIGNUMERIC", is_nullable: "NO" })).toEqual({
      type: "number",
      "x-bigquery-type": "BIGNUMERIC",
    });
    expect(bigQueryJsonSchema({ data_type: "BYTES", is_nullable: "NO" })).toEqual({
      type: "string",
      format: "binary",
      "x-bigquery-type": "BYTES",
    });
    expect(bigQueryJsonSchema({ data_type: "RECORD", is_nullable: "NO" })).toEqual({
      type: "object",
      "x-bigquery-type": "RECORD",
    });
    expect(bigQueryJsonSchema({ data_type: "ARRAY", is_nullable: "NO" })).toEqual({
      type: "array",
      "x-bigquery-type": "ARRAY",
    });
  });

  it("normalizes client value wrappers into JSON", () => {
    expect(bigQueryValue(new BigQueryTimestamp("2026-01-02T03:04:05Z"))).toBe("2026-01-02T03:04:05.000Z");
    expect(bigQueryValue(new BigQueryInt("9007199254740993"))).toBe("9007199254740993");
    expect(bigQueryValue({ at: new Date("2026-01-02T00:00:00Z"), nested: [new BigQueryInt(7)] })).toEqual({
      at: "2026-01-02T00:00:00.000Z",
      nested: ["7"],
    });
  });

  it("builds predicates with the original temporal type", () => {
    expect(
      bigQueryFilterLiteral("2026-01-02T03:04:05.000Z", {
        type: "string",
        format: "date-time",
        "x-bigquery-type": "TIMESTAMP",
      }),
    ).toBe("TIMESTAMP '2026-01-02T03:04:05.000Z'");
    expect(
      bigQueryFilterLiteral("2026-01-02 03:04:05", {
        type: "string",
        format: "date-time",
        "x-bigquery-type": "DATETIME",
      }),
    ).toBe("DATETIME '2026-01-02 03:04:05'");
    expect(bigQueryFilterLiteral("123.45", { type: "number", "x-bigquery-type": "NUMERIC" })).toBe(
      "CAST('123.45' AS NUMERIC)",
    );
    expect(bigQueryFilterLiteral(42, { type: "integer", "x-bigquery-type": "INT64" })).toBe(
      "CAST('42' AS INT64)",
    );
    expect(bigQueryFilterLiteral("O'Hare", { type: "string", "x-bigquery-type": "STRING" })).toBe("'O\\'Hare'");
  });
});

describe("BigQuery source connector", () => {
  it("is registered with the expected read modes", () => {
    expect(sourceBigQuery.spec.name).toBe("source-bigquery");
    expect(sourceBigQuery.spec.actorType).toBe("source");
    expect(sourceBigQuery.spec.capabilities.readModes).toEqual(["full_refresh", "incremental"]);
    expect(sourceBigQuery.spec.capabilities.transport).toEqual(["stdio"]);
    expect(getSourceConnector("source-bigquery")).toBe(sourceBigQuery);
  });

  it("rejects an empty config before connecting", async () => {
    await expect(sourceBigQuery.check({})).rejects.toThrow();
    await expect(sourceBigQuery.discover({})).rejects.toThrow();
  });
});
