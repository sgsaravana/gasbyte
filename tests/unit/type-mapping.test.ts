import { describe, expect, it } from "bun:test";
import type { Catalog, JsonSchema } from "../../src/core/types.ts";
import { diffCatalog, jsonSchemaToSqlType } from "../../src/core/catalog.ts";
import {
  columnJsonSchema as postgresColumnJsonSchema,
} from "../../src/connectors/postgres/common.ts";
import { columnJsonSchema as mysqlColumnJsonSchema } from "../../src/connectors/mysql/common.ts";
import { bigQueryJsonSchema, bigQueryType } from "../../src/connectors/bigquery/common.ts";
import { mysqlSqlType } from "../../src/connectors/destination-mysql.ts";

type SourceKind = "postgres" | "mysql" | "bigquery";

interface SourceCase {
  name: string;
  source: SourceKind;
  input: Record<string, string>;
  normalized: JsonSchema;
  pg: string;
  mysql: string;
  bq: string;
}

function normalize(source: SourceKind, input: Record<string, string>): JsonSchema {
  if (source === "postgres") {
    return postgresColumnJsonSchema({
      data_type: input.data_type ?? "",
      udt_name: input.udt_name ?? "",
      is_nullable: input.is_nullable ?? "NO",
    });
  }
  if (source === "mysql") {
    return mysqlColumnJsonSchema({
      data_type: input.data_type ?? "",
      column_type: input.column_type,
      is_nullable: input.is_nullable ?? "NO",
    });
  }
  return bigQueryJsonSchema({
    data_type: input.data_type ?? "",
    is_nullable: input.is_nullable ?? "NO",
  });
}

const SOURCE_CASES: SourceCase[] = [
  {
    name: "postgres integer",
    source: "postgres",
    input: { data_type: "integer", udt_name: "int4" },
    normalized: { type: "integer" },
    pg: "bigint",
    mysql: "bigint",
    bq: "INT64",
  },
  {
    name: "postgres bigint",
    source: "postgres",
    input: { data_type: "bigint", udt_name: "int8" },
    normalized: { type: "integer" },
    pg: "bigint",
    mysql: "bigint",
    bq: "INT64",
  },
  {
    name: "postgres numeric",
    source: "postgres",
    input: { data_type: "numeric", udt_name: "numeric" },
    normalized: { type: "number" },
    pg: "double precision",
    mysql: "double",
    bq: "FLOAT64",
  },
  {
    name: "postgres double precision",
    source: "postgres",
    input: { data_type: "double precision", udt_name: "float8" },
    normalized: { type: "number" },
    pg: "double precision",
    mysql: "double",
    bq: "FLOAT64",
  },
  {
    name: "postgres boolean",
    source: "postgres",
    input: { data_type: "boolean", udt_name: "bool" },
    normalized: { type: "boolean" },
    pg: "boolean",
    mysql: "tinyint(1)",
    bq: "BOOL",
  },
  {
    name: "postgres jsonb",
    source: "postgres",
    input: { data_type: "jsonb", udt_name: "jsonb" },
    normalized: { type: "object" },
    pg: "jsonb",
    mysql: "json",
    bq: "JSON",
  },
  {
    name: "postgres date",
    source: "postgres",
    input: { data_type: "date", udt_name: "date" },
    normalized: { type: "string", format: "date" },
    pg: "date",
    mysql: "date",
    bq: "DATE",
  },
  {
    name: "postgres timestamptz",
    source: "postgres",
    input: { data_type: "timestamp with time zone", udt_name: "timestamptz" },
    normalized: { type: "string", format: "date-time" },
    pg: "timestamptz",
    mysql: "datetime(6)",
    bq: "TIMESTAMP",
  },
  {
    name: "postgres time",
    source: "postgres",
    input: { data_type: "time without time zone", udt_name: "time" },
    normalized: { type: "string", format: "time" },
    pg: "time",
    mysql: "time(6)",
    bq: "TIME",
  },
  {
    name: "postgres bytea",
    source: "postgres",
    input: { data_type: "bytea", udt_name: "bytea" },
    normalized: { type: "string", format: "binary" },
    pg: "text",
    mysql: "longtext",
    bq: "STRING",
  },
  {
    name: "postgres uuid",
    source: "postgres",
    input: { data_type: "uuid", udt_name: "uuid" },
    normalized: { type: "string", format: "uuid" },
    pg: "text",
    mysql: "longtext",
    bq: "STRING",
  },
  {
    name: "postgres text",
    source: "postgres",
    input: { data_type: "text", udt_name: "text" },
    normalized: { type: "string" },
    pg: "text",
    mysql: "longtext",
    bq: "STRING",
  },
  {
    name: "postgres array",
    source: "postgres",
    input: { data_type: "ARRAY", udt_name: "_int4" },
    normalized: { type: "array" },
    pg: "jsonb",
    mysql: "json",
    bq: "JSON",
  },
  {
    name: "mysql bigint",
    source: "mysql",
    input: { data_type: "bigint" },
    normalized: { type: "integer" },
    pg: "bigint",
    mysql: "bigint",
    bq: "INT64",
  },
  {
    name: "mysql decimal",
    source: "mysql",
    input: { data_type: "decimal" },
    normalized: { type: "number" },
    pg: "double precision",
    mysql: "double",
    bq: "FLOAT64",
  },
  {
    name: "mysql double",
    source: "mysql",
    input: { data_type: "double" },
    normalized: { type: "number" },
    pg: "double precision",
    mysql: "double",
    bq: "FLOAT64",
  },
  {
    name: "mysql json",
    source: "mysql",
    input: { data_type: "json" },
    normalized: { type: "object" },
    pg: "jsonb",
    mysql: "json",
    bq: "JSON",
  },
  {
    name: "mysql date",
    source: "mysql",
    input: { data_type: "date" },
    normalized: { type: "string", format: "date" },
    pg: "date",
    mysql: "date",
    bq: "DATE",
  },
  {
    name: "mysql datetime",
    source: "mysql",
    input: { data_type: "datetime" },
    normalized: { type: "string", format: "date-time" },
    pg: "timestamptz",
    mysql: "datetime(6)",
    bq: "TIMESTAMP",
  },
  {
    name: "mysql timestamp",
    source: "mysql",
    input: { data_type: "timestamp" },
    normalized: { type: "string", format: "date-time" },
    pg: "timestamptz",
    mysql: "datetime(6)",
    bq: "TIMESTAMP",
  },
  {
    name: "mysql time",
    source: "mysql",
    input: { data_type: "time" },
    normalized: { type: "string", format: "time" },
    pg: "time",
    mysql: "time(6)",
    bq: "TIME",
  },
  {
    name: "mysql blob",
    source: "mysql",
    input: { data_type: "blob" },
    normalized: { type: "string", format: "binary" },
    pg: "text",
    mysql: "longtext",
    bq: "STRING",
  },
  {
    name: "mysql boolean",
    source: "mysql",
    input: { data_type: "boolean" },
    normalized: { type: "boolean" },
    pg: "boolean",
    mysql: "tinyint(1)",
    bq: "BOOL",
  },
  {
    name: "mysql varchar",
    source: "mysql",
    input: { data_type: "varchar" },
    normalized: { type: "string" },
    pg: "text",
    mysql: "longtext",
    bq: "STRING",
  },
  {
    name: "mysql enum",
    source: "mysql",
    input: { data_type: "enum" },
    normalized: { type: "string" },
    pg: "text",
    mysql: "longtext",
    bq: "STRING",
  },
  {
    name: "bigquery INT64",
    source: "bigquery",
    input: { data_type: "INT64" },
    normalized: { type: "integer" },
    pg: "bigint",
    mysql: "bigint",
    bq: "INT64",
  },
  {
    name: "bigquery FLOAT64",
    source: "bigquery",
    input: { data_type: "FLOAT64" },
    normalized: { type: "number" },
    pg: "double precision",
    mysql: "double",
    bq: "FLOAT64",
  },
  {
    name: "bigquery BOOL",
    source: "bigquery",
    input: { data_type: "BOOL" },
    normalized: { type: "boolean" },
    pg: "boolean",
    mysql: "tinyint(1)",
    bq: "BOOL",
  },
  {
    name: "bigquery JSON",
    source: "bigquery",
    input: { data_type: "JSON" },
    normalized: { type: "object" },
    pg: "jsonb",
    mysql: "json",
    bq: "JSON",
  },
  {
    name: "bigquery DATE",
    source: "bigquery",
    input: { data_type: "DATE" },
    normalized: { type: "string", format: "date" },
    pg: "date",
    mysql: "date",
    bq: "DATE",
  },
  {
    name: "bigquery DATETIME",
    source: "bigquery",
    input: { data_type: "DATETIME" },
    normalized: { type: "string", format: "date-time" },
    pg: "timestamptz",
    mysql: "datetime(6)",
    bq: "TIMESTAMP",
  },
  {
    name: "bigquery TIMESTAMP",
    source: "bigquery",
    input: { data_type: "TIMESTAMP" },
    normalized: { type: "string", format: "date-time" },
    pg: "timestamptz",
    mysql: "datetime(6)",
    bq: "TIMESTAMP",
  },
  {
    name: "bigquery TIME",
    source: "bigquery",
    input: { data_type: "TIME" },
    normalized: { type: "string", format: "time" },
    pg: "time",
    mysql: "time(6)",
    bq: "TIME",
  },
  {
    name: "bigquery BYTES",
    source: "bigquery",
    input: { data_type: "BYTES" },
    normalized: { type: "string", format: "binary" },
    pg: "text",
    mysql: "longtext",
    bq: "STRING",
  },
  {
    name: "bigquery STRING",
    source: "bigquery",
    input: { data_type: "STRING" },
    normalized: { type: "string" },
    pg: "text",
    mysql: "longtext",
    bq: "STRING",
  },
  {
    name: "bigquery ARRAY",
    source: "bigquery",
    input: { data_type: "ARRAY" },
    normalized: { type: "array" },
    pg: "jsonb",
    mysql: "json",
    bq: "JSON",
  },
  {
    name: "bigquery RECORD",
    source: "bigquery",
    input: { data_type: "RECORD" },
    normalized: { type: "object" },
    pg: "jsonb",
    mysql: "json",
    bq: "JSON",
  },
];

const NULLABLE_DESTINATION_CASES: Array<{
  name: string;
  schema: JsonSchema;
  pg: string;
  mysql: string;
  bq: string;
}> = [
  {
    name: "nullable integer",
    schema: { type: ["integer", "null"] },
    pg: "bigint",
    mysql: "bigint",
    bq: "INT64",
  },
  {
    name: "nullable string",
    schema: { type: ["string", "null"] },
    pg: "text",
    mysql: "longtext",
    bq: "STRING",
  },
  {
    name: "nullable boolean",
    schema: { type: ["boolean", "null"] },
    pg: "boolean",
    mysql: "tinyint(1)",
    bq: "BOOL",
  },
  {
    name: "nullable object",
    schema: { type: ["object", "null"] },
    pg: "jsonb",
    mysql: "json",
    bq: "JSON",
  },
  {
    name: "nullable array",
    schema: { type: ["array", "null"] },
    pg: "jsonb",
    mysql: "json",
    bq: "JSON",
  },
];

describe("type mapping matrix", () => {
  for (const testCase of SOURCE_CASES) {
    it(`${testCase.name} maps through every destination`, () => {
      const normalized = normalize(testCase.source, testCase.input);
      expect(normalized).toMatchObject(testCase.normalized);
      expect(jsonSchemaToSqlType(normalized)).toBe(testCase.pg);
      expect(mysqlSqlType(normalized)).toBe(testCase.mysql);
      expect(bigQueryType(normalized)).toBe(testCase.bq);
    });
  }

  for (const testCase of NULLABLE_DESTINATION_CASES) {
    it(`${testCase.name} maps through every destination`, () => {
      expect(jsonSchemaToSqlType(testCase.schema)).toBe(testCase.pg);
      expect(mysqlSqlType(testCase.schema)).toBe(testCase.mysql);
      expect(bigQueryType(testCase.schema)).toBe(testCase.bq);
    });
  }
});

function catalogWithField(schema: JsonSchema): Catalog {
  return {
    streams: [
      {
        name: "items",
        namespace: "public",
        jsonSchema: { type: "object", properties: { value: schema } },
        primaryKey: [],
        cursorFields: [],
        supportedReadModes: ["full_refresh"],
        isResumable: true,
      },
    ],
  };
}

const WIDENING_CASES: Array<{
  name: string;
  before: JsonSchema;
  after: JsonSchema;
  breaking: boolean;
}> = [
  { name: "integer to number", before: { type: "integer" }, after: { type: "number" }, breaking: false },
  { name: "boolean to string", before: { type: "boolean" }, after: { type: "string" }, breaking: false },
  { name: "boolean to integer", before: { type: "boolean" }, after: { type: "integer" }, breaking: false },
  {
    name: "string to JSON string",
    before: { type: "string" },
    after: { type: "string", format: "json" },
    breaking: false,
  },
  { name: "number to integer", before: { type: "number" }, after: { type: "integer" }, breaking: true },
  { name: "integer to boolean", before: { type: "integer" }, after: { type: "boolean" }, breaking: true },
  { name: "string to date-time", before: { type: "string" }, after: { type: "string", format: "date-time" }, breaking: true },
  { name: "object to array", before: { type: "object" }, after: { type: "array" }, breaking: true },
];

describe("catalog type widening", () => {
  for (const testCase of WIDENING_CASES) {
    it(`${testCase.name} is ${testCase.breaking ? "breaking" : "non-breaking"}`, () => {
      const diff = diffCatalog(catalogWithField(testCase.before), catalogWithField(testCase.after));
      const change = diff.changes.find((candidate) => candidate.kind === "type_changed");
      expect(change?.breaking).toBe(testCase.breaking);
      expect(diff.breaking).toBe(testCase.breaking);
    });
  }

  it("does not report a change for identical types", () => {
    const diff = diffCatalog(catalogWithField({ type: "integer" }), catalogWithField({ type: "integer" }));
    expect(diff.changes.filter((candidate) => candidate.kind === "type_changed")).toHaveLength(0);
    expect(diff.breaking).toBe(false);
  });
});
