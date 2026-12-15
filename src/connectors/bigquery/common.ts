import { BigQuery, type BigQueryOptions } from "@google-cloud/bigquery";
import { z } from "zod";
import type { ConfiguredStream, JsonObject, JsonSchema, JsonValue } from "../../core/types.ts";
import { safeTableName } from "../../core/catalog.ts";
import { ConnectorError, publicError } from "../../core/errors.ts";

export const bigQueryConfigSchema = z.object({
  project_id: z.string().min(1),
  dataset: z.string().min(1),
  location: z.string().min(1).optional(),
  credentials: z.record(z.string(), z.unknown()).optional(),
  credentials_json: z.string().min(1).optional(),
  key_file: z.string().min(1).optional(),
  prefix: z.string().default(""),
  batch_size: z.number().int().min(1).max(10000).default(1000),
});

export type BigQueryConfig = z.infer<typeof bigQueryConfigSchema>;

export interface BigQueryField {
  name: string;
  type: string;
  mode: "NULLABLE";
}

export function parseBigQueryConfig(config: JsonObject): BigQueryConfig {
  return bigQueryConfigSchema.parse(config);
}

export function bigQueryClientOptions(config: BigQueryConfig): BigQueryOptions {
  const options: BigQueryOptions = { projectId: config.project_id };
  if (config.location) options.location = config.location;
  if (config.key_file) options.keyFilename = config.key_file;
  if (config.credentials) {
    options.credentials = config.credentials as NonNullable<BigQueryOptions["credentials"]>;
  } else if (config.credentials_json) {
    try {
      options.credentials = JSON.parse(config.credentials_json) as NonNullable<BigQueryOptions["credentials"]>;
    } catch (error) {
      throw new ConnectorError("config", `credentials_json is not valid JSON: ${publicError(error)}`);
    }
  }
  return options;
}

export function createBigQueryClient(config: BigQueryConfig): BigQuery {
  return new BigQuery(bigQueryClientOptions(config));
}

export function bigQueryTableId(config: BigQueryConfig, stream: string): string {
  return safeTableName(`${config.prefix}${stream}`);
}

export function qualifiedBigQueryTableIn(config: BigQueryConfig, dataset: string, table: string): string {
  return `${quoteIdent(config.project_id)}.${quoteIdent(dataset)}.${quoteIdent(table)}`;
}

export function qualifiedBigQueryTable(config: BigQueryConfig, table: string): string {
  return qualifiedBigQueryTableIn(config, config.dataset, table);
}

export function bigQueryInformationSchema(config: BigQueryConfig, dataset: string, view: string): string {
  return `${quoteIdent(`${config.project_id}.${dataset}`)}.INFORMATION_SCHEMA.${view}`;
}

export function destinationTableName(
  config: JsonObject,
  stream: string | { namespace?: string; stream: string },
): { schema: string; table: string } {
  const parsed = parseBigQueryConfig(config);
  const name = typeof stream === "string" ? stream : stream.stream;
  return { schema: parsed.dataset, table: bigQueryTableId(parsed, name) };
}

export function quoteIdent(name: string): string {
  if (name.includes("\u0000")) throw new Error("identifier contains a NUL byte");
  return `\`${name.replaceAll("\\", "\\\\").replaceAll("`", "\\`")}\``;
}

export function bigQueryType(schema: JsonSchema): string {
  const type = Array.isArray(schema.type) ? schema.type.find((value) => value !== "null") : schema.type;
  switch (type) {
    case "integer":
      return "INT64";
    case "number":
      return "FLOAT64";
    case "boolean":
      return "BOOL";
    case "object":
    case "array":
      return "JSON";
    case "string":
      if (schema.format === "date-time") return "TIMESTAMP";
      if (schema.format === "date") return "DATE";
      if (schema.format === "time") return "TIME";
      return "STRING";
    default:
      return "STRING";
  }
}

/** Map a BigQuery INFORMATION_SCHEMA column to a portable JSON schema. */
export function bigQueryJsonSchema(column: {
  data_type: string;
  is_nullable?: string;
}): JsonSchema {
  const dataType = column.data_type.toUpperCase();
  const nullable = (column.is_nullable ?? "YES").toUpperCase() === "YES";
  let schema: JsonSchema;
  switch (dataType) {
    case "INT64":
    case "INTEGER":
    case "INT":
    case "SMALLINT":
    case "TINYINT":
    case "BYTEINT":
      schema = { type: "integer" };
      break;
    case "FLOAT64":
    case "FLOAT":
    case "NUMERIC":
    case "BIGNUMERIC":
    case "DECIMAL":
    case "BIGDECIMAL":
      schema = { type: "number" };
      break;
    case "BOOL":
    case "BOOLEAN":
      schema = { type: "boolean" };
      break;
    case "DATE":
      schema = { type: "string", format: "date" };
      break;
    case "DATETIME":
      schema = { type: "string", format: "date-time" };
      break;
    case "TIMESTAMP":
      schema = { type: "string", format: "date-time" };
      break;
    case "TIME":
      schema = { type: "string", format: "time" };
      break;
    case "BYTES":
      schema = { type: "string", format: "binary" };
      break;
    case "JSON":
      schema = { type: "object" };
      break;
    case "RECORD":
    case "STRUCT":
      schema = { type: "object" };
      break;
    case "ARRAY":
    case "REPEATED":
      schema = { type: "array" };
      break;
    default:
      schema = { type: "string" };
      break;
  }
  schema["x-bigquery-type"] = dataType;
  if (nullable) {
    if (schema.type === "array") {
      schema.type = ["array", "null"];
    } else if (Array.isArray(schema.type)) {
      schema.type = [...schema.type, "null"];
    } else if (schema.type) {
      schema.type = [schema.type, "null"];
    }
  }
  return schema;
}

/** The original BigQuery type retained on a discovered JSON schema property. */
export function bigQueryNativeType(schema: JsonSchema): string | undefined {
  const native = schema["x-bigquery-type"];
  return typeof native === "string" ? native.toUpperCase() : undefined;
}

/** Normalize BigQuery client wrappers (dates, timestamps, big integers) into JSON. */
export function bigQueryValue(value: unknown): JsonValue {
  if (value === null || value === undefined) return null;
  if (typeof value === "string" || typeof value === "boolean") return value;
  if (typeof value === "number") return Number.isFinite(value) ? value : null;
  if (typeof value === "bigint") return value.toString();
  if (value instanceof Date) return value.toISOString();
  if (Buffer.isBuffer(value)) return value.toString("base64");
  if (Array.isArray(value)) return value.map((entry) => bigQueryValue(entry));
  if (typeof value === "object") {
    const candidate = value as { value?: unknown; type?: unknown; constructor?: { name?: string } };
    const className = candidate.constructor?.name ?? "";
    if (className.startsWith("BigQuery") || className === "Geography" || className === "BigQueryRange") {
      return candidate.value === undefined ? null : bigQueryValue(candidate.value);
    }
    if (className === "BigQueryInt" && candidate.value !== undefined) return String(candidate.value);
    const out: JsonObject = {};
    for (const [key, entry] of Object.entries(value as Record<string, unknown>)) {
      if (key === "__proto__" || key === "constructor" || key === "prototype") continue;
      out[key] = bigQueryValue(entry);
    }
    return out;
  }
  return String(value);
}

export function typedFields(stream: ConfiguredStream): BigQueryField[] {
  const properties = stream.jsonSchema.properties ?? {};
  const names = stream.selectedFields ?? Object.keys(properties);
  return names.map((name) => ({
    name,
    type: bigQueryType(properties[name] ?? {}),
    mode: "NULLABLE",
  }));
}

export function fieldsForTable(
  stream: ConfiguredStream,
  kind: "typed" | "raw" | "history",
): BigQueryField[] {
  const fields = typedFields(stream);
  if (kind === "raw") {
    return [
      { name: "_raw_id", type: "STRING", mode: "NULLABLE" },
      { name: "_extracted_at", type: "TIMESTAMP", mode: "NULLABLE" },
      { name: "_data", type: "JSON", mode: "NULLABLE" },
    ];
  }
  if (kind === "history") {
    return [...fields, { name: "_extracted_at", type: "TIMESTAMP", mode: "NULLABLE" }];
  }
  return [
    ...fields,
    { name: "_extracted_at", type: "TIMESTAMP", mode: "NULLABLE" },
    { name: "_meta", type: "JSON", mode: "NULLABLE" },
    { name: "_deleted", type: "BOOL", mode: "NULLABLE" },
    { name: "_deleted_at", type: "TIMESTAMP", mode: "NULLABLE" },
  ];
}

function escapeString(value: string): string {
  return value
    .replaceAll("\\", "\\\\")
    .replaceAll("'", "\\'")
    .replaceAll("\n", "\\n")
    .replaceAll("\r", "\\r")
    .replaceAll("\t", "\\t");
}

/** Literal for read-side predicates, honoring the original BigQuery temporal type. */
export function bigQueryFilterLiteral(value: JsonValue | undefined, schema: JsonSchema): string {
  const native = bigQueryNativeType(schema);
  if (value === null || value === undefined) {
    return `CAST(NULL AS ${native ?? bigQueryType(schema)})`;
  }
  const text = String(value);
  switch (native) {
    case "DATETIME":
      return `DATETIME '${escapeString(text)}'`;
    case "TIMESTAMP":
      return `TIMESTAMP '${escapeString(text)}'`;
    case "DATE":
      return `DATE '${escapeString(text)}'`;
    case "TIME":
      return `TIME '${escapeString(text)}'`;
    case "BYTES":
      return `FROM_BASE64('${escapeString(text)}')`;
    case "NUMERIC":
    case "DECIMAL":
      return `CAST('${escapeString(text)}' AS NUMERIC)`;
    case "BIGNUMERIC":
    case "BIGDECIMAL":
      return `CAST('${escapeString(text)}' AS BIGNUMERIC)`;
    default:
      return sqlLiteral(value, schema);
  }
}

/** BigQuery SQL literal for one typed value. Nulls are cast so UNION ALL columns keep their type. */
export function sqlLiteral(value: JsonValue | undefined, schema: JsonSchema): string {
  const type = bigQueryType(schema);
  if (value === null || value === undefined) return `CAST(NULL AS ${type})`;
  if (type === "JSON") {
    // JSON numbers are stored as FLOAT64, so high-precision decimals (e.g. Postgres
    // NUMERIC inside JSONB) must round instead of failing the default 'exact' mode.
    return `PARSE_JSON('${escapeString(typeof value === "string" ? value : JSON.stringify(value))}', wide_number_mode => 'round')`;
  }
  if (type === "TIMESTAMP") return `TIMESTAMP '${escapeString(String(value))}'`;
  if (type === "DATE") return `DATE '${escapeString(String(value))}'`;
  if (type === "TIME") return `TIME '${escapeString(String(value))}'`;
  if (type === "BOOL") return value === true || value === "true" ? "TRUE" : "FALSE";
  if (type === "INT64") return `CAST('${escapeString(String(value))}' AS INT64)`;
  if (type === "FLOAT64") return `CAST('${escapeString(String(value))}' AS FLOAT64)`;
  return `'${escapeString(String(value))}'`;
}

export function mergeSql(
  config: BigQueryConfig,
  stream: ConfiguredStream,
  table: string,
  rows: Array<Record<string, JsonValue>>,
  primaryKey: string[],
): string {
  const properties = stream.jsonSchema.properties ?? {};
  const fields = fieldsForTable(stream, "typed");
  const source = rows
    .map((row) => {
      const values = fields.map((field) => {
        if (field.name === "_extracted_at" || field.name === "_deleted_at") {
          return sqlLiteral(row[field.name], { type: "string", format: "date-time" });
        }
        if (field.name === "_meta") {
          return sqlLiteral(row[field.name], { type: "object" });
        }
        if (field.name === "_deleted") {
          return sqlLiteral(row[field.name], { type: "boolean" });
        }
        return sqlLiteral(row[field.name], properties[field.name] ?? {});
      });
      return `SELECT ${values.map((value, index) => `${value} AS ${quoteIdent(fields[index]!.name)}`).join(", ")}`;
    })
    .join("\nUNION ALL\n");

  const pk = primaryKey.map(quoteIdent);
  const on = pk.map((column) => `T.${column} = S.${column}`).join(" AND ");
  const updates = fields
    .filter((field) => !primaryKey.includes(field.name))
    .map((field) => `${quoteIdent(field.name)} = S.${quoteIdent(field.name)}`);
  const inserts = fields.map((field) => quoteIdent(field.name)).join(", ");
  const insertValues = fields.map((field) => `S.${quoteIdent(field.name)}`).join(", ");

  return `MERGE ${qualifiedBigQueryTable(config, table)} T
USING (
${source}
) S
ON ${on}
${updates.length > 0 ? `WHEN MATCHED THEN UPDATE SET ${updates.join(", ")}` : ""}
WHEN NOT MATCHED THEN INSERT (${inserts}) VALUES (${insertValues})`;
}

function jsonPath(name: string): string {
  if (/^[A-Za-z_][A-Za-z0-9_]*$/.test(name)) return `$.${name}`;
  return `$."${name.replaceAll("\\", "\\\\").replaceAll('"', '\\"')}"`;
}

function jsonFieldExpression(field: BigQueryField): string {
  const value = `JSON_VALUE(row, '${escapeString(jsonPath(field.name))}')`;
  if (field.type === "JSON") return `PARSE_JSON(${value}, wide_number_mode => 'round')`;
  if (field.type === "STRING") return value;
  return `SAFE_CAST(${value} AS ${field.type})`;
}

/** Read one JSON row per element of an `ARRAY<STRING>` named `@rows`. */
export function jsonRowSourceSql(fields: BigQueryField[]): string {
  const selects = fields
    .map((field) => `${jsonFieldExpression(field)} AS ${quoteIdent(field.name)}`)
    .join(", ");
  return `SELECT ${selects} FROM UNNEST(@rows) AS row`;
}

export function insertJsonSql(config: BigQueryConfig, table: string, fields: BigQueryField[]): string {
  return `INSERT INTO ${qualifiedBigQueryTable(config, table)}
(${fields.map((field) => quoteIdent(field.name)).join(", ")})
${jsonRowSourceSql(fields)}`;
}

export function mergeJsonSql(
  config: BigQueryConfig,
  stream: ConfiguredStream,
  table: string,
  primaryKey: string[],
): string {
  const fields = fieldsForTable(stream, "typed");
  const pk = primaryKey.map(quoteIdent);
  const on = pk.map((column) => `T.${column} = S.${column}`).join(" AND ");
  const updates = fields
    .filter((field) => !primaryKey.includes(field.name))
    .map((field) => `${quoteIdent(field.name)} = S.${quoteIdent(field.name)}`);
  const inserts = fields.map((field) => quoteIdent(field.name)).join(", ");
  const insertValues = fields.map((field) => `S.${quoteIdent(field.name)}`).join(", ");

  return `MERGE ${qualifiedBigQueryTable(config, table)} T
USING (
${jsonRowSourceSql(fields)}
) S
ON ${on}
${updates.length > 0 ? `WHEN MATCHED THEN UPDATE SET ${updates.join(", ")}` : ""}
WHEN NOT MATCHED THEN INSERT (${inserts}) VALUES (${insertValues})`;
}

/** Query requests are capped at 10 MiB; leave room for the SQL and parameter envelope. */
export const BIGQUERY_MAX_QUERY_BYTES = 6 * 1024 * 1024;

/**
 * Split rows into JSON-string query parameters below BigQuery's request limit.
 * Each row is serialized as a JSON string again inside the query parameters, so escaped
 * quotes and backslashes count toward the request size.
 */
export function jsonRowBatches(
  rows: Array<Record<string, JsonValue>>,
  maxBytes = BIGQUERY_MAX_QUERY_BYTES,
): string[][] {
  const batches: string[][] = [];
  let current: string[] = [];
  let bytes = 0;
  for (const row of rows) {
    const text = JSON.stringify(row);
    const size = Buffer.byteLength(JSON.stringify(text)) + 1;
    if (current.length > 0 && bytes + size > maxBytes) {
      batches.push(current);
      current = [];
      bytes = 0;
    }
    current.push(text);
    bytes += size;
  }
  if (current.length > 0) batches.push(current);
  return batches;
}

/** BigQuery rejects standard SQL statements over 1,048,576 characters. */
export const BIGQUERY_MAX_QUERY_CHARS = 900_000;

/** Streaming inserts reject request payloads over 10 MiB; leave room for protocol overhead. */
export const BIGQUERY_MAX_INSERT_BYTES = 8 * 1024 * 1024;

/**
 * Split rows into streaming-insert requests below BigQuery's payload limit.
 * A single oversized row still gets its own batch; the server error then reports the real limit.
 */
export function insertRowBatches(
  rows: Array<Record<string, JsonValue>>,
  maxBytes = BIGQUERY_MAX_INSERT_BYTES,
): Array<Array<Record<string, JsonValue>>> {
  const batches: Array<Array<Record<string, JsonValue>>> = [];
  let current: Array<Record<string, JsonValue>> = [];
  let bytes = 0;
  for (const row of rows) {
    const size = Buffer.byteLength(JSON.stringify(row));
    if (current.length > 0 && bytes + size > maxBytes) {
      batches.push(current);
      current = [];
      bytes = 0;
    }
    current.push(row);
    bytes += size;
  }
  if (current.length > 0) batches.push(current);
  return batches;
}

/**
 * Split merge rows into statements below BigQuery's query-length limit.
 * A single oversized row is returned as-is; the server error then names the real limit.
 */
export function mergeSqlBatches(
  config: BigQueryConfig,
  stream: ConfiguredStream,
  table: string,
  rows: Array<Record<string, JsonValue>>,
  primaryKey: string[],
  maxChars = BIGQUERY_MAX_QUERY_CHARS,
): string[] {
  const sql = mergeSql(config, stream, table, rows, primaryKey);
  if (sql.length <= maxChars || rows.length <= 1) return [sql];
  const middle = Math.ceil(rows.length / 2);
  return [
    ...mergeSqlBatches(config, stream, table, rows.slice(0, middle), primaryKey, maxChars),
    ...mergeSqlBatches(config, stream, table, rows.slice(middle), primaryKey, maxChars),
  ];
}

export function deleteKeysSql(
  config: BigQueryConfig,
  table: string,
  primaryKey: string[],
): string {
  const keyExpression = `TO_JSON_STRING(STRUCT(${primaryKey
    .map((column) => `CAST(${quoteIdent(column)} AS STRING) AS ${quoteIdent(column)}`)
    .join(", ")}))`;
  return `DELETE FROM ${qualifiedBigQueryTable(config, table)} WHERE ${keyExpression} IN UNNEST(@keys)`;
}

export function keyJson(primaryKey: string[], row: Record<string, JsonValue>): string {
  return JSON.stringify(
    Object.fromEntries(
      primaryKey.map((column) => {
        const value = row[column];
        return [column, value === null || value === undefined ? null : String(value)];
      }),
    ),
  );
}
