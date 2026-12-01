import { z } from "zod";
import type { ConfiguredStream, JsonObject, JsonSchema, JsonValue } from "../../core/types.ts";
import { safeTableName } from "../../core/catalog.ts";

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

export function bigQueryTableId(config: BigQueryConfig, stream: string): string {
  return safeTableName(`${config.prefix}${stream}`);
}

export function qualifiedBigQueryTable(config: BigQueryConfig, table: string): string {
  return `${quoteIdent(config.project_id)}.${quoteIdent(config.dataset)}.${quoteIdent(table)}`;
}

export function destinationTableName(
  config: JsonObject,
  stream: string,
): { schema: string; table: string } {
  const parsed = parseBigQueryConfig(config);
  return { schema: parsed.dataset, table: bigQueryTableId(parsed, stream) };
}

export function quoteIdent(name: string): string {
  if (name.includes("\u0000")) throw new Error("identifier contains a NUL byte");
  return `\`${name.replaceAll("`", "\\`")}\``;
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

/** BigQuery SQL literal for one typed value. Nulls are cast so UNION ALL columns keep their type. */
export function sqlLiteral(value: JsonValue | undefined, schema: JsonSchema): string {
  const type = bigQueryType(schema);
  if (value === null || value === undefined) return `CAST(NULL AS ${type})`;
  if (type === "JSON") {
    return `JSON '${escapeString(typeof value === "string" ? value : JSON.stringify(value))}'`;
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
