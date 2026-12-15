import type {
  Catalog,
  ConfiguredStream,
  JsonObject,
  JsonSchema,
  JsonValue,
  ReadMode,
  StreamSchema,
  SyncMode,
  WriteMode,
} from "./types.ts";
import { streamKey } from "./types.ts";
import { ConnectorError } from "./errors.ts";

const READ_MODES: ReadMode[] = ["full_refresh", "incremental", "cdc"];
const DEFAULT_READ_MODES: ReadMode[] = ["full_refresh", "incremental"];
const WRITE_MODES: WriteMode[] = ["append", "overwrite", "append_deduped", "overwrite_deduped"];

/** Columns destinations add themselves; a renamed source column cannot take these names. */
export const RESERVED_DESTINATION_COLUMNS: Record<string, true> = {
  _extracted_at: true,
  _meta: true,
  _deleted: true,
  _deleted_at: true,
  _raw_id: true,
  _data: true,
};

/** Portable destination identifier: works for quoted SQL and BigQuery column names. */
const DESTINATION_COLUMN_PATTERN = /^[A-Za-z_][A-Za-z0-9_]{0,127}$/;

/** Trim targets and drop identity mappings so only real renames are persisted. */
export function normalizeColumnRenames(
  renames?: Record<string, string> | null,
): Record<string, string> {
  const normalized: Record<string, string> = {};
  for (const [source, target] of Object.entries(renames ?? {})) {
    const name = target.trim();
    if (name === "" || name === source) continue;
    normalized[source] = name;
  }
  return normalized;
}

/** The stream as destinations see it: selected fields, primary key, cursor and schema keys renamed. */
export function destinationStream(stream: ConfiguredStream): ConfiguredStream {
  const renames = stream.columnRenames;
  if (!renames || Object.keys(renames).length === 0) return stream;
  const nameFor = (column: string): string => renames[column] ?? column;
  const selected = stream.selectedFields ? new Set(stream.selectedFields) : null;
  const properties: Record<string, JsonSchema> = {};
  for (const [column, schema] of Object.entries(stream.jsonSchema.properties ?? {})) {
    if (selected && !selected.has(column)) continue;
    properties[nameFor(column)] = schema;
  }
  return {
    ...stream,
    jsonSchema: {
      ...stream.jsonSchema,
      properties,
      required: stream.jsonSchema.required
        ?.filter((column) => !selected || selected.has(column))
        .map(nameFor),
    },
    selectedFields: stream.selectedFields ? stream.selectedFields.map(nameFor) : null,
    primaryKey: stream.primaryKey.map((set) => set.map(nameFor)),
    cursor: stream.cursor ? nameFor(stream.cursor) : null,
    hashedFields: stream.hashedFields?.map(nameFor),
    columnRenames: {},
  };
}

/** Rename record keys for the destination, reusing the input object when nothing changes. */
export function renameRecordData(
  data: JsonObject,
  renames: Record<string, string> | undefined,
): JsonObject {
  if (!renames || Object.keys(renames).length === 0) return data;
  let changed = false;
  const output: JsonObject = {};
  for (const [column, value] of Object.entries(data)) {
    const target = renames[column];
    if (target !== undefined && target !== column) changed = true;
    output[target ?? column] = value;
  }
  return changed ? output : data;
}

export function isReadMode(value: string): value is ReadMode {
  return (READ_MODES as string[]).includes(value);
}

export function isWriteMode(value: string): value is WriteMode {
  return (WRITE_MODES as string[]).includes(value);
}

export function normalizeSchema(schema: JsonSchema): JsonSchema {
  const properties: Record<string, JsonSchema> = {};
  for (const [key, value] of Object.entries(schema.properties ?? {})) {
    properties[key] = value;
  }
  return {
    type: schema.type ?? "object",
    properties,
    required: Array.isArray(schema.required) ? schema.required : [],
  };
}

export function fieldNames(schema: JsonSchema): string[] {
  return Object.keys(schema.properties ?? {});
}

export function flattenPrimaryKey(primaryKey: string[][] | undefined): string[] {
  if (!primaryKey || primaryKey.length === 0) return [];
  return [...new Set(primaryKey.flat())];
}

/**
 * The configured stream is the source of truth after validation. Merges discovered schema
 * metadata with the user's selection and rejects modes the connectors cannot honor.
 */
export function buildConfiguredStream(input: {
  discovered: StreamSchema;
  syncMode: SyncMode;
  cursor?: string | null;
  primaryKeys?: string[] | null;
  selectedFields?: string[] | null;
  columnRenames?: Record<string, string> | null;
}): ConfiguredStream {
  const { discovered } = input;
  const primaryKey = input.primaryKeys ? [input.primaryKeys] : discovered.primaryKey;
  const configured: ConfiguredStream = {
    name: discovered.name,
    namespace: discovered.namespace,
    jsonSchema: normalizeSchema(discovered.jsonSchema),
    primaryKey: primaryKey.filter((set) => set.length > 0),
    cursor: input.cursor ?? null,
    selectedFields: input.selectedFields ?? null,
    columnRenames: normalizeColumnRenames(input.columnRenames),
    isResumable: discovered.isResumable,
    syncMode: input.syncMode,
  };
  validateConfiguredStream(configured);
  return configured;
}

export function validateConfiguredStream(stream: ConfiguredStream): void {
  const { read, write } = stream.syncMode;
  if (!isReadMode(read)) {
    throw new ConnectorError("config", `unsupported read mode: ${String(read)}`);
  }
  if (!isWriteMode(write)) {
    throw new ConnectorError("config", `unsupported write mode: ${String(write)}`);
  }
  if (read === "incremental" && !stream.cursor) {
    throw new ConnectorError("config", `stream ${stream.name}: incremental sync requires a cursor field`);
  }
  if (read === "cdc" && stream.primaryKey.length === 0) {
    throw new ConnectorError("config", `stream ${stream.name}: CDC requires a primary key`);
  }
  if (read === "cdc" && write !== "append_deduped" && write !== "overwrite_deduped") {
    throw new ConnectorError(
      "config",
      `stream ${stream.name}: CDC requires a deduplicated write mode (append_deduped or overwrite_deduped)`,
    );
  }
  if (stream.cursor && !(stream.jsonSchema.properties ?? {})[stream.cursor]) {
    const names = fieldNames(stream.jsonSchema);
    throw new ConnectorError(
      "config",
      `stream ${stream.name}: cursor "${stream.cursor}" is not in the schema (fields: ${names.join(", ")})`,
    );
  }
  if (write === "append_deduped" || write === "overwrite_deduped") {
    if (stream.primaryKey.length === 0) {
      throw new ConnectorError("config", `stream ${stream.name}: deduped sync modes require a primary key`);
    }
    if (stream.primaryKey.some((set) => set.some((field) => !(stream.jsonSchema.properties ?? {})[field]))) {
      throw new ConnectorError("config", `stream ${stream.name}: primary key references an unknown field`);
    }
  }
  if (stream.selectedFields) {
    const known = new Set(fieldNames(stream.jsonSchema));
    for (const field of stream.selectedFields) {
      if (!known.has(field)) {
        throw new ConnectorError("config", `stream ${stream.name}: selected field "${field}" does not exist`);
      }
    }
    if (stream.cursor && !stream.selectedFields.includes(stream.cursor)) {
      // Cursor must be read even when it is not written to the destination.
      throw new ConnectorError("config", `stream ${stream.name}: the cursor field must remain selected`);
    }
    for (const set of stream.primaryKey) {
      for (const field of set) {
        if (!stream.selectedFields.includes(field)) {
          throw new ConnectorError("config", `stream ${stream.name}: primary key field "${field}" must remain selected`);
        }
      }
    }
  }
  if (stream.selectedFields && stream.selectedFields.length === 0) {
    throw new ConnectorError("config", `stream ${stream.name}: select at least one field`);
  }
  if (stream.columnRenames) {
    const known = new Set(fieldNames(stream.jsonSchema));
    const selected = stream.selectedFields ? new Set(stream.selectedFields) : null;
    for (const [source, target] of Object.entries(stream.columnRenames)) {
      if (!known.has(source)) {
        throw new ConnectorError("config", `stream ${stream.name}: renamed field "${source}" does not exist`);
      }
      if (selected && !selected.has(source)) {
        throw new ConnectorError("config", `stream ${stream.name}: renamed field "${source}" must remain selected`);
      }
      const name = target.trim();
      if (!DESTINATION_COLUMN_PATTERN.test(name)) {
        throw new ConnectorError(
          "config",
          `stream ${stream.name}: destination column "${name}" must start with a letter or underscore and contain only letters, numbers, and underscores`,
        );
      }
      if (RESERVED_DESTINATION_COLUMNS[name.toLowerCase()] === true) {
        throw new ConnectorError("config", `stream ${stream.name}: destination column "${name}" is reserved`);
      }
    }
    const destinationNames = new Map<string, string>();
    for (const field of selected ?? known) {
      const destination = stream.columnRenames[field] ?? field;
      const key = destination.toLowerCase();
      const previous = destinationNames.get(key);
      if (previous !== undefined && previous !== field) {
        throw new ConnectorError(
          "config",
          `stream ${stream.name}: fields "${previous}" and "${field}" would both write destination column "${destination}"`,
        );
      }
      destinationNames.set(key, field);
    }
  }
}

export function capabilitiesFor(discovered: StreamSchema): { readModes: ReadMode[]; writeModes: WriteMode[] } {
  const readModes = discovered.supportedReadModes.length > 0 ? discovered.supportedReadModes : DEFAULT_READ_MODES;
  return { readModes, writeModes: WRITE_MODES };
}

export function assertModeSupported(discovered: StreamSchema, mode: SyncMode): void {
  const caps = capabilitiesFor(discovered);
  if (!caps.readModes.includes(mode.read)) {
    throw new ConnectorError(
      "config",
      `stream ${discovered.name}: source does not support ${mode.read} (supports: ${caps.readModes.join(", ")})`,
    );
  }
}

export function findStream(catalog: Catalog, namespace: string, name: string): StreamSchema | undefined {
  return catalog.streams.find((stream) => stream.namespace === namespace && stream.name === name);
}

export function streamDisplayName(stream: { namespace: string; name: string }): string {
  return streamKey(stream.namespace, stream.name);
}

export interface CatalogChange {
  kind:
    | "stream_added"
    | "stream_removed"
    | "field_added"
    | "field_removed"
    | "type_changed"
    | "primary_key_changed"
    | "cursor_changed";
  stream: string;
  field?: string;
  from?: JsonValue;
  to?: JsonValue;
  breaking: boolean;
}

export interface CatalogDiff {
  changes: CatalogChange[];
  breaking: boolean;
}

function typeSignature(schema: JsonSchema): string {
  const type = Array.isArray(schema.type) ? schema.type.join("|") : (schema.type ?? "unknown");
  const format = schema.format ? `:${schema.format}` : "";
  return `${type}${format}`;
}

/** Diff applied catalog/config against a freshly discovered catalog. */
export function diffCatalog(
  previous: Catalog | null,
  next: Catalog,
  configured: ConfiguredStream[] = [],
): CatalogDiff {
  const changes: CatalogChange[] = [];
  const prevByKey = new Map((previous?.streams ?? []).map((stream) => [streamKey(stream.namespace, stream.name), stream]));
  const nextByKey = new Map(next.streams.map((stream) => [streamKey(stream.namespace, stream.name), stream]));
  const configuredByKey = new Map(configured.map((stream) => [streamKey(stream.namespace, stream.name), stream]));

  for (const [key, stream] of nextByKey) {
    const before = prevByKey.get(key);
    if (!before) {
      changes.push({ kind: "stream_added", stream: key, breaking: false });
      continue;
    }
    const beforeFields = before.jsonSchema.properties ?? {};
    const afterFields = stream.jsonSchema.properties ?? {};
    for (const [field, schema] of Object.entries(afterFields)) {
      const old = beforeFields[field];
      if (!old) {
        changes.push({ kind: "field_added", stream: key, field, breaking: false });
      } else if (typeSignature(old) !== typeSignature(schema)) {
        changes.push({
          kind: "type_changed",
          stream: key,
          field,
          from: typeSignature(old),
          to: typeSignature(schema),
          breaking: isNarrowing(old, schema),
        });
      }
    }
    for (const field of Object.keys(beforeFields)) {
      if (!afterFields[field]) {
        changes.push({ kind: "field_removed", stream: key, field, breaking: false });
      }
    }
    if (JSON.stringify(before.primaryKey) !== JSON.stringify(stream.primaryKey)) {
      changes.push({ kind: "primary_key_changed", stream: key, breaking: true });
    }
    const config = configuredByKey.get(key);
    if (config?.cursor && !afterFields[config.cursor]) {
      changes.push({ kind: "cursor_changed", stream: key, field: config.cursor, breaking: true });
    }
  }

  for (const key of prevByKey.keys()) {
    if (!nextByKey.has(key)) changes.push({ kind: "stream_removed", stream: key, breaking: false });
  }

  return { changes, breaking: changes.some((change) => change.breaking) };
}

function isNarrowing(before: JsonSchema, after: JsonSchema): boolean {
  const oldType = typeSignature(before);
  const newType = typeSignature(after);
  if (oldType === newType) return false;
  const wideners: Record<string, string[]> = {
    integer: ["number"],
    string: ["string:json"],
    boolean: ["string", "integer"],
  };
  return !(wideners[oldType.split(":")[0] ?? ""] ?? []).includes(newType);
}

/** Map a JSON Schema field to a destination SQL type. Conservative: widen, never truncate. */
export function jsonSchemaToSqlType(schema: JsonSchema): string {
  const type = Array.isArray(schema.type) ? schema.type[0] : schema.type;
  switch (type) {
    case "integer":
      return "bigint";
    case "number":
      return "double precision";
    case "boolean":
      return "boolean";
    case "object":
    case "array":
      return "jsonb";
    case "string":
      if (schema.format === "date-time") return "timestamptz";
      if (schema.format === "date") return "date";
      if (schema.format === "time") return "time";
      return "text";
    default:
      return "jsonb";
  }
}

/** Quote a SQL identifier. Rejects embedded NULs; doubles quotes. */
export function sqlIdentifier(name: string): string {
  if (name.includes("\u0000")) throw new ConnectorError("config", "identifier contains a NUL byte");
  return `"${name.replaceAll('"', '""')}"`;
}

export function safeTableName(name: string): string {
  return name
    .toLowerCase()
    .replaceAll(/[^a-z0-9_]+/g, "_")
    .replaceAll(/^_+|_+$/g, "")
    .slice(0, 63) || "stream";
}


