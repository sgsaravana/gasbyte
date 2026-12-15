import type { StreamSchema } from "./api.ts";

export interface StreamValidationInput {
  read: string;
  write: string;
  cursor: string;
  pk: string;
  supportedReadModes: string[];
  fields: string[];
}

export function splitFields(value: string): string[] {
  return value
    .split(",")
    .map((field) => field.trim())
    .filter(Boolean);
}

const DESTINATION_COLUMN_PATTERN = /^[A-Za-z_][A-Za-z0-9_]{0,127}$/;
const RESERVED_DESTINATION_COLUMNS: Record<string, true> = {
  _extracted_at: true,
  _meta: true,
  _deleted: true,
  _deleted_at: true,
  _raw_id: true,
  _data: true,
};

export interface ColumnMappingInput {
  /** Stream schema fields, in source order. */
  fields: string[];
  /** Fields selected for sync, in source order. */
  selected: string[];
  /** Source column -> destination column for every field; identity when unchanged. */
  names: Record<string, string>;
  /** Cursor and primary-key columns that must stay selected. */
  required: string[];
}

/** Mirror server-side destination-column rules so mapping errors appear before Save. */
export function validateColumnMapping(input: ColumnMappingInput): string[] {
  const errors: string[] = [];
  if (input.selected.length === 0) errors.push("Select at least one column to sync.");
  const missingRequired = input.required.filter((field) => !input.selected.includes(field));
  if (missingRequired.length > 0) {
    errors.push(`Required column${missingRequired.length === 1 ? "" : "s"} must stay selected: ${missingRequired.join(", ")}.`);
  }

  const used = new Map<string, string>();
  for (const field of input.selected) {
    const name = (input.names[field] ?? field).trim();
    if (!DESTINATION_COLUMN_PATTERN.test(name)) {
      errors.push(
        `Destination column for "${field}" must start with a letter or underscore and use only letters, numbers, and underscores.`,
      );
    } else if (RESERVED_DESTINATION_COLUMNS[name.toLowerCase()] === true) {
      errors.push(`Destination column "${name}" is reserved.`);
    }
    const key = name.toLowerCase();
    const previous = used.get(key);
    if (previous !== undefined && previous !== field) {
      errors.push(`"${previous}" and "${field}" would both write destination column "${name}".`);
    }
    used.set(key, field);
  }
  return errors;
}

/** All selected fields collapse to `null`, the server's "sync every field" form. */
export function normalizeSelectedFields(selected: string[] | null, fields: string[]): string[] | null {
  const filtered = selected === null ? fields : fields.filter((field) => selected.includes(field));
  return filtered.length === fields.length ? null : filtered;
}

/** Persist only real renames for columns that are actually synced, in schema order. */
export function columnRenamesForSelection(
  fields: string[],
  selected: string[],
  names: Record<string, string>,
): Record<string, string> {
  const renames: Record<string, string> = {};
  for (const field of fields) {
    if (!selected.includes(field)) continue;
    const name = (names[field] ?? field).trim();
    if (name !== "" && name !== field) renames[field] = name;
  }
  return renames;
}

export function togglePrimaryKeyField(current: string, field: string): string {
  const selected = splitFields(current);
  return selected.includes(field)
    ? selected.filter((entry) => entry !== field).join(",")
    : [...selected, field].join(",");
}

/**
 * Mirror the server-side stream validation so the form can flag errors while
 * the user edits instead of failing after Save/Create.
 */
export function validateStreamSettings(input: StreamValidationInput): string[] {
  const errors: string[] = [];
  if (input.supportedReadModes.length > 0 && !input.supportedReadModes.includes(input.read)) {
    errors.push(`Read mode "${input.read}" is not supported by this source.`);
  }

  const primaryKey = splitFields(input.pk);
  const cursor = input.cursor.trim();
  if (input.read === "incremental" && cursor === "") {
    errors.push("Incremental read requires a cursor field.");
  }
  if (input.read === "cdc" && primaryKey.length === 0) {
    errors.push("CDC requires a primary key.");
  }
  if (
    input.read === "cdc" &&
    input.write !== "append_deduped" &&
    input.write !== "overwrite_deduped"
  ) {
    errors.push("CDC requires a deduplicated write mode.");
  }
  if (
    (input.write === "append_deduped" || input.write === "overwrite_deduped") &&
    primaryKey.length === 0
  ) {
    errors.push("Deduplicated writes require a primary key.");
  }

  if (input.fields.length > 0) {
    if (cursor !== "" && !input.fields.includes(cursor)) {
      errors.push(`Cursor "${cursor}" is not in the stream schema.`);
    }
    const unknown = primaryKey.filter((field) => !input.fields.includes(field));
    if (unknown.length > 0) {
      errors.push(`Primary key field${unknown.length === 1 ? "" : "s"} not in the stream schema: ${unknown.join(", ")}.`);
    }
  }
  return errors;
}

export function validateCatalogChoice(
  stream: StreamSchema,
  choice: { read: string; write: string; cursor: string; pk: string },
): string[] {
  return validateStreamSettings({
    ...choice,
    supportedReadModes: stream.supportedReadModes,
    fields: Object.keys(stream.jsonSchema.properties ?? {}),
  });
}
