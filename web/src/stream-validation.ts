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
