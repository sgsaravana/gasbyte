import type { StreamSchema, StreamTransformationBinding } from "../../api.ts";
import {
  columnRenamesForSelection,
  splitFields,
  validateCatalogChoice,
  validateColumnMapping,
} from "../../stream-validation.ts";

export interface StreamChoice {
  enabled: boolean;
  read: string;
  write: string;
  cursor: string;
  pk: string;
  selectedFields: string[] | null;
  columnRenames: Record<string, string>;
  transformation: StreamTransformationBinding | null;
}

export interface ColumnSelection {
  selectedFields: string[] | null;
  columnRenames: Record<string, string>;
  transformation?: StreamTransformationBinding | null;
}

export function keyOf(stream: { namespace: string; name: string }): string {
  return `${stream.namespace}.${stream.name}`;
}

export function flattenPk(primaryKey: string[][]): string {
  return (primaryKey[0] ?? []).join(",");
}

export function defaultStreamChoice(stream: StreamSchema, enabled = false): StreamChoice {
  const read = stream.supportedReadModes[0] ?? "full_refresh";
  return {
    enabled,
    read,
    write: read === "cdc" ? "append_deduped" : "append",
    cursor: stream.cursorFields[0] ?? "",
    pk: flattenPk(stream.primaryKey),
    selectedFields: null,
    columnRenames: {},
    transformation: null,
  };
}

export function requiredColumnsForChoice(choice: StreamChoice): string[] {
  return [...new Set([...splitFields(choice.pk), choice.cursor.trim()].filter(Boolean))];
}

/** Resolve the effective column selection, forcing cursor and primary-key columns. */
export function streamColumnState(stream: StreamSchema, choice: StreamChoice): {
  fields: string[];
  selectedFields: string[] | null;
  columnRenames: Record<string, string>;
  errors: string[];
} {
  const fields = Object.keys(stream.jsonSchema.properties ?? {});
  const required = requiredColumnsForChoice(choice).filter((field) => fields.includes(field));
  const chosen =
    choice.selectedFields === null ? fields : fields.filter((field) => choice.selectedFields!.includes(field));
  const selected = fields.filter((field) => chosen.includes(field) || required.includes(field));
  const names = Object.fromEntries(fields.map((field) => [field, choice.columnRenames[field] ?? field]));
  return {
    fields,
    selectedFields: selected.length === fields.length ? null : selected,
    columnRenames: columnRenamesForSelection(fields, selected, names),
    errors: validateColumnMapping({ fields, selected, names, required }),
  };
}

export function validateStreamChoice(stream: StreamSchema, choice: StreamChoice): string[] {
  return [...validateCatalogChoice(stream, choice), ...streamColumnState(stream, choice).errors];
}

export function streamSelectionFor(
  stream: StreamSchema,
  choice: StreamChoice,
  extra: Record<string, unknown> = {},
): Record<string, unknown> {
  const columns = streamColumnState(stream, choice);
  const primaryKeys = splitFields(choice.pk);
  return {
    namespace: stream.namespace,
    stream: stream.name,
    read: choice.read,
    write: choice.write,
    ...(choice.read === "incremental" ? { cursor: choice.cursor || null } : {}),
    ...(primaryKeys.length > 0 ? { primaryKeys } : {}),
    selectedFields: columns.selectedFields,
    columnRenames: columns.columnRenames,
    ...(choice.transformation ? { transformation: choice.transformation } : {}),
    ...extra,
  };
}
