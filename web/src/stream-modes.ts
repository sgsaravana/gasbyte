export interface StreamModeOption {
  value: string;
  label: string;
  description: string;
}

export const READ_MODES: StreamModeOption[] = [
  {
    value: "full_refresh",
    label: "Full refresh",
    description: "Read the entire source every sync and replace the destination contents.",
  },
  {
    value: "incremental",
    label: "Incremental",
    description: "Read only rows newer than the saved cursor value.",
  },
  {
    value: "cdc",
    label: "Change data capture (CDC)",
    description: "Read inserts, updates, and deletes from the source's change log.",
  },
];

export const WRITE_MODES: StreamModeOption[] = [
  {
    value: "append",
    label: "Append",
    description: "Insert every incoming row. Existing rows are left in place and duplicates can accumulate.",
  },
  {
    value: "overwrite",
    label: "Overwrite",
    description: "Clear the destination tables before loading the current source result.",
  },
  {
    value: "append_deduped",
    label: "Append with dedupe",
    description: "Insert rows and update existing rows that share the same primary key (upsert).",
  },
  {
    value: "overwrite_deduped",
    label: "Overwrite with dedupe",
    description: "Clear the destination tables, then load rows deduplicated by primary key.",
  },
];

export const DELETE_MODES: StreamModeOption[] = [
  {
    value: "soft",
    label: "Soft delete",
    description: "Mark deleted rows and retain their history in the destination.",
  },
  {
    value: "hard",
    label: "Hard delete",
    description: "Remove deleted rows from the destination tables.",
  },
  {
    value: "ignore",
    label: "Ignore deletes",
    description: "Leave existing destination rows unchanged when the source deletes them.",
  },
];

export function modeLabel(options: StreamModeOption[], value: string): string {
  return options.find((option) => option.value === value)?.label ?? value;
}
