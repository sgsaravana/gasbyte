import type { PayloadTransformAttributeType } from "./api.ts";

export type ManualValueType =
  | "string"
  | "number"
  | "boolean"
  | "object"
  | "string_array"
  | "number_array"
  | "json_array";

export interface ManualValueDraft {
  manualType: ManualValueType;
  text: string;
}

const ALL_MANUAL_VALUE_TYPES: ManualValueType[] = [
  "string",
  "number",
  "boolean",
  "object",
  "string_array",
  "number_array",
  "json_array",
];

const MANUAL_VALUE_LABELS: Record<ManualValueType, string> = {
  string: "String",
  number: "Number",
  boolean: "Boolean",
  object: "JSON object",
  string_array: "Array of strings",
  number_array: "Array of numbers",
  json_array: "JSON array",
};

const PLACEHOLDERS: Record<ManualValueType, string> = {
  string: "manual text",
  number: "42",
  boolean: "true",
  object: '{"key":"value"}',
  string_array: '["one", "two"]',
  number_array: "[1, 2, 3]",
  json_array: '[{"key":"value"}]',
};

export function manualValueTypeLabel(type: ManualValueType): string {
  return MANUAL_VALUE_LABELS[type];
}

export function manualValuePlaceholder(type: ManualValueType): string {
  return PLACEHOLDERS[type];
}

export function manualValueTypeOptions(attributeType: PayloadTransformAttributeType): Array<{
  value: ManualValueType;
  label: string;
}> {
  return manualValueTypesForAttribute(attributeType).map((type) => ({
    value: type,
    label: MANUAL_VALUE_LABELS[type],
  }));
}

export function manualValueTypesForAttribute(
  attributeType: PayloadTransformAttributeType,
): ManualValueType[] {
  switch (attributeType) {
    case "string":
      return ["string"];
    case "number":
      return ["number"];
    case "boolean":
      return ["boolean"];
    case "object":
      return ["object"];
    case "array":
      return ["string_array", "number_array", "json_array"];
    case "any":
      return ALL_MANUAL_VALUE_TYPES;
  }
}

export function isManualValueTypeCompatible(
  attributeType: PayloadTransformAttributeType,
  manualType: ManualValueType,
): boolean {
  return manualValueTypesForAttribute(attributeType).includes(manualType);
}

export function defaultManualType(attributeType: PayloadTransformAttributeType): ManualValueType {
  switch (attributeType) {
    case "string":
      return "string";
    case "number":
      return "number";
    case "boolean":
      return "boolean";
    case "object":
      return "object";
    case "array":
      return "string_array";
    case "any":
      return "string";
  }
}

function inferManualType(
  attributeType: PayloadTransformAttributeType,
  value: unknown,
): ManualValueType {
  if (Array.isArray(value)) {
    if (value.every((entry) => typeof entry === "string")) return "string_array";
    if (
      value.every((entry) => typeof entry === "number" && Number.isFinite(entry))
    ) {
      return "number_array";
    }
    return "json_array";
  }
  if (typeof value === "string") return "string";
  if (typeof value === "number") return "number";
  if (typeof value === "boolean") return "boolean";
  if (value !== null && typeof value === "object") return "object";
  return defaultManualType(attributeType);
}

export function manualDraftFromValue(
  attributeType: PayloadTransformAttributeType,
  value: unknown,
): ManualValueDraft {
  const manualType = inferManualType(attributeType, value);
  if (manualType === "string") {
    return { manualType, text: typeof value === "string" ? value : String(value ?? "") };
  }
  return {
    manualType,
    text: typeof value === "string" ? value : JSON.stringify(value),
  };
}

export function emptyManualDraft(attributeType: PayloadTransformAttributeType): ManualValueDraft {
  return { manualType: defaultManualType(attributeType), text: "" };
}

export function parseManualValue(
  manualType: ManualValueType,
  text: string,
): { value: unknown } | { error: string } {
  const trimmed = text.trim();
  if (manualType === "string") return { value: text };
  if (manualType === "number") {
    const number = Number(trimmed);
    if (trimmed === "" || !Number.isFinite(number)) return { error: "must be a number" };
    return { value: number };
  }
  if (manualType === "boolean") {
    if (trimmed === "true") return { value: true };
    if (trimmed === "false") return { value: false };
    return { error: 'must be "true" or "false"' };
  }
  if (trimmed === "") return { error: "must be valid JSON" };
  try {
    const parsed: unknown = JSON.parse(trimmed);
    if (manualType === "object") {
      if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
        return { error: "must be a JSON object" };
      }
      return { value: parsed };
    }
    if (!Array.isArray(parsed)) return { error: "must be a JSON array" };
    if (manualType === "string_array" && !parsed.every((entry) => typeof entry === "string")) {
      return { error: "must be an array of strings" };
    }
    if (
      manualType === "number_array" &&
      !parsed.every((entry) => typeof entry === "number" && Number.isFinite(entry))
    ) {
      return { error: "must be an array of numbers" };
    }
    return { value: parsed };
  } catch {
    return { error: "must be valid JSON" };
  }
}
