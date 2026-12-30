import { ConnectorError } from "./errors.ts";
import type { JsonValue } from "./types.ts";

export const TRANSFORM_MODES = ["row", "row_parallel", "batch"] as const;
export type TransformMode = (typeof TRANSFORM_MODES)[number];

export const TRANSFORM_KINDS = ["http", "inline_ts"] as const;
export type TransformKind = (typeof TRANSFORM_KINDS)[number];

export const TRANSFORM_PAYLOAD_FORMATS = ["auto", "object", "array"] as const;
export type TransformPayloadFormat = (typeof TRANSFORM_PAYLOAD_FORMATS)[number];
export type EffectiveTransformPayloadFormat = "object" | "array";
export const TRANSFORM_RESPONSE_FORMATS = ["same", "object", "array"] as const;
export type TransformResponseFormat = (typeof TRANSFORM_RESPONSE_FORMATS)[number];

export const TRANSFORM_ATTRIBUTE_TYPES = [
  "any",
  "string",
  "number",
  "boolean",
  "object",
  "array",
] as const;
export type TransformAttributeType = (typeof TRANSFORM_ATTRIBUTE_TYPES)[number];

export interface TransformRowAttributeValue {
  source: "row";
}
export interface TransformBatchAttributeValue {
  source: "batch";
}
export interface TransformColumnAttributeValue {
  source: "column";
  column: string;
}
export interface TransformStaticAttributeValue {
  source: "static";
  value: JsonValue;
}
export type TransformAttributeValue =
  | TransformRowAttributeValue
  | TransformBatchAttributeValue
  | TransformColumnAttributeValue
  | TransformStaticAttributeValue;

export const DEFAULT_TRANSFORM_BATCH_SIZE = 100;
export const DEFAULT_TRANSFORM_MAX_BYTES = 1024 * 1024;
export const DEFAULT_TRANSFORM_CONCURRENCY = 4;

/** Secret-redacted diagnostics returned by API endpoints and stored in execution history. */
export interface TransformDiagnosticsView {
  failure_kind: string;
  endpoint: string;
  request_body: string | null;
  request_body_truncated: boolean;
  status_code: number | null;
  status_text: string | null;
  content_type: string | null;
  response_body: string | null;
  response_body_truncated: boolean;
  request_id: string | null;
  retry_after: string | null;
  retryable: boolean;
  attempts: number;
  duration_ms: number;
  cause: string | null;
}
export const DEFAULT_IDEMPOTENCY_HEADER = "Idempotency-Key";
export const MAX_TRANSFORM_BATCH_SIZE = 5000;
export const MAX_TRANSFORM_BODY_BYTES = 5_000_000;

const ATTRIBUTE_PATTERN = /^[A-Za-z_][A-Za-z0-9_.-]{0,127}$/;
const HEADER_NAME_PATTERN = /^[A-Za-z0-9!#$%&'*+.^_`|~-]{1,128}$/;
const IDEMPOTENCY_HEADER_PATTERN = /^[A-Za-z0-9-]{1,64}$/;

const RESERVED_HEADERS: Record<string, true> = {
  "content-type": true,
  "content-length": true,
  host: true,
  "transfer-encoding": true,
  connection: true,
};

export function validateTransformAttributes(
  attributes: string[],
  attributeTypes: Record<string, TransformAttributeType> = {},
): void {
  if (attributes.length === 0) {
    throw new ConnectorError("config", "a transformation needs at least one input attribute");
  }
  if (attributes.length > 100) {
    throw new ConnectorError("config", "a transformation supports at most 100 input attributes");
  }
  const seen = new Set<string>();
  for (const attribute of attributes) {
    const name = attribute.trim();
    if (name !== attribute || !ATTRIBUTE_PATTERN.test(name)) {
      throw new ConnectorError(
        "config",
        `invalid transformation attribute "${attribute}": use letters, numbers, underscores, dots or dashes, starting with a letter or underscore`,
      );
    }
    if (seen.has(name)) {
      throw new ConnectorError("config", `duplicate transformation attribute "${name}"`);
    }
    seen.add(name);
  }
  for (const [attribute, type] of Object.entries(attributeTypes)) {
    if (!seen.has(attribute)) {
      throw new ConnectorError(
        "config",
        `attribute type "${attribute}" is not declared on the transformation (declared: ${attributes.join(", ")})`,
      );
    }
    if (!(TRANSFORM_ATTRIBUTE_TYPES as readonly string[]).includes(type)) {
      throw new ConnectorError(
        "config",
        `invalid type "${String(type)}" for transformation attribute "${attribute}"`,
      );
    }
  }
}

export function validateTransformHeaders(headers: Record<string, string>): void {
  for (const [name, value] of Object.entries(headers)) {
    if (!HEADER_NAME_PATTERN.test(name)) {
      throw new ConnectorError("config", `invalid transformation header name "${name}"`);
    }
    if (RESERVED_HEADERS[name.toLowerCase()] === true) {
      throw new ConnectorError("config", `header "${name}" is managed by the platform and cannot be set`);
    }
    if (typeof value !== "string" || value.length > 4000) {
      throw new ConnectorError("config", `transformation header "${name}" must be a string under 4000 characters`);
    }
  }
}

export function validateIdempotencyHeader(header: string): void {
  if (header === "") return;
  if (!IDEMPOTENCY_HEADER_PATTERN.test(header)) {
    throw new ConnectorError(
      "config",
      "idempotency_header must be 1-64 letters, numbers, or dashes (or empty to disable)",
    );
  }
  if (RESERVED_HEADERS[header.toLowerCase()] === true) {
    throw new ConnectorError("config", `idempotency_header cannot be "${header}"`);
  }
}

/** Destination column names for a stream: selected source columns after renames. */
export function destinationColumnNames(stream: {
  selectedFields?: string[] | null;
  columnRenames?: Record<string, string> | null;
  schema: { properties?: Record<string, unknown> };
}): string[] {
  const all = Object.keys(stream.schema.properties ?? {});
  const selected = stream.selectedFields ? all.filter((field) => stream.selectedFields!.includes(field)) : all;
  const renames = stream.columnRenames ?? {};
  return selected.map((field) => renames[field] ?? field);
}

export function effectiveTransformPayloadFormat(
  payloadFormat: TransformPayloadFormat | null | undefined,
): EffectiveTransformPayloadFormat {
  // `auto` is a legacy value; payload format now defaults to an object regardless of mode.
  return payloadFormat === "array" ? "array" : "object";
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

export function isJsonValue(value: unknown): value is JsonValue {
  if (value === null || typeof value === "string" || typeof value === "boolean") return true;
  if (typeof value === "number") return Number.isFinite(value);
  if (Array.isArray(value)) return value.every(isJsonValue);
  if (isPlainObject(value)) return Object.values(value).every(isJsonValue);
  return false;
}

export function transformValueMatchesType(
  value: unknown,
  type: TransformAttributeType,
): boolean {
  if (value === null || type === "any") return true;
  switch (type) {
    case "string":
      return typeof value === "string";
    case "number":
      return typeof value === "number" && Number.isFinite(value);
    case "boolean":
      return typeof value === "boolean";
    case "object":
      return isPlainObject(value);
    case "array":
      return Array.isArray(value);
  }
}

export function validateTransformAttributeTypeValue(
  value: unknown,
  type: TransformAttributeType | undefined,
  label: string,
  transformName?: string,
): void {
  if (!type || type === "any") return;
  if (!transformValueMatchesType(value, type)) {
    const prefix = transformName ? `transformation "${transformName}": ` : "";
    throw new ConnectorError(
      "config",
      `${prefix}${label} must be of type ${type}`,
      { retryable: false },
    );
  }
}

export interface TransformBindingValidationInput {
  mode: TransformMode;
  attributeValues: Record<string, TransformAttributeValue>;
  destinationColumns: string[];
  payloadFormat: TransformPayloadFormat;
  attributeTypes?: Record<string, TransformAttributeType>;
  responseFormat?: TransformResponseFormat;
  responseAttribute?: string | null;
}

/**
 * Every declared attribute must have a value source: the entire row in per-row modes, the entire
 * batch in per-batch mode, a selected destination column, or a fixed JSON value.
 */
export function validateTransformBinding(
  attributes: string[],
  input: TransformBindingValidationInput,
): void {
  const attributeValues = input.attributeValues ?? {};
  const attributeSet = new Set(attributes);
  for (const key of Object.keys(attributeValues)) {
    if (!attributeSet.has(key)) {
      throw new ConnectorError(
        "config",
        `attribute value "${key}" is not declared on the transformation (declared: ${attributes.join(", ")})`,
      );
    }
  }
  const available = new Set(input.destinationColumns);
  const batchMode = input.mode === "batch";
  const attributeTypes = input.attributeTypes ?? {};
  for (const attribute of attributes) {
    const spec = attributeValues[attribute];
    if (!spec) {
      throw new ConnectorError(
        "config",
        `binding is missing a value for transformation attribute "${attribute}"`,
      );
    }
    const type = attributeTypes[attribute];
    switch (spec.source) {
      case "row": {
        if (batchMode) {
          throw new ConnectorError(
            "config",
            `attribute "${attribute}" cannot receive the entire row in per-batch mode; use the entire batch source`,
          );
        }
        if (type && type !== "any" && type !== "object") {
          throw new ConnectorError(
            "config",
            `attribute "${attribute}" is bound to the row payload and must be type object (declared ${type})`,
          );
        }
        break;
      }
      case "batch": {
        if (!batchMode) {
          throw new ConnectorError(
            "config",
            `attribute "${attribute}" can only receive the entire batch in per-batch mode`,
          );
        }
        if (type && type !== "any" && type !== "array") {
          throw new ConnectorError(
            "config",
            `attribute "${attribute}" is bound to the batch payload and must be type array (declared ${type})`,
          );
        }
        break;
      }
      case "column": {
        if (!spec.column || !available.has(spec.column)) {
          throw new ConnectorError(
            "config",
            `value for attribute "${attribute}" references column "${spec.column ?? ""}", which is not a selected destination column`,
          );
        }
        if (batchMode && type && type !== "any" && type !== "array") {
          throw new ConnectorError(
            "config",
            `attribute "${attribute}" bound to a column in per-batch mode must be type array (declared ${type})`,
          );
        }
        break;
      }
      case "static": {
        if (!isJsonValue(spec.value)) {
          throw new ConnectorError(
            "config",
            `fixed value for attribute "${attribute}" must be valid JSON`,
          );
        }
        validateTransformAttributeTypeValue(spec.value, type, `fixed value for attribute "${attribute}"`);
        break;
      }
      default: {
        throw new ConnectorError(
          "config",
          `value for attribute "${attribute}" must be an entire row, entire batch, bound column, or fixed JSON value`,
        );
      }
    }
  }
  const responseFormat = input.responseFormat ?? "same";
  if (!(TRANSFORM_RESPONSE_FORMATS as readonly string[]).includes(responseFormat)) {
    throw new ConnectorError("config", `invalid transformation response format "${String(responseFormat)}"`);
  }
  if (input.responseAttribute) {
    const responseAttribute = input.responseAttribute;
    if (!attributeSet.has(responseAttribute)) {
      throw new ConnectorError(
        "config",
        `response attribute "${responseAttribute}" is not declared on the transformation (declared: ${attributes.join(", ")})`,
      );
    }
    const source = attributeValues[responseAttribute];
    if (!source) {
      throw new ConnectorError(
        "config",
        `response attribute "${responseAttribute}" has no configured value source`,
      );
    }
    if (batchMode) {
      if (source.source !== "batch" && source.source !== "column") {
        throw new ConnectorError(
          "config",
          `response attribute "${responseAttribute}" must use the entire batch or a destination column in per-batch mode`,
        );
      }
    } else if (source.source !== "row" && source.source !== "column") {
      throw new ConnectorError(
        "config",
        `response attribute "${responseAttribute}" must use the entire row or a destination column in per-row mode`,
      );
    }
  }
}

function assertExactKeys(
  value: Record<string, unknown>,
  attributes: string[],
  label: string,
  transformName?: string,
): void {
  const expected = new Set(attributes);
  for (const key of Object.keys(value)) {
    if (!expected.has(key)) {
      throw new ConnectorError(
        "config",
        `${transformName ? `transformation "${transformName}": ` : ""}${label} returned undeclared attribute "${key}"`,
        { retryable: false },
      );
    }
  }
  for (const attribute of attributes) {
    if (!(attribute in value)) {
      throw new ConnectorError(
        "config",
        `${transformName ? `transformation "${transformName}": ` : ""}${label} is missing attribute "${attribute}"`,
        { retryable: false },
      );
    }
  }
}

/** Validate a request payload against the configuration contract (used by the test endpoint). */
export function validateTransformRequestShape(
  payloadFormat: TransformPayloadFormat,
  mode: TransformMode,
  payload: unknown,
  attributes: string[],
  attributeTypes: Record<string, TransformAttributeType> = {},
  transformName?: string,
): void {
  const effectiveFormat = effectiveTransformPayloadFormat(payloadFormat);
  const validateItem = (item: unknown, label: string): void => {
    if (!isPlainObject(item)) {
      throw new ConnectorError("config", `${label} must be a JSON object`);
    }
    assertExactKeys(item, attributes, label, transformName);
    for (const attribute of attributes) {
      validateTransformAttributeTypeValue(
        item[attribute],
        attributeTypes[attribute],
        `${label} attribute "${attribute}"`,
        transformName,
      );
    }
  };
  if (effectiveFormat === "array") {
    if (!Array.isArray(payload) || payload.length === 0) {
      throw new ConnectorError(
        "config",
        "an array transformation payload must be a non-empty JSON array of objects",
      );
    }
    payload.forEach((item, index) => validateItem(item, `request row ${index + 1}`));
    return;
  }
  validateItem(payload, "request");
}

/**
 * Responses must mirror the request JSON structure: same object keys, array lengths, and nested
 * row-object keys, while values may be transformed.
 */
export function validateTransformResponseShape(
  response: unknown,
  request: unknown,
  transformName?: string,
): void {
  const prefix = transformName ? `transformation "${transformName}": ` : "";
  const walk = (expected: unknown, actual: unknown, label: string): void => {
    if (Array.isArray(expected)) {
      if (!Array.isArray(actual)) {
        throw new ConnectorError("config", `${prefix}${label} must be a JSON array`, {
          retryable: false,
        });
      }
      if (actual.length !== expected.length) {
        throw new ConnectorError(
          "config",
          `${prefix}response had ${actual.length} rows for ${expected.length} request rows`,
          { retryable: false },
        );
      }
      actual.forEach((item, index) => walk(expected[index], item, `${label}[${index}]`));
      return;
    }
    if (isPlainObject(expected)) {
      if (!isPlainObject(actual)) {
        throw new ConnectorError("config", `${prefix}${label} must be a JSON object`, {
          retryable: false,
        });
      }
      assertExactKeys(actual, Object.keys(expected), label, transformName);
      for (const key of Object.keys(expected)) {
        walk(expected[key], actual[key], `${label} attribute "${key}"`);
      }
    }
  };
  walk(request, response, "response");
}
