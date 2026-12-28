import { ConnectorError } from "./errors.ts";
import type { JsonValue } from "./types.ts";

export const TRANSFORM_MODES = ["row", "row_parallel", "batch"] as const;
export type TransformMode = (typeof TRANSFORM_MODES)[number];

export const TRANSFORM_PAYLOAD_SHAPES = ["mapped", "row"] as const;
export type TransformPayloadShape = (typeof TRANSFORM_PAYLOAD_SHAPES)[number];

export interface TransformColumnAttributeValue {
  source: "column";
  column: string;
}
export interface TransformStaticAttributeValue {
  source: "static";
  value: JsonValue;
}
export type TransformAttributeValue =
  | TransformColumnAttributeValue
  | TransformStaticAttributeValue;

export const DEFAULT_TRANSFORM_BATCH_SIZE = 100;
export const DEFAULT_TRANSFORM_MAX_BYTES = 1024 * 1024;
export const DEFAULT_TRANSFORM_CONCURRENCY = 4;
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

export function validateTransformAttributes(attributes: string[]): void {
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

function isJsonValue(value: unknown): value is JsonValue {
  if (value === null || typeof value === "string" || typeof value === "boolean") return true;
  if (typeof value === "number") return Number.isFinite(value);
  if (Array.isArray(value)) return value.every(isJsonValue);
  if (value !== null && typeof value === "object") {
    return Object.values(value as Record<string, unknown>).every(isJsonValue);
  }
  return false;
}

/** Resolve the declared attribute that carries the whole row in entire-row payload mode. */
export function resolveRowPayloadAttribute(
  attributes: string[],
  configured: string | null | undefined,
): string {
  if (configured !== undefined && configured !== null && configured !== "") {
    if (!attributes.includes(configured)) {
      throw new ConnectorError(
        "config",
        `payload attribute "${configured}" is not declared on the transformation (declared: ${attributes.join(", ")})`,
      );
    }
    return configured;
  }
  if (attributes.length === 1) return attributes[0]!;
  throw new ConnectorError(
    "config",
    `select which transformation attribute should hold the payload object (declared: ${attributes.join(", ") || "none"})`,
  );
}

export interface TransformBindingAttributeOptions {
  payloadAttribute?: string | null;
  attributeValues?: Record<string, TransformAttributeValue>;
}

/**
 * A mapped binding must map every declared attribute to a unique selected destination column.
 * An entire-row binding puts the row object in one chosen attribute and fills every other
 * attribute with a selected destination column or a fixed JSON value.
 */
export function validateTransformMapping(
  attributes: string[],
  mapping: Record<string, string>,
  destinationColumns: string[],
  payloadShape: TransformPayloadShape = "mapped",
  options: TransformBindingAttributeOptions = {},
): void {
  const attributeValues = options.attributeValues ?? {};
  if (payloadShape === "row") {
    if (Object.keys(mapping).length > 0) {
      throw new ConnectorError(
        "config",
        "an entire-row transformation payload does not use attribute mapping",
      );
    }
    const payloadAttribute = resolveRowPayloadAttribute(attributes, options.payloadAttribute);
    const attributeSet = new Set(attributes);
    const available = new Set(destinationColumns);
    for (const key of Object.keys(attributeValues)) {
      if (!attributeSet.has(key)) {
        throw new ConnectorError(
          "config",
          `attribute value "${key}" is not declared on the transformation (declared: ${attributes.join(", ")})`,
        );
      }
      if (key === payloadAttribute) {
        throw new ConnectorError(
          "config",
          `attribute "${key}" holds the payload row and cannot also have a bound value`,
        );
      }
    }
    for (const attribute of attributes) {
      if (attribute === payloadAttribute) continue;
      const spec = attributeValues[attribute];
      if (!spec) {
        throw new ConnectorError(
          "config",
          `binding is missing a value for transformation attribute "${attribute}"`,
        );
      }
      if (spec.source === "column") {
        if (!spec.column || !available.has(spec.column)) {
          throw new ConnectorError(
            "config",
            `value for attribute "${attribute}" references column "${spec.column ?? ""}", which is not a selected destination column`,
          );
        }
        continue;
      }
      if (spec.source === "static") {
        if (!isJsonValue(spec.value)) {
          throw new ConnectorError(
            "config",
            `fixed value for attribute "${attribute}" must be valid JSON`,
          );
        }
        continue;
      }
      throw new ConnectorError(
        "config",
        `value for attribute "${attribute}" must be a bound column or a fixed JSON value`,
      );
    }
    return;
  }
  if (options.payloadAttribute) {
    throw new ConnectorError("config", "a mapped transformation payload does not use payload_attribute");
  }
  if (Object.keys(attributeValues).length > 0) {
    throw new ConnectorError("config", "a mapped transformation payload does not use attribute_values");
  }
  const attributeSet = new Set(attributes);
  for (const key of Object.keys(mapping)) {
    if (!attributeSet.has(key)) {
      throw new ConnectorError(
        "config",
        `mapping attribute "${key}" is not declared on the transformation (declared: ${attributes.join(", ")})`,
      );
    }
  }
  const available = new Set(destinationColumns);
  const usedColumns = new Map<string, string>();
  for (const attribute of attributes) {
    const column = mapping[attribute];
    if (column === undefined || column === "") {
      throw new ConnectorError("config", `mapping is missing transformation attribute "${attribute}"`);
    }
    if (!available.has(column)) {
      throw new ConnectorError(
        "config",
        `mapping for attribute "${attribute}" references column "${column}", which is not a selected destination column`,
      );
    }
    const previous = usedColumns.get(column);
    if (previous !== undefined) {
      throw new ConnectorError(
        "config",
        `transformation attributes "${previous}" and "${attribute}" both map to column "${column}"`,
      );
    }
    usedColumns.set(column, attribute);
  }
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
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

/** Validate a request payload against the attribute contract (used by the test endpoint). */
export function validateTransformRequestShape(
  mode: TransformMode,
  payload: unknown,
  attributes: string[],
  transformName?: string,
): void {
  if (mode === "batch") {
    if (!Array.isArray(payload) || payload.length === 0) {
      throw new ConnectorError("config", "a batch transformation payload must be a non-empty array of objects");
    }
    for (const item of payload) {
      if (!isPlainObject(item)) {
        throw new ConnectorError("config", "a batch transformation payload must contain only JSON objects");
      }
      assertExactKeys(item, attributes, "request item", transformName);
    }
    return;
  }
  if (!isPlainObject(payload)) {
    throw new ConnectorError("config", "a row transformation payload must be a JSON object");
  }
  assertExactKeys(payload, attributes, "request", transformName);
}

/** The response must mirror the request: same keys (and same row count in batch mode). */
export function validateTransformResponseShape(
  mode: TransformMode,
  response: unknown,
  requestItems: Record<string, unknown>[],
  attributes: string[],
  transformName?: string,
): void {
  const prefix = transformName ? `transformation "${transformName}": ` : "";
  if (mode === "batch") {
    if (!Array.isArray(response)) {
      throw new ConnectorError("config", `${prefix}expected a JSON array response for batch mode`, {
        retryable: false,
      });
    }
    if (response.length !== requestItems.length) {
      throw new ConnectorError(
        "config",
        `${prefix}response had ${response.length} rows for ${requestItems.length} request rows`,
        { retryable: false },
      );
    }
    for (const item of response) {
      if (!isPlainObject(item)) {
        throw new ConnectorError("config", `${prefix}response rows must be JSON objects`, {
          retryable: false,
        });
      }
      assertExactKeys(item, attributes, "response", transformName);
    }
    return;
  }
  if (!isPlainObject(response)) {
    throw new ConnectorError("config", `${prefix}expected a JSON object response`, { retryable: false });
  }
  assertExactKeys(response, attributes, "response", transformName);
}

function assertRowResponseItem(
  item: Record<string, unknown>,
  requestItem: Record<string, unknown>,
  label: string,
  transformName?: string,
): void {
  const prefix = transformName ? `transformation "${transformName}": ` : "";
  assertExactKeys(item, Object.keys(requestItem), label, transformName);
  for (const [attribute, requestValue] of Object.entries(requestItem)) {
    if (!isPlainObject(requestValue)) continue;
    const responseValue = item[attribute];
    if (!isPlainObject(responseValue)) {
      throw new ConnectorError(
        "config",
        `${prefix}${label} attribute "${attribute}" must be a JSON object`,
        { retryable: false },
      );
    }
    assertExactKeys(
      responseValue,
      Object.keys(requestValue),
      `${label} attribute "${attribute}"`,
      transformName,
    );
  }
}

/**
 * Entire-row responses mirror the request wrappers and nested row keys (and row count in batch
 * mode), while values may be transformed.
 */
export function validateTransformRowResponseShape(
  mode: TransformMode,
  response: unknown,
  requestItems: Record<string, unknown>[],
  transformName?: string,
): void {
  const prefix = transformName ? `transformation "${transformName}": ` : "";
  if (mode === "batch") {
    if (!Array.isArray(response)) {
      throw new ConnectorError("config", `${prefix}expected a JSON array response for batch mode`, {
        retryable: false,
      });
    }
    if (response.length !== requestItems.length) {
      throw new ConnectorError(
        "config",
        `${prefix}response had ${response.length} rows for ${requestItems.length} request rows`,
        { retryable: false },
      );
    }
    response.forEach((item, index) => {
      if (!isPlainObject(item)) {
        throw new ConnectorError("config", `${prefix}response rows must be JSON objects`, {
          retryable: false,
        });
      }
      assertRowResponseItem(
        item,
        requestItems[index] ?? {},
        `response row ${index + 1}`,
        transformName,
      );
    });
    return;
  }
  if (!isPlainObject(response)) {
    throw new ConnectorError("config", `${prefix}expected a JSON object response`, { retryable: false });
  }
  assertRowResponseItem(response, requestItems[0] ?? {}, "response", transformName);
}
