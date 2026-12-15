import { createHash } from "node:crypto";
import type { JsonObject, JsonValue } from "./types.ts";

/** Convert arbitrary connector output to strict JSON values without throwing. */
export function toJsonValue(value: unknown): JsonValue {
  if (value === null || typeof value === "string" || typeof value === "boolean") return value;
  if (typeof value === "number") return Number.isFinite(value) ? value : null;
  if (typeof value === "bigint") return value.toString();
  if (value instanceof Date) return value.toISOString();
  if (Buffer.isBuffer(value)) return value.toString("base64");
  if (Array.isArray(value)) return value.map((item) => toJsonValue(item));
  if (typeof value === "object") {
    const out: JsonObject = {};
    for (const [key, item] of Object.entries(value as Record<string, unknown>)) {
      if (key === "__proto__" || key === "constructor" || key === "prototype") continue;
      out[key] = toJsonValue(item);
    }
    return out;
  }
  if (value === undefined) return null;
  return String(value);
}

export function toJsonObject(value: unknown): JsonObject {
  const json = toJsonValue(value);
  if (json !== null && typeof json === "object" && !Array.isArray(json)) return json;
  return {};
}

/** Deterministic JSON for hashing and change detection. */
export function canonicalJson(value: JsonValue): string {
  if (value === null || typeof value !== "object") return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  const keys = Object.keys(value).sort();
  return `{${keys.map((key) => `${JSON.stringify(key)}:${canonicalJson(value[key]!)}`).join(",")}}`;
}

export function stableHash(value: JsonValue): string {
  return createHash("sha256").update(canonicalJson(value)).digest("hex");
}

export function pickFields(data: JsonObject, selected: string[] | null): JsonObject {
  if (selected === null) return data;
  const out: JsonObject = {};
  for (const field of selected) {
    if (Object.prototype.hasOwnProperty.call(data, field)) out[field] = data[field]!;
  }
  return out;
}

/** Rough byte size of a record for metrics; avoids JSON.stringify on huge nested data twice. */
export function jsonByteLength(value: JsonValue): number {
  return Buffer.byteLength(JSON.stringify(value));
}

/** Rough byte size of a batch's record data in a single serialization pass. */
export function jsonBatchByteLength(records: ReadonlyArray<{ data: JsonValue }>): number {
  if (records.length === 0) return 0;
  return Buffer.byteLength(JSON.stringify(records.map((record) => record.data)));
}
