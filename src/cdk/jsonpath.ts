import type { JsonObject, JsonSchema, JsonValue } from "../core/types.ts";

/** Minimal JSONPath: `$.data[*]`, `data.items`, `items`, `$.next`. */
export function extractRecords(payload: JsonValue, expression: string): JsonObject[] {
  const parts = expression.replace(/^\$\.?/, "").split(".").filter(Boolean);
  if (parts.length === 0) return [];
  let nodes: JsonValue[] = [payload];
  for (const part of parts) {
    const isArray = part.endsWith("[*]");
    const key = isArray ? part.slice(0, -3) : part;
    const next: JsonValue[] = [];
    for (const node of nodes) {
      if (key === "") {
        next.push(node);
        continue;
      }
      if (node === null || typeof node !== "object" || Array.isArray(node)) continue;
      const value = (node as JsonObject)[key];
      if (value === undefined) continue;
      if (isArray && Array.isArray(value)) next.push(...value);
      else next.push(value);
    }
    nodes = next;
  }
  if (nodes.length === 1 && Array.isArray(nodes[0])) nodes = nodes[0] as JsonValue[];
  return nodes
    .filter((node): node is JsonObject => node !== null && typeof node === "object" && !Array.isArray(node))
    .map((node) => node);
}

/** Resolve a value at `$.a.b` / `a.b`. */
export function valueAt(payload: JsonValue, path: string): JsonValue | undefined {
  const parts = path.replace(/^\$\.?/, "").split(".").filter(Boolean);
  let node: JsonValue | undefined = payload;
  for (const part of parts) {
    if (node === null || typeof node !== "object" || Array.isArray(node)) return undefined;
    node = (node as JsonObject)[part];
  }
  return node;
}

function inferType(values: JsonValue[]): JsonSchema {
  const present = values.filter((value) => value !== null && value !== undefined);
  if (present.length === 0) return { type: "string" };
  const kinds = new Set(present.map((value) => (Array.isArray(value) ? "array" : typeof value)));
  if (kinds.size > 1) {
    if (kinds.has("object") || kinds.has("array")) return { type: kinds.has("array") ? "array" : "object" };
    return { type: "string" };
  }
  const kind = [...kinds][0];
  if (kind === "number") {
    return present.every((value) => typeof value === "number" && Number.isInteger(value))
      ? { type: "integer" }
      : { type: "number" };
  }
  if (kind === "boolean") return { type: "boolean" };
  if (kind === "object") return { type: "object" };
  if (kind === "array") return { type: "array", items: {} };
  const stringValues = present.filter((value): value is string => typeof value === "string");
  if (
    stringValues.every(
      (value) => /^\d{4}-\d{2}-\d{2}([T ]|$)/.test(value) && !Number.isNaN(Date.parse(value)),
    )
  ) {
    return { type: "string", format: "date-time" };
  }
  return { type: "string" };
}

export function inferSchema(records: JsonObject[]): JsonSchema {
  const properties: Record<string, JsonSchema> = {};
  for (const record of records) {
    for (const [key, value] of Object.entries(record)) {
      const existing = properties[key];
      if (!existing) {
        properties[key] = inferType([value]);
        continue;
      }
      const merged = inferType([value]);
      if (existing.type !== merged.type) properties[key] = { type: "string" };
    }
  }
  return { type: "object", properties };
}

export function compareCursor(a: JsonValue, b: JsonValue, type: "string" | "number" | "date-time" = "string"): number {
  if (type === "date-time") {
    const left = Date.parse(String(a));
    const right = Date.parse(String(b));
    if (!Number.isNaN(left) && !Number.isNaN(right)) return left - right;
  }
  if (type === "number") return Number(a) - Number(b);
  if (typeof a === "number" && typeof b === "number") return a - b;
  return String(a).localeCompare(String(b));
}
