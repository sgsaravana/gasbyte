import type { JsonObject, JsonValue } from "./types.ts";

/**
 * Canonical control-plane event names. These are part of the webhook contract:
 * add new names; never rename an existing one.
 */
export const EVENT_TYPES = [
  "sync.queued",
  "sync.started",
  "sync.retrying",
  "sync.succeeded",
  "sync.failed",
  "sync.cancelled",
  "quality.failed",
  "quality.recovered",
  "transform.run_failed",
  "transform.run_succeeded",
  "schema.change_pending",
  "schema.change_applied",
  "schema.change_blocked",
  "connection.paused",
  "connection.resumed",
  "cdc.snapshot_completed",
  "cdc.lag_high",
  "cdc.retention_low",
  "trigger.disabled",
] as const;

export type EventType = (typeof EVENT_TYPES)[number];

export const EVENT_TYPE_DESCRIPTIONS: Record<EventType, string> = {
  "sync.queued": "A new sync job was queued",
  "sync.started": "The first attempt of a sync job started",
  "sync.retrying": "A transient failure scheduled another attempt",
  "sync.succeeded": "A sync job completed successfully",
  "sync.failed": "A sync job reached terminal failure",
  "sync.cancelled": "A sync job was cancelled",
  "quality.failed": "A quality check failed or errored",
  "quality.recovered": "A previously failing quality check passed",
  "transform.run_failed": "A transform run finished with failures",
  "transform.run_succeeded": "A transform run completed fully",
  "schema.change_pending": "A schema diff is waiting for approval",
  "schema.change_applied": "A schema diff was applied",
  "schema.change_blocked": "A schema diff paused the connection",
  "connection.paused": "A connection was paused",
  "connection.resumed": "A connection was resumed",
  "cdc.snapshot_completed": "A CDC snapshot handed off to streaming",
  "cdc.lag_high": "CDC lag exceeded its threshold",
  "cdc.retention_low": "CDC log retention is too low",
  "trigger.disabled": "A trigger was disabled automatically",
};

const EVENT_TYPE_SET = new Set<string>(EVENT_TYPES);

export const LEGACY_EVENT_ALIASES: Record<string, readonly EventType[]> = {
  job_failed: ["sync.failed"],
  sync_succeeded: ["sync.succeeded"],
  schema_change: ["schema.change_pending", "schema.change_applied", "schema.change_blocked"],
  connection_paused: ["connection.paused"],
  quality_failed: ["quality.failed"],
  transform_failed: ["transform.run_failed"],
};

const LEGACY_NAME_BY_TYPE: Partial<Record<EventType, string>> = {
  "sync.failed": "job_failed",
  "sync.succeeded": "sync_succeeded",
  "schema.change_pending": "schema_change",
  "schema.change_applied": "schema_change",
  "schema.change_blocked": "schema_change",
  "connection.paused": "connection_paused",
  "quality.failed": "quality_failed",
  "transform.run_failed": "transform_failed",
};

export interface PendingEvent {
  type: EventType;
  workspaceId: string;
  connectionId?: string | null;
  jobId?: string | null;
  occurredAt?: Date;
  data?: JsonObject;
}

export interface EventFilters {
  streams?: string[];
  error_classes?: string[];
  payload?: Record<string, string | number | boolean | null>;
}

function lookupPath(root: JsonValue, path: string): JsonValue | undefined {
  let current: JsonValue | undefined = root;
  for (const part of path.split(".")) {
    if (current === null || typeof current !== "object" || Array.isArray(current)) return undefined;
    current = (current as JsonObject)[part];
  }
  return current;
}

function stringList(value: unknown, label: string): string[] | undefined {
  if (value === undefined) return undefined;
  if (!Array.isArray(value) || value.some((item) => typeof item !== "string")) {
    throw new Error(`${label} must be an array of strings`);
  }
  return value.map((item) => item.trim()).filter(Boolean);
}

export function parseEventFilters(value: unknown): EventFilters {
  if (value === undefined || value === null) return {};
  if (typeof value !== "object" || Array.isArray(value)) {
    throw new Error("filters must be an object");
  }
  const input = value as Record<string, unknown>;
  const filters: EventFilters = {};
  const streams = stringList(input.streams, "filters.streams");
  if (streams) filters.streams = streams;
  const errorClasses = stringList(input.error_classes, "filters.error_classes");
  if (errorClasses) filters.error_classes = errorClasses;
  if (input.payload !== undefined) {
    if (input.payload === null || typeof input.payload !== "object" || Array.isArray(input.payload)) {
      throw new Error("filters.payload must be an object");
    }
    const payload: Record<string, string | number | boolean | null> = {};
    for (const [key, item] of Object.entries(input.payload as Record<string, unknown>)) {
      if (
        item !== null &&
        typeof item !== "string" &&
        typeof item !== "number" &&
        typeof item !== "boolean"
      ) {
        throw new Error(`filters.payload.${key} must be a string, number, boolean, or null`);
      }
      payload[key] = item;
    }
    filters.payload = payload;
  }
  for (const key of Object.keys(input)) {
    if (!["streams", "error_classes", "payload"].includes(key)) {
      throw new Error(`unknown filter "${key}"`);
    }
  }
  return filters;
}

function eventStreams(data: JsonObject): string[] {
  const streams = new Set<string>();
  const add = (namespace: string | undefined, stream: string | undefined): void => {
    if (!stream) return;
    streams.add(namespace ? `${namespace}.${stream}` : stream);
  };
  if (typeof data.stream === "string") add(undefined, data.stream);
  if (Array.isArray(data.streams)) {
    for (const item of data.streams) {
      if (typeof item === "string") add(undefined, item);
      else if (item !== null && typeof item === "object" && !Array.isArray(item)) {
        const stream = (item as JsonObject).stream;
        const namespace = (item as JsonObject).namespace;
        add(typeof namespace === "string" ? namespace : undefined, typeof stream === "string" ? stream : undefined);
      }
    }
  }
  const check = data.check;
  if (check !== null && typeof check === "object" && !Array.isArray(check)) {
    const record = check as JsonObject;
    add(
      typeof record.namespace === "string" ? record.namespace : undefined,
      typeof record.stream === "string" ? record.stream : undefined,
    );
  }
  return [...streams];
}

export function eventMatchesFilters(filters: EventFilters, data: JsonObject): boolean {
  if (filters.streams && filters.streams.length > 0) {
    const streams = eventStreams(data);
    const matched = filters.streams.some((filter) =>
      streams.some((stream) => stream === filter || stream.split(".").pop() === filter),
    );
    if (!matched) return false;
  }
  if (filters.error_classes && filters.error_classes.length > 0) {
    const error = data.error;
    const errorClass =
      error !== null && typeof error === "object" && !Array.isArray(error)
        ? (error as JsonObject).class
        : undefined;
    if (typeof errorClass !== "string" || !filters.error_classes.includes(errorClass)) return false;
  }
  if (filters.payload) {
    for (const [path, expected] of Object.entries(filters.payload)) {
      if (lookupPath(data, path) !== expected) return false;
    }
  }
  return true;
}

export function isEventType(value: string): value is EventType {
  return EVENT_TYPE_SET.has(value);
}

/**
 * Match a trigger pattern against a canonical event type. `*` matches all;
 * `sync.*` matches a hierarchy; a legacy name matches its canonical set.
 */
export function eventPatternMatches(pattern: string, type: EventType): boolean {
  if (pattern === "*") return true;
  if (pattern === type) return true;
  if (pattern.endsWith(".*")) return type.startsWith(pattern.slice(0, -1));
  const aliases = LEGACY_EVENT_ALIASES[pattern];
  if (aliases) return aliases.includes(type);
  return false;
}

export function validateEventPatterns(patterns: string[]): void {
  if (patterns.length === 0) throw new Error("at least one event is required");
  for (const pattern of patterns) {
    if (pattern === "*" || isEventType(pattern) || LEGACY_EVENT_ALIASES[pattern]) continue;
    if (pattern.endsWith(".*")) {
      const prefix = pattern.slice(0, -1);
      if (EVENT_TYPES.some((type) => type.startsWith(prefix))) continue;
    }
    throw new Error(`unknown event pattern "${pattern}"`);
  }
}

export function legacyEventName(type: EventType): string | undefined {
  return LEGACY_NAME_BY_TYPE[type];
}

export function buildCloudEvent(
  event: PendingEvent & { id: string; occurredAt: Date },
): JsonObject {
  const time = event.occurredAt.toISOString();
  return {
    specversion: "1.0",
    id: event.id,
    source: `urn:gasbyte:workspace:${event.workspaceId}`,
    type: event.type,
    time,
    ...(event.connectionId ? { subject: `connection/${event.connectionId}` } : {}),
    datacontenttype: "application/json",
    dataschema: `urn:gasbyte:schema:${event.type}.v1`,
    data: {
      workspace_id: event.workspaceId,
      ...(event.data ?? {}),
    },
  };
}

export function eventTypes(): Array<{ type: EventType; description: string; legacy?: string }> {
  return EVENT_TYPES.map((type) => ({
    type,
    description: EVENT_TYPE_DESCRIPTIONS[type],
    ...(legacyEventName(type) ? { legacy: legacyEventName(type) } : {}),
  }));
}
