import { createHmac } from "node:crypto";
import { lookup } from "node:dns/promises";
import { isIP } from "node:net";
import { gzipSync } from "node:zlib";
import type { Db } from "../db/client.ts";
import type { DeliveryContext } from "../db/event-repo.ts";
import { buildCloudEvent, eventPatternMatches, legacyEventName, type PendingEvent } from "../core/events.ts";
import type { JsonObject, JsonValue } from "../core/types.ts";
import type { EncryptedValue, SecretBox } from "../core/crypto.ts";
import { VERSION } from "../core/version.ts";
import { normalizePrefix, type ObjectStore } from "../connectors/object-storage.ts";
import { createS3Store, parseS3Config } from "../connectors/destination-s3.ts";
import { createGcsStore, parseGcsConfig } from "../connectors/destination-gcs.ts";

export interface DeliveryDeps {
  db: Db;
  secretBox: SecretBox;
}

export interface DeliveryResult {
  ok: boolean;
  statusCode: number | null;
  error: string | null;
  durationMs: number;
  retryable: boolean;
  retryAfterSeconds?: number;
}

export interface WebhookRequest {
  url: string;
  headers: Record<string, string>;
  body: string;
  timeoutMs: number;
}

const RETRY_DELAYS = [30, 120, 600, 1_800, 7_200, 21_600, 86_400];

export function retryDelaySeconds(attempt: number): number {
  const index = Math.min(Math.max(attempt - 1, 0), RETRY_DELAYS.length - 1);
  const base = RETRY_DELAYS[index]!;
  const jitter = base * 0.2;
  return Math.max(1, Math.round(base + (Math.random() * 2 - 1) * jitter));
}

export function isRetryableStatus(statusCode: number): boolean {
  return statusCode === 408 || statusCode === 425 || statusCode === 429 || statusCode >= 500;
}

export function signWebhook(secret: string, id: string, timestamp: string, body: string): string {
  const key = secret.startsWith("whsec_")
    ? Buffer.from(secret.slice("whsec_".length), "base64")
    : Buffer.from(secret, "utf8");
  const digest = createHmac("sha256", key).update(`${id}.${timestamp}.${body}`).digest("base64");
  return `v1,${digest}`;
}

async function resolveSecret(
  deps: DeliveryDeps,
  workspaceId: string,
  name: string,
): Promise<string> {
  const row = await deps.db.query<{ encrypted: EncryptedValue }>(
    "select encrypted from secrets where workspace_id = $1 and name = $2",
    [workspaceId, name],
  );
  if (!row.rows[0]) throw new Error(`missing secret "${name}"`);
  return deps.secretBox.decrypt(row.rows[0].encrypted);
}

async function resolveSecretString(
  deps: DeliveryDeps,
  workspaceId: string,
  value: string,
): Promise<string> {
  if (!value.startsWith("secret://")) return value;
  return resolveSecret(deps, workspaceId, value.slice("secret://".length));
}

async function resolveConfigTree(
  deps: DeliveryDeps,
  workspaceId: string,
  value: JsonValue,
): Promise<JsonValue> {
  if (typeof value === "string") return resolveSecretString(deps, workspaceId, value);
  if (Array.isArray(value)) {
    return Promise.all(value.map((item) => resolveConfigTree(deps, workspaceId, item)));
  }
  if (value !== null && typeof value === "object") {
    const resolved: JsonObject = {};
    for (const [key, item] of Object.entries(value)) {
      resolved[key] = await resolveConfigTree(deps, workspaceId, item);
    }
    return resolved;
  }
  return value;
}

function objectValue(value: JsonValue | undefined): JsonObject {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? (value as JsonObject)
    : {};
}

function stringValue(value: JsonValue | undefined): string {
  if (typeof value === "string") return value;
  if (typeof value === "number" || typeof value === "boolean") return String(value);
  return "";
}

function lookupPath(root: JsonValue, path: string): JsonValue | undefined {
  let current: JsonValue | undefined = root;
  for (const part of path.split(".")) {
    if (current === null || typeof current !== "object" || Array.isArray(current)) return undefined;
    current = (current as JsonObject)[part];
  }
  return current;
}

function renderString(template: string, context: JsonObject): string {
  return template.replace(/\{\{\s*([^{}]+?)\s*\}\}/g, (_match, path: string) => {
    const value = lookupPath(context, path.trim());
    if (value === undefined || value === null) return "";
    return typeof value === "string" ? value : JSON.stringify(value);
  });
}

function renderTemplate(template: JsonValue, context: JsonObject): JsonValue {
  if (typeof template === "string") return renderString(template, context);
  if (Array.isArray(template)) return template.map((item) => renderTemplate(item, context));
  if (template !== null && typeof template === "object") {
    const rendered: JsonObject = {};
    for (const [key, value] of Object.entries(template)) rendered[key] = renderTemplate(value, context);
    return rendered;
  }
  return template;
}

function templateContext(ctx: DeliveryContext): JsonObject {
  const config = ctx.trigger_config ?? {};
  const data = ctx.event_data ?? {};
  const actionMap = objectValue(config.action_map);
  const severityMap = objectValue(config.severity_map);
  const connection = objectValue(data.connection);
  const bindingPayload = objectValue(ctx.binding_payload);
  return {
    ...data,
    connection: {
      ...connection,
      id: stringValue(connection.id) || ctx.event_connection_id || "",
      name: stringValue(connection.name) || ctx.event_connection_name || "",
    },
    vars: objectValue(bindingPayload.vars),
    event: {
      type: ctx.event_type,
      action: stringValue(actionMap[ctx.event_type]),
      severity: stringValue(severityMap[ctx.event_type]),
    },
    trigger: { id: ctx.trigger_id, name: ctx.trigger_name },
  };
}

/**
 * Pick the binding-level payload for this event. Exact event names win over
 * pattern keys, then `default`, then a single-template fallback.
 */
function selectBindingTemplate(
  payload: JsonObject | null,
  eventType: DeliveryContext["event_type"],
): JsonValue | undefined {
  const templates = objectValue(payload?.templates);
  if (Object.prototype.hasOwnProperty.call(templates, eventType)) return templates[eventType];
  for (const [pattern, template] of Object.entries(templates)) {
    if (pattern !== "default" && eventPatternMatches(pattern, eventType)) return template;
  }
  if (Object.prototype.hasOwnProperty.call(templates, "default")) return templates.default;
  return payload?.template;
}

function renderBindingTemplate(
  template: JsonValue,
  context: JsonObject,
  messageKey: string,
): JsonValue {
  if (typeof template === "string") return { [messageKey]: renderString(template, context) };
  return renderTemplate(template, context);
}

export function buildDeliveryBody(ctx: DeliveryContext): string {
  const pending: PendingEvent & { id: string; occurredAt: Date } = {
    id: ctx.event_id,
    type: ctx.event_type,
    workspaceId: ctx.event_workspace_id,
    connectionId: ctx.event_connection_id,
    jobId: ctx.event_job_id,
    occurredAt: new Date(ctx.event_occurred_at),
    data: ctx.event_data,
  };
  const config = ctx.trigger_config ?? {};
  const payload = objectValue(config.payload);
  const context = templateContext(ctx);

  const bindingTemplate = selectBindingTemplate(ctx.binding_payload, ctx.event_type);
  if (bindingTemplate !== undefined) {
    const messageKey = stringValue(objectValue(ctx.binding_payload).message_key).trim() || "text";
    return JSON.stringify(renderBindingTemplate(bindingTemplate, context, messageKey));
  }

  if (ctx.trigger_payload_format === "legacy_alert") {
    return JSON.stringify({
      event: legacyEventName(ctx.event_type) ?? ctx.event_type,
      at: pending.occurredAt.toISOString(),
      workspace_id: ctx.event_workspace_id,
      ...(ctx.event_data ?? {}),
    });
  }

  const envelope = buildCloudEvent(pending);
  if (stringValue(payload.mode) === "template") {
    const template = payload.template ?? {};
    return JSON.stringify(renderTemplate(template, context));
  }

  const connection = objectValue((ctx.event_data ?? {}).connection);
  const error = objectValue((ctx.event_data ?? {}).error);
  const connectionName = stringValue(connection.name) || stringValue(connection.id) || "connection";
  const errorText = stringValue(error.message);

  if (ctx.trigger_kind === "chat") {
    return JSON.stringify({
      text: `${connectionName} ${ctx.event_type}${errorText ? `: ${errorText}` : ""}`,
    });
  }

  if (ctx.trigger_kind === "incident") {
    const actionMap = objectValue(config.action_map);
    const severityMap = objectValue(config.severity_map);
    const action =
      stringValue(actionMap[ctx.event_type]) ||
      (ctx.event_type === "sync.succeeded" ? "resolve" : "trigger");
    const severity =
      stringValue(severityMap[ctx.event_type]) ||
      (ctx.event_type === "sync.failed" ? "error" : "info");
    return JSON.stringify({
      event_action: action,
      dedup_key: `${stringValue(connection.id) || "connection"}/sync`,
      payload: {
        summary: `${connectionName} ${ctx.event_type}`,
        severity,
        source: "gasbyte",
        custom_details: {
          ...(ctx.event_job_id ? { job: ctx.event_job_id } : {}),
          ...(errorText ? { error: errorText } : {}),
        },
      },
    });
  }

  return JSON.stringify(envelope);
}

function isBlockedV4(address: string): boolean {
  const parts = address.split(".").map(Number);
  if (parts.length !== 4 || parts.some((part) => !Number.isInteger(part) || part < 0 || part > 255)) {
    return true;
  }
  const [a, b, c] = [parts[0]!, parts[1]!, parts[2]!];
  return (
    a === 0 ||
    a === 10 ||
    a === 127 ||
    (a === 169 && b === 254) ||
    (a === 172 && b >= 16 && b <= 31) ||
    (a === 192 && b === 168) ||
    (a === 100 && b >= 64 && b <= 127) ||
    (a === 192 && b === 0 && c === 2) ||
    (a === 198 && (b === 18 || b === 19)) ||
    a >= 224
  );
}

function isBlockedAddress(address: string): boolean {
  const version = isIP(address);
  if (version === 4) return isBlockedV4(address);
  if (version === 6) {
    const normalized = address.toLowerCase();
    if (normalized.startsWith("::ffff:")) {
      return isBlockedV4(normalized.slice("::ffff:".length));
    }
    return (
      normalized === "::" ||
      normalized === "::1" ||
      normalized.startsWith("fc") ||
      normalized.startsWith("fd") ||
      normalized.startsWith("fe8") ||
      normalized.startsWith("fe9") ||
      normalized.startsWith("fea") ||
      normalized.startsWith("feb")
    );
  }
  return true;
}

class BlockedTargetError extends Error {}

async function assertSafeTarget(rawUrl: string, allowPrivate: boolean): Promise<void> {
  const url = new URL(rawUrl);
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    throw new BlockedTargetError("webhook url must be http(s)");
  }
  if (allowPrivate) return;
  const host = url.hostname.replace(/^\[|\]$/g, "");
  if (isIP(host)) {
    if (isBlockedAddress(host)) throw new BlockedTargetError(`blocked private webhook address ${host}`);
    return;
  }
  const addresses = await lookup(host, { all: true, verbatim: true });
  if (addresses.length === 0) throw new Error(`webhook host ${host} did not resolve`);
  for (const entry of addresses) {
    if (isBlockedAddress(entry.address)) {
      throw new BlockedTargetError(`blocked private webhook address ${entry.address}`);
    }
  }
}

async function buildRequest(deps: DeliveryDeps, ctx: DeliveryContext): Promise<WebhookRequest> {
  const workspaceId = ctx.event_workspace_id;
  const config = ctx.trigger_config ?? {};
  const body = buildDeliveryBody(ctx);
  const urlValue = await resolveSecretString(deps, workspaceId, ctx.trigger_url);
  const url = new URL(urlValue);
  const query = objectValue(config.query);
  for (const [key, value] of Object.entries(query)) {
    const raw = stringValue(value);
    if (raw.length === 0) continue;
    url.searchParams.set(key, await resolveSecretString(deps, workspaceId, raw));
  }

  const headers: Record<string, string> = {
    "content-type": "application/json",
    "user-agent": `gasbyte/${VERSION}`,
    "x-gasbyte-event": ctx.event_type,
  };

  const configuredHeaders = objectValue(config.headers);
  for (const [key, value] of Object.entries(configuredHeaders)) {
    const raw = stringValue(value);
    if (raw.length > 0) headers[key.toLowerCase()] = await resolveSecretString(deps, workspaceId, raw);
  }

  const token = objectValue(config.token);
  const tokenSecret = stringValue(token.secret);
  if (tokenSecret) {
    const value = await resolveSecret(deps, workspaceId, tokenSecret);
    const header = stringValue(token.header) || "Authorization";
    const prefix = token.prefix === undefined ? "Bearer " : stringValue(token.prefix);
    headers[header.toLowerCase()] = `${prefix}${value}`;
  }

  if (ctx.trigger_secret_name) {
    const secret = await resolveSecret(deps, workspaceId, ctx.trigger_secret_name);
    const timestamp = String(Math.floor(Date.now() / 1000));
    headers["webhook-id"] = ctx.event_id;
    headers["webhook-timestamp"] = timestamp;
    headers["webhook-signature"] = signWebhook(secret, ctx.event_id, timestamp, body);
  }

  return {
    url: url.toString(),
    headers,
    body,
    timeoutMs: Math.min(Math.max(ctx.trigger_timeout_ms, 1_000), 30_000),
  };
}

function retryAfterSeconds(response: Response): number | undefined {
  const header = response.headers.get("retry-after");
  if (!header) return undefined;
  const seconds = Number(header);
  if (Number.isFinite(seconds) && seconds >= 0) return seconds;
  const date = Date.parse(header);
  if (Number.isFinite(date)) return Math.max(0, Math.round((date - Date.now()) / 1000));
  return undefined;
}

export interface ObjectStorageTarget {
  provider: "s3" | "gcs";
  bucket: string;
  prefix: string;
}

export function parseObjectStorageTarget(rawUrl: string, config: JsonObject): ObjectStorageTarget {
  const url = new URL(rawUrl);
  const provider = url.protocol === "s3:" ? "s3" : url.protocol === "gcs:" ? "gcs" : undefined;
  if (!provider) throw new Error("object storage url must start with s3:// or gcs://");
  if (!url.hostname) throw new Error("object storage url must include a bucket");
  const urlPrefix = url.pathname.replace(/^\/+|\/+$/g, "");
  const configPrefix = typeof config.prefix === "string" ? config.prefix : "";
  return {
    provider,
    bucket: url.hostname,
    prefix: [urlPrefix, configPrefix].filter(Boolean).map(normalizePrefix).filter(Boolean).join("/"),
  };
}

export function objectStorageKey(input: {
  prefix: string;
  eventType: string;
  occurredAt: Date;
  triggerId: string;
  eventId: string;
  compression: "none" | "gzip";
}): string {
  const date = input.occurredAt.toISOString().slice(0, 10).replaceAll("-", "/");
  const extension = input.compression === "gzip" ? ".jsonl.gz" : ".jsonl";
  return [input.prefix, input.eventType, date, input.triggerId, `${input.eventId}${extension}`]
    .filter(Boolean)
    .join("/");
}

function isObjectStorageRetryable(error: unknown): boolean {
  const name = error !== null && typeof error === "object" && "name" in error ? String(error.name) : "";
  const message = error instanceof Error ? error.message : String(error);
  return !/credential|access denied|signature|no such bucket|invalid bucket|permission|not authorized/i.test(
    `${name} ${message}`,
  );
}

async function deliverObjectStorage(
  deps: DeliveryDeps,
  ctx: DeliveryContext,
): Promise<DeliveryResult> {
  const started = Date.now();
  let config: JsonObject;
  try {
    config = (await resolveConfigTree(
      deps,
      ctx.event_workspace_id,
      ctx.trigger_config ?? {},
    )) as JsonObject;
  } catch (error) {
    return {
      ok: false,
      statusCode: null,
      error: error instanceof Error ? error.message : String(error),
      durationMs: Date.now() - started,
      retryable: false,
    };
  }

  let target: ObjectStorageTarget;
  try {
    target = parseObjectStorageTarget(ctx.trigger_url, config);
  } catch (error) {
    return {
      ok: false,
      statusCode: null,
      error: error instanceof Error ? error.message : String(error),
      durationMs: Date.now() - started,
      retryable: false,
    };
  }

  const compression = config.compression === "gzip" ? "gzip" : "none";
  const text = `${buildDeliveryBody(ctx)}\n`;
  const body = compression === "gzip" ? gzipSync(Buffer.from(text)) : Buffer.from(text);
  const key = objectStorageKey({
    prefix: target.prefix,
    eventType: ctx.event_type,
    occurredAt: new Date(ctx.event_occurred_at),
    triggerId: ctx.trigger_id,
    eventId: ctx.event_id,
    compression,
  });

  let store: ObjectStore;
  try {
    store =
      target.provider === "s3"
        ? createS3Store(parseS3Config({ ...config, bucket: target.bucket }))
        : createGcsStore(parseGcsConfig({ ...config, bucket: target.bucket }));
  } catch (error) {
    return {
      ok: false,
      statusCode: null,
      error: error instanceof Error ? error.message : String(error),
      durationMs: Date.now() - started,
      retryable: false,
    };
  }

  try {
    await store.put(
      key,
      body,
      compression === "gzip" ? "application/gzip" : "application/x-ndjson",
      compression === "gzip" ? "gzip" : undefined,
    );
    return {
      ok: true,
      statusCode: 200,
      error: null,
      durationMs: Date.now() - started,
      retryable: false,
    };
  } catch (error) {
    return {
      ok: false,
      statusCode: null,
      error: error instanceof Error ? error.message : String(error),
      durationMs: Date.now() - started,
      retryable: isObjectStorageRetryable(error),
    };
  } finally {
    store.close?.();
  }
}

export async function deliverEvent(deps: DeliveryDeps, ctx: DeliveryContext): Promise<DeliveryResult> {
  if (ctx.trigger_kind === "object_storage") return deliverObjectStorage(deps, ctx);
  const started = Date.now();
  let request: WebhookRequest;
  try {
    request = await buildRequest(deps, ctx);
  } catch (error) {
    return {
      ok: false,
      statusCode: null,
      error: error instanceof Error ? error.message : String(error),
      durationMs: Date.now() - started,
      retryable: false,
    };
  }

  try {
    await assertSafeTarget(request.url, ctx.trigger_allow_private_network);
  } catch (error) {
    return {
      ok: false,
      statusCode: null,
      error: error instanceof Error ? error.message : String(error),
      durationMs: Date.now() - started,
      retryable: !(error instanceof BlockedTargetError),
    };
  }

  try {
    const response = await fetch(request.url, {
      method: "POST",
      headers: request.headers,
      body: request.body,
      redirect: "manual",
      signal: AbortSignal.timeout(request.timeoutMs),
    });
    await response.body?.cancel().catch(() => undefined);
    const ok = response.status >= 200 && response.status < 300;
    const retryAfter = retryAfterSeconds(response);
    return {
      ok,
      statusCode: response.status,
      error: ok ? null : `HTTP ${response.status}`,
      durationMs: Date.now() - started,
      retryable: isRetryableStatus(response.status),
      ...(retryAfter === undefined ? {} : { retryAfterSeconds: retryAfter }),
    };
  } catch (error) {
    return {
      ok: false,
      statusCode: null,
      error: error instanceof Error ? error.message : String(error),
      durationMs: Date.now() - started,
      retryable: true,
    };
  }
}
