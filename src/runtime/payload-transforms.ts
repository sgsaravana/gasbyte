import { createHash } from "node:crypto";
import type { PayloadTransformRow, StreamTransformationRow } from "../db/payload-transform-repo.ts";
import {
  effectiveTransformPayloadFormat,
  validateTransformAttributeTypeValue,
  validateTransformRequestShape,
  validateTransformResponseShape,
  type EffectiveTransformPayloadFormat,
  type TransformAttributeType,
  type TransformAttributeValue,
  type TransformDiagnosticsView,
  type TransformKind,
  type TransformMode,
  type TransformResponseFormat,
} from "../core/payload-transforms.ts";
import { ConnectorError, CancelledError } from "../core/errors.ts";
import { BlockedTargetError, assertSafeOutboundUrl } from "../core/egress.ts";
import { redact, resolveSecretRefs, type SecretLookup } from "../core/crypto.ts";
import type { JsonObject, JsonValue, RecordMessage } from "../core/types.ts";
import { mapLimit } from "./concurrency.ts";
import {
  executeInlineTransformScript,
  InlineScriptExecutionError,
} from "./inline-transform-sandbox.ts";

export type TransformBindingConfig = Pick<
  StreamTransformationRow,
  | "transform_id"
  | "mode"
  | "payload_format"
  | "response_format"
  | "response_attribute"
  | "attribute_values"
  | "batch_size"
  | "max_bytes"
  | "concurrency"
>;

export interface TransformRuntime {
  definition: PayloadTransformRow;
  binding: TransformBindingConfig;
}

export type TransformFetch = (url: string, init?: RequestInit) => Promise<Response>;

export interface TransformApplyContext {
  signal: AbortSignal;
  lookup: SecretLookup;
  fetchImpl?: TransformFetch;
  /** Resolved headers, when the caller already added them to the job secret list. */
  resolvedHeaders?: Record<string, string>;
  /** Optional aggregate counters for real sync execution history. */
  trace?: TransformExecutionTrace;
}

export interface TransformExecutionTrace {
  requests: number;
  attempts: number;
  rateLimitHits: number;
  statusCode: number | null;
  matchedRows: number;
  transformedRows: number;
}

export function createTransformExecutionTrace(): TransformExecutionTrace {
  return {
    requests: 0,
    attempts: 0,
    rateLimitHits: 0,
    statusCode: null,
    matchedRows: 0,
    transformedRows: 0,
  };
}

export interface TransformTestContext {
  signal?: AbortSignal;
  lookup: SecretLookup;
  fetchImpl?: TransformFetch;
}

export interface TransformTestResult {
  statusCode: number | null;
  response: JsonValue;
  durationMs: number;
}

export type TransformFailureKind =
  | "http"
  | "timeout"
  | "network"
  | "invalid_response"
  | "invalid_shape"
  | "blocked"
  | "script";

export interface TransformFailureDiagnostics {
  failureKind: TransformFailureKind;
  endpoint: string;
  requestBody: string | null;
  requestBodyTruncated: boolean;
  statusCode: number | null;
  statusText: string | null;
  contentType: string | null;
  responseBody: string | null;
  responseBodyTruncated: boolean;
  requestId: string | null;
  retryAfter: string | null;
  retryable: boolean;
  attempts: number;
  durationMs: number;
  cause: string | null;
}

export class TransformRequestError extends ConnectorError {
  readonly diagnostics: TransformFailureDiagnostics;

  constructor(
    errorClass: "config" | "transient",
    message: string,
    diagnostics: TransformFailureDiagnostics,
    options?: { retryable?: boolean },
  ) {
    super(errorClass, message, {
      ...(options?.retryable === undefined ? {} : { retryable: options.retryable }),
      details: { diagnostics },
    });
    this.name = "TransformRequestError";
    this.diagnostics = diagnostics;
  }
}

function redactNullable(value: string | null, secretValues: string[]): string | null {
  return value === null ? null : redact(value, secretValues);
}

export function serializeTransformDiagnostics(
  error: unknown,
  secretValues: string[],
): TransformDiagnosticsView | undefined {
  if (!(error instanceof TransformRequestError)) return undefined;
  const d = error.diagnostics;
  return {
    failure_kind: d.failureKind,
    endpoint: redact(d.endpoint, secretValues),
    request_body: redactNullable(d.requestBody, secretValues),
    request_body_truncated: d.requestBodyTruncated,
    status_code: d.statusCode,
    status_text: redactNullable(d.statusText, secretValues),
    content_type: redactNullable(d.contentType, secretValues),
    response_body: redactNullable(d.responseBody, secretValues),
    response_body_truncated: d.responseBodyTruncated,
    request_id: redactNullable(d.requestId, secretValues),
    retry_after: redactNullable(d.retryAfter, secretValues),
    retryable: d.retryable,
    attempts: d.attempts,
    duration_ms: d.durationMs,
    cause: redactNullable(d.cause, secretValues),
  };
}

const MAX_ERROR_BODY_BYTES = 4096;
const REQUEST_ID_HEADERS = [
  "x-request-id",
  "request-id",
  "x-correlation-id",
  "x-amzn-requestid",
  "traceparent",
] as const;

// Process-wide limits: parallel streams and jobs in one worker share the same transform budget.
// Cross-replica coordination has no precedent in the platform, so the cap is per process.
const activeCalls = new Map<string, number>();
interface SlotWaiter {
  cancelled: boolean;
  grant: () => void;
}
const slotWaiters = new Map<string, SlotWaiter[]>();
const nextRateSlot = new Map<string, number>();

export function resetTransformLimits(): void {
  activeCalls.clear();
  slotWaiters.clear();
  nextRateSlot.clear();
}

function sleep(ms: number, signal: AbortSignal): Promise<void> {
  if (ms <= 0) return Promise.resolve();
  const { promise, resolve, reject } = Promise.withResolvers<void>();
  if (signal.aborted) {
    reject(new CancelledError());
    return promise;
  }
  const timer = setTimeout(() => {
    signal.removeEventListener("abort", onAbort);
    resolve();
  }, ms);
  const onAbort = (): void => {
    clearTimeout(timer);
    reject(new CancelledError());
  };
  signal.addEventListener("abort", onAbort, { once: true });
  return promise;
}

function acquireSlot(id: string, limit: number, signal: AbortSignal): Promise<void> {
  const active = activeCalls.get(id) ?? 0;
  if (active < limit) {
    activeCalls.set(id, active + 1);
    return Promise.resolve();
  }
  const { promise, resolve, reject } = Promise.withResolvers<void>();
  if (signal.aborted) {
    reject(new CancelledError());
    return promise;
  }
  const waiter: SlotWaiter = {
    cancelled: false,
    grant: () => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    },
  };
  const onAbort = (): void => {
    waiter.cancelled = true;
    const queue = slotWaiters.get(id);
    if (queue) {
      const index = queue.indexOf(waiter);
      if (index >= 0) queue.splice(index, 1);
      if (queue.length === 0) slotWaiters.delete(id);
    }
    reject(new CancelledError());
  };
  signal.addEventListener("abort", onAbort, { once: true });
  const queue = slotWaiters.get(id) ?? [];
  queue.push(waiter);
  slotWaiters.set(id, queue);
  return promise;
}

function releaseSlot(id: string): void {
  const queue = slotWaiters.get(id);
  while (queue && queue.length > 0) {
    const next = queue.shift()!;
    if (queue.length === 0) slotWaiters.delete(id);
    if (next.cancelled) continue;
    next.grant(); // the slot transfers to this waiter; active count is unchanged
    return;
  }
  const active = activeCalls.get(id) ?? 0;
  if (active <= 1) activeCalls.delete(id);
  else activeCalls.set(id, active - 1);
}

async function pace(id: string, rateLimitPerMinute: number | null, signal: AbortSignal): Promise<void> {
  if (!rateLimitPerMinute || rateLimitPerMinute <= 0) return;
  const now = Date.now();
  const slot = Math.max(now, nextRateSlot.get(id) ?? 0);
  nextRateSlot.set(id, slot + 60_000 / rateLimitPerMinute);
  const wait = slot - now;
  if (wait > 0) await sleep(wait, signal);
}

export function resolveTransformHeaders(
  definition: Pick<PayloadTransformRow, "headers" | "name"> & { kind?: TransformKind },
  lookup: SecretLookup,
): Record<string, string> {
  if (definition.kind === "inline_ts") return {};
  const resolved = resolveSecretRefs(definition.headers as JsonValue, lookup) as Record<string, JsonValue>;
  const out: Record<string, string> = {};
  for (const [name, value] of Object.entries(resolved)) {
    if (typeof value !== "string") {
      throw new ConnectorError(
        "config",
        `transformation "${definition.name}" header "${name}" must resolve to a string`,
      );
    }
    out[name] = value;
  }
  return out;
}

function idempotencyKey(transformId: string, serializedPayload: string): string {
  return createHash("sha256")
    .update(transformId)
    .update("\n")
    .update(serializedPayload)
    .digest("hex");
}

function parseRetryAfterMs(value: string | null): number | undefined {
  if (!value) return undefined;
  const seconds = Number(value.trim());
  if (Number.isFinite(seconds) && seconds >= 0) return Math.min(seconds * 1000, 30_000);
  const date = Date.parse(value);
  if (!Number.isNaN(date)) return Math.max(0, Math.min(date - Date.now(), 30_000));
  return undefined;
}

function isRetryableStatus(status: number): boolean {
  return status === 408 || status === 429 || status >= 500;
}

function failureMessage(error: unknown): string {
  if (error instanceof Error) return `${error.name}: ${error.message}`;
  return String(error);
}

function definitionEndpoint(definition: Pick<PayloadTransformRow, "kind" | "name" | "url">): string {
  if (definition.kind === "inline_ts") return `inline:${definition.name}`;
  return transformEndpoint(definition.url);
}

function transformEndpoint(rawUrl: string | URL): string {
  try {
    const url = rawUrl instanceof URL ? rawUrl : new URL(rawUrl);
    return `${url.origin}${url.pathname}`;
  } catch {
    return rawUrl instanceof URL ? rawUrl.toString() : rawUrl.split(/[?#]/)[0] ?? rawUrl;
  }
}

function responseRequestId(response: Response): string | null {
  for (const name of REQUEST_ID_HEADERS) {
    const value = response.headers.get(name);
    if (value) return value;
  }
  return null;
}

async function readBoundedResponseText(
  response: Response,
  maxBytes = MAX_ERROR_BODY_BYTES,
): Promise<{ text: string; truncated: boolean }> {
  const reader = response.body?.getReader();
  if (!reader) return { text: "", truncated: false };
  const chunks: Uint8Array[] = [];
  let total = 0;
  let truncated = false;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (!value || value.byteLength === 0) continue;
      const remaining = maxBytes - total;
      if (remaining <= 0) {
        truncated = true;
        await reader.cancel().catch(() => undefined);
        break;
      }
      if (value.byteLength > remaining) {
        chunks.push(value.subarray(0, remaining));
        total += remaining;
        truncated = true;
        await reader.cancel().catch(() => undefined);
        break;
      }
      chunks.push(value);
      total += value.byteLength;
    }
  } finally {
    reader.releaseLock();
  }
  const bytes = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return { text: new TextDecoder().decode(bytes), truncated };
}

function truncateText(text: string, maxBytes = MAX_ERROR_BODY_BYTES): { text: string; truncated: boolean } {
  const bytes = new TextEncoder().encode(text);
  if (bytes.byteLength <= maxBytes) return { text, truncated: false };
  return { text: new TextDecoder().decode(bytes.subarray(0, maxBytes)), truncated: true };
}

type AttemptOutcome =
  | { kind: "ok"; statusCode: number; body: unknown }
  | { kind: "retry"; message: string; retryAfterMs?: number; diagnostics: TransformFailureDiagnostics }
  | { kind: "fatal"; error: unknown };

interface PostOptions {
  signal: AbortSignal;
  fetchImpl?: TransformFetch;
  attempts?: number;
  skipLimits?: boolean;
  trace?: TransformExecutionTrace;
}

function attemptDiagnostics(
  endpoint: string,
  started: number,
  overrides: Partial<TransformFailureDiagnostics>,
): TransformFailureDiagnostics {
  return {
    failureKind: "http",
    endpoint,
    requestBody: null,
    requestBodyTruncated: false,
    statusCode: null,
    statusText: null,
    contentType: null,
    responseBody: null,
    responseBodyTruncated: false,
    requestId: null,
    retryAfter: null,
    retryable: false,
    attempts: 1,
    durationMs: Date.now() - started,
    cause: null,
    ...overrides,
  };
}

async function attemptTransform(
  definition: PayloadTransformRow,
  payload: JsonObject | JsonObject[],
  resolvedHeaders: Record<string, string>,
  options: PostOptions,
  fetchImpl: TransformFetch,
): Promise<AttemptOutcome> {
  const started = Date.now();
  let url: URL;
  try {
    url = await assertSafeOutboundUrl(definition.url, {
      allowPrivateNetwork: definition.allow_private_network,
      label: "transformation url",
    });
  } catch (error) {
    if (error instanceof BlockedTargetError) return { kind: "fatal", error };
    return {
      kind: "retry",
      message: failureMessage(error),
      diagnostics: attemptDiagnostics(transformEndpoint(definition.url), started, {
        failureKind: "network",
        cause: failureMessage(error),
        retryable: true,
      }),
    };
  }
  const endpoint = transformEndpoint(url);
  const serializedPayload = JSON.stringify(payload);
  const boundedRequest = truncateText(serializedPayload);
  const headers: Record<string, string> = {};
  for (const [name, value] of Object.entries(resolvedHeaders)) {
    const lower = name.toLowerCase();
    if (lower !== "content-type" && lower !== "accept") headers[name] = value;
  }
  headers["content-type"] = "application/json";
  headers.accept = "application/json";
  if (definition.idempotency_header) {
    headers[definition.idempotency_header] = idempotencyKey(definition.id, serializedPayload);
  }
  const timeout = AbortSignal.timeout(definition.timeout_ms);
  const signal = AbortSignal.any([options.signal, timeout]);
  try {
    const response = await fetchImpl(url.toString(), {
      method: "POST",
      headers,
      body: serializedPayload,
      redirect: "manual",
      signal,
    });
    if (response.status >= 200 && response.status < 300) {
      let text = "";
      try {
        text = await response.text();
        return { kind: "ok", statusCode: response.status, body: JSON.parse(text) as unknown };
      } catch {
        const body = truncateText(text);
        return {
          kind: "fatal",
          error: new TransformRequestError(
            "config",
            `transformation "${definition.name}" returned a non-JSON response`,
            attemptDiagnostics(endpoint, started, {
              failureKind: "invalid_response",
              requestBody: boundedRequest.text,
              requestBodyTruncated: boundedRequest.truncated,
              statusCode: response.status,
              statusText: response.statusText || null,
              contentType: response.headers.get("content-type"),
              responseBody: body.text.length > 0 ? body.text : null,
              responseBodyTruncated: body.truncated,
              requestId: responseRequestId(response),
              retryable: false,
            }),
            { retryable: false },
          ),
        };
      }
    }
    let body = { text: "", truncated: false };
    try {
      body = await readBoundedResponseText(response);
    } catch {
      await response.body?.cancel().catch(() => undefined);
    }
    const retryAfter = response.headers.get("retry-after");
    const retryable = isRetryableStatus(response.status);
    const diagnostics = attemptDiagnostics(endpoint, started, {
      failureKind: "http",
      requestBody: boundedRequest.text,
      requestBodyTruncated: boundedRequest.truncated,
      statusCode: response.status,
      statusText: response.statusText || null,
      contentType: response.headers.get("content-type"),
      responseBody: body.text.length > 0 ? body.text : null,
      responseBodyTruncated: body.truncated,
      requestId: responseRequestId(response),
      retryAfter,
      retryable,
    });
    const message = `transformation "${definition.name}" returned HTTP ${response.status}`;
    if (!retryable) {
      return {
        kind: "fatal",
        error: new TransformRequestError("config", message, diagnostics, { retryable: false }),
      };
    }
    const retryAfterMs = parseRetryAfterMs(retryAfter);
    return {
      kind: "retry",
      message,
      diagnostics,
      ...(retryAfterMs === undefined ? {} : { retryAfterMs }),
    };
  } catch (error) {
    // Only the job signal means cancellation; a per-request AbortSignal.timeout rejects as
    // AbortError/TimeoutError while options.signal is still live and must stay retryable.
    if (options.signal.aborted) {
      return { kind: "fatal", error: new CancelledError() };
    }
    const timedOut = timeout.aborted;
    return {
      kind: "retry",
      message: failureMessage(error),
      diagnostics: attemptDiagnostics(endpoint, started, {
        failureKind: timedOut ? "timeout" : "network",
        requestBody: boundedRequest.text,
        requestBodyTruncated: boundedRequest.truncated,
        retryable: true,
        cause: failureMessage(error),
      }),
    };
  }
}

interface TransformCallResult {
  statusCode: number | null;
  body: unknown;
  durationMs: number;
}

async function postTransform(
  definition: PayloadTransformRow,
  payload: JsonObject | JsonObject[],
  resolvedHeaders: Record<string, string>,
  options: PostOptions,
): Promise<TransformCallResult> {
  const started = Date.now();
  const attempts = Math.max(1, options.attempts ?? definition.max_attempts);
  const fetchImpl = options.fetchImpl ?? fetch;
  for (let attempt = 1; attempt <= attempts; attempt++) {
    if (options.signal.aborted) throw new CancelledError();
    if (options.trace) {
      if (attempt === 1) options.trace.requests += 1;
      options.trace.attempts += 1;
    }
    if (!options.skipLimits) {
      await pace(definition.id, definition.rate_limit_per_minute, options.signal);
      await acquireSlot(definition.id, definition.max_concurrency, options.signal);
    }
    let outcome: AttemptOutcome;
    try {
      outcome = await attemptTransform(definition, payload, resolvedHeaders, options, fetchImpl);
    } finally {
      if (!options.skipLimits) releaseSlot(definition.id);
    }
    if (outcome.kind === "ok") {
      if (options.trace) options.trace.statusCode = outcome.statusCode;
      return { statusCode: outcome.statusCode, body: outcome.body, durationMs: Date.now() - started };
    }
    if (outcome.kind === "fatal") {
      if (options.trace) {
        const statusCode =
          outcome.error instanceof TransformRequestError ? outcome.error.diagnostics.statusCode : null;
        if (statusCode !== null) options.trace.statusCode = statusCode;
      }
      throw outcome.error;
    }
    if (options.trace) {
      if (outcome.diagnostics.statusCode === 429) options.trace.rateLimitHits += 1;
      if (outcome.diagnostics.statusCode !== null) {
        options.trace.statusCode = outcome.diagnostics.statusCode;
      }
    }
    if (attempt >= attempts) {
      throw new TransformRequestError(
        "transient",
        outcome.message,
        {
          ...outcome.diagnostics,
          attempts: attempt,
          durationMs: Date.now() - started,
          retryable: true,
        },
        { retryable: true },
      );
    }
    if (options.signal.aborted) throw new CancelledError();
    const delay = outcome.retryAfterMs ?? Math.min(5000, 500 * 2 ** (attempt - 1));
    await sleep(delay, options.signal);
  }
  throw new ConnectorError("transient", `transformation "${definition.name}" request failed`, {
    retryable: true,
  });
}

async function executeInlineTransform(
  definition: PayloadTransformRow,
  payload: JsonObject | JsonObject[],
  options: PostOptions,
): Promise<TransformCallResult> {
  if (options.signal.aborted) throw new CancelledError();
  if (options.trace) {
    options.trace.requests += 1;
    options.trace.attempts += 1;
  }
  const started = Date.now();
  if (!definition.script_source || definition.script_source.trim().length === 0) {
    throw new ConnectorError("config", `transformation "${definition.name}" has no inline script source`);
  }
  try {
    const body = await executeInlineTransformScript(
      definition.script_source,
      payload as JsonValue,
      definition.timeout_ms,
      options.signal,
    );
    return { statusCode: null, body, durationMs: Date.now() - started };
  } catch (error) {
    if (error instanceof CancelledError) throw error;
    const failureKind = error instanceof InlineScriptExecutionError ? error.failureKind : "script";
    const cause = error instanceof InlineScriptExecutionError ? error.causeMessage : failureMessage(error);
    const boundedRequest = truncateText(JSON.stringify(payload) ?? "");
    const message =
      failureKind === "timeout"
        ? `transformation "${definition.name}" inline script timed out after ${definition.timeout_ms} ms`
        : `transformation "${definition.name}" inline script failed: ${failureMessage(error)}`;
    throw new TransformRequestError(
      "config",
      message,
      {
        failureKind,
        endpoint: definitionEndpoint(definition),
        requestBody: boundedRequest.text,
        requestBodyTruncated: boundedRequest.truncated,
        statusCode: null,
        statusText: null,
        contentType: null,
        responseBody: null,
        responseBodyTruncated: false,
        requestId: null,
        retryAfter: null,
        retryable: false,
        attempts: 1,
        durationMs: Date.now() - started,
        cause,
      },
      { retryable: false },
    );
  }
}

async function callTransform(
  definition: PayloadTransformRow,
  payload: JsonObject | JsonObject[],
  resolvedHeaders: Record<string, string>,
  options: PostOptions,
): Promise<TransformCallResult> {
  if ((definition.kind ?? "http") === "inline_ts") {
    return executeInlineTransform(definition, payload, options);
  }
  return postTransform(definition, payload, resolvedHeaders, options);
}

type AttributeTypes = Record<string, TransformAttributeType>;

function rowContributes(
  data: JsonObject,
  attributes: string[],
  attributeValues: Record<string, TransformAttributeValue>,
): boolean {
  for (const attribute of attributes) {
    const spec = attributeValues[attribute];
    if (!spec) {
      throw new ConnectorError(
        "config",
        `binding is missing a value for transformation attribute "${attribute}"`,
      );
    }
    if (spec.source === "static") return true;
    if (spec.source === "row" || spec.source === "batch") {
      if (Object.keys(data).length > 0) return true;
      continue;
    }
    if (spec.source === "column") {
      const value = data[spec.column];
      if (value !== undefined && value !== null) return true;
    }
  }
  return false;
}

function buildRowItem(
  data: JsonObject,
  attributes: string[],
  attributeValues: Record<string, TransformAttributeValue>,
  attributeTypes: AttributeTypes,
  transformName: string,
): JsonObject | null {
  if (!rowContributes(data, attributes, attributeValues)) return null;
  const payload: JsonObject = {};
  for (const attribute of attributes) {
    const spec = attributeValues[attribute]!;
    if (spec.source === "row") {
      payload[attribute] = data;
    } else if (spec.source === "column") {
      const value = data[spec.column];
      payload[attribute] = (value === undefined ? null : value) as JsonValue;
    } else if (spec.source === "static") {
      payload[attribute] = spec.value as JsonValue;
    } else {
      throw new ConnectorError(
        "config",
        `attribute "${attribute}" cannot use the entire batch inside a per-row payload`,
      );
    }
    validateTransformAttributeTypeValue(
      payload[attribute],
      attributeTypes[attribute],
      `payload attribute "${attribute}"`,
      transformName,
    );
  }
  return payload;
}

function buildBatchPayload(
  rows: JsonObject[],
  attributes: string[],
  attributeValues: Record<string, TransformAttributeValue>,
  attributeTypes: AttributeTypes,
  transformName: string,
): JsonObject {
  const payload: JsonObject = {};
  for (const attribute of attributes) {
    const spec = attributeValues[attribute];
    if (!spec) {
      throw new ConnectorError(
        "config",
        `binding is missing a value for transformation attribute "${attribute}"`,
      );
    }
    if (spec.source === "batch") {
      payload[attribute] = rows.map((row) => ({ ...row }));
    } else if (spec.source === "column") {
      payload[attribute] = rows.map((row) => {
        const value = row[spec.column];
        return (value === undefined ? null : value) as JsonValue;
      });
    } else if (spec.source === "static") {
      payload[attribute] = spec.value as JsonValue;
    } else {
      throw new ConnectorError(
        "config",
        `attribute "${attribute}" cannot use the entire row inside a per-batch payload; use the entire batch source`,
      );
    }
    validateTransformAttributeTypeValue(
      payload[attribute],
      attributeTypes[attribute],
      `payload attribute "${attribute}"`,
      transformName,
    );
  }
  return payload;
}

function responseTopLevelFormat(
  request: JsonObject | JsonObject[],
  responseFormat: TransformResponseFormat,
): "object" | "array" {
  if (responseFormat === "same") return Array.isArray(request) ? "array" : "object";
  return responseFormat;
}

function validateMirrorBindingResponse(
  response: unknown,
  request: JsonObject | JsonObject[],
  definition: PayloadTransformRow,
  responseFormat: TransformResponseFormat,
): void {
  if (responseFormat === "same") {
    validateTransformResponseShape(response, request, definition.name);
    return;
  }
  if (responseFormat === "object") {
    const expected = Array.isArray(request) ? request[0]! : request;
    validateTransformResponseShape(response, expected, definition.name);
    return;
  }
  const expected = Array.isArray(request) ? request : [request];
  validateTransformResponseShape(response, expected, definition.name);
}

function isPlainJsonObject(value: unknown): value is JsonObject {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function responsePayloadObject(
  responseBody: unknown,
  request: JsonObject | JsonObject[],
  responseFormat: TransformResponseFormat,
  definition: PayloadTransformRow,
): JsonObject {
  const prefix = `transformation "${definition.name}": `;
  const top = responseTopLevelFormat(request, responseFormat);
  if (top === "array") {
    const expectedLength = Array.isArray(request) ? request.length : 1;
    if (!Array.isArray(responseBody)) {
      throw new ConnectorError("config", `${prefix}response must be a JSON array`, {
        retryable: false,
      });
    }
    if (responseBody.length !== expectedLength) {
      throw new ConnectorError(
        "config",
        `${prefix}response had ${responseBody.length} items for ${expectedLength} expected items`,
        { retryable: false },
      );
    }
    const item = responseBody[0];
    if (!isPlainJsonObject(item)) {
      throw new ConnectorError("config", `${prefix}response item must be a JSON object`, {
        retryable: false,
      });
    }
    return item;
  }
  if (!isPlainJsonObject(responseBody)) {
    throw new ConnectorError("config", `${prefix}response must be a JSON object`, {
      retryable: false,
    });
  }
  return responseBody;
}

function extractBindingResponseItems(
  responseBody: unknown,
  request: JsonObject | JsonObject[],
  definition: PayloadTransformRow,
  binding: TransformBindingConfig,
  expectedRows: number,
): JsonObject[] {
  const responseFormat = binding.response_format ?? "same";
  if (!binding.response_attribute) {
    validateMirrorBindingResponse(responseBody, request, definition, responseFormat);
    return [responsePayloadObject(responseBody, request, responseFormat, definition)];
  }
  const prefix = `transformation "${definition.name}": `;
  const responseObject = responsePayloadObject(responseBody, request, responseFormat, definition);
  const attribute = binding.response_attribute;
  if (!(attribute in responseObject)) {
    throw new ConnectorError(
      "config",
      `${prefix}response is missing response attribute "${attribute}"`,
      { retryable: false },
    );
  }
  const value = responseObject[attribute];
  const attributeValues = binding.attribute_values ?? {};
  const spec = attributeValues[attribute];
  if (
    !spec ||
    (spec.source !== "row" && spec.source !== "batch" && spec.source !== "column")
  ) {
    throw new ConnectorError(
      "config",
      `${prefix}response attribute "${attribute}" is not bound to a syncable value`,
      { retryable: false },
    );
  }
  if (binding.mode === "batch") {
    if (!Array.isArray(value)) {
      throw new ConnectorError(
        "config",
        `${prefix}response attribute "${attribute}" must be a JSON array for per-batch bindings`,
        { retryable: false },
      );
    }
    if (value.length !== expectedRows) {
      throw new ConnectorError(
        "config",
        `${prefix}response attribute "${attribute}" had ${value.length} rows for ${expectedRows} request rows`,
        { retryable: false },
      );
    }
    if (spec.source === "batch" && !value.every((entry) => isPlainJsonObject(entry))) {
      throw new ConnectorError(
        "config",
        `${prefix}response attribute "${attribute}" must contain JSON objects for per-batch bindings`,
        { retryable: false },
      );
    }
    return value.map((entry) => ({ [attribute]: entry as JsonValue }));
  }
  if (spec.source === "row" && !isPlainJsonObject(value)) {
    throw new ConnectorError(
      "config",
      `${prefix}response attribute "${attribute}" must be a JSON object for per-row bindings`,
      { retryable: false },
    );
  }
  return [{ [attribute]: value as JsonValue }];
}

function writeBackData(
  data: JsonObject,
  responseItem: JsonObject,
  attributes: string[],
  attributeValues: Record<string, TransformAttributeValue>,
): JsonObject {
  let next: JsonObject = { ...data };
  let replacedRow = false;
  for (const attribute of attributes) {
    const spec = attributeValues[attribute];
    if (!spec) continue;
    if (spec.source === "row" || spec.source === "batch") {
      if (replacedRow) continue;
      const rowValue = responseItem[attribute];
      if (rowValue !== null && typeof rowValue === "object" && !Array.isArray(rowValue)) {
        next = { ...(rowValue as JsonObject) };
        replacedRow = true;
      }
      continue;
    }
    if (spec.source === "column") {
      next[spec.column] = responseItem[attribute] as JsonValue;
    }
  }
  return next;
}

function batchResponseItem(
  response: JsonObject,
  attributes: string[],
  attributeValues: Record<string, TransformAttributeValue>,
  index: number,
): JsonObject {
  const item: JsonObject = {};
  for (const attribute of attributes) {
    const spec = attributeValues[attribute];
    if (!spec) continue;
    if (spec.source === "static") {
      item[attribute] = response[attribute] as JsonValue;
      continue;
    }
    const values = response[attribute];
    if (!Array.isArray(values)) {
      throw new ConnectorError(
        "config",
        `transformation response attribute "${attribute}" must be a JSON array for batch object payloads`,
        { retryable: false },
      );
    }
    item[attribute] = values[index] as JsonValue;
  }
  return item;
}

interface PayloadSlot {
  index: number;
  payload: JsonObject;
}

function responseShapeError(
  definition: PayloadTransformRow,
  request: JsonObject | JsonObject[],
  result: { statusCode: number | null; body: unknown; durationMs: number },
  error: unknown,
): TransformRequestError {
  const boundedRequest = truncateText(JSON.stringify(request) ?? "");
  const boundedResponse = truncateText(JSON.stringify(result.body) ?? "");
  return new TransformRequestError(
    "config",
    error instanceof Error ? error.message : String(error),
    {
      failureKind: "invalid_shape",
      endpoint: definitionEndpoint(definition),
      requestBody: boundedRequest.text,
      requestBodyTruncated: boundedRequest.truncated,
      statusCode: result.statusCode,
      statusText: null,
      contentType: null,
      responseBody: boundedResponse.text.length > 0 ? boundedResponse.text : null,
      responseBodyTruncated: boundedResponse.truncated,
      requestId: null,
      retryAfter: null,
      retryable: false,
      attempts: 1,
      durationMs: result.durationMs,
      cause: null,
    },
    { retryable: false },
  );
}

function chunkBatchSlots(
  slots: PayloadSlot[],
  maxRows: number,
  maxBytes: number,
  definition: PayloadTransformRow,
  attributeValues: Record<string, TransformAttributeValue>,
  effectiveFormat: EffectiveTransformPayloadFormat,
): PayloadSlot[][] {
  const rowChunks: PayloadSlot[][] = [];
  for (let i = 0; i < slots.length; i += maxRows) {
    rowChunks.push(slots.slice(i, i + maxRows));
  }
  const chunks: PayloadSlot[][] = [];
  const splitToBytes = (chunk: PayloadSlot[]): void => {
    const payload = buildBatchPayload(
      chunk.map((slot) => slot.payload),
      definition.attributes,
      attributeValues,
      definition.attribute_types ?? {},
      definition.name,
    );
    const request = effectiveFormat === "array" ? [payload] : payload;
    if (Buffer.byteLength(JSON.stringify(request), "utf8") <= maxBytes) {
      chunks.push(chunk);
      return;
    }
    if (chunk.length === 1) {
      throw new ConnectorError(
        "config",
        `transformation "${definition.name}" batch payload exceeds max_bytes (${maxBytes})`,
        { retryable: false },
      );
    }
    const middle = Math.ceil(chunk.length / 2);
    splitToBytes(chunk.slice(0, middle));
    splitToBytes(chunk.slice(middle));
  };
  for (const chunk of rowChunks) splitToBytes(chunk);
  return chunks;
}

export async function applyRecordTransformation(
  runtime: TransformRuntime,
  records: RecordMessage[],
  ctx: TransformApplyContext,
): Promise<RecordMessage[]> {
  if (records.length === 0) return records;
  const { definition, binding } = runtime;
  if (!definition.enabled) {
    throw new ConnectorError(
      "config",
      `transformation "${definition.name}" is disabled but still bound to a stream`,
      { retryable: false },
    );
  }
  const attributeTypes = definition.attribute_types ?? {};
  const effectiveFormat =
    binding.payload_format ?? effectiveTransformPayloadFormat(definition.payload_format ?? "object");
  const resolvedHeaders = ctx.resolvedHeaders ?? resolveTransformHeaders(definition, ctx.lookup);
  const slots: PayloadSlot[] = [];
  const attributeValues = binding.attribute_values ?? {};
  const batchMode = binding.mode === "batch";
  records.forEach((record, index) => {
    // Delete markers carry only key metadata and must not be sent to the external API.
    if (record.meta?.deleted === true) return;
    if (batchMode) {
      if (rowContributes(record.data, definition.attributes, attributeValues)) {
        slots.push({ index, payload: record.data });
      }
      return;
    }
    const payload = buildRowItem(
      record.data,
      definition.attributes,
      attributeValues,
      attributeTypes,
      definition.name,
    );
    if (payload) slots.push({ index, payload });
  });
  if (ctx.trace) ctx.trace.matchedRows = slots.length;
  if (slots.length === 0) return records;

  const output = records.slice();
  const writeBack = (slot: PayloadSlot, responseItem: JsonObject): void => {
    const record = records[slot.index]!;
    output[slot.index] = {
      ...record,
      data: writeBackData(record.data, responseItem, definition.attributes, attributeValues),
    };
    if (ctx.trace) ctx.trace.transformedRows += 1;
  };

  if (batchMode) {
    const chunks = chunkBatchSlots(
      slots,
      binding.batch_size,
      binding.max_bytes,
      definition,
      attributeValues,
      effectiveFormat,
    );
    for (const chunk of chunks) {
      const payload = buildBatchPayload(
        chunk.map((slot) => slot.payload),
        definition.attributes,
        attributeValues,
        attributeTypes,
        definition.name,
      );
      const request = effectiveFormat === "array" ? [payload] : payload;
      const result = await callTransform(definition, request, resolvedHeaders, {
        signal: ctx.signal,
        ...(ctx.fetchImpl ? { fetchImpl: ctx.fetchImpl } : {}),
        ...(ctx.trace ? { trace: ctx.trace } : {}),
      });
      let responseItems: JsonObject[];
      try {
        const extracted = extractBindingResponseItems(
          result.body,
          request,
          definition,
          binding,
          chunk.length,
        );
        responseItems = binding.response_attribute
          ? extracted
          : chunk.map((_, index) =>
              batchResponseItem(extracted[0]!, definition.attributes, attributeValues, index),
            );
      } catch (error) {
        throw responseShapeError(definition, request, result, error);
      }
      chunk.forEach((slot, index) => {
        writeBack(slot, responseItems[index]!);
      });
    }
  } else {
    const parallelLimit =
      binding.mode === "row_parallel"
        ? Math.max(1, Math.min(binding.concurrency, definition.max_concurrency))
        : 1;
    await mapLimit(slots, parallelLimit, async (slot) => {
      const request = effectiveFormat === "array" ? [slot.payload] : slot.payload;
      const result = await callTransform(definition, request, resolvedHeaders, {
        signal: ctx.signal,
        ...(ctx.fetchImpl ? { fetchImpl: ctx.fetchImpl } : {}),
        ...(ctx.trace ? { trace: ctx.trace } : {}),
      });
      let responseItem: JsonObject;
      try {
        responseItem = extractBindingResponseItems(result.body, request, definition, binding, 1)[0]!;
      } catch (error) {
        throw responseShapeError(definition, request, result, error);
      }
      writeBack(slot, responseItem);
    });
  }
  return output;
}

export interface TransformRecordPreview {
  skipped: boolean;
  payload: JsonObject | JsonObject[] | null;
  response: JsonValue | null;
  data: JsonObject;
  statusCode: number | null;
  durationMs: number;
}

/**
 * Apply a bound transformation to one destination row once, without retries or shared limits,
 * for connection configuration previews. The destination is never touched here.
 */
export async function previewTransformRecord(
  runtime: TransformRuntime,
  data: JsonObject,
  ctx: TransformApplyContext,
): Promise<TransformRecordPreview> {
  const { definition, binding } = runtime;
  if (!definition.enabled) {
    throw new ConnectorError(
      "config",
      `transformation "${definition.name}" is disabled but still bound to a stream`,
      { retryable: false },
    );
  }
  const attributeTypes = definition.attribute_types ?? {};
  const attributeValues = binding.attribute_values ?? {};
  const effectiveFormat =
    binding.payload_format ?? effectiveTransformPayloadFormat(definition.payload_format ?? "object");
  const batchMode = binding.mode === "batch";
  let request: JsonObject | JsonObject[];
  let responseItem: JsonObject;
  if (batchMode) {
    if (!rowContributes(data, definition.attributes, attributeValues)) {
      return {
        skipped: true,
        payload: null,
        response: null,
        data: { ...data },
        statusCode: null,
        durationMs: 0,
      };
    }
    const payload = buildBatchPayload(
      [data],
      definition.attributes,
      attributeValues,
      attributeTypes,
      definition.name,
    );
    request = effectiveFormat === "array" ? [payload] : payload;
    responseItem = {};
  } else {
    const payload = buildRowItem(
      data,
      definition.attributes,
      attributeValues,
      attributeTypes,
      definition.name,
    );
    if (!payload) {
      return {
        skipped: true,
        payload: null,
        response: null,
        data: { ...data },
        statusCode: null,
        durationMs: 0,
      };
    }
    request = effectiveFormat === "array" ? [payload] : payload;
    responseItem = {};
  }
  const resolvedHeaders = ctx.resolvedHeaders ?? resolveTransformHeaders(definition, ctx.lookup);
  const result = await callTransform(definition, request, resolvedHeaders, {
    signal: ctx.signal,
    ...(ctx.fetchImpl ? { fetchImpl: ctx.fetchImpl } : {}),
    attempts: 1,
    skipLimits: true,
  });
  try {
    const extracted = extractBindingResponseItems(result.body, request, definition, binding, 1);
    responseItem =
      batchMode && !binding.response_attribute
        ? batchResponseItem(extracted[0]!, definition.attributes, attributeValues, 0)
        : extracted[0]!;
  } catch (error) {
    throw responseShapeError(definition, request, result, error);
  }
  return {
    skipped: false,
    payload: request,
    response: result.body as JsonValue,
    data: writeBackData(data, responseItem, definition.attributes, attributeValues),
    statusCode: result.statusCode,
    durationMs: result.durationMs,
  };
}

export async function testTransformPayload(
  definition: PayloadTransformRow,
  mode: TransformMode,
  payload: unknown,
  ctx: TransformTestContext,
): Promise<TransformTestResult> {
  validateTransformRequestShape(
    definition.payload_format ?? "object",
    mode,
    payload,
    definition.attributes,
    definition.attribute_types ?? {},
    definition.name,
  );
  const resolvedHeaders = resolveTransformHeaders(definition, ctx.lookup);
  const signal = ctx.signal ?? new AbortController().signal;
  const request = payload as JsonObject | JsonObject[];
  const result = await callTransform(definition, request, resolvedHeaders, {
    signal,
    ...(ctx.fetchImpl ? { fetchImpl: ctx.fetchImpl } : {}),
    attempts: 1,
    skipLimits: true,
  });
  try {
    validateTransformResponseShape(result.body, request, definition.name);
  } catch (error) {
    throw responseShapeError(definition, request, result, error);
  }
  return {
    statusCode: result.statusCode,
    response: JSON.parse(JSON.stringify(result.body)) as JsonValue,
    durationMs: result.durationMs,
  };
}
