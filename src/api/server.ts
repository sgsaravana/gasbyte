import { randomBytes, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { join } from "node:path";
import Fastify, {
  type FastifyBaseLogger,
  type FastifyInstance,
  type FastifyReply,
  type FastifyRequest,
} from "fastify";
import fastifyStatic from "@fastify/static";
import { z, ZodError } from "zod";
import type { Db } from "../db/client.ts";
import {
  createDestination,
  createSource,
  deleteConnection,
  deleteDestination,
  deleteSecret,
  getSecret,
  updateSecret,
  deleteSource,
  getConnectionBundle,
  type ConnectionBundle,
  type SourceRow,
  type StreamConfigRow,
  getDestination,
  getSource,
  listConnections,
  listDestinations,
  listLogs,
  listSecrets,
  listSources,
  loadSecrets,
  setDestinationCheck,
  setSourceCheck,
  updateDestination,
  updateSource,
  createApiToken,
  deleteApiToken,
  listApiTokens,
  listAudit,
  listAuditFilterOptions,
  updateConnectionSettings,
  updateStreamConfigRow,
  deleteState,
  setNextRunAt,
  putSecret,
} from "../db/repo.ts";
import {
  createTrigger,
  deleteTrigger,
  emitEventSafe,
  getTrigger,
  listConnectionBindings,
  listDeliveries,
  listTriggerSummaries,
  listTriggerUsage,
  listTriggers,
  replayDelivery,
  replaceConnectionBindings,
  updateTrigger,
  type DeliveryContext,
  type TriggerRow,
} from "../db/event-repo.ts";
import {
  acceptInboundRequest,
  createInboundTrigger,
  deleteInboundTrigger,
  findInboundByName,
  getInboundTrigger,
  listInboundTriggers,
  updateInboundTrigger,
  verifyInboundToken,
} from "../db/inbound-repo.ts";
import { eventTypes } from "../core/events.ts";
import { deliverEvent } from "../runtime/event-delivery.ts";
import {
  enqueueJob,
  getJob,
  jobStats,
  listAttempts,
  listJobs as listJobRows,
  requestCancel,
  type JobAttempt,
  type JobWithConnection,
} from "../db/queue.ts";
import { VERSION } from "../core/version.ts";
import {
  createQualityCheck,
  deleteQualityCheck,
  getQualityCheck,
  listQualityChecks,
  listQualityResults,
  updateQualityCheck,
} from "../db/quality-repo.ts";
import {
  createTransformModel,
  deleteTransformModel,
  getTransformModel,
  listTransformModels,
  listTransformRuns,
  updateTransformModel,
} from "../db/transform-repo.ts";
import {
  clearStreamTransformation,
  createPayloadTransform,
  deletePayloadTransform,
  getPayloadTransform,
  getStreamTransformation,
  listConnectionStreamTransformations,
  listPayloadTransforms,
  listTransformUsage,
  setStreamTransformation,
  streamTransformationView,
  updatePayloadTransform,
  type StreamTransformationRow,
} from "../db/payload-transform-repo.ts";
import { listPayloadTransformExecutions } from "../db/payload-transform-execution-repo.ts";
import {
  DEFAULT_IDEMPOTENCY_HEADER,
  DEFAULT_TRANSFORM_BATCH_SIZE,
  DEFAULT_TRANSFORM_CONCURRENCY,
  DEFAULT_TRANSFORM_MAX_BYTES,
  MAX_TRANSFORM_BATCH_SIZE,
  MAX_TRANSFORM_BODY_BYTES,
  TRANSFORM_ATTRIBUTE_TYPES,
  TRANSFORM_KINDS,
  TRANSFORM_MODES,
  TRANSFORM_PAYLOAD_FORMATS,
  destinationColumnNames,
  validateIdempotencyHeader,
  validateTransformAttributes,
  validateTransformBinding,
  validateTransformHeaders,
  type TransformAttributeType,
  type TransformAttributeValue,
  type TransformKind,
  type TransformMode,
} from "../core/payload-transforms.ts";
import { serializeTransformDiagnostics, testTransformPayload } from "../runtime/payload-transforms.ts";
import { previewStreamTransformation } from "../runtime/payload-transform-preview.ts";
import { validateInlineTransformScript } from "../runtime/inline-transform-sandbox.ts";
import { runQualityChecks } from "../runtime/quality.ts";
import { assertSingleSqlStatement, runTransforms } from "../runtime/transforms.ts";
import { buildLineageGraph } from "../runtime/lineage.ts";
import {
  collectSecretValues,
  containsSecretRef,
  redact,
  resolveSecretRefs,
  type SecretBox,
  type SecretLookup,
} from "../core/crypto.ts";
import { redactSensitiveValue } from "./redaction.ts";
import { classifyError, ConnectorError, publicError } from "../core/errors.ts";
import { assertRequiredConfig } from "../core/config.ts";
import type {
  ConfiguredStream,
  ConnectorSpec,
  JsonObject,
  JsonSchema,
  JsonValue,
  SourceConnector,
  StreamSchema,
} from "../core/types.ts";
import { findConnectorSpec, getDestinationConnector, listAllConnectorSpecs, resolveSourceConnector } from "../connectors/registry.ts";
import { deleteCustomConnector, getConnectorDef, upsertCustomConnector } from "../connectors/custom.ts";
import { resolveConnectionConfigs } from "../runtime/engine.ts";
import { streamFromRow } from "../runtime/engine.ts";
import { certifySource } from "../cdk/certify.ts";
import { metrics } from "../runtime/metrics.ts";
import {
  addStreamsToConnection,
  checkConnection,
  createConnectionFromSelection,
  discoverSource,
  refreshCatalog,
  removeStreamFromConnection,
} from "../runtime/connections.ts";
import { applyPendingSchema } from "../runtime/schema.ts";
import {
  authenticateRequest,
  can,
  hashToken,
  requiredRole,
  tokenAuthConfig,
  type AuthConfig,
} from "./auth.ts";
import {
  beginRequestAudit,
  isAuditExempt,
  isMutationMethod,
  recordFallbackAudit,
  recordRequestAction,
  type RequestAuditUpdate,
} from "./audit.ts";
import { flushAuditUpdates, queueAuditFinish } from "./audit-buffer.ts";
import { NotificationHub } from "../runtime/notification-hub.ts";
import { NOTIFY_CHANNELS } from "../db/notify.ts";
import { HttpError, InlineWorkGate, type InlineWorkGateOptions } from "./inline-work.ts";
import { nextRunAt, parseSchedule } from "../core/schedule.ts";
import { normalizeColumnRenames, normalizeSchema, validateConfiguredStream } from "../core/catalog.ts";
import { openApiDocument } from "./openapi.ts";

export interface ServerOptions {
  db: Db;
  secretBox: SecretBox;
  workspaceId: string;
  apiToken?: string;
  auth?: AuthConfig;
  isDraining?: () => boolean;
  webRoot?: string;
  logger?: boolean;
  inlineWork?: InlineWorkGateOptions;
}

const sourceBody = z.object({
  name: z.string().min(1).max(120),
  connector: z.string().min(1),
  config: z.record(z.string(), z.unknown()),
  check: z.boolean().optional(),
});

const destinationBody = sourceBody;

type EndpointKind = "source" | "destination";

async function requireEndpointSpec(
  options: ServerOptions,
  connector: string,
  kind: EndpointKind,
): Promise<ConnectorSpec> {
  const spec = await findConnectorSpec(options.db, connector);
  if (!spec) throw new ConnectorError("config", `unknown connector "${connector}"`);
  if (spec.actorType !== kind) {
    throw new ConnectorError("config", `"${connector}" is not a ${kind} connector`);
  }
  return spec;
}

async function resolveEndpointConfig(options: ServerOptions, config: JsonObject): Promise<JsonObject> {
  const secrets = await loadSecrets(options.db, options.workspaceId);
  const decrypted = new Map<string, string>();
  for (const [name, encrypted] of secrets) decrypted.set(name, options.secretBox.decrypt(encrypted));
  return resolveSecretRefs(config, (name) => decrypted.get(name) ?? null) as JsonObject;
}

async function endpointCheck(
  options: ServerOptions,
  connector: string,
  kind: EndpointKind,
  config: JsonObject,
  logger?: FastifyBaseLogger,
  context: Record<string, unknown> = {},
): Promise<{ ok: boolean; message: string }> {
  let secretValues: string[] = [];
  let checking = false;
  const logFailure = (message: string, errorClass: string): void => {
    logger?.warn(
      { connector, kind, ...context, errorClass, message: redact(message, secretValues) },
      "connection check failed",
    );
  };
  try {
    const spec = await requireEndpointSpec(options, connector, kind);
    assertRequiredConfig(spec, config);
    const resolved = await resolveEndpointConfig(options, config);
    secretValues = collectSecretValues(resolved);
    checking = true;
    const result =
      kind === "source"
        ? await (await resolveSourceConnector(options.db, connector)).check(resolved)
        : await getDestinationConnector(connector).check(resolved);
    const message = redact(result.message, secretValues);
    if (result.status !== "SUCCEEDED") logFailure(message, "check");
    return { ok: result.status === "SUCCEEDED", message };
  } catch (error) {
    const message = redact(publicError(error), secretValues);
    logFailure(message, classifyError(error).errorClass);
    if (!checking) throw error;
    return { ok: false, message };
  }
}

const jsonValueSchema = z.custom<JsonValue>(
  (value) => value !== undefined,
  "must be a JSON value",
);

const transformAttributeValueBody = z.union([
  z.object({
    source: z.literal("row"),
  }),
  z.object({
    source: z.literal("batch"),
  }),
  z.object({
    source: z.literal("column"),
    column: z.string().min(1).max(128),
  }),
  z.object({
    source: z.literal("static"),
    value: jsonValueSchema,
  }),
]);

const streamTransformationBody = z.object({
  transformId: z.string().uuid(),
  mode: z.enum(TRANSFORM_MODES),
  payloadFormat: z.enum(["object", "array"]).nullable().optional(),
  responseFormat: z.enum(["same", "object", "array"]).optional(),
  responseAttribute: z.string().min(1).max(128).nullable().optional(),
  attributeValues: z
    .record(z.string().min(1).max(128), transformAttributeValueBody)
    .default({}),
  batchSize: z.number().int().min(1).max(MAX_TRANSFORM_BATCH_SIZE).optional(),
  maxBytes: z.number().int().min(256).max(MAX_TRANSFORM_BODY_BYTES).optional(),
  concurrency: z.number().int().min(1).max(64).optional(),
});

const transformationPreviewBody = z.object({
  read: z.enum(["full_refresh", "incremental", "cdc"]).optional(),
  write: z.enum(["append", "overwrite", "append_deduped", "overwrite_deduped"]).optional(),
  cursor: z.string().nullable().optional(),
  primaryKeys: z.array(z.string()).optional(),
  selectedFields: z.array(z.string()).nullable().optional(),
  columnRenames: z.record(z.string(), z.string().min(1).max(128)).optional(),
  hashedFields: z.array(z.string()).optional(),
  transformation: streamTransformationBody,
});

const streamSelectionBody = z.object({
  namespace: z.string().optional(),
  stream: z.string().min(1),
  read: z.enum(["full_refresh", "incremental", "cdc"]).optional(),
  write: z.enum(["append", "overwrite", "append_deduped", "overwrite_deduped"]).optional(),
  cursor: z.string().nullable().optional(),
  primaryKeys: z.array(z.string()).nullable().optional(),
  selectedFields: z.array(z.string()).nullable().optional(),
  columnRenames: z.record(z.string(), z.string().min(1).max(128)).optional(),
  hashedFields: z.array(z.string()).optional(),
  deleteMode: z.enum(["soft", "hard", "ignore"]).optional(),
  selected: z.boolean().optional(),
  transformation: streamTransformationBody.nullable().optional(),
});

const connectionBody = z.object({
  name: z.string().min(1).max(120),
  source: z.string().min(1),
  destination: z.string().min(1),
  streams: z.array(streamSelectionBody).min(1),
  schedule: z.unknown().optional(),
  schemaPolicy: z.enum(["propagate_fields", "propagate_all", "manual", "pause"]).optional(),
  autoBackfill: z.boolean().optional(),
});

const addStreamsBody = z.object({ streams: z.array(streamSelectionBody).min(1) });

const qualityKindSchema = z.enum(["row_count", "freshness", "null_fraction", "duplicate_count"]);
const qualityBody = z.object({
  name: z.string().min(1).max(120),
  namespace: z.string().optional(),
  stream: z.string().min(1),
  kind: qualityKindSchema,
  column: z.string().min(1).nullable().optional(),
  config: z.record(z.string(), z.unknown()).optional(),
});

type QualityBody = z.infer<typeof qualityBody>;

function normalizeQuality(
  body: QualityBody,
  stream: { schema: { properties?: Record<string, unknown> } },
): { columnName: string | null; config: JsonObject } {
  const properties = stream.schema.properties ?? {};
  const ensureColumn = (column: string): void => {
    if (!(column in properties)) {
      throw new ConnectorError("config", `column "${column}" does not exist on the stream schema`);
    }
  };
  const raw = body.config ?? {};
  let columnName = body.column ?? null;

  if (body.kind === "row_count") {
    const parsed = z
      .object({ min: z.number().nonnegative().optional(), max: z.number().nonnegative().optional() })
      .refine((value) => value.min !== undefined || value.max !== undefined, "provide min or max")
      .refine((value) => value.min === undefined || value.max === undefined || value.min <= value.max, "min must be <= max")
      .parse(raw);
    return { columnName: null, config: parsed };
  }

  if (body.kind === "freshness") {
    if (!columnName) throw new ConnectorError("config", "freshness checks require a column");
    ensureColumn(columnName);
    const parsed = z.object({ max_age_seconds: z.number().positive() }).parse(raw);
    return { columnName, config: parsed };
  }

  if (body.kind === "null_fraction") {
    if (!columnName) throw new ConnectorError("config", "null_fraction checks require a column");
    ensureColumn(columnName);
    const parsed = z.object({ max_fraction: z.number().min(0).max(1).default(0) }).parse(raw);
    return { columnName, config: parsed };
  }

  const columns = Array.isArray(raw.columns)
    ? raw.columns.filter((value): value is string => typeof value === "string" && value.length > 0)
    : columnName
      ? [columnName]
      : [];
  if (columns.length === 0) throw new ConnectorError("config", "duplicate_count checks require at least one column");
  for (const column of columns) ensureColumn(column);
  const parsed = z
    .object({ max_duplicates: z.number().int().nonnegative().default(0) })
    .parse({ ...raw, columns });
  return { columnName: columns[0] ?? null, config: { ...parsed, columns } };
}

function safeError(error: unknown): {
  status: number;
  body: { error: string; class?: string };
  retryAfterSeconds?: number;
} {
  if (error instanceof HttpError) {
    return {
      status: error.statusCode,
      body: { error: error.message, class: "transient" },
      retryAfterSeconds: error.retryAfterSeconds,
    };
  }
  if (error instanceof ZodError) {
    return {
      status: 400,
      body: { error: error.issues.map((issue) => `${issue.path.join(".")}: ${issue.message}`).join("; "), class: "config" },
    };
  }
  if (error instanceof ConnectorError) {
    return { status: error.errorClass === "config" || error.errorClass === "schema" ? 400 : 500, body: { error: publicError(error), class: error.errorClass } };
  }
  const code = typeof error === "object" && error !== null && "code" in error ? error.code : undefined;
  if (code === "23505") return { status: 409, body: { error: "a resource with that name already exists" } };
  if (code === "23503") return { status: 409, body: { error: "resource is still referenced" } };
  return { status: 500, body: { error: publicError(error) } };
}

const triggerBody = z.object({
  name: z.string().min(1).max(120),
  description: z.string().max(1000).nullable().optional(),
  kind: z.enum(["http", "chat", "incident", "object_storage"]).default("http"),
  url: z.string().min(1).max(2000),
  config: z.record(z.string(), z.unknown()).default({}),
  payload_format: z.enum(["cloudevents", "legacy_alert"]).default("cloudevents"),
  secret_name: z.string().min(1).max(120).nullable().optional(),
  timeout_ms: z.number().int().min(1000).max(30_000).default(10_000),
  max_attempts: z.number().int().min(1).max(10).default(8),
  allow_private_network: z.boolean().default(false),
  enabled: z.boolean().default(true),
});

const triggerPatchBody = z.object({
  name: z.string().min(1).max(120).optional(),
  description: z.string().max(1000).nullable().optional(),
  kind: z.enum(["http", "chat", "incident", "object_storage"]).optional(),
  url: z.string().min(1).max(2000).optional(),
  config: z.record(z.string(), z.unknown()).optional(),
  payload_format: z.enum(["cloudevents", "legacy_alert"]).optional(),
  secret_name: z.string().min(1).max(120).nullable().optional(),
  timeout_ms: z.number().int().min(1000).max(30_000).optional(),
  max_attempts: z.number().int().min(1).max(10).optional(),
  allow_private_network: z.boolean().optional(),
  enabled: z.boolean().optional(),
});

const triggerBindingsBody = z.object({
  bindings: z
    .array(
      z.object({
        trigger_id: z.string().uuid(),
        events: z.array(z.string().min(1).max(120)).min(1).max(50),
        filters: z.record(z.string(), z.unknown()).optional(),
        payload: z.record(z.string(), z.unknown()).optional(),
        enabled: z.boolean().optional(),
      }),
    )
    .max(100),
});

const deliveryStatusSchema = z.enum(["pending", "delivering", "delivered", "failed", "dead"]);

const transformAttributeTypeBody = z.enum(TRANSFORM_ATTRIBUTE_TYPES);

const payloadTransformBody = z.object({
  name: z.string().min(1).max(120),
  description: z.string().max(1000).nullable().optional(),
  kind: z.enum(TRANSFORM_KINDS).default("http"),
  url: z.string().max(2000).optional(),
  headers: z.record(z.string().min(1).max(128), z.string().max(4000)).default({}),
  script_source: z.string().max(100_000).nullable().optional(),
  attributes: z.array(z.string().min(1).max(128)).min(1).max(100),
  attribute_types: z.record(z.string().min(1).max(128), transformAttributeTypeBody).default({}),
  payload_format: z.enum(TRANSFORM_PAYLOAD_FORMATS).default("object"),
  timeout_ms: z.number().int().min(1000).max(30_000).default(10_000),
  max_attempts: z.number().int().min(1).max(10).default(3),
  max_concurrency: z.number().int().min(1).max(32).default(4),
  rate_limit_per_minute: z.number().int().min(1).max(10_000).nullable().optional(),
  idempotency_header: z.string().max(64).default(DEFAULT_IDEMPOTENCY_HEADER),
  allow_private_network: z.boolean().default(false),
  enabled: z.boolean().default(true),
});

const payloadTransformPatchBody = z.object({
  name: z.string().min(1).max(120).optional(),
  description: z.string().max(1000).nullable().optional(),
  kind: z.enum(TRANSFORM_KINDS).optional(),
  url: z.string().max(2000).optional(),
  headers: z.record(z.string().min(1).max(128), z.string().max(4000)).optional(),
  script_source: z.string().max(100_000).nullable().optional(),
  attributes: z.array(z.string().min(1).max(128)).min(1).max(100).optional(),
  attribute_types: z.record(z.string().min(1).max(128), transformAttributeTypeBody).optional(),
  payload_format: z.enum(TRANSFORM_PAYLOAD_FORMATS).optional(),
  timeout_ms: z.number().int().min(1000).max(30_000).optional(),
  max_attempts: z.number().int().min(1).max(10).optional(),
  max_concurrency: z.number().int().min(1).max(32).optional(),
  rate_limit_per_minute: z.number().int().min(1).max(10_000).nullable().optional(),
  idempotency_header: z.string().max(64).optional(),
  allow_private_network: z.boolean().optional(),
  enabled: z.boolean().optional(),
});

const transformTestBody = z.object({
  mode: z.enum(TRANSFORM_MODES).default("row"),
  payload: z.unknown(),
});

const inboundCreateSchema = z.object({
  name: z.string().min(1).max(120).regex(/^[A-Za-z0-9][A-Za-z0-9._-]*$/),
  rate_limit_per_minute: z.number().int().min(1).max(10_000).default(60),
});

const inboundUpdateSchema = z
  .object({
    enabled: z.boolean().optional(),
    rate_limit_per_minute: z.number().int().min(1).max(10_000).optional(),
  })
  .refine((value) => value.enabled !== undefined || value.rate_limit_per_minute !== undefined, {
    message: "nothing to update",
  });

function objectConfig(value: unknown, label: string): Record<string, unknown> {
  if (value === undefined) return {};
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    throw new ConnectorError("config", `${label} must be an object`);
  }
  return value as Record<string, unknown>;
}

async function requireTriggerSecret(db: Db, workspaceId: string, name: string): Promise<void> {
  if (!(await getSecret(db, workspaceId, name))) {
    throw new ConnectorError("config", `missing secret "${name}"`);
  }
}

async function validateTriggerInput(
  db: Db,
  workspaceId: string,
  input: {
    kind: string;
    url: string;
    config: Record<string, unknown> | undefined;
    secret_name?: string | null;
  },
): Promise<void> {
  const config = objectConfig(input.config, "config");
  if (input.kind === "object_storage") {
    let url: URL;
    try {
      url = new URL(input.url);
    } catch {
      throw new ConnectorError("config", "object storage url must be s3://bucket/prefix or gcs://bucket/prefix");
    }
    if (url.protocol !== "s3:" && url.protocol !== "gcs:") {
      throw new ConnectorError("config", "object storage url must be s3://bucket/prefix or gcs://bucket/prefix");
    }
    if (!url.hostname) throw new ConnectorError("config", "object storage url must include a bucket");
    if (config.compression !== undefined && config.compression !== "none" && config.compression !== "gzip") {
      throw new ConnectorError("config", "config.compression must be none or gzip");
    }
    for (const value of Object.values(config)) {
      if (typeof value === "string" && value.startsWith("secret://")) {
        await requireTriggerSecret(db, workspaceId, value.slice("secret://".length));
      }
    }
    if (
      typeof config.credentials_json === "string" &&
      !config.credentials_json.startsWith("secret://")
    ) {
      try {
        JSON.parse(config.credentials_json);
      } catch {
        throw new ConnectorError("config", "config.credentials_json must be valid JSON");
      }
    }
  } else {
    const secretUrl = /^secret:\/\/([A-Za-z0-9._-]+)$/.exec(input.url);
    if (secretUrl) {
      await requireTriggerSecret(db, workspaceId, secretUrl[1]!);
    } else {
      let url: URL;
      try {
        url = new URL(input.url);
      } catch {
        throw new ConnectorError("config", "trigger url must be http(s) or secret://key");
      }
      if (url.protocol !== "http:" && url.protocol !== "https:") {
        throw new ConnectorError("config", "trigger url must be http(s) or secret://key");
      }
    }
  }

  if (input.secret_name) await requireTriggerSecret(db, workspaceId, input.secret_name);

  const token = objectConfig(config.token, "config.token");
  if (token.secret !== undefined) {
    if (typeof token.secret !== "string" || token.secret.length === 0) {
      throw new ConnectorError("config", "config.token.secret must be a secret name");
    }
    await requireTriggerSecret(db, workspaceId, token.secret);
  }
  if (token.header !== undefined && typeof token.header !== "string") {
    throw new ConnectorError("config", "config.token.header must be a string");
  }
  if (token.prefix !== undefined && typeof token.prefix !== "string") {
    throw new ConnectorError("config", "config.token.prefix must be a string");
  }

  for (const key of ["query", "headers"] as const) {
    const values = objectConfig(config[key], `config.${key}`);
    for (const value of Object.values(values)) {
      if (typeof value === "string" && value.startsWith("secret://")) {
        await requireTriggerSecret(db, workspaceId, value.slice("secret://".length));
      }
    }
  }

  const payload = objectConfig(config.payload, "config.payload");
  if (payload.mode !== undefined && payload.mode !== "event" && payload.mode !== "template") {
    throw new ConnectorError("config", "config.payload.mode must be event or template");
  }
  if (payload.mode === "template") {
    if (payload.template === undefined) {
      throw new ConnectorError("config", "config.payload.template is required in template mode");
    }
    objectConfig(payload.template, "config.payload.template");
  }
}

function triggerConfigUsesSecrets(config: unknown): boolean {
  if (!config || typeof config !== "object" || Array.isArray(config)) return false;
  if (containsSecretRef(config as JsonObject)) return true;
  const token = (config as Record<string, unknown>).token;
  return Boolean(
    token &&
      typeof token === "object" &&
      !Array.isArray(token) &&
      typeof (token as Record<string, unknown>).secret === "string" &&
      String((token as Record<string, unknown>).secret).trim() !== "",
  );
}

function transformUsesWorkspaceSecrets(headers: Record<string, string>): boolean {
  return Object.values(headers).some((value) => value.startsWith("secret://"));
}

async function validatePayloadTransformInput(
  db: Db,
  workspaceId: string,
  input: {
    kind: TransformKind;
    url: string;
    headers: Record<string, string>;
    script_source: string | null;
    attributes: string[];
    attribute_types?: Record<string, TransformAttributeType>;
    idempotency_header: string;
  },
): Promise<void> {
  if (input.kind === "inline_ts") {
    validateTransformAttributes(input.attributes, input.attribute_types ?? {});
    await validateInlineTransformScript(input.script_source ?? "");
    return;
  }
  let url: URL;
  try {
    url = new URL(input.url);
  } catch {
    throw new ConnectorError("config", "transformation url must be http(s)");
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    throw new ConnectorError("config", "transformation url must be http(s)");
  }
  validateTransformHeaders(input.headers);
  validateTransformAttributes(input.attributes, input.attribute_types ?? {});
  validateIdempotencyHeader(input.idempotency_header);
  for (const value of Object.values(input.headers)) {
    if (!value.startsWith("secret://")) continue;
    const key = value.slice("secret://".length);
    if (!key) throw new ConnectorError("config", "secret reference must include a secret key");
    await requireTriggerSecret(db, workspaceId, key);
  }
}

async function withStreamTransformations(db: Db, bundle: ConnectionBundle) {
  const rows = await listConnectionStreamTransformations(db, bundle.connection.id);
  const byKey = new Map(
    rows.map((row) => [`${row.namespace}\u0000${row.stream}`, streamTransformationView(row)]),
  );
  return {
    ...bundle,
    streams: bundle.streams.map((row) => {
      const transformation = byKey.get(`${row.namespace}\u0000${row.stream}`);
      return transformation ? { ...row, transformation } : row;
    }),
  };
}

async function validateStreamTransformationBinding(
  db: Db,
  workspaceId: string,
  input: {
    transformId: string;
    mode: TransformMode;
    payloadFormat?: "object" | "array" | null;
    responseFormat?: "same" | "object" | "array";
    responseAttribute?: string | null;
    attributeValues: Record<string, TransformAttributeValue>;
  },
  stream: {
    selectedFields?: string[] | null;
    columnRenames?: Record<string, string> | null;
    schema: { properties?: Record<string, unknown> };
  },
): Promise<void> {
  const definition = await getPayloadTransform(db, workspaceId, input.transformId);
  if (!definition) throw new ConnectorError("config", "transformation not found");
  if (!definition.enabled) {
    throw new ConnectorError("config", `transformation "${definition.name}" is disabled`);
  }
  validateTransformBinding(definition.attributes, {
    mode: input.mode,
    attributeValues: input.attributeValues ?? {},
    destinationColumns: destinationColumnNames(stream),
    payloadFormat: input.payloadFormat ?? definition.payload_format ?? "object",
    attributeTypes: definition.attribute_types ?? {},
    responseFormat: input.responseFormat ?? "same",
    responseAttribute: input.responseAttribute ?? null,
  });
}

type TransformationPreviewDraft = z.infer<typeof transformationPreviewBody>;

function configuredPreviewStream(input: {
  namespace: string;
  stream: string;
  schema: JsonSchema;
  stored?: StreamConfigRow;
  discovered?: Pick<StreamSchema, "jsonSchema" | "isResumable" | "primaryKey">;
  draft: TransformationPreviewDraft;
}): ConfiguredStream {
  const primaryKeys =
    input.draft.primaryKeys ??
    input.stored?.primary_keys ??
    input.discovered?.primaryKey[0] ??
    [];
  const stream: ConfiguredStream = {
    name: input.stream,
    namespace: input.namespace,
    jsonSchema: normalizeSchema(input.schema),
    primaryKey: primaryKeys.length > 0 ? [primaryKeys] : [],
    cursor:
      input.draft.cursor !== undefined
        ? input.draft.cursor
        : (input.stored?.cursor_field ?? null),
    selectedFields:
      input.draft.selectedFields !== undefined
        ? input.draft.selectedFields
        : (input.stored?.selected_fields ?? null),
    columnRenames: normalizeColumnRenames(input.draft.columnRenames ?? input.stored?.column_renames ?? {}),
    isResumable: input.stored?.is_resumable ?? input.discovered?.isResumable ?? false,
    hashedFields: input.draft.hashedFields ?? input.stored?.hashed_fields ?? [],
    deleteMode: input.stored?.delete_mode ?? "soft",
    syncMode: {
      read: input.draft.read ?? input.stored?.read_mode ?? "full_refresh",
      write: input.draft.write ?? input.stored?.write_mode ?? "append",
    },
  };
  validateConfiguredStream(stream);
  return stream;
}

async function resolvePreviewSource(
  options: ServerOptions,
  source: SourceRow,
): Promise<{
  sourceConnector: SourceConnector;
  sourceConfig: JsonObject;
  lookup: SecretLookup;
  secretValues: string[];
}> {
  const secrets = await loadSecrets(options.db, options.workspaceId);
  const decrypted = new Map<string, string>();
  for (const [name, encrypted] of secrets) {
    try {
      decrypted.set(name, options.secretBox.decrypt(encrypted));
    } catch {
      throw new ConnectorError("config", `secret "${name}" cannot be decrypted with the current key`);
    }
  }
  const lookup: SecretLookup = (name) => decrypted.get(name) ?? null;
  const sourceConfig = resolveSecretRefs(source.config as JsonValue, lookup) as JsonObject;
  return {
    sourceConnector: await resolveSourceConnector(options.db, source.connector),
    sourceConfig,
    lookup,
    secretValues: [...collectSecretValues(sourceConfig), ...decrypted.values()],
  };
}

async function runStreamTransformationPreview(
  options: ServerOptions,
  input: {
    role: string | null;
    sourceConnector: SourceConnector;
    sourceConfig: JsonObject;
    lookup: SecretLookup;
    secretValues: string[];
    stream: ConfiguredStream;
    draft: TransformationPreviewDraft;
    signal: AbortSignal;
  },
): Promise<Record<string, unknown>> {
  const draft = input.draft.transformation;
  const definition = await getPayloadTransform(options.db, options.workspaceId, draft.transformId);
  if (!definition) throw new ConnectorError("config", "transformation not found");
  if (!definition.enabled) {
    throw new ConnectorError("config", `transformation "${definition.name}" is disabled`);
  }
  if (
    (definition.kind ?? "http") === "http" &&
    input.role !== "admin" &&
    (definition.allow_private_network || transformUsesWorkspaceSecrets(definition.headers))
  ) {
    throw new HttpError("this transformation requires admin role", 403);
  }
  validateTransformBinding(definition.attributes, {
    mode: draft.mode,
    attributeValues: draft.attributeValues ?? {},
    destinationColumns: destinationColumnNames({
      selectedFields: input.stream.selectedFields,
      columnRenames: input.stream.columnRenames,
      schema: input.stream.jsonSchema,
    }),
    payloadFormat: draft.payloadFormat ?? definition.payload_format ?? "object",
    attributeTypes: definition.attribute_types ?? {},
    responseFormat: draft.responseFormat ?? "same",
    responseAttribute: draft.responseAttribute ?? null,
  });
  const runtime = {
    definition,
    binding: {
      transform_id: definition.id,
      mode: draft.mode,
      payload_format: draft.payloadFormat ?? null,
      response_format: draft.responseFormat ?? "same",
      response_attribute: draft.responseAttribute ?? null,
      attribute_values: draft.attributeValues ?? {},
      batch_size: draft.batchSize ?? DEFAULT_TRANSFORM_BATCH_SIZE,
      max_bytes: draft.maxBytes ?? DEFAULT_TRANSFORM_MAX_BYTES,
      concurrency: draft.concurrency ?? DEFAULT_TRANSFORM_CONCURRENCY,
    },
  };
  const signal = AbortSignal.any([input.signal, AbortSignal.timeout(45_000)]);
  const started = Date.now();
  try {
    const result = await previewStreamTransformation({
      sourceConnector: input.sourceConnector,
      sourceConfig: input.sourceConfig,
      stream: input.stream,
      runtime,
      lookup: input.lookup,
      hashedFields: input.stream.hashedFields ?? [],
      piiSalt: process.env.GASBYTE_PII_SALT ?? options.workspaceId,
      signal,
    });
    return {
      ok: true,
      skipped: result.skipped,
      source_record: result.sourceRecord,
      request_payload: result.requestPayload,
      response: result.response,
      destination_record: result.destinationRecord,
      status_code: result.statusCode,
      duration_ms: Date.now() - started,
    };
  } catch (error) {
    const diagnostics = serializeTransformDiagnostics(error, input.secretValues);
    return {
      ok: false,
      error: redact(publicError(error), input.secretValues),
      status_code: diagnostics?.status_code ?? null,
      duration_ms: Date.now() - started,
      ...(diagnostics ? { diagnostics } : {}),
    };
  }
}

function triggerUsesWorkspaceSecrets(trigger: { url: string; config: unknown; secret_name: string | null }): boolean {
  return (
    trigger.url.startsWith("secret://") ||
    Boolean(trigger.secret_name) ||
    triggerConfigUsesSecrets(trigger.config)
  );
}

function testDeliveryContext(workspaceId: string, trigger: TriggerRow): DeliveryContext {
  const now = new Date();
  return {
    id: randomUUID(),
    workspace_id: workspaceId,
    trigger_id: trigger.id,
    event_id: randomUUID(),
    status: "delivering",
    attempts: 1,
    next_attempt_at: now,
    locked_until: null,
    last_status_code: null,
    last_error: null,
    duration_ms: null,
    created_at: now,
    finished_at: null,
    trigger_name: trigger.name,
    trigger_kind: trigger.kind,
    trigger_url: trigger.url,
    trigger_config: trigger.config,
    trigger_secret_name: trigger.secret_name,
    trigger_payload_format: trigger.payload_format,
    trigger_timeout_ms: trigger.timeout_ms,
    trigger_max_attempts: trigger.max_attempts,
    trigger_allow_private_network: trigger.allow_private_network,
    binding_payload: null,
    event_type: "sync.failed",
    event_data: {
      connection: { id: "test-connection", name: "Test connection" },
      job: { id: "test-job" },
      error: { class: "test", message: "Test delivery from Gasbyte" },
    },
    event_occurred_at: now,
    event_connection_id: null,
    event_connection_name: "Test connection",
    event_job_id: null,
    event_workspace_id: workspaceId,
  };
}

export async function buildServer(options: ServerOptions): Promise<FastifyInstance> {
  const app = Fastify({
    logger: options.logger === false ? false : { level: "warn" },
    bodyLimit: 2 * 1024 * 1024,
    disableRequestLogging: true,
  });

  const authConfig = options.auth ?? tokenAuthConfig();
  const inlineWork = new InlineWorkGate(options.inlineWork);
  const recordAction = (request: FastifyRequest, input: RequestAuditUpdate) =>
    recordRequestAction(options.db, request, authConfig.mode, input);
  let notificationHub: NotificationHub | null = null;
  const activeStreamClosers = new Set<() => void>();

  app.decorateRequest("auth", null);
  app.addHook("onRequest", async (request: FastifyRequest, reply: FastifyReply) => {
    if (!request.url.startsWith("/api/")) return;
    const startedAt = performance.now();
    const path = request.url.split("?")[0] ?? "/api";
    if (path === "/api/health" || path === "/api/ready" || path === "/api/auth/config") return;
    if (path.startsWith("/api/inbound/")) return;

    const header = request.headers.authorization;
    const bearerToken = header?.startsWith("Bearer ") ? header.slice(7) : undefined;
    const { auth, error } = await authenticateRequest(options.db, options.apiToken, authConfig, {
      bearerToken,
      remoteAddress: request.socket.remoteAddress,
      identityHeader: authConfig.mode === "proxy" ? request.headers[authConfig.header.toLowerCase()] : undefined,
    });
    if (!auth) {
      try {
        request.auditId = await recordFallbackAudit(
          options.db,
          request,
          authConfig.mode,
          options.workspaceId,
          401,
          Math.round(performance.now() - startedAt),
        );
      } catch (auditError) {
        request.log.error({ err: auditError }, "audit write failed for rejected request");
      }
      await reply.code(401).send({ error: error ?? "invalid or missing credentials" });
      return reply;
    }
    request.auth = auth;
    // Prefer the matched route: percent-encoded URLs still route but would miss the path policy.
    const required = requiredRole(request.method, request.routeOptions.url ?? request.url);
    if (!can(auth.role, required)) {
      try {
        request.auditId = await recordFallbackAudit(
          options.db,
          request,
          authConfig.mode,
          options.workspaceId,
          403,
          Math.round(performance.now() - startedAt),
        );
      } catch (auditError) {
        request.log.error({ err: auditError }, "audit write failed for rejected request");
      }
      await reply.code(403).send({ error: `requires ${required} role` });
      return reply;
    }
  });

  app.addHook("preHandler", async (request, reply) => {
    if (!request.url.startsWith("/api/")) return;
    const path = request.routeOptions.url || request.url.split("?")[0] || "/api";
    if (isAuditExempt(path)) return;
    try {
      request.auditId = await beginRequestAudit(options.db, request, authConfig.mode, options.workspaceId);
    } catch (error) {
      request.log.error({ err: error }, "audit write failed");
      if (isMutationMethod(request.method)) {
        await reply.code(503).send({ error: "audit log unavailable" });
        return reply;
      }
    }
  });

  app.addHook("onSend", async (request, reply, payload) => {
    if (!request.url.startsWith("/api/")) return payload;
    const path = request.routeOptions.url || request.url.split("?")[0] || "/api";
    if (isAuditExempt(path)) return payload;
    if (request.auditFinalized) return payload;
    const status = reply.statusCode;
    const durationMs = Math.round(reply.elapsedTime);
    if (request.auditId) {
      queueAuditFinish(options.db, request.auditId, status, durationMs);
      return payload;
    }
    try {
      await recordFallbackAudit(options.db, request, authConfig.mode, options.workspaceId, status, durationMs);
    } catch (error) {
      request.log.error({ err: error }, "audit fallback write failed");
    }
    return payload;
  });

  app.addHook("onClose", async () => {
    for (const close of [...activeStreamClosers]) close();
    activeStreamClosers.clear();
    if (notificationHub) {
      await notificationHub.close();
      notificationHub = null;
    }
    await flushAuditUpdates(options.db);
  });

  app.setErrorHandler(async (error, _request, reply) => {
    const { status, body, retryAfterSeconds } = safeError(error);
    if (retryAfterSeconds !== undefined) reply.header("retry-after", String(retryAfterSeconds));
    await reply.code(status).send(body);
  });

  app.get("/api/health", async () => ({ status: "ok", version: VERSION }));

  app.get("/api/ready", async (_request, reply) => {
    if (options.isDraining?.()) {
      return reply.code(503).send({ status: "draining" });
    }
    try {
      await options.db.query("select 1");
      return { status: "ready" };
    } catch {
      return reply.code(503).send({ status: "unavailable" });
    }
  });

  app.get("/api/auth/config", async () => ({
    mode: authConfig.mode,
    token_required: authConfig.mode === "token" && Boolean(options.apiToken),
    token_accepted: authConfig.mode === "token" || (authConfig.mode === "proxy" && authConfig.allowToken),
    identity_header: authConfig.mode === "proxy" ? authConfig.header : null,
    sign_out_url: authConfig.signOutUrl,
  }));

  app.get("/api/auth/me", async (request) => ({
    actor: request.auth?.actor ?? "anonymous",
    role: request.auth?.role ?? null,
    mode: authConfig.mode,
  }));

  app.get("/api/metrics", async (_request, reply) => {
    const [jobRows, attemptRow, scheduleRow, connectionRows, cdcRows, deliveryRows] = await Promise.all([
      options.db.query<{ status: string; n: number }>("select status, count(*)::int as n from jobs group by status"),
      options.db.query<{ records: string; bytes: string; seconds: string }>(
        `select coalesce(sum(records), 0)::text as records,
                coalesce(sum(bytes), 0)::text as bytes,
                coalesce(sum(extract(epoch from (finished_at - started_at))), 0)::text as seconds
         from attempts where finished_at is not null`,
      ),
      options.db.query<{ scheduled: number; missed: number }>(
        `select (select count(*)::int from jobs where trigger = 'schedule') as scheduled,
                (select count(*)::int from audit_log where action = 'schedule.missed') as missed`,
      ),
      options.db.query<{ status: string; n: number }>(
        "select status, count(*)::int as n from connections group by status",
      ),
      options.db.query<{ namespace: string; stream: string; lag_seconds: number | null }>(
        `select s.namespace, s.stream, s.lag_seconds
         from cdc_status s join connections c on c.id = s.connection_id
         where c.workspace_id = $1`,
        [options.workspaceId],
      ),
      options.db.query<{ status: string; n: number }>(
        `select status, count(*)::int as n from event_deliveries
         where workspace_id = $1 group by status`,
        [options.workspaceId],
      ),
    ]);

    let pending = 0;
    let active = 0;
    for (const row of jobRows.rows) {
      metrics.gauge("gasbyte_jobs", "Jobs by current status").set({ status: row.status }, row.n);
      if (row.status === "pending") pending = row.n;
      if (row.status === "claimed" || row.status === "running") active += row.n;
    }
    metrics.gauge("gasbyte_queue_depth", "Pending jobs").set({}, pending);
    metrics.gauge("gasbyte_active_jobs", "Claimed or running jobs").set({}, active);
    metrics
      .gauge("gasbyte_records_total", "Records written across attempts")
      .set({}, Number(attemptRow.rows[0]?.records ?? 0));
    metrics
      .gauge("gasbyte_bytes_total", "Bytes written across attempts")
      .set({}, Number(attemptRow.rows[0]?.bytes ?? 0));
    metrics
      .gauge("gasbyte_job_duration_seconds_total", "Attempt duration sum in seconds")
      .set({}, Number(attemptRow.rows[0]?.seconds ?? 0));
    metrics
      .gauge("gasbyte_scheduled_jobs_total", "Jobs enqueued by the scheduler")
      .set({}, scheduleRow.rows[0]?.scheduled ?? 0);
    metrics
      .gauge("gasbyte_missed_schedules_total", "Scheduled runs skipped as stale")
      .set({}, scheduleRow.rows[0]?.missed ?? 0);
    for (const row of connectionRows.rows) {
      metrics.gauge("gasbyte_connections", "Connections by status").set({ status: row.status }, row.n);
    }
    for (const row of cdcRows.rows) {
      metrics
        .gauge("gasbyte_cdc_lag_seconds", "Seconds between commit and sync for CDC streams")
        .set({ stream: `${row.namespace}.${row.stream}` }, Number(row.lag_seconds ?? 0));
    }
    let deliveryBacklog = 0;
    let deliveryDead = 0;
    for (const row of deliveryRows.rows) {
      metrics.gauge("gasbyte_event_deliveries", "Event deliveries by status").set({ status: row.status }, row.n);
      if (row.status === "pending" || row.status === "failed" || row.status === "delivering") {
        deliveryBacklog += row.n;
      }
      if (row.status === "dead") deliveryDead += row.n;
    }
    metrics.gauge("gasbyte_event_delivery_backlog", "Unfinished event deliveries").set({}, deliveryBacklog);
    metrics.gauge("gasbyte_event_delivery_dead", "Dead event deliveries").set({}, deliveryDead);
    reply.header("content-type", "text/plain; version=0.0.4; charset=utf-8");
    return reply.send(metrics.render());
  });

  app.get("/api/connectors", async () => ({
    connectors: await listAllConnectorSpecs(options.db),
  }));

  app.get("/api/connectors/:name", async (request) => {
    const { name } = z.object({ name: z.string() }).parse(request.params);
    const spec = await findConnectorSpec(options.db, name);
    if (!spec) throw new ConnectorError("config", `connector "${name}" not found`);
    const definition = await getConnectorDef(options.db, name);
    const manifest = definition?.builtin ? null : (definition?.manifest ?? null);
    return {
      spec,
      manifest: manifest && request.auth?.role === "viewer" ? redactSensitiveValue(manifest) : manifest,
      builtin: definition?.builtin ?? true,
    };
  });

  app.post("/api/connectors", async (request, reply) => {
    const body = z
      .object({
        manifest: z.union([z.string(), z.record(z.string(), z.unknown())]),
        force: z.boolean().default(false),
      })
      .parse(request.body);
    let manifest: unknown = body.manifest;
    if (typeof manifest === "string") {
      try {
        manifest = Bun.YAML.parse(manifest);
      } catch (error) {
        throw new ConnectorError(
          "config",
          `invalid YAML manifest: ${error instanceof Error ? error.message : String(error)}`,
        );
      }
    }
    const result = await upsertCustomConnector(options.db, { manifest, force: body.force });
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: result.created ? "connector.create" : "connector.update",
      objectType: "connector",
      objectId: result.spec.name,
      detail: { version: result.spec.version, breaking: result.breaking },
    });
    await reply.code(result.created ? 201 : 200).send({
      connector: result.spec,
      breaking: result.breaking,
    });
  });

  app.delete("/api/connectors/:name", async (request, reply) => {
    const { name } = z.object({ name: z.string() }).parse(request.params);
    const definition = await getConnectorDef(options.db, name);
    if (!definition) {
      await reply.code(404).send({ error: "connector not found" });
      return;
    }
    if (definition.builtin) throw new ConnectorError("config", "built-in connectors cannot be deleted");
    await deleteCustomConnector(options.db, name);
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "connector.delete",
      objectType: "connector",
      objectId: name,
    });
    await reply.code(204).send();
  });

  app.post("/api/connectors/:name/test", async (request, reply) => {
    const { name } = z.object({ name: z.string() }).parse(request.params);
    if (name === "source-singer" && request.auth?.role !== "admin") {
      return reply.code(403).send({ error: "source-singer requires admin role" });
    }
    const body = z.object({ config: z.record(z.string(), z.unknown()) }).parse(request.body ?? {});
    const connector = await resolveSourceConnector(options.db, name);
    const result = await inlineWork.run(`connector.test:${name}`, () =>
      certifySource(connector, body.config as JsonObject),
    );
    return { name, ...result };
  });

  app.post("/api/connectors/:name/options", async (request) => {
    const { name } = z.object({ name: z.string() }).parse(request.params);
    if (name === "source-singer" && request.auth?.role !== "admin") {
      throw new ConnectorError("config", "requires admin role");
    }
    const body = z
      .object({
        field: z.string().min(1),
        config: z.record(z.string(), z.unknown()),
      })
      .parse(request.body ?? {});
    const connector = await resolveSourceConnector(options.db, name);
    if (!connector.listOptions) {
      throw new ConnectorError("config", `connector "${name}" does not support option discovery`);
    }
    assertRequiredConfig(connector.spec, body.config as JsonObject);
    const resolved = await resolveEndpointConfig(options, body.config as JsonObject);
    const secretValues = collectSecretValues(resolved);
    try {
      const listed = await inlineWork.run(`connector.options:${name}`, () =>
        connector.listOptions!(resolved, body.field),
      );
      return {
        options: listed.map((option) => ({
          value: option.value,
          label: redact(option.label, secretValues),
          ...(option.description === undefined
            ? {}
            : { description: redact(option.description, secretValues) }),
        })),
      };
    } catch (error) {
      throw new ConnectorError("config", redact(publicError(error), secretValues), { cause: error });
    }
  });

  app.post("/api/connectors/:name/check", async (request, reply) => {
    const { name } = z.object({ name: z.string() }).parse(request.params);
    if (name === "source-singer" && request.auth?.role !== "admin") {
      return reply.code(403).send({ error: "source-singer requires admin role" });
    }
    const body = z.object({ config: z.record(z.string(), z.unknown()) }).parse(request.body ?? {});
    const spec = await findConnectorSpec(options.db, name);
    if (!spec) throw new ConnectorError("config", `unknown connector "${name}"`);
    // Editors may use saved secrets in sources; destinations still require admin.
    if (
      spec.actorType !== "source" &&
      request.auth?.role !== "admin" &&
      containsSecretRef(body.config as JsonObject)
    ) {
      return reply.code(403).send({ error: "using secret:// references requires admin role" });
    }
    const result = await inlineWork.run(`connector.check:${name}`, () =>
      endpointCheck(
        options,
        name,
        spec.actorType,
        body.config as JsonObject,
        request.log,
        { operation: "connector_check" },
      ),
    );
    return {
      name,
      ok: result.ok,
      checks: [{ name: "check", ok: result.ok, detail: result.message }],
    };
  });

  app.get("/api/openapi.json", async () => openApiDocument);

  app.get("/api/sources", async (request) => {
    const rows = await listSources(options.db, options.workspaceId);
    return {
      sources: request.auth?.role === "viewer"
        ? rows.map((row) => ({ ...row, config: redactSensitiveValue(row.config) }))
        : rows,
    };
  });
  app.post("/api/sources", async (request, reply) => {
    const body = sourceBody.parse(request.body);
    const config = body.config as JsonObject;
    if (body.connector === "source-singer" && request.auth?.role !== "admin") {
      return reply.code(403).send({ error: "source-singer requires admin role" });
    }
    const spec = await requireEndpointSpec(options, body.connector, "source");
    assertRequiredConfig(spec, config);
    const check = body.check
      ? await inlineWork.run("source.create.check", () =>
          endpointCheck(options, body.connector, "source", config, request.log, {
            operation: "source_create",
            name: body.name,
          }),
        )
      : null;
    let row = await createSource(options.db, options.workspaceId, {
      connector: body.connector,
      name: body.name,
      config,
      createdBy: request.auth?.actor ?? null,
    });
    if (check) {
      await setSourceCheck(options.db, options.workspaceId, row.id, check);
      row = (await getSource(options.db, options.workspaceId, row.id))!;
    }
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "source.create",
      objectType: "source",
      objectId: row.id,
      detail: { name: row.name, connector: row.connector },
    });
    await reply.code(201).send({ source: row });
  });
  app.put("/api/sources/:id", async (request, reply) => {
    const { id } = z.object({ id: z.string() }).parse(request.params);
    const body = sourceBody.parse(request.body);
    const config = body.config as JsonObject;
    if (body.connector === "source-singer" && request.auth?.role !== "admin") {
      return reply.code(403).send({ error: "source-singer requires admin role" });
    }
    const spec = await requireEndpointSpec(options, body.connector, "source");
    assertRequiredConfig(spec, config);
    const check = body.check
      ? await inlineWork.run("source.update.check", () =>
          endpointCheck(options, body.connector, "source", config, request.log, {
            operation: "source_update",
            source_id: id,
            name: body.name,
          }),
        )
      : null;
    const updated = await updateSource(options.db, options.workspaceId, id, {
      connector: body.connector,
      name: body.name,
      config,
    });
    if (!updated) {
      await reply.code(404).send({ error: "source not found" });
      return;
    }
    if (check) await setSourceCheck(options.db, options.workspaceId, id, check);
    const row = (await getSource(options.db, options.workspaceId, id))!;
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "source.update",
      objectType: "source",
      objectId: row.id,
      detail: { name: row.name, connector: row.connector },
    });
    return { source: row };
  });
  app.get("/api/sources/:id", async (request) => {
    const { id } = z.object({ id: z.string() }).parse(request.params);
    const row = await getSource(options.db, options.workspaceId, id);
    if (!row) throw new ConnectorError("config", "source not found");
    return {
      source: request.auth?.role === "viewer"
        ? { ...row, config: redactSensitiveValue(row.config) }
        : row,
    };
  });
  app.delete("/api/sources/:id", async (request, reply) => {
    const { id } = z.object({ id: z.string() }).parse(request.params);
    const deleted = await deleteSource(options.db, options.workspaceId, id);
    await reply.code(deleted ? 204 : 404).send();
  });
  app.post("/api/sources/:id/discover", async (request) => {
    const { id } = z.object({ id: z.string() }).parse(request.params);
    return inlineWork.run(`source.discover:${id}`, () => discoverSource(options, options.workspaceId, id));
  });

  app.get("/api/destinations", async (request) => {
    const rows = await listDestinations(options.db, options.workspaceId);
    return {
      destinations: request.auth?.role === "viewer"
        ? rows.map((row) => ({ ...row, config: redactSensitiveValue(row.config) }))
        : rows,
    };
  });
  app.post("/api/destinations", async (request, reply) => {
    const body = destinationBody.parse(request.body);
    const config = body.config as JsonObject;
    if (request.auth?.role !== "admin" && containsSecretRef(config)) {
      return reply.code(403).send({ error: "using secret:// references requires admin role" });
    }
    const spec = await requireEndpointSpec(options, body.connector, "destination");
    assertRequiredConfig(spec, config);
    const check = body.check
      ? await inlineWork.run("destination.create.check", () =>
          endpointCheck(options, body.connector, "destination", config, request.log, {
            operation: "destination_create",
            name: body.name,
          }),
        )
      : null;
    let row = await createDestination(options.db, options.workspaceId, {
      connector: body.connector,
      name: body.name,
      config,
      createdBy: request.auth?.actor ?? null,
    });
    if (check) {
      await setDestinationCheck(options.db, options.workspaceId, row.id, check);
      row = (await getDestination(options.db, options.workspaceId, row.id))!;
    }
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "destination.create",
      objectType: "destination",
      objectId: row.id,
      detail: { name: row.name, connector: row.connector },
    });
    await reply.code(201).send({ destination: row });
  });
  app.put("/api/destinations/:id", async (request, reply) => {
    const { id } = z.object({ id: z.string() }).parse(request.params);
    const body = destinationBody.parse(request.body);
    const config = body.config as JsonObject;
    if (request.auth?.role !== "admin" && containsSecretRef(config)) {
      return reply.code(403).send({ error: "using secret:// references requires admin role" });
    }
    const spec = await requireEndpointSpec(options, body.connector, "destination");
    assertRequiredConfig(spec, config);
    const check = body.check
      ? await inlineWork.run("destination.update.check", () =>
          endpointCheck(options, body.connector, "destination", config, request.log, {
            operation: "destination_update",
            destination_id: id,
            name: body.name,
          }),
        )
      : null;
    const updated = await updateDestination(options.db, options.workspaceId, id, {
      connector: body.connector,
      name: body.name,
      config,
    });
    if (!updated) {
      await reply.code(404).send({ error: "destination not found" });
      return;
    }
    if (check) await setDestinationCheck(options.db, options.workspaceId, id, check);
    const row = (await getDestination(options.db, options.workspaceId, id))!;
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "destination.update",
      objectType: "destination",
      objectId: row.id,
      detail: { name: row.name, connector: row.connector },
    });
    return { destination: row };
  });
  app.get("/api/destinations/:id", async (request) => {
    const { id } = z.object({ id: z.string() }).parse(request.params);
    const row = await getDestination(options.db, options.workspaceId, id);
    if (!row) throw new ConnectorError("config", "destination not found");
    return {
      destination: request.auth?.role === "viewer"
        ? { ...row, config: redactSensitiveValue(row.config) }
        : row,
    };
  });
  app.delete("/api/destinations/:id", async (request, reply) => {
    const { id } = z.object({ id: z.string() }).parse(request.params);
    const deleted = await deleteDestination(options.db, options.workspaceId, id);
    await reply.code(deleted ? 204 : 404).send();
  });

  app.get("/api/connections", async () => ({ connections: await listConnections(options.db, options.workspaceId) }));
  app.post("/api/connections", async (request, reply) => {
    const body = connectionBody.parse(request.body);
    const bundle = await createConnectionFromSelection(options, options.workspaceId, body);
    const withTransforms = await withStreamTransformations(options.db, bundle);
    await reply.code(201).send({ connection: withTransforms.connection, streams: withTransforms.streams });
  });
  app.get("/api/connections/:id", async (request) => {
    const { id } = z.object({ id: z.string() }).parse(request.params);
    const bundle = await getConnectionBundle(options.db, options.workspaceId, id);
    if (!bundle) throw new ConnectorError("config", "connection not found");
    const withTransforms = await withStreamTransformations(options.db, bundle);
    if (request.auth?.role !== "viewer") return withTransforms;
    return {
      ...withTransforms,
      source: { ...bundle.source, config: redactSensitiveValue(bundle.source.config) },
      destination: { ...bundle.destination, config: redactSensitiveValue(bundle.destination.config) },
    };
  });
  app.delete("/api/connections/:id", async (request, reply) => {
    const { id } = z.object({ id: z.string() }).parse(request.params);
    const connection = await getConnectionBundle(options.db, options.workspaceId, id);
    if (!connection) throw new ConnectorError("config", "connection not found");
    await deleteConnection(options.db, options.workspaceId, connection.connection.id);
    await reply.code(204).send();
  });
  app.post("/api/connections/:id/check", async (request) => {
    const { id } = z.object({ id: z.string() }).parse(request.params);
    return inlineWork.run(`connection.check:${id}`, () =>
      checkConnection(options, options.workspaceId, id, (message, extra) => {
        request.log.warn({ connection: id, ...extra }, message);
      }),
    );
  });
  app.post("/api/connections/:id/discover", async (request) => {
    const { id } = z.object({ id: z.string() }).parse(request.params);
    return inlineWork.run(`connection.discover:${id}`, () =>
      refreshCatalog(options, options.workspaceId, id),
    );
  });
  app.post("/api/connections/:id/streams", async (request, reply) => {
    const { id } = z.object({ id: z.string() }).parse(request.params);
    const body = addStreamsBody.parse(request.body ?? {});
    const result = await addStreamsToConnection(options, options.workspaceId, id, body.streams);
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "connection.stream.add",
      objectType: "connection",
      objectId: result.bundle.connection.id,
      detail: { streams: result.added },
    });
    const withTransforms = await withStreamTransformations(options.db, result.bundle);
    await reply.code(201).send({
      connection: withTransforms.connection,
      streams: withTransforms.streams,
      added: result.added,
    });
  });
  app.post("/api/connections/:id/sync", async (request, reply) => {
    const { id } = z.object({ id: z.string() }).parse(request.params);
    const body = z
      .object({
        streams: z
          .array(
            z.object({
              namespace: z.string().min(1).max(200),
              stream: z.string().min(1).max(200),
            }),
          )
          .min(1)
          .max(1000)
          .optional(),
      })
      .parse(request.body ?? {});
    const bundle = await getConnectionBundle(options.db, options.workspaceId, id);
    if (!bundle) throw new ConnectorError("config", "connection not found");
    if (bundle.connection.status !== "active") throw new ConnectorError("config", "connection is paused");
    if (body.streams) {
      const enabled = new Set(
        bundle.streams
          .filter((row) => row.selected)
          .map((row) => `${row.namespace}\u0000${row.stream}`),
      );
      const invalid = body.streams.filter(
        (row) => !enabled.has(`${row.namespace}\u0000${row.stream}`),
      );
      if (invalid.length > 0) {
        throw new ConnectorError(
          "config",
          `streams are not enabled: ${invalid.map((row) => `${row.namespace}.${row.stream}`).join(", ")}`,
        );
      }
    }
    const { job, existing } = await enqueueJob(
      options.db,
      options.workspaceId,
      bundle.connection.id,
      "manual",
      { streams: body.streams },
    );
    await reply.code(existing ? 200 : 202).send({ job, existing });
  });

  app.patch("/api/connections/:id", async (request) => {
    const { id } = z.object({ id: z.string() }).parse(request.params);
    const body = z
      .object({
        name: z.string().min(1).max(120).optional(),
        status: z.enum(["active", "paused"]).optional(),
        schemaPolicy: z.enum(["propagate_fields", "propagate_all", "manual", "pause"]).optional(),
        schedule: z.unknown().optional(),
        autoBackfill: z.boolean().optional(),
      })
      .parse(request.body ?? {});
    const bundle = await getConnectionBundle(options.db, options.workspaceId, id);
    if (!bundle) throw new ConnectorError("config", "connection not found");
    const schedule = body.schedule === undefined ? undefined : parseSchedule(body.schedule);
    const updated = await updateConnectionSettings(options.db, bundle.connection.id, {
      ...(body.name ? { name: body.name } : {}),
      ...(body.status ? { status: body.status } : {}),
      ...(body.schemaPolicy ? { schemaPolicy: body.schemaPolicy } : {}),
      ...(schedule ? { schedule } : {}),
      ...(body.autoBackfill !== undefined ? { autoBackfill: body.autoBackfill } : {}),
    });
    if (!updated) throw new ConnectorError("config", "connection not found");

    if (schedule) {
      await setNextRunAt(options.db, updated.id, updated.status === "active" ? nextRunAt(schedule) : null);
    } else if (body.status === "paused") {
      await setNextRunAt(options.db, updated.id, null);
    } else if (body.status === "active") {
      await setNextRunAt(options.db, updated.id, nextRunAt(updated.schedule));
    }

    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "connection.update",
      objectType: "connection",
      objectId: updated.id,
      detail: { fields: Object.keys(body) },
    });
    if (body.status && body.status !== bundle.connection.status) {
      await emitEventSafe(options.db, {
        type: body.status === "paused" ? "connection.paused" : "connection.resumed",
        workspaceId: options.workspaceId,
        connectionId: updated.id,
        data: {
          connection: { id: updated.id, name: updated.name },
          reason: "api",
        },
      });
    }
    const fresh = await getConnectionBundle(options.db, options.workspaceId, updated.id);
    return { connection: fresh?.connection ?? updated };
  });

  app.delete("/api/connections/:id/streams/:namespace/:stream", async (request, reply) => {
    const params = z
      .object({ id: z.string(), namespace: z.string(), stream: z.string() })
      .parse(request.params);
    const result = await removeStreamFromConnection(
      options,
      options.workspaceId,
      params.id,
      params.namespace,
      params.stream,
    );
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "connection.stream.remove",
      objectType: "connection",
      objectId: result.connectionId,
      detail: { stream: result.removed, qualityChecks: result.qualityChecks },
    });
    await reply.code(204).send();
  });

  app.patch("/api/connections/:id/streams/:namespace/:stream", async (request) => {
    const params = z
      .object({ id: z.string(), namespace: z.string(), stream: z.string() })
      .parse(request.params);
    const body = z
      .object({
        selected: z.boolean().optional(),
        read: z.enum(["full_refresh", "incremental", "cdc"]).optional(),
        write: z.enum(["append", "overwrite", "append_deduped", "overwrite_deduped"]).optional(),
        cursor: z.string().nullable().optional(),
        primaryKeys: z.array(z.string()).optional(),
        selectedFields: z.array(z.string()).nullable().optional(),
        columnRenames: z.record(z.string(), z.string().min(1).max(128)).optional(),
        hashedFields: z.array(z.string()).optional(),
        deleteMode: z.enum(["soft", "hard", "ignore"]).optional(),
        transformation: streamTransformationBody.nullable().optional(),
      })
      .parse(request.body ?? {});

    const bundle = await getConnectionBundle(options.db, options.workspaceId, params.id);
    if (!bundle) throw new ConnectorError("config", "connection not found");
    const row = bundle.streams.find(
      (candidate) => candidate.namespace === params.namespace && candidate.stream === params.stream,
    );
    if (!row) throw new ConnectorError("config", "stream not found on connection");

    const merged = {
      name: row.stream,
      namespace: row.namespace,
      jsonSchema: row.schema,
      primaryKey: body.primaryKeys ? [body.primaryKeys] : row.primary_keys.length > 0 ? [row.primary_keys] : [],
      cursor: body.cursor !== undefined ? body.cursor : row.cursor_field,
      selectedFields: body.selectedFields !== undefined ? body.selectedFields : row.selected_fields,
      columnRenames: body.columnRenames ?? row.column_renames,
      hashedFields: body.hashedFields ?? row.hashed_fields,
      deleteMode: body.deleteMode ?? row.delete_mode,
      isResumable: row.is_resumable,
      syncMode: { read: body.read ?? row.read_mode, write: body.write ?? row.write_mode },
    };
    validateConfiguredStream(merged);

    const discovered = bundle.connection.discovered_catalog?.streams.find(
      (candidate) => candidate.namespace === row.namespace && candidate.name === row.stream,
    );
    if (discovered && !discovered.supportedReadModes.includes(merged.syncMode.read)) {
      throw new ConnectorError("config", `source does not support ${merged.syncMode.read} for this stream`);
    }
    const destinationModes = getDestinationConnector(bundle.destination.connector).spec.capabilities.writeModes ?? [];
    if (!destinationModes.includes(merged.syncMode.write)) {
      throw new ConnectorError("config", `destination does not support ${merged.syncMode.write}`);
    }

    const mergedColumnRenames = normalizeColumnRenames(merged.columnRenames);
    const mergedForBinding = {
      selectedFields: merged.selectedFields,
      columnRenames: mergedColumnRenames,
      schema: merged.jsonSchema,
    };
    if (body.transformation !== undefined && body.transformation !== null) {
      await validateStreamTransformationBinding(
        options.db,
        options.workspaceId,
        body.transformation,
        mergedForBinding,
      );
    } else if (body.transformation === undefined) {
      // Column selection/renames changed: keep an existing binding valid or reject before saving.
      const existingBinding = await getStreamTransformation(
        options.db,
        bundle.connection.id,
        row.namespace,
        row.stream,
      );
      if (existingBinding) {
        await validateStreamTransformationBinding(
          options.db,
          options.workspaceId,
          {
            transformId: existingBinding.transform_id,
            mode: existingBinding.mode,
            payloadFormat: existingBinding.payload_format,
            responseFormat: existingBinding.response_format,
            responseAttribute: existingBinding.response_attribute,
            attributeValues: existingBinding.attribute_values,
          },
          mergedForBinding,
        );
      }
    }
    const updated = await updateStreamConfigRow(options.db, bundle.connection.id, row.namespace, row.stream, {
      ...(body.selected === undefined ? {} : { selected: body.selected }),
      readMode: merged.syncMode.read,
      writeMode: merged.syncMode.write,
      cursorField: merged.cursor,
      primaryKeys: merged.primaryKey[0] ?? [],
      selectedFields: merged.selectedFields,
      columnRenames: mergedColumnRenames,
      hashedFields: merged.hashedFields,
      deleteMode: merged.deleteMode,
    });
    if (body.transformation !== undefined) {
      if (body.transformation === null) {
        await clearStreamTransformation(options.db, bundle.connection.id, row.namespace, row.stream);
      } else {
        await setStreamTransformation(options.db, bundle.connection.id, row.namespace, row.stream, body.transformation);
      }
    }
    const transformationRow = await getStreamTransformation(
      options.db,
      bundle.connection.id,
      row.namespace,
      row.stream,
    );
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "connection.stream.update",
      objectType: "connection",
      objectId: bundle.connection.id,
      detail: { stream: `${row.namespace}.${row.stream}`, fields: Object.keys(body) },
    });
    return {
      stream: updated,
      transformation: transformationRow ? streamTransformationView(transformationRow) : null,
    };
  });

  app.post("/api/connections/:id/streams/:namespace/:stream/transformation/preview", async (request) => {
    const params = z
      .object({ id: z.string(), namespace: z.string(), stream: z.string() })
      .parse(request.params);
    const body = transformationPreviewBody.parse(request.body ?? {});
    const bundle = await getConnectionBundle(options.db, options.workspaceId, params.id);
    if (!bundle) throw new ConnectorError("config", "connection not found");
    const stored = bundle.streams.find(
      (candidate) => candidate.namespace === params.namespace && candidate.stream === params.stream,
    );
    const resolved = await resolveConnectionConfigs(
      { db: options.db, secretBox: options.secretBox },
      bundle,
    );
    return inlineWork.run(
      `transformation.preview:${bundle.connection.id}:${params.namespace}.${params.stream}`,
      async (signal) => {
        const sourceConnector = await resolveSourceConnector(options.db, bundle.source.connector);
        let discovered = bundle.connection.discovered_catalog?.streams.find(
          (candidate) => candidate.namespace === params.namespace && candidate.name === params.stream,
        );
        let schema = stored?.schema;
        if (!schema) {
          if (!discovered) {
            const catalog = await sourceConnector.discover(resolved.sourceConfig);
            discovered = catalog.streams.find(
              (candidate) => candidate.namespace === params.namespace && candidate.name === params.stream,
            );
          }
          if (!discovered) {
            throw new ConnectorError(
              "config",
              `stream "${params.namespace}.${params.stream}" not found in the source catalog`,
            );
          }
          schema = discovered.jsonSchema;
        }
        const stream = configuredPreviewStream({
          namespace: params.namespace,
          stream: params.stream,
          schema,
          ...(stored ? { stored } : {}),
          ...(discovered ? { discovered } : {}),
          draft: body,
        });
        return runStreamTransformationPreview(options, {
          role: request.auth?.role ?? null,
          sourceConnector,
          sourceConfig: resolved.sourceConfig,
          lookup: resolved.lookup,
          secretValues: resolved.secretValues,
          stream,
          draft: body,
          signal,
        });
      },
    );
  });

  app.post("/api/sources/:id/streams/:namespace/:stream/transformation/preview", async (request) => {
    const params = z
      .object({ id: z.string(), namespace: z.string(), stream: z.string() })
      .parse(request.params);
    const body = transformationPreviewBody.parse(request.body ?? {});
    const source = await getSource(options.db, options.workspaceId, params.id);
    if (!source) throw new ConnectorError("config", "source not found");
    const resolved = await resolvePreviewSource(options, source);
    return inlineWork.run(
      `transformation.preview:${source.id}:${params.namespace}.${params.stream}`,
      async (signal) => {
        const catalog = await resolved.sourceConnector.discover(resolved.sourceConfig);
        const discovered = catalog.streams.find(
          (candidate) => candidate.namespace === params.namespace && candidate.name === params.stream,
        );
        if (!discovered) {
          throw new ConnectorError(
            "config",
            `stream "${params.namespace}.${params.stream}" not found in the source catalog`,
          );
        }
        const stream = configuredPreviewStream({
          namespace: params.namespace,
          stream: params.stream,
          schema: discovered.jsonSchema,
          discovered,
          draft: body,
        });
        return runStreamTransformationPreview(options, {
          role: request.auth?.role ?? null,
          sourceConnector: resolved.sourceConnector,
          sourceConfig: resolved.sourceConfig,
          lookup: resolved.lookup,
          secretValues: resolved.secretValues,
          stream,
          draft: body,
          signal,
        });
      },
    );
  });

  app.post("/api/connections/:id/schema/apply", async (request) => {
    const { id } = z.object({ id: z.string() }).parse(request.params);
    const body = z.object({ includeNewStreams: z.boolean().default(false) }).parse(request.body ?? {});
    return applyPendingSchema(options, options.workspaceId, id, body.includeNewStreams);
  });

  app.post("/api/connections/:id/streams/:namespace/:stream/refresh", async (request) => {
    const params = z
      .object({ id: z.string(), namespace: z.string(), stream: z.string() })
      .parse(request.params);
    const bundle = await getConnectionBundle(options.db, options.workspaceId, params.id);
    if (!bundle) throw new ConnectorError("config", "connection not found");
    const row = bundle.streams.find(
      (candidate) => candidate.namespace === params.namespace && candidate.stream === params.stream,
    );
    if (!row) throw new ConnectorError("config", "stream not found on connection");
    const active = await options.db.query(
      "select 1 from jobs where connection_id = $1 and status in ('pending', 'running') limit 1",
      [bundle.connection.id],
    );
    if (active.rows.length > 0) {
      throw new ConnectorError("config", "connection has an active job; retry refresh after it finishes");
    }
    const destination = getDestinationConnector(bundle.destination.connector);
    const clearStream = destination.clearStream;
    if (!clearStream) throw new ConnectorError("config", "destination cannot clear streams");
    const resolved = await resolveConnectionConfigs({ db: options.db, secretBox: options.secretBox }, bundle);
    await inlineWork.run(
      `stream.refresh:${bundle.connection.id}:${row.namespace}.${row.stream}`,
      (signal) =>
        clearStream(resolved.destinationConfig, streamFromRow(row), {
          signal,
          logger: () => {},
          batchSize: 1000,
        }),
    );
    await deleteState(options.db, bundle.connection.id, row.namespace, row.stream);
    const { job } = await enqueueJob(options.db, options.workspaceId, bundle.connection.id, "manual");
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "connection.stream.refresh",
      objectType: "connection",
      objectId: bundle.connection.id,
      detail: { stream: `${row.namespace}.${row.stream}` },
    });
    return { job, cleared: true };
  });

  app.get("/api/connections/:id/quality", async (request) => {
    const { id } = z.object({ id: z.string() }).parse(request.params);
    const bundle = await getConnectionBundle(options.db, options.workspaceId, id);
    if (!bundle) throw new ConnectorError("config", "connection not found");
    return { checks: await listQualityChecks(options.db, options.workspaceId, bundle.connection.id) };
  });

  app.post("/api/connections/:id/quality", async (request, reply) => {
    const { id } = z.object({ id: z.string() }).parse(request.params);
    const body = qualityBody.parse(request.body);
    const bundle = await getConnectionBundle(options.db, options.workspaceId, id);
    if (!bundle) throw new ConnectorError("config", "connection not found");
    const stream = bundle.streams.find(
      (row) => row.stream === body.stream && (body.namespace === undefined || row.namespace === body.namespace),
    );
    if (!stream) throw new ConnectorError("config", "stream not found on connection");
    const normalized = normalizeQuality(body, stream);
    const check = await createQualityCheck(options.db, options.workspaceId, bundle.connection.id, {
      namespace: stream.namespace,
      stream: stream.stream,
      name: body.name,
      kind: body.kind,
      columnName: normalized.columnName,
      config: normalized.config,
    });
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "quality.create",
      objectType: "quality_check",
      objectId: check.id,
      detail: { connection: bundle.connection.id, stream: stream.stream, kind: body.kind },
    });
    await reply.code(201).send({ check });
  });

  app.patch("/api/quality/:id", async (request) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const body = z
      .object({
        name: z.string().min(1).max(120).optional(),
        kind: qualityKindSchema.optional(),
        column: z.string().min(1).nullable().optional(),
        config: z.record(z.string(), z.unknown()).optional(),
        enabled: z.boolean().optional(),
      })
      .parse(request.body ?? {});
    const existing = await getQualityCheck(options.db, options.workspaceId, id);
    if (!existing) throw new ConnectorError("config", "quality check not found");
    const bundle = await getConnectionBundle(options.db, options.workspaceId, existing.connection_id);
    if (!bundle) throw new ConnectorError("config", "connection not found");
    const stream = bundle.streams.find(
      (row) => row.namespace === existing.namespace && row.stream === existing.stream,
    );
    if (!stream) throw new ConnectorError("config", "stream not found on connection");
    const merged: QualityBody = {
      name: body.name ?? existing.name,
      namespace: existing.namespace,
      stream: existing.stream,
      kind: body.kind ?? existing.kind,
      column: body.column !== undefined ? body.column : existing.column_name,
      config: body.config ?? existing.config,
    };
    const normalized = normalizeQuality(merged, stream);
    const check = await updateQualityCheck(options.db, options.workspaceId, id, {
      ...(body.name === undefined ? {} : { name: body.name }),
      ...(body.kind === undefined ? {} : { kind: body.kind }),
      ...(body.column === undefined ? {} : { columnName: body.column }),
      ...(body.config === undefined ? {} : { config: normalized.config }),
      ...(body.enabled === undefined ? {} : { enabled: body.enabled }),
      ...(body.kind !== undefined || body.column !== undefined || body.config !== undefined
        ? { columnName: normalized.columnName, config: normalized.config }
        : {}),
    });
    if (!check) throw new ConnectorError("config", "quality check not found");
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "quality.update",
      objectType: "quality_check",
      objectId: check.id,
      detail: { fields: Object.keys(body) },
    });
    return { check };
  });

  app.delete("/api/quality/:id", async (request, reply) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const deleted = await deleteQualityCheck(options.db, options.workspaceId, id);
    await reply.code(deleted ? 204 : 404).send();
  });

  app.get("/api/quality/results", async (request) => {
    const query = z
      .object({
        connection_id: z.string().uuid().optional(),
        check_id: z.string().uuid().optional(),
        limit: z.coerce.number().int().min(1).max(500).optional(),
      })
      .parse(request.query);
    return {
      results: await listQualityResults(options.db, options.workspaceId, {
        connectionId: query.connection_id,
        checkId: query.check_id,
        limit: query.limit,
      }),
    };
  });

  app.post("/api/connections/:id/quality/run", async (request) => {
    const { id } = z.object({ id: z.string() }).parse(request.params);
    const bundle = await getConnectionBundle(options.db, options.workspaceId, id);
    if (!bundle) throw new ConnectorError("config", "connection not found");
    const resolved = await resolveConnectionConfigs({ db: options.db, secretBox: options.secretBox }, bundle);
    const summary = await inlineWork.run(`quality.run:${bundle.connection.id}`, (signal) =>
      runQualityChecks(
        { db: options.db },
        {
          workspaceId: options.workspaceId,
          connectionId: bundle.connection.id,
          jobId: null,
          destinationConnector: bundle.destination.connector,
          destinationConfig: resolved.destinationConfig,
          streams: bundle.streams.map((row) => ({
            namespace: row.namespace,
            stream: row.stream,
            columnRenames: row.column_renames ?? {},
          })),
          signal,
        },
      ),
    );
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "quality.run",
      objectType: "connection",
      objectId: bundle.connection.id,
      detail: { checks: summary.checks, failed: summary.failed, errors: summary.errors },
    });
    return summary;
  });

  app.get("/api/connections/:id/transforms", async (request) => {
    const { id } = z.object({ id: z.string() }).parse(request.params);
    const bundle = await getConnectionBundle(options.db, options.workspaceId, id);
    if (!bundle) throw new ConnectorError("config", "connection not found");
    const [models, runs] = await Promise.all([
      listTransformModels(options.db, options.workspaceId, bundle.connection.id),
      listTransformRuns(options.db, options.workspaceId, bundle.connection.id),
    ]);
    return { models, runs };
  });

  app.post("/api/connections/:id/transforms", async (request, reply) => {
    const { id } = z.object({ id: z.string() }).parse(request.params);
    const body = z
      .object({
        name: z.string().regex(/^[A-Za-z0-9_.-]+$/, "use letters, numbers, underscore, dot or dash"),
        sql: z.string().min(1).max(200_000),
        dependsOn: z.array(z.string().min(1)).default([]),
        enabled: z.boolean().default(true),
        schedule: z.unknown().optional(),
        runAfterSync: z.boolean().default(true),
      })
      .refine((value) => new Set(value.dependsOn).size === value.dependsOn.length, "dependsOn contains duplicates")
      .refine((value) => !value.dependsOn.includes(value.name), "a transform cannot depend on itself")
      .parse(request.body);
    assertSingleSqlStatement(body.sql);
    const bundle = await getConnectionBundle(options.db, options.workspaceId, id);
    if (!bundle) throw new ConnectorError("config", "connection not found");
    const schedule = parseSchedule(body.schedule ?? { type: "manual" });
    const model = await createTransformModel(options.db, options.workspaceId, bundle.connection.id, {
      name: body.name,
      sql: body.sql,
      dependsOn: body.dependsOn,
      enabled: body.enabled,
      schedule,
      runAfterSync: body.runAfterSync,
      nextRunAt: body.enabled ? nextRunAt(schedule) : null,
    });
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "transform.create",
      objectType: "transform",
      objectId: model.id,
      detail: { connection: bundle.connection.id, name: model.name },
    });
    await reply.code(201).send({ model });
  });

  app.patch("/api/transforms/:id", async (request) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const body = z
      .object({
        name: z.string().regex(/^[A-Za-z0-9_.-]+$/).optional(),
        sql: z.string().min(1).max(200_000).optional(),
        dependsOn: z.array(z.string().min(1)).optional(),
        enabled: z.boolean().optional(),
        schedule: z.unknown().optional(),
        runAfterSync: z.boolean().optional(),
      })
      .refine((value) => value.dependsOn === undefined || new Set(value.dependsOn).size === value.dependsOn.length, "dependsOn contains duplicates")
      .parse(request.body ?? {});
    if (body.sql !== undefined) assertSingleSqlStatement(body.sql);
    const existing = await getTransformModel(options.db, options.workspaceId, id);
    if (!existing) throw new ConnectorError("config", "transform not found");
    const parsedSchedule = body.schedule === undefined ? undefined : parseSchedule(body.schedule);
    if (body.name !== undefined && body.name !== existing.name) {
      const models = await listTransformModels(options.db, options.workspaceId, existing.connection_id);
      if (models.some((model) => model.depends_on.includes(existing.name))) {
        throw new ConnectorError("config", "rename a transform only after updating its dependents");
      }
    }
    if (body.dependsOn?.includes(body.name ?? existing.name)) {
      throw new ConnectorError("config", "a transform cannot depend on itself");
    }
    let nextRunAtPatch: Date | null | undefined;
    if (body.schedule !== undefined || body.enabled !== undefined) {
      const nextSchedule = parsedSchedule ?? existing.schedule;
      const nextEnabled = body.enabled ?? existing.enabled;
      if (!nextEnabled) {
        nextRunAtPatch = null;
      } else if (
        body.schedule !== undefined ||
        (body.enabled === true && !existing.enabled) ||
        existing.next_run_at === null
      ) {
        nextRunAtPatch = nextRunAt(nextSchedule);
      }
    }
    const model = await updateTransformModel(options.db, options.workspaceId, id, {
      ...(body.name === undefined ? {} : { name: body.name }),
      ...(body.sql === undefined ? {} : { sql: body.sql }),
      ...(body.dependsOn === undefined ? {} : { dependsOn: body.dependsOn }),
      ...(body.enabled === undefined ? {} : { enabled: body.enabled }),
      ...(parsedSchedule === undefined ? {} : { schedule: parsedSchedule }),
      ...(body.runAfterSync === undefined ? {} : { runAfterSync: body.runAfterSync }),
      ...(nextRunAtPatch === undefined ? {} : { nextRunAt: nextRunAtPatch }),
    });
    if (!model) throw new ConnectorError("config", "transform not found");
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "transform.update",
      objectType: "transform",
      objectId: model.id,
      detail: { fields: Object.keys(body) },
    });
    return { model };
  });

  app.delete("/api/transforms/:id", async (request, reply) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const deleted = await deleteTransformModel(options.db, options.workspaceId, id);
    await reply.code(deleted ? 204 : 404).send();
  });

  app.post("/api/connections/:id/transforms/run", async (request) => {
    const { id } = z.object({ id: z.string() }).parse(request.params);
    const bundle = await getConnectionBundle(options.db, options.workspaceId, id);
    if (!bundle) throw new ConnectorError("config", "connection not found");
    const resolved = await resolveConnectionConfigs({ db: options.db, secretBox: options.secretBox }, bundle);
    const summary = await inlineWork.run(`transform.run:${bundle.connection.id}`, (signal) =>
      runTransforms(
        { db: options.db },
        {
          workspaceId: options.workspaceId,
          connectionId: bundle.connection.id,
          jobId: null,
          trigger: "manual",
          destinationConnector: bundle.destination.connector,
          destinationConfig: resolved.destinationConfig,
          signal,
        },
      ),
    );
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "transform.run",
      objectType: "connection",
      objectId: bundle.connection.id,
      detail: { models: summary.models, failed: summary.failed, skipped: summary.skipped },
    });
    return summary;
  });

  app.post("/api/transforms/:id/run", async (request) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const existing = await getTransformModel(options.db, options.workspaceId, id);
    if (!existing) throw new ConnectorError("config", "transform not found");
    const bundle = await getConnectionBundle(options.db, options.workspaceId, existing.connection_id);
    if (!bundle) throw new ConnectorError("config", "connection not found");
    const resolved = await resolveConnectionConfigs({ db: options.db, secretBox: options.secretBox }, bundle);
    const summary = await inlineWork.run(`transform.run:${bundle.connection.id}:${existing.id}`, (signal) =>
      runTransforms(
        { db: options.db },
        {
          workspaceId: options.workspaceId,
          connectionId: bundle.connection.id,
          jobId: null,
          trigger: "manual",
          targets: [existing.name],
          destinationConnector: bundle.destination.connector,
          destinationConfig: resolved.destinationConfig,
          signal,
        },
      ),
    );
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "transform.run",
      objectType: "transform",
      objectId: existing.id,
      detail: {
        connection: bundle.connection.id,
        model: existing.name,
        models: summary.models,
        failed: summary.failed,
        skipped: summary.skipped,
      },
    });
    return summary;
  });

  app.get("/api/lineage", async () => buildLineageGraph(options.db, options.workspaceId));

  app.get("/api/jobs", async (request) => {
    const query = z
      .object({
        connection_id: z.string().optional(),
        limit: z.coerce.number().int().min(1).max(200).optional(),
        offset: z.coerce.number().int().min(0).max(10_000_000).optional(),
      })
      .parse(request.query);
    return listJobRows(options.db, options.workspaceId, query);
  });
  app.get("/api/jobs/stats", async (request) => {
    const query = z
      .object({ range: z.enum(["1h", "6h", "24h", "7d", "30d"]).default("24h") })
      .parse(request.query);
    return jobStats(options.db, options.workspaceId, query.range);
  });
  app.get("/api/jobs/:id", async (request) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const job = await getJob(options.db, options.workspaceId, id);
    if (!job) throw new ConnectorError("config", "job not found");
    return { job, attempts: await listAttempts(options.db, job.id) };
  });
  app.post("/api/jobs/:id/cancel", async (request) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const cancelled = await requestCancel(options.db, options.workspaceId, id);
    return { cancelled };
  });
  app.get("/api/jobs/:id/logs", async (request) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const query = z
      .object({ after: z.coerce.number().int().min(0).optional(), limit: z.coerce.number().int().min(1).max(2000).optional() })
      .parse(request.query);
    const logs = await listLogs(options.db, id, { afterId: query.after, limit: query.limit });
    return { logs };
  });

  app.get("/api/jobs/:id/logs/download", async (request, reply) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const job = await getJob(options.db, options.workspaceId, id);
    if (!job) throw new ConnectorError("config", "job not found");
    const lines: string[] = [];
    let after = 0;
    for (;;) {
      const logs = await listLogs(options.db, id, { afterId: after, limit: 2000 });
      for (const log of logs) {
        after = Number(log.id);
        lines.push(`${log.ts.toISOString()} ${log.level} ${log.message}`);
      }
      if (logs.length < 2000) break;
    }
    reply.header("content-type", "text/plain; charset=utf-8");
    reply.header("content-disposition", `attachment; filename="job-${id}.log"`);
    return lines.join("\n");
  });

  // Server-sent events: notification-driven with a fallback safety wakeup and terminal grace drain.
  app.get("/api/jobs/:id/events", async (request, reply) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const query = z.object({ after: z.coerce.number().int().min(0).default(0) }).parse(request.query);
    const initialJob = await getJob(options.db, options.workspaceId, id);
    if (!initialJob) throw new ConnectorError("config", "job not found");
    const initialAttempts = await listAttempts(options.db, id);
    const hub = (notificationHub ??= new NotificationHub(options.db));
    await hub.ready().catch(() => undefined);
    reply.hijack();
    reply.raw.writeHead(200, {
      "content-type": "text/event-stream",
      "cache-control": "no-cache",
      connection: "keep-alive",
      "x-accel-buffering": "no",
    });
    let after = query.after;
    let closed = false;
    const closedState = Promise.withResolvers<void>();
    const closeStream = (): void => {
      if (closed) return;
      closed = true;
      closedState.resolve();
    };
    activeStreamClosers.add(closeStream);
    request.raw.on("close", closeStream);
    reply.raw.on("close", closeStream);
    const write = (chunk: string): void => {
      if (closed || reply.raw.writableEnded || reply.raw.destroyed) return;
      try {
        reply.raw.write(chunk);
      } catch {
        closeStream();
      }
    };
    const writeEvent = (payload: unknown): void => {
      write(`data: ${JSON.stringify(payload)}\n\n`);
    };
    const drainLogs = async (): Promise<number> => {
      let drained = 0;
      while (!closed) {
        const logs = await listLogs(options.db, id, { afterId: after, limit: 500 });
        if (logs.length === 0) break;
        for (const log of logs) {
          after = Number(log.id);
          writeEvent({ type: "log", ...log });
        }
        drained += logs.length;
        if (logs.length < 500) break;
      }
      return drained;
    };
    const parsedFallback = Number(process.env.GASBYTE_SSE_FALLBACK_MS ?? 5000);
    const fallbackMs = Number.isFinite(parsedFallback) && parsedFallback > 0 ? parsedFallback : 5000;
    const parsedHeartbeat = Number(process.env.GASBYTE_SSE_HEARTBEAT_MS ?? 1000);
    const heartbeatMs =
      Number.isFinite(parsedHeartbeat) && parsedHeartbeat > 0 ? parsedHeartbeat : 1000;
    const heartbeatTimer = setInterval(() => write(": ping\n\n"), heartbeatMs);
    heartbeatTimer.unref?.();
    const signatureOf = (job: JobWithConnection, attempts: JobAttempt[]) =>
      JSON.stringify({
        status: job.status,
        error_class: job.error_class,
        error_message: job.error_message,
        progress_done: job.progress_done,
        progress_total: job.progress_total,
        attempt_number: job.attempt_number,
        attempt_status: job.attempt_status,
        attempts: attempts.map((attempt) => [
          attempt.n,
          attempt.status,
          attempt.finished_at?.toISOString() ?? null,
          attempt.records,
          attempt.bytes,
          attempt.error_class,
          attempt.error_message,
        ]),
      });
    try {
      let currentJob = initialJob;
      let currentAttempts = initialAttempts;
      let lastStatus = initialJob.status;
      writeEvent({ type: "job", job: currentJob, attempts: currentAttempts });
      let signature = signatureOf(currentJob, currentAttempts);
      while (!closed) {
        const version = hub.snapshot(NOTIFY_CHANNELS.jobUpdates);
        const drained = await drainLogs();
        if (closed) break;
        const [refreshedJob, refreshedAttempts] = await Promise.all([
          getJob(options.db, options.workspaceId, id),
          listAttempts(options.db, id),
        ]);
        if (closed) break;
        if (refreshedJob) lastStatus = refreshedJob.status;
        const nextSignature = refreshedJob ? signatureOf(refreshedJob, refreshedAttempts) : `missing:${lastStatus}`;
        if (nextSignature !== signature) {
          signature = nextSignature;
          if (refreshedJob) writeEvent({ type: "job", job: refreshedJob, attempts: refreshedAttempts });
        }
        const terminal =
          !refreshedJob || ["succeeded", "failed", "cancelled"].includes(refreshedJob.status);
        if (terminal) {
          if (drained > 0) continue;
          const graceDeadline = Date.now() + 500;
          let sawFinalLogs = false;
          while (!closed) {
            const pending = await drainLogs();
            if (pending > 0) {
              sawFinalLogs = true;
              break;
            }
            const remaining = graceDeadline - Date.now();
            if (remaining <= 0) break;
            const graceVersion = hub.snapshot(NOTIFY_CHANNELS.jobUpdates);
            await Promise.race([
              hub.waitForChange(NOTIFY_CHANNELS.jobUpdates, graceVersion, remaining),
              closedState.promise,
            ]);
            if (closed) break;
          }
          if (closed) break;
          if (sawFinalLogs) continue;
          writeEvent({ type: "end", status: refreshedJob?.status ?? lastStatus });
          break;
        }
        await Promise.race([
          hub.waitForChange(NOTIFY_CHANNELS.jobUpdates, version, fallbackMs),
          closedState.promise,
        ]);
        if (closed) break;
      }
    } catch (error) {
      request.log.error({ err: error }, "job event stream failed");
    } finally {
      clearInterval(heartbeatTimer);
      activeStreamClosers.delete(closeStream);
      request.raw.removeListener("close", closeStream);
      reply.raw.removeListener("close", closeStream);
      if (!reply.raw.writableEnded && !reply.raw.destroyed) {
        try {
          reply.raw.end();
        } catch {
          // client already disconnected
        }
      }
    }
    return reply;
  });

  app.get("/api/secrets", async () => ({ secrets: await listSecrets(options.db, options.workspaceId) }));
  app.post("/api/secrets", async (request, reply) => {
    const body = z
      .object({
        key: z.string().regex(/^[A-Za-z0-9_.-]+$/).optional(),
        name: z.string().trim().min(1).max(120).optional(),
        value: z.string().min(1),
        kind: z.enum(["string", "number", "json"]).default("string"),
        description: z.string().max(2000).optional(),
      })
      .superRefine((value, ctx) => {
        if (!value.key && !value.name) {
          ctx.addIssue({ code: "custom", path: ["key"], message: "provide a secret key" });
        } else if (!value.key && !/^[A-Za-z0-9_.-]+$/.test(value.name!)) {
          ctx.addIssue({
            code: "custom",
            path: ["name"],
            message: "secret keys may contain letters, numbers, dot, dash and underscore",
          });
        }
        if (value.kind === "number" && !Number.isFinite(Number(value.value))) {
          ctx.addIssue({ code: "custom", path: ["value"], message: "number secrets require a numeric value" });
        }
        if (value.kind === "json") {
          try {
            JSON.parse(value.value);
          } catch {
            ctx.addIssue({ code: "custom", path: ["value"], message: "json secrets require valid JSON" });
          }
        }
      })
      .parse(request.body);
    const key = body.key ?? body.name!;
    const explicitLabel = body.key ? body.name : undefined;
    const existing = await getSecret(options.db, options.workspaceId, key);
    const name = explicitLabel ?? existing?.name ?? key;
    await putSecret(
      options.db,
      options.workspaceId,
      key,
      name,
      options.secretBox.encrypt(body.value),
      body.kind,
      body.description ?? "",
      request.auth?.actor ?? "",
    );
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "secret.put",
      objectType: "secret",
      objectId: key,
      detail: { key, name },
    });
    await reply.code(201).send({ key, name, kind: body.kind, description: body.description ?? "" });
  });
  app.patch("/api/secrets/:key", async (request, reply) => {
    const { key } = z.object({ key: z.string() }).parse(request.params);
    const body = z
      .object({
        value: z.string().min(1).optional(),
        name: z.string().trim().min(1).max(120).optional(),
        description: z.string().max(2000).optional(),
      })
      .refine(
        (value) => value.value !== undefined || value.name !== undefined || value.description !== undefined,
        { message: "provide a value, name, or description" },
      )
      .parse(request.body);
    const secret = await getSecret(options.db, options.workspaceId, key);
    if (!secret) {
      await reply.code(404).send({ error: "secret not found" });
      return;
    }
    if (body.value !== undefined) {
      if (secret.kind === "number" && !Number.isFinite(Number(body.value))) {
        throw new ConnectorError("config", "number secrets require a numeric value");
      }
      if (secret.kind === "json") {
        try {
          JSON.parse(body.value);
        } catch {
          throw new ConnectorError("config", "json secrets require valid JSON");
        }
      }
    }
    const updated = await updateSecret(options.db, options.workspaceId, key, {
      ...(body.name !== undefined ? { name: body.name } : {}),
      ...(body.value !== undefined ? { encrypted: options.secretBox.encrypt(body.value) } : {}),
      ...(body.description !== undefined ? { description: body.description } : {}),
      ...(body.value !== undefined ? { updatedBy: request.auth?.actor ?? "" } : {}),
    });
    if (!updated) {
      await reply.code(404).send({ error: "secret not found" });
      return;
    }
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "secret.update",
      objectType: "secret",
      objectId: key,
      detail: { fields: Object.keys(body) },
    });
    return {
      key,
      name: body.name ?? secret.name,
      kind: secret.kind,
      description: body.description ?? secret.description,
      updated_by: body.value !== undefined ? request.auth?.actor ?? "" : secret.updated_by,
    };
  });
  app.delete("/api/secrets/:key", async (request, reply) => {
    const { key } = z.object({ key: z.string() }).parse(request.params);
    const deleted = await deleteSecret(options.db, options.workspaceId, key);
    await reply.code(deleted ? 204 : 404).send();
  });

  app.get("/api/tokens", async () => ({
    tokens: (await listApiTokens(options.db, options.workspaceId)).map((token) => ({
      id: token.id,
      name: token.name,
      role: token.role,
      created_at: token.created_at,
      last_used_at: token.last_used_at,
    })),
  }));
  app.post("/api/tokens", async (request, reply) => {
    const body = z
      .object({ name: z.string().min(1).max(120), role: z.enum(["admin", "editor", "viewer"]) })
      .parse(request.body);
    const token = `mr_${randomBytes(24).toString("base64url")}`;
    const row = await createApiToken(options.db, options.workspaceId, {
      name: body.name,
      role: body.role,
      tokenHash: hashToken(token),
    });
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "token.create",
      objectType: "token",
      objectId: row.id,
      detail: { name: row.name, role: row.role },
    });
    await reply.code(201).send({
      token,
      token_info: { id: row.id, name: row.name, role: row.role, created_at: row.created_at },
    });
  });
  app.delete("/api/tokens/:id", async (request, reply) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const deleted = await deleteApiToken(options.db, options.workspaceId, id);
    await reply.code(deleted ? 204 : 404).send();
  });

  app.get("/api/alerts", async (request) => {
    const channels = await listTriggers(options.db, options.workspaceId);
    return {
      channels: request.auth?.role === "viewer"
        ? channels.map((row) => redactSensitiveValue(row))
        : channels,
    };
  });
  app.post("/api/alerts", async (request, reply) => {
    const body = z
      .object({
        name: z.string().min(1).max(120),
        url: z.string().url(),
        events: z
          .array(z.enum([
            "job_failed",
            "schema_change",
            "connection_paused",
            "sync_succeeded",
            "quality_failed",
            "transform_failed",
            "*",
          ]))
          .default(["job_failed", "schema_change"]),
        enabled: z.boolean().default(true),
        allow_private_network: z.boolean().default(false),
      })
      .parse(request.body);
    if (body.allow_private_network && request.auth?.role !== "admin") {
      return reply.code(403).send({ error: "allow_private_network requires admin role" });
    }
    if (!/^https?:\/\//.test(body.url)) throw new ConnectorError("config", "alert url must be http(s)");
    const row = await createTrigger(options.db, options.workspaceId, {
      ...body,
      payload_format: "legacy_alert",
      created_by: request.auth?.actor ?? null,
    });
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "alert.create",
      objectType: "alert",
      objectId: row.id,
      detail: { name: row.name },
    });
    await reply.code(201).send({ channel: row });
  });
  app.delete("/api/alerts/:id", async (request, reply) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const deleted = await deleteTrigger(options.db, options.workspaceId, id);
    await reply.code(deleted ? 204 : 404).send();
  });

  app.get("/api/event-types", async () => ({ events: eventTypes() }));

  app.get("/api/transformations", async (request) => {
    const transformations = await listPayloadTransforms(options.db, options.workspaceId);
    return {
      transformations: request.auth?.role === "viewer"
        ? transformations.map((row) => redactSensitiveValue(row))
        : transformations,
    };
  });

  app.post("/api/transformations", async (request, reply) => {
    const body = payloadTransformBody.parse(request.body);
    const kind = body.kind ?? "http";
    if (
      kind === "http" &&
      request.auth?.role !== "admin" &&
      (body.allow_private_network || transformUsesWorkspaceSecrets(body.headers))
    ) {
      return reply.code(403).send({
        error: body.allow_private_network
          ? "allow_private_network requires admin role"
          : "using workspace secrets requires admin role",
      });
    }
    const url = kind === "http" ? body.url ?? "" : "";
    const headers = kind === "http" ? body.headers : {};
    const scriptSource = kind === "inline_ts" ? body.script_source ?? null : null;
    const idempotencyHeader = kind === "http" ? body.idempotency_header : "";
    await validatePayloadTransformInput(options.db, options.workspaceId, {
      kind,
      url,
      headers,
      script_source: scriptSource,
      attributes: body.attributes,
      attribute_types: body.attribute_types,
      idempotency_header: idempotencyHeader,
    });
    const row = await createPayloadTransform(options.db, options.workspaceId, {
      name: body.name,
      description: body.description ?? null,
      kind,
      url,
      headers,
      script_source: scriptSource,
      attributes: body.attributes,
      attribute_types: body.attribute_types,
      payload_format: body.payload_format,
      timeout_ms: body.timeout_ms,
      max_attempts: kind === "http" ? body.max_attempts : 1,
      max_concurrency: body.max_concurrency,
      rate_limit_per_minute: kind === "http" ? body.rate_limit_per_minute ?? null : null,
      idempotency_header: idempotencyHeader,
      allow_private_network: kind === "http" ? body.allow_private_network : false,
      enabled: body.enabled,
      created_by: request.auth?.actor ?? null,
    });
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "transformation.create",
      objectType: "transformation",
      objectId: row.id,
      detail: { name: row.name },
    });
    await reply.code(201).send({ transformation: row });
  });

  app.get("/api/transformations/:id", async (request, reply) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const row = await getPayloadTransform(options.db, options.workspaceId, id);
    if (!row) return reply.code(404).send({ error: "transformation not found" });
    const usage = await listTransformUsage(options.db, options.workspaceId, id);
    const summary = { ...row, used_by: usage.length };
    return {
      transformation: request.auth?.role === "viewer" ? redactSensitiveValue(summary) : summary,
      usage,
    };
  });

  app.get("/api/transformations/:id/executions", async (request, reply) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const transform = await getPayloadTransform(options.db, options.workspaceId, id);
    if (!transform) return reply.code(404).send({ error: "transformation not found" });
    const query = z
      .object({
        status: z.enum(["succeeded", "failed", "cancelled"]).optional(),
        connection_id: z.string().uuid().optional(),
        job_id: z.string().uuid().optional(),
        limit: z.coerce.number().int().min(1).max(200).optional(),
        offset: z.coerce.number().int().min(0).max(10_000_000).optional(),
      })
      .parse(request.query);
    const executions = await listPayloadTransformExecutions(options.db, options.workspaceId, {
      transformId: id,
      ...(query.status ? { status: query.status } : {}),
      ...(query.connection_id ? { connectionId: query.connection_id } : {}),
      ...(query.job_id ? { jobId: query.job_id } : {}),
      ...(query.limit !== undefined ? { limit: query.limit } : {}),
      ...(query.offset !== undefined ? { offset: query.offset } : {}),
    });
    return {
      executions:
        request.auth?.role === "viewer"
          ? executions.map((row) => ({ ...row, diagnostics: null }))
          : executions,
    };
  });

  app.patch("/api/transformations/:id", async (request, reply) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const body = payloadTransformPatchBody.parse(request.body ?? {});
    const existing = await getPayloadTransform(options.db, options.workspaceId, id);
    if (!existing) return reply.code(404).send({ error: "transformation not found" });
    const existingKind = existing.kind ?? "http";
    const nextKind = body.kind ?? existingKind;
    const nextUrl = nextKind === "http" ? body.url ?? existing.url : "";
    const nextHeaders = nextKind === "http" ? body.headers ?? existing.headers : {};
    const nextScriptSource =
      nextKind === "inline_ts"
        ? body.script_source === undefined
          ? existing.script_source
          : body.script_source
        : null;
    const nextAttributes = body.attributes ?? existing.attributes;
    const nextAttributeTypes = body.attribute_types ?? existing.attribute_types ?? {};
    const nextPayloadFormat = body.payload_format ?? existing.payload_format ?? "object";
    const nextIdempotencyHeader = nextKind === "http" ? body.idempotency_header ?? existing.idempotency_header : "";
    const nextPrivate = nextKind === "http" ? body.allow_private_network ?? existing.allow_private_network : false;
    const nextMaxAttempts = nextKind === "http" ? body.max_attempts ?? existing.max_attempts : 1;
    const nextRateLimit =
      nextKind === "http"
        ? body.rate_limit_per_minute === undefined
          ? existing.rate_limit_per_minute
          : body.rate_limit_per_minute
        : null;
    if (
      nextKind === "http" &&
      request.auth?.role !== "admin" &&
      (nextPrivate || transformUsesWorkspaceSecrets(existing.headers) || transformUsesWorkspaceSecrets(nextHeaders))
    ) {
      return reply.code(403).send({ error: "this transformation requires admin role" });
    }
    const schemaChanged =
      (body.kind !== undefined && nextKind !== existingKind) ||
      (body.attributes !== undefined &&
        JSON.stringify(body.attributes) !== JSON.stringify(existing.attributes)) ||
      (body.attribute_types !== undefined &&
        JSON.stringify(body.attribute_types) !== JSON.stringify(existing.attribute_types ?? {})) ||
      (body.payload_format !== undefined && body.payload_format !== existing.payload_format);
    if (body.enabled === false || schemaChanged) {
      const usage = await listTransformUsage(options.db, options.workspaceId, id);
      if (usage.length > 0) {
        return reply.code(409).send({
          error: body.enabled === false
            ? `transformation is bound to ${usage.length} stream(s); remove those bindings before disabling it`
            : `transformation is bound to ${usage.length} stream(s); remove those bindings before changing its type, input attributes, types, or payload format`,
        });
      }
    }
    if (
      body.kind !== undefined ||
      body.script_source !== undefined ||
      body.url !== undefined ||
      body.headers !== undefined ||
      body.attributes !== undefined ||
      body.attribute_types !== undefined ||
      body.idempotency_header !== undefined
    ) {
      await validatePayloadTransformInput(options.db, options.workspaceId, {
        kind: nextKind,
        url: nextUrl,
        headers: nextHeaders,
        script_source: nextScriptSource,
        attributes: nextAttributes,
        attribute_types: nextAttributeTypes,
        idempotency_header: nextIdempotencyHeader,
      });
    }
    const row = await updatePayloadTransform(options.db, options.workspaceId, id, {
      ...(body.name === undefined ? {} : { name: body.name }),
      ...(body.description === undefined ? {} : { description: body.description }),
      ...(body.kind === undefined ? {} : { kind: nextKind }),
      ...(body.url === undefined && body.kind === undefined ? {} : { url: nextUrl }),
      ...(body.headers === undefined && body.kind === undefined ? {} : { headers: nextHeaders }),
      ...(body.script_source === undefined && body.kind === undefined
        ? {}
        : { script_source: nextScriptSource }),
      ...(body.attributes === undefined ? {} : { attributes: body.attributes }),
      ...(body.attribute_types === undefined ? {} : { attribute_types: body.attribute_types }),
      ...(body.payload_format === undefined ? {} : { payload_format: nextPayloadFormat }),
      ...(body.timeout_ms === undefined ? {} : { timeout_ms: body.timeout_ms }),
      ...(body.max_attempts === undefined && body.kind === undefined ? {} : { max_attempts: nextMaxAttempts }),
      ...(body.max_concurrency === undefined ? {} : { max_concurrency: body.max_concurrency }),
      ...(body.rate_limit_per_minute === undefined && body.kind === undefined
        ? {}
        : { rate_limit_per_minute: nextRateLimit }),
      ...(body.idempotency_header === undefined && body.kind === undefined
        ? {}
        : { idempotency_header: nextIdempotencyHeader }),
      ...(body.allow_private_network === undefined && body.kind === undefined
        ? {}
        : { allow_private_network: nextPrivate }),
      ...(body.enabled === undefined ? {} : { enabled: body.enabled }),
    });
    if (!row) return reply.code(404).send({ error: "transformation not found" });
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: body.enabled === undefined
        ? "transformation.update"
        : body.enabled
          ? "transformation.enable"
          : "transformation.disable",
      objectType: "transformation",
      objectId: row.id,
      detail: { fields: Object.keys(body), name: row.name },
    });
    return { transformation: row };
  });

  app.delete("/api/transformations/:id", async (request, reply) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const row = await getPayloadTransform(options.db, options.workspaceId, id);
    if (!row) return reply.code(404).send({ error: "transformation not found" });
    const usage = await listTransformUsage(options.db, options.workspaceId, id);
    if (usage.length > 0) {
      return reply.code(409).send({
        error: `transformation is bound to ${usage.length} stream(s); remove those bindings first`,
      });
    }
    await deletePayloadTransform(options.db, options.workspaceId, id);
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "transformation.delete",
      objectType: "transformation",
      objectId: id,
      detail: { name: row.name },
    });
    await reply.code(204).send();
  });

  app.post("/api/transformations/:id/test", async (request, reply) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const row = await getPayloadTransform(options.db, options.workspaceId, id);
    if (!row) return reply.code(404).send({ error: "transformation not found" });
    if (
      (row.kind ?? "http") === "http" &&
      request.auth?.role !== "admin" &&
      (row.allow_private_network || transformUsesWorkspaceSecrets(row.headers))
    ) {
      return reply.code(403).send({ error: "this transformation requires admin role" });
    }
    const body = transformTestBody.parse(request.body ?? {});
    const mode = body.mode === "batch" ? "batch" : "row";
    const secrets = await loadSecrets(options.db, options.workspaceId);
    const decrypted = new Map<string, string>();
    for (const [name, encrypted] of secrets) {
      try {
        decrypted.set(name, options.secretBox.decrypt(encrypted));
      } catch {
        // Undecryptable secrets stay unresolved; validation reports missing references.
      }
    }
    const lookup = (name: string): string | null => decrypted.get(name) ?? null;
    const started = Date.now();
    try {
      const result = await testTransformPayload(row, mode, body.payload, { lookup });
      await recordAction(request, {
        workspaceId: options.workspaceId,
        action: "transformation.test",
        objectType: "transformation",
        objectId: id,
        detail: { ok: true, status_code: result.statusCode, mode },
      });
      return {
        ok: true,
        status_code: result.statusCode,
        duration_ms: result.durationMs,
        response: result.response,
      };
    } catch (error) {
      const secretValues = [...decrypted.values()];
      const message = redact(publicError(error), secretValues);
      const diagnostics = serializeTransformDiagnostics(error, secretValues);
      await recordAction(request, {
        workspaceId: options.workspaceId,
        action: "transformation.test",
        objectType: "transformation",
        objectId: id,
        detail: {
          ok: false,
          mode,
          duration_ms: Date.now() - started,
          ...(diagnostics
            ? { status_code: diagnostics.status_code, attempts: diagnostics.attempts }
            : {}),
        },
      });
      return {
        ok: false,
        status_code: diagnostics?.status_code ?? null,
        duration_ms: Date.now() - started,
        error: message,
        ...(diagnostics ? { diagnostics } : {}),
      };
    }
  });

  app.get("/api/triggers", async (request) => {
    const triggers = await listTriggerSummaries(options.db, options.workspaceId);
    return {
      triggers: request.auth?.role === "viewer"
        ? triggers.map((row) => redactSensitiveValue(row))
        : triggers,
    };
  });

  app.post("/api/triggers", async (request, reply) => {
    const body = triggerBody.parse(request.body);
    if (body.allow_private_network && request.auth?.role !== "admin") {
      return reply.code(403).send({ error: "allow_private_network requires admin role" });
    }
    if (
      request.auth?.role !== "admin" &&
      triggerUsesWorkspaceSecrets({
        url: body.url,
        config: body.config,
        secret_name: body.secret_name ?? null,
      })
    ) {
      return reply.code(403).send({ error: "using workspace secrets requires admin role" });
    }
    await validateTriggerInput(options.db, options.workspaceId, {
      kind: body.kind,
      url: body.url,
      config: body.config,
      secret_name: body.secret_name,
    });
    const row = await createTrigger(options.db, options.workspaceId, {
      name: body.name,
      description: body.description ?? null,
      kind: body.kind,
      url: body.url,
      config: body.config as JsonObject,
      payload_format: body.payload_format,
      secret_name: body.secret_name ?? null,
      timeout_ms: body.timeout_ms,
      max_attempts: body.max_attempts,
      allow_private_network: body.allow_private_network,
      enabled: body.enabled,
      created_by: request.auth?.actor ?? null,
    });
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "trigger.create",
      objectType: "trigger",
      objectId: row.id,
      detail: { name: row.name, kind: row.kind },
    });
    await reply.code(201).send({ trigger: row });
  });

  app.get("/api/triggers/:id", async (request, reply) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const trigger = await getTrigger(options.db, options.workspaceId, id);
    if (!trigger) return reply.code(404).send({ error: "trigger not found" });
    const summaries = await listTriggerSummaries(options.db, options.workspaceId);
    const summary = summaries.find((row) => row.id === id) ?? trigger;
    return {
      trigger: request.auth?.role === "viewer" ? redactSensitiveValue(summary) : summary,
      usage: await listTriggerUsage(options.db, options.workspaceId, id),
    };
  });

  app.patch("/api/triggers/:id", async (request, reply) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const body = triggerPatchBody.parse(request.body ?? {});
    const existing = await getTrigger(options.db, options.workspaceId, id);
    if (!existing) return reply.code(404).send({ error: "trigger not found" });
    const nextUrl = body.url ?? existing.url;
    const nextConfig = (body.config ?? (existing.config as Record<string, unknown>)) as JsonObject;
    const nextSecretName = body.secret_name === undefined ? existing.secret_name : body.secret_name;
    if (request.auth?.role !== "admin") {
      if (body.allow_private_network ?? existing.allow_private_network) {
        return reply.code(403).send({ error: "private-network triggers require admin role" });
      }
      if (
        triggerUsesWorkspaceSecrets(existing) ||
        triggerUsesWorkspaceSecrets({ url: nextUrl, config: nextConfig, secret_name: nextSecretName })
      ) {
        return reply.code(403).send({ error: "this trigger requires admin role" });
      }
    }

    if (
      body.kind !== undefined ||
      body.url !== undefined ||
      body.config !== undefined ||
      body.secret_name !== undefined
    ) {
      await validateTriggerInput(options.db, options.workspaceId, {
        kind: body.kind ?? existing.kind,
        url: nextUrl,
        config: nextConfig as Record<string, unknown>,
        secret_name: nextSecretName,
      });
    }

    const row = await updateTrigger(options.db, options.workspaceId, id, {
      ...(body.name === undefined ? {} : { name: body.name }),
      ...(body.description === undefined ? {} : { description: body.description }),
      ...(body.kind === undefined ? {} : { kind: body.kind }),
      ...(body.url === undefined ? {} : { url: body.url }),
      ...(body.config === undefined ? {} : { config: body.config as JsonObject }),
      ...(body.payload_format === undefined ? {} : { payload_format: body.payload_format }),
      ...(body.secret_name === undefined ? {} : { secret_name: body.secret_name }),
      ...(body.timeout_ms === undefined ? {} : { timeout_ms: body.timeout_ms }),
      ...(body.max_attempts === undefined ? {} : { max_attempts: body.max_attempts }),
      ...(body.allow_private_network === undefined
        ? {}
        : { allow_private_network: body.allow_private_network }),
      ...(body.enabled === undefined ? {} : { enabled: body.enabled }),
    });
    if (!row) return reply.code(404).send({ error: "trigger not found" });
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: body.enabled === undefined ? "trigger.update" : body.enabled ? "trigger.enable" : "trigger.disable",
      objectType: "trigger",
      objectId: row.id,
      detail: { fields: Object.keys(body), name: row.name },
    });
    return { trigger: row };
  });

  app.delete("/api/triggers/:id", async (request, reply) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const trigger = await getTrigger(options.db, options.workspaceId, id);
    if (!trigger) return reply.code(404).send({ error: "trigger not found" });
    await deleteTrigger(options.db, options.workspaceId, id);
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "trigger.delete",
      objectType: "trigger",
      objectId: id,
      detail: { name: trigger.name },
    });
    await reply.code(204).send();
  });

  app.get("/api/triggers/:id/connections", async (request, reply) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const trigger = await getTrigger(options.db, options.workspaceId, id);
    if (!trigger) return reply.code(404).send({ error: "trigger not found" });
    return { connections: await listTriggerUsage(options.db, options.workspaceId, id) };
  });

  app.get("/api/triggers/:id/deliveries", async (request, reply) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const query = z
      .object({
        status: deliveryStatusSchema.optional(),
        event_type: z.string().min(1).max(120).optional(),
        limit: z.coerce.number().int().min(1).max(200).default(50),
        offset: z.coerce.number().int().min(0).default(0),
      })
      .parse(request.query);
    const trigger = await getTrigger(options.db, options.workspaceId, id);
    if (!trigger) return reply.code(404).send({ error: "trigger not found" });
    return listDeliveries(options.db, options.workspaceId, {
      triggerId: id,
      ...(query.status === undefined ? {} : { status: query.status }),
      ...(query.event_type === undefined ? {} : { eventType: query.event_type }),
      limit: query.limit,
      offset: query.offset,
    });
  });

  app.post("/api/triggers/:id/deliveries/:deliveryId/replay", async (request, reply) => {
    const params = z
      .object({ id: z.string().uuid(), deliveryId: z.string().uuid() })
      .parse(request.params);
    const trigger = await getTrigger(options.db, options.workspaceId, params.id);
    if (!trigger) return reply.code(404).send({ error: "trigger not found" });
    if (
      (trigger.allow_private_network || triggerUsesWorkspaceSecrets(trigger)) &&
      request.auth?.role !== "admin"
    ) {
      return reply.code(403).send({ error: "this trigger requires admin role" });
    }
    const replayed = await replayDelivery(
      options.db,
      options.workspaceId,
      params.id,
      params.deliveryId,
    );
    if (!replayed) return reply.code(404).send({ error: "delivery not found or not replayable" });
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "trigger.replay",
      objectType: "trigger",
      objectId: params.id,
      detail: { delivery_id: params.deliveryId },
    });
    return { replayed: true };
  });

  app.post("/api/triggers/:id/test", async (request, reply) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const trigger = await getTrigger(options.db, options.workspaceId, id);
    if (!trigger) return reply.code(404).send({ error: "trigger not found" });
    if (
      (trigger.allow_private_network || triggerUsesWorkspaceSecrets(trigger)) &&
      request.auth?.role !== "admin"
    ) {
      return reply.code(403).send({ error: "this trigger requires admin role" });
    }
    const result = await deliverEvent(
      { db: options.db, secretBox: options.secretBox },
      testDeliveryContext(options.workspaceId, trigger),
    );
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "trigger.test",
      objectType: "trigger",
      objectId: id,
      detail: { ok: result.ok, status_code: result.statusCode },
    });
    return {
      ok: result.ok,
      status_code: result.statusCode,
      duration_ms: result.durationMs,
      error: result.error,
    };
  });

  app.get("/api/connections/:id/triggers", async (request, reply) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const connection = await getConnectionBundle(options.db, options.workspaceId, id);
    if (!connection) return reply.code(404).send({ error: "connection not found" });
    const triggers = await listTriggerSummaries(options.db, options.workspaceId);
    return {
      bindings: await listConnectionBindings(options.db, options.workspaceId, id),
      triggers: request.auth?.role === "viewer"
        ? triggers.map((row) => redactSensitiveValue(row))
        : triggers,
    };
  });

  app.put("/api/connections/:id/triggers", async (request, reply) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const connection = await getConnectionBundle(options.db, options.workspaceId, id);
    if (!connection) return reply.code(404).send({ error: "connection not found" });
    const body = triggerBindingsBody.parse(request.body);
    if (request.auth?.role !== "admin") {
      const triggers = await listTriggers(options.db, options.workspaceId);
      const restrictedIds = new Set(
        triggers
          .filter((trigger) => trigger.allow_private_network || triggerUsesWorkspaceSecrets(trigger))
          .map((trigger) => trigger.id),
      );
      if (body.bindings.some((binding) => restrictedIds.has(binding.trigger_id))) {
        return reply.code(403).send({ error: "this trigger requires admin role" });
      }
    }
    const bindings = await replaceConnectionBindings(
      options.db,
      options.workspaceId,
      id,
      body.bindings,
    ).catch((error: unknown) => {
      throw new ConnectorError("config", error instanceof Error ? error.message : String(error));
    });
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "connection.triggers.update",
      objectType: "connection",
      objectId: id,
      detail: {
        bindings: body.bindings.map((binding) => ({
          trigger_id: binding.trigger_id,
          events: binding.events.join(","),
          has_filters: Boolean(binding.filters && Object.keys(binding.filters).length > 0),
        })),
      },
    });
    return { bindings };
  });

  app.get("/api/connections/:id/inbound-triggers", async (request, reply) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const connection = await getConnectionBundle(options.db, options.workspaceId, id);
    if (!connection) return reply.code(404).send({ error: "connection not found" });
    return { inbound: await listInboundTriggers(options.db, options.workspaceId, id) };
  });

  app.post("/api/connections/:id/inbound-triggers", async (request, reply) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const connection = await getConnectionBundle(options.db, options.workspaceId, id);
    if (!connection) return reply.code(404).send({ error: "connection not found" });
    const body = inboundCreateSchema.parse(request.body);
    const created = await createInboundTrigger(options.db, options.workspaceId, id, {
      ...body,
      created_by: request.auth?.actor ?? null,
    }).catch((error: unknown) => {
      throw new ConnectorError("config", error instanceof Error ? error.message : String(error));
    });
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "inbound.create",
      objectType: "inbound",
      objectId: created.inbound.id,
      detail: {
        name: created.inbound.name,
        connection_id: id,
        rate_limit_per_minute: created.inbound.rate_limit_per_minute,
      },
    });
    await reply.code(201).send({ inbound: created.inbound, token: created.token });
  });

  app.patch("/api/inbound-triggers/:id", async (request, reply) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const body = inboundUpdateSchema.parse(request.body);
    const updated = await updateInboundTrigger(options.db, options.workspaceId, id, body);
    if (!updated) return reply.code(404).send({ error: "inbound trigger not found" });
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: body.enabled === undefined ? "inbound.update" : body.enabled ? "inbound.enable" : "inbound.disable",
      objectType: "inbound",
      objectId: id,
      detail: { fields: Object.keys(body), name: updated.name },
    });
    return { inbound: updated };
  });

  app.delete("/api/inbound-triggers/:id", async (request, reply) => {
    const { id } = z.object({ id: z.string().uuid() }).parse(request.params);
    const inbound = await getInboundTrigger(options.db, options.workspaceId, id);
    if (!inbound) return reply.code(404).send({ error: "inbound trigger not found" });
    await deleteInboundTrigger(options.db, options.workspaceId, id);
    await recordAction(request, {
      workspaceId: options.workspaceId,
      action: "inbound.delete",
      objectType: "inbound",
      objectId: id,
      detail: { name: inbound.name },
    });
    await reply.code(204).send();
  });

  app.post("/api/inbound/:name", async (request, reply) => {
    const { name } = z.object({ name: z.string().min(1).max(120) }).parse(request.params);
    const header = request.headers.authorization;
    const token = header?.startsWith("Bearer ") ? header.slice("Bearer ".length) : undefined;
    if (!token) {
      return reply.code(401).header("www-authenticate", "Bearer").send({ error: "token required" });
    }
    const inbound = await findInboundByName(options.db, options.workspaceId, name);
    if (!inbound || !inbound.enabled) {
      return reply.code(404).send({ error: "inbound trigger not found" });
    }
    if (!verifyInboundToken(token, inbound.token_hash)) {
      return reply.code(401).header("www-authenticate", "Bearer").send({ error: "invalid token" });
    }

    const rawKey = request.headers["idempotency-key"];
    const idempotencyKey =
      typeof rawKey === "string" && rawKey.trim() ? rawKey.trim().slice(0, 200) : randomUUID();
    const result = await acceptInboundRequest(options.db, {
      workspaceId: options.workspaceId,
      inboundId: inbound.id,
      connectionId: inbound.connection_id,
      rateLimitPerMinute: inbound.rate_limit_per_minute,
      idempotencyKey,
    });
    if (result.status === "existing") {
      return reply.code(200).send({ job_id: result.jobId, existing: true });
    }
    if (result.status === "in_progress") {
      return reply.code(409).send({ error: "request in progress" });
    }
    if (result.status === "rate_limited") {
      return reply.code(429).header("retry-after", "60").send({ error: "rate limit exceeded" });
    }
    return reply.code(202).send({ job_id: result.jobId, existing: result.existing });
  });

  app.get("/api/audit/filters", async () => {
    await flushAuditUpdates(options.db);
    return listAuditFilterOptions(options.db, options.workspaceId);
  });

  app.get("/api/audit", async (request) => {
    await flushAuditUpdates(options.db);
    const query = z
      .object({
        limit: z.coerce.number().int().min(1).max(200).default(100),
        offset: z.coerce.number().int().min(0).default(0),
        actor: z
          .union([
            z.string().min(1).max(200),
            z.array(z.string().min(1).max(200)).min(1).max(100),
          ])
          .optional(),
        action: z
          .union([
            z.string().min(1).max(200),
            z.array(z.string().min(1).max(200)).min(1).max(100),
          ])
          .optional(),
        objectType: z.string().min(1).max(100).optional(),
        objectId: z.string().min(1).max(200).optional(),
        status: z.coerce.number().int().min(100).max(599).optional(),
        from: z.coerce.date().optional(),
        to: z.coerce.date().optional(),
      })
      .parse(request.query);
    const page = await listAudit(options.db, options.workspaceId, query);
    return {
      audit: page.audit,
      has_more: page.hasMore,
      next_offset: query.offset + page.audit.length,
    };
  });

  app.get("/api/usage", async (request) => {
    const query = z
      .object({ days: z.coerce.number().int().min(1).max(365).default(30) })
      .parse(request.query);
    const rows = await options.db.query<{
      id: string;
      name: string;
      jobs: number;
      succeeded: number;
      failed: number;
      active: number;
      records: string;
      bytes: string;
      runtime_seconds: number;
    }>(
      `with recent_jobs as (
         select * from jobs
         where workspace_id = $1 and created_at >= now() - ($2::int * interval '1 day')
       ), job_counts as (
         select connection_id, count(*)::int as jobs,
                count(*) filter (where status = 'succeeded')::int as succeeded,
                count(*) filter (where status = 'failed')::int as failed,
                count(*) filter (where status in ('pending', 'claimed', 'running'))::int as active
         from recent_jobs group by connection_id
       ), attempt_usage as (
         select j.connection_id,
                coalesce(sum(a.records), 0)::text as records,
                coalesce(sum(a.bytes), 0)::text as bytes,
                coalesce(sum(extract(epoch from (coalesce(a.finished_at, now()) - a.started_at))), 0)::float8 as runtime_seconds
         from recent_jobs j join attempts a on a.job_id = j.id
         group by j.connection_id
       )
       select c.id, c.name,
              coalesce(j.jobs, 0) as jobs, coalesce(j.succeeded, 0) as succeeded,
              coalesce(j.failed, 0) as failed, coalesce(j.active, 0) as active,
              coalesce(a.records, '0') as records, coalesce(a.bytes, '0') as bytes,
              coalesce(a.runtime_seconds, 0) as runtime_seconds
       from connections c
       left join job_counts j on j.connection_id = c.id
       left join attempt_usage a on a.connection_id = c.id
       where c.workspace_id = $1
       order by coalesce(a.bytes, '0')::numeric desc, c.name`,
      [options.workspaceId, query.days],
    );
    const rate = Number(process.env.GASBYTE_COST_PER_GB ?? 0);
    const connections = rows.rows.map((row) => {
      const bytes = Number(row.bytes);
      return {
        ...row,
        records: Number(row.records),
        bytes,
        estimated_cost: rate > 0 ? (bytes / 1_000_000_000) * rate : null,
      };
    });
    const totals = connections.reduce(
      (sum, row) => ({
        jobs: sum.jobs + row.jobs,
        records: sum.records + row.records,
        bytes: sum.bytes + row.bytes,
        runtime_seconds: sum.runtime_seconds + row.runtime_seconds,
        estimated_cost: sum.estimated_cost + (row.estimated_cost ?? 0),
      }),
      { jobs: 0, records: 0, bytes: 0, runtime_seconds: 0, estimated_cost: 0 },
    );
    return { window_days: query.days, rate_per_gb: rate > 0 ? rate : null, connections, totals };
  });

  const webRoot = options.webRoot ?? join(process.cwd(), "web/dist");
  if (existsSync(webRoot)) {
    await app.register(fastifyStatic, { root: webRoot, prefix: "/" });
    app.setNotFoundHandler(async (request, reply) => {
      if (request.url.startsWith("/api/")) {
        await reply.code(404).send({ error: "not found" });
        return;
      }
      await reply.sendFile("index.html");
    });
  }

  return app;
}

