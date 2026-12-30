import type { FastifyRequest } from "fastify";
import type { Db } from "../db/client.ts";
import type { JsonObject, JsonValue } from "../core/types.ts";
import {
  audit,
  updateAuditAction,
  type AuditActionUpdate,
  type AuditInput,
} from "../db/repo.ts";

declare module "fastify" {
  interface FastifyRequest {
    auditId?: number;
    auditFinalized?: boolean;
  }
}

const ROUTE_ACTIONS: Record<string, string> = {
  "GET /api/alerts": "alert.list",
  "GET /api/audit": "audit.list",
  "GET /api/audit/filters": "audit.filters",
  "GET /api/auth/config": "auth.config",
  "GET /api/auth/me": "auth.me",
  "GET /api/connections": "connection.list",
  "GET /api/connections/:id": "connection.read",
  "GET /api/connections/:id/quality": "quality.list",
  "GET /api/connections/:id/transforms": "transform.list",
  "GET /api/connections/:id/triggers": "connection.triggers.list",
  "PUT /api/connections/:id/triggers": "connection.triggers.update",
  "GET /api/connections/:id/inbound-triggers": "connection.inbound.list",
  "POST /api/connections/:id/inbound-triggers": "connection.inbound.create",
  "PATCH /api/inbound-triggers/:id": "inbound.update",
  "DELETE /api/inbound-triggers/:id": "inbound.delete",
  "POST /api/inbound/:name": "inbound.trigger",
  "GET /api/event-types": "event.type.list",
  "GET /api/transformations": "transformation.list",
  "POST /api/transformations": "transformation.create",
  "GET /api/transformations/:id": "transformation.read",
  "GET /api/transformations/:id/executions": "transformation.executions",
  "PATCH /api/transformations/:id": "transformation.update",
  "DELETE /api/transformations/:id": "transformation.delete",
  "POST /api/transformations/:id/test": "transformation.test",
  "POST /api/connections/:id/streams/:namespace/:stream/transformation/preview": "transformation.preview",
  "POST /api/sources/:id/streams/:namespace/:stream/transformation/preview": "transformation.preview",
  "GET /api/triggers": "trigger.list",
  "POST /api/triggers": "trigger.create",
  "GET /api/triggers/:id": "trigger.read",
  "PATCH /api/triggers/:id": "trigger.update",
  "DELETE /api/triggers/:id": "trigger.delete",
  "GET /api/triggers/:id/connections": "trigger.connections",
  "GET /api/triggers/:id/deliveries": "trigger.deliveries",
  "POST /api/triggers/:id/deliveries/:deliveryId/replay": "trigger.replay",
  "POST /api/triggers/:id/test": "trigger.test",
  "GET /api/connectors": "connector.list",
  "GET /api/connectors/:name": "connector.read",
  "GET /api/destinations": "destination.list",
  "GET /api/destinations/:id": "destination.read",
  "GET /api/jobs": "job.list",
  "GET /api/jobs/:id": "job.read",
  "GET /api/jobs/stats": "job.stats",
  "GET /api/jobs/:id/events": "job.events",
  "GET /api/jobs/:id/logs": "job.logs",
  "GET /api/jobs/:id/logs/download": "job.logs.download",
  "GET /api/lineage": "lineage.read",
  "GET /api/openapi.json": "api.description",
  "GET /api/quality/results": "quality.result.list",
  "GET /api/secrets": "secret.list",
  "GET /api/sources": "source.list",
  "GET /api/sources/:id": "source.read",
  "GET /api/tokens": "token.list",
  "GET /api/usage": "usage.read",
  "POST /api/alerts": "alert.create",
  "POST /api/connections": "connection.create",
  "POST /api/connections/:id/check": "connection.check",
  "POST /api/connections/:id/discover": "connection.discover",
  "POST /api/connections/:id/quality": "quality.create",
  "POST /api/connections/:id/quality/run": "quality.run",
  "POST /api/connections/:id/schema/apply": "connection.schema.apply",
  "POST /api/connections/:id/streams": "connection.stream.add",
  "POST /api/connections/:id/streams/:namespace/:stream/refresh": "connection.stream.refresh",
  "DELETE /api/connections/:id/streams/:namespace/:stream": "connection.stream.remove",
  "POST /api/connections/:id/sync": "connection.sync",
  "POST /api/connections/:id/transforms": "transform.create",
  "POST /api/connections/:id/transforms/run": "transform.run",
  "POST /api/transforms/:id/run": "transform.run",
  "POST /api/connectors": "connector.create",
  "POST /api/connectors/:name/check": "connector.check",
  "POST /api/connectors/:name/options": "connector.options",
  "POST /api/connectors/:name/test": "connector.test",
  "POST /api/destinations": "destination.create",
  "POST /api/jobs/:id/cancel": "job.cancel",
  "POST /api/secrets": "secret.put",
  "POST /api/sources": "source.create",
  "POST /api/sources/:id/discover": "source.discover",
  "POST /api/tokens": "token.create",
  "PUT /api/destinations/:id": "destination.update",
  "PUT /api/sources/:id": "source.update",
  "PATCH /api/connections/:id": "connection.update",
  "PATCH /api/connections/:id/streams/:namespace/:stream": "connection.stream.update",
  "PATCH /api/quality/:id": "quality.update",
  "PATCH /api/transforms/:id": "transform.update",
  "DELETE /api/alerts/:id": "alert.delete",
  "DELETE /api/connections/:id": "connection.delete",
  "DELETE /api/connectors/:name": "connector.delete",
  "DELETE /api/destinations/:id": "destination.delete",
  "DELETE /api/quality/:id": "quality.delete",
  "DELETE /api/secrets/:key": "secret.delete",
  "PATCH /api/secrets/:key": "secret.update",
  "DELETE /api/sources/:id": "source.delete",
  "DELETE /api/tokens/:id": "token.delete",
  "DELETE /api/transforms/:id": "transform.delete",
};

const OBJECT_TYPES: Record<string, string> = {
  alerts: "alert",
  audit: "audit",
  auth: "auth",
  connections: "connection",
  connectors: "connector",
  destinations: "destination",
  "event-types": "event",
  inbound: "inbound",
  "inbound-triggers": "inbound",
  transformations: "transformation",
  triggers: "trigger",
  jobs: "job",
  lineage: "lineage",
  "openapi.json": "api",
  quality: "quality_check",
  secrets: "secret",
  sources: "source",
  tokens: "token",
  transforms: "transform",
  usage: "usage",
};

const SENSITIVE_KEY = /(token|secret|password|authorization|cookie|api[_-]?key|private)/i;

export function auditRoutePath(request: FastifyRequest): string {
  return request.routeOptions.url || request.url.split("?")[0] || "/api";
}

export function isAuditExempt(path: string): boolean {
  return path === "/api/health" || path === "/api/ready" || path === "/api/metrics";
}

export function isMutationMethod(method: string): boolean {
  return method !== "GET" && method !== "HEAD" && method !== "OPTIONS";
}

export function auditActionName(method: string, path: string): string {
  return (
    ROUTE_ACTIONS[`${method} ${path}`] ??
    (method === "GET" || method === "HEAD"
      ? "api.read"
      : method === "DELETE"
        ? "api.delete"
        : method === "PUT" || method === "PATCH"
          ? "api.update"
          : "api.request")
  );
}

function auditObject(
  path: string,
  params: Record<string, unknown>,
): { objectType: string; objectId: string | null } {
  const segments = path.split("/").filter(Boolean);
  const resource = segments[1] ?? "api";
  if (resource === "connections" && segments[3] === "streams") {
    const namespace = params.namespace;
    const stream = params.stream;
    return {
      objectType: "stream",
      objectId:
        typeof namespace === "string" && typeof stream === "string"
          ? `${namespace}.${stream}`
          : null,
    };
  }
  const id = params.id ?? params.key ?? params.name;
  return {
    objectType: OBJECT_TYPES[resource] ?? resource,
    objectId: typeof id === "string" ? id : null,
  };
}

function redactValue(value: unknown, depth = 0): JsonValue {
  if (depth > 4) return "[truncated]";
  if (value === null || typeof value === "string" || typeof value === "number" || typeof value === "boolean") {
    return value;
  }
  if (typeof value === "bigint") return value.toString();
  if (Array.isArray(value)) return value.slice(0, 50).map((item) => redactValue(item, depth + 1));
  if (typeof value === "object") {
    const result: JsonObject = {};
    for (const [key, item] of Object.entries(value as Record<string, unknown>)) {
      result[key] = SENSITIVE_KEY.test(key) ? "[redacted]" : redactValue(item, depth + 1);
    }
    return result;
  }
  return String(value);
}

function requestDetail(request: FastifyRequest): JsonObject | null {
  const detail: JsonObject = {};
  const query = redactValue(request.query);
  if (query && typeof query === "object" && !Array.isArray(query) && Object.keys(query).length > 0) {
    detail.query = query;
  }
  const params = redactValue(request.params);
  if (params && typeof params === "object" && !Array.isArray(params) && Object.keys(params).length > 0) {
    detail.params = params;
  }
  const body = request.body;
  if (body && typeof body === "object" && !Array.isArray(body)) {
    const fields = Object.keys(body as Record<string, unknown>);
    if (fields.length > 0) detail.fields = fields;
  }
  return Object.keys(detail).length > 0 ? detail : null;
}

function requestAuditInput(
  request: FastifyRequest,
  authMode: string,
  workspaceId?: string | null,
): AuditInput {
  const path = auditRoutePath(request);
  const object = auditObject(path, request.params as Record<string, unknown>);
  return {
    workspaceId,
    actor: request.auth?.actor ?? "anonymous",
    role: request.auth?.role ?? null,
    authMode,
    action: auditActionName(request.method, path),
    objectType: object.objectType,
    objectId: object.objectId,
    detail: requestDetail(request),
    method: request.method,
    path,
    requestId: request.id,
  };
}

/** Insert the request-level audit row before the handler runs. */
export async function beginRequestAudit(
  db: Db,
  request: FastifyRequest,
  authMode: string,
  workspaceId: string,
): Promise<number> {
  return audit(db, requestAuditInput(request, authMode, workspaceId));
}

/** Fallback for requests rejected before the preHandler (auth, 403, 404). */
export async function recordFallbackAudit(
  db: Db,
  request: FastifyRequest,
  authMode: string,
  workspaceId: string,
  status: number,
  durationMs: number,
): Promise<number> {
  request.auditFinalized = true;
  return audit(db, {
    ...requestAuditInput(request, authMode, workspaceId),
    status,
    durationMs,
  });
}

export interface RequestAuditUpdate extends AuditActionUpdate {
  workspaceId?: string | null;
}

/** Enrich the already-inserted request row with the handler's semantic action. */
export async function recordRequestAction(
  db: Db,
  request: FastifyRequest,
  authMode: string,
  input: RequestAuditUpdate,
): Promise<void> {
  if (!request.auditId) {
    request.auditId = await audit(db, {
      ...requestAuditInput(request, authMode, input.workspaceId),
      action: input.action ?? auditActionName(request.method, auditRoutePath(request)),
      objectType: input.objectType ?? null,
      objectId: input.objectId ?? null,
      detail: input.detail ?? null,
    });
    return;
  }
  await updateAuditAction(db, request.auditId, input);
}
