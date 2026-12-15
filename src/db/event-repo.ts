import { randomUUID } from "node:crypto";
import type { Db, QueryResult, QueryResultRow } from "./client.ts";
import type { JsonObject, JsonValue } from "../core/types.ts";
import { NOTIFY_CHANNELS, notify } from "./notify.ts";
import {
  eventMatchesFilters,
  eventPatternMatches,
  isEventType,
  parseEventFilters,
  validateEventPatterns,
  type EventFilters,
  type EventType,
  type PendingEvent,
} from "../core/events.ts";

export interface Queryable {
  query<T extends QueryResultRow = QueryResultRow>(
    text: string,
    values?: unknown[],
  ): Promise<QueryResult<T>>;
}

export interface TriggerRow {
  id: string;
  workspace_id: string;
  name: string;
  description: string | null;
  kind: string;
  url: string;
  events: string[];
  config: JsonObject;
  payload_format: "cloudevents" | "legacy_alert";
  secret_name: string | null;
  timeout_ms: number;
  max_attempts: number;
  allow_private_network: boolean;
  enabled: boolean;
  disabled_reason: string | null;
  created_by: string | null;
  created_at: Date;
  updated_at: Date;
}

export interface ConnectionTriggerRow {
  workspace_id: string;
  connection_id: string;
  trigger_id: string;
  events: string[];
  filters: EventFilters;
  payload: JsonObject;
  enabled: boolean;
  created_at: Date;
  updated_at: Date;
}

export interface TriggerUsage {
  connection_id: string;
  connection_name: string;
  events: string[];
  enabled: boolean;
}

export interface TriggerSummary extends TriggerRow {
  used_by: number;
  pending_deliveries: number;
  dead_deliveries: number;
  last_delivery_at: Date | null;
}

export interface DeliveryRow {
  id: string;
  workspace_id: string;
  trigger_id: string;
  event_id: string;
  status: "pending" | "delivering" | "delivered" | "failed" | "dead";
  attempts: number;
  next_attempt_at: Date;
  locked_until: Date | null;
  last_status_code: number | null;
  last_error: string | null;
  duration_ms: number | null;
  created_at: Date;
  finished_at: Date | null;
}

export interface DeliveryContext extends DeliveryRow {
  trigger_name: string;
  trigger_kind: string;
  trigger_url: string;
  trigger_config: JsonObject;
  trigger_secret_name: string | null;
  trigger_payload_format: "cloudevents" | "legacy_alert";
  trigger_timeout_ms: number;
  trigger_max_attempts: number;
  trigger_allow_private_network: boolean;
  binding_payload: JsonObject | null;
  event_type: EventType;
  event_data: JsonObject;
  event_occurred_at: Date;
  event_connection_id: string | null;
  event_connection_name: string | null;
  event_job_id: string | null;
  event_workspace_id: string;
}

export interface CreateTriggerInput {
  name: string;
  description?: string | null;
  kind?: string;
  url: string;
  events?: string[];
  config?: JsonObject;
  payload_format?: "cloudevents" | "legacy_alert";
  secret_name?: string | null;
  timeout_ms?: number;
  max_attempts?: number;
  allow_private_network?: boolean;
  enabled?: boolean;
  created_by?: string | null;
}

export interface UpdateTriggerInput {
  name?: string;
  description?: string | null;
  kind?: string;
  url?: string;
  events?: string[];
  config?: JsonObject;
  payload_format?: "cloudevents" | "legacy_alert";
  secret_name?: string | null;
  timeout_ms?: number;
  max_attempts?: number;
  allow_private_network?: boolean;
  enabled?: boolean;
  disabled_reason?: string | null;
}

export async function createTrigger(
  db: Db,
  workspaceId: string,
  input: CreateTriggerInput,
): Promise<TriggerRow> {
  const events = input.events ?? [];
  if (events.length > 0) validateEventPatterns(events);
  const row = await db.query<TriggerRow>(
    `insert into alert_channels
       (id, workspace_id, name, description, kind, url, events, config, payload_format,
        secret_name, timeout_ms, max_attempts, allow_private_network, enabled, created_by)
     values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
     returning *`,
    [
      randomUUID(),
      workspaceId,
      input.name,
      input.description ?? null,
      input.kind ?? "http",
      input.url,
      events,
      input.config ?? {},
      input.payload_format ?? "cloudevents",
      input.secret_name ?? null,
      input.timeout_ms ?? 10_000,
      input.max_attempts ?? 8,
      input.allow_private_network ?? false,
      input.enabled ?? true,
      input.created_by ?? null,
    ],
  );
  return row.rows[0]!;
}

export async function listTriggers(db: Db, workspaceId: string): Promise<TriggerRow[]> {
  return (
    await db.query<TriggerRow>("select * from alert_channels where workspace_id = $1 order by name", [
      workspaceId,
    ])
  ).rows;
}

export async function getTrigger(db: Db, workspaceId: string, id: string): Promise<TriggerRow | null> {
  const row = await db.query<TriggerRow>(
    "select * from alert_channels where workspace_id = $1 and id = $2",
    [workspaceId, id],
  );
  return row.rows[0] ?? null;
}

export async function updateTrigger(
  db: Db,
  workspaceId: string,
  id: string,
  patch: UpdateTriggerInput,
): Promise<TriggerRow | null> {
  const sets: string[] = [];
  const values: unknown[] = [workspaceId, id];
  const add = (column: string, value: unknown): void => {
    values.push(value);
    sets.push(`${column} = $${values.length}`);
  };
  if (patch.name !== undefined) add("name", patch.name);
  if (patch.description !== undefined) add("description", patch.description);
  if (patch.kind !== undefined) add("kind", patch.kind);
  if (patch.url !== undefined) add("url", patch.url);
  if (patch.events !== undefined) {
    if (patch.events.length > 0) validateEventPatterns(patch.events);
    add("events", patch.events);
  }
  if (patch.config !== undefined) add("config", patch.config);
  if (patch.payload_format !== undefined) add("payload_format", patch.payload_format);
  if (patch.secret_name !== undefined) add("secret_name", patch.secret_name);
  if (patch.timeout_ms !== undefined) add("timeout_ms", patch.timeout_ms);
  if (patch.max_attempts !== undefined) add("max_attempts", patch.max_attempts);
  if (patch.allow_private_network !== undefined) add("allow_private_network", patch.allow_private_network);
  if (patch.enabled !== undefined) add("enabled", patch.enabled);
  if (patch.disabled_reason !== undefined) add("disabled_reason", patch.disabled_reason);
  if (sets.length === 0) return getTrigger(db, workspaceId, id);
  add("updated_at", new Date());
  return db.transaction(async (client) => {
    const row = await client.query<TriggerRow>(
      `update alert_channels set ${sets.join(", ")}
       where workspace_id = $1 and id = $2 returning *`,
      values,
    );
    const updated = row.rows[0] ?? null;
    if (updated && patch.enabled === false) {
      await client.query(
        `update event_deliveries
         set status = 'dead', locked_until = null,
             last_error = coalesce(last_error, 'trigger_disabled'), finished_at = now()
         where trigger_id = $1 and status in ('pending', 'failed')`,
        [id],
      );
    }
    if (updated && patch.enabled === true) {
      await notify(client, NOTIFY_CHANNELS.events);
    }
    return updated;
  });
}

export async function deleteTrigger(db: Db, workspaceId: string, id: string): Promise<boolean> {
  const result = await db.query("delete from alert_channels where workspace_id = $1 and id = $2", [
    workspaceId,
    id,
  ]);
  return (result.rowCount ?? 0) > 0;
}

export async function disableTrigger(
  db: Db,
  workspaceId: string,
  id: string,
  reason: string,
): Promise<boolean> {
  return db.transaction(async (client) => {
    const result = await client.query(
      `update alert_channels
       set enabled = false, disabled_reason = $3, updated_at = now()
       where workspace_id = $1 and id = $2 and enabled`,
      [workspaceId, id, reason],
    );
    if ((result.rowCount ?? 0) === 0) return false;
    await client.query(
      `update event_deliveries
       set status = 'dead', locked_until = null,
           last_error = coalesce(last_error, 'trigger_disabled'), finished_at = now()
       where trigger_id = $1 and status in ('pending', 'failed')`,
      [id],
    );
    return true;
  });
}

function parsePayloadTemplate(value: unknown, label: string): JsonValue {
  if (typeof value === "string") return value;
  if (value !== null && typeof value === "object") return value as JsonValue;
  throw new Error(`${label} must be a string or JSON object`);
}

/**
 * Validate a per-connection payload override. `templates` maps an event type or
 * pattern (plus `default`) to either a message string or a JSON template.
 * `message_key` selects the top-level JSON field used for message strings.
 */
export function parseBindingPayload(value: unknown): JsonObject {
  if (value === undefined || value === null) return {};
  if (typeof value !== "object" || Array.isArray(value)) {
    throw new Error("payload must be an object");
  }
  const input = value as Record<string, unknown>;
  const parsed: JsonObject = {};

  if (input.message_key !== undefined) {
    const key = typeof input.message_key === "string" ? input.message_key.trim() : "";
    if (!key || key.length > 120 || /\s/.test(key)) {
      throw new Error("payload.message_key must be a non-empty key without whitespace (max 120)");
    }
    parsed.message_key = key;
  }

  if (input.templates !== undefined) {
    if (input.templates === null || typeof input.templates !== "object" || Array.isArray(input.templates)) {
      throw new Error("payload.templates must be an object");
    }
    const templates: JsonObject = {};
    for (const [key, template] of Object.entries(input.templates as Record<string, unknown>)) {
      if (key !== "default") validateEventPatterns([key]);
      templates[key] = parsePayloadTemplate(template, `payload.templates.${key}`);
    }
    parsed.templates = templates;
  }

  if (input.template !== undefined) {
    parsed.template = parsePayloadTemplate(input.template, "payload.template");
  }

  if (input.vars !== undefined) {
    if (input.vars === null || typeof input.vars !== "object" || Array.isArray(input.vars)) {
      throw new Error("payload.vars must be an object");
    }
    parsed.vars = input.vars as JsonObject;
  }

  for (const key of Object.keys(input)) {
    if (!["message_key", "templates", "template", "vars"].includes(key)) {
      throw new Error(`unknown payload field "${key}"`);
    }
  }
  return parsed;
}

export async function listConnectionBindings(
  db: Db,
  workspaceId: string,
  connectionId: string,
): Promise<ConnectionTriggerRow[]> {
  return (
    await db.query<ConnectionTriggerRow>(
      `select * from connection_triggers
       where workspace_id = $1 and connection_id = $2
       order by created_at, trigger_id`,
      [workspaceId, connectionId],
    )
  ).rows;
}

export async function replaceConnectionBindings(
  db: Db,
  workspaceId: string,
  connectionId: string,
  bindings: Array<{
    trigger_id: string;
    events: string[];
    filters?: unknown;
    payload?: unknown;
    enabled?: boolean;
  }>,
): Promise<ConnectionTriggerRow[]> {
  return db.transaction(async (client) => {
    const connection = await client.query<{ id: string }>(
      "select id from connections where workspace_id = $1 and id = $2",
      [workspaceId, connectionId],
    );
    if (!connection.rows[0]) throw new Error("connection not found");

    const triggerIds = [...new Set(bindings.map((binding) => binding.trigger_id))];
    if (triggerIds.length > 0) {
      const triggers = await client.query<{ id: string }>(
        "select id from alert_channels where workspace_id = $1 and id = any($2::uuid[])",
        [workspaceId, triggerIds],
      );
      if (triggers.rows.length !== triggerIds.length) throw new Error("trigger not found");
    }

    const seen = new Set<string>();
    for (const binding of bindings) {
      if (seen.has(binding.trigger_id)) throw new Error("duplicate trigger binding");
      seen.add(binding.trigger_id);
      validateEventPatterns(binding.events);
      parseEventFilters(binding.filters);
      parseBindingPayload(binding.payload);
    }

    await client.query(
      "delete from connection_triggers where workspace_id = $1 and connection_id = $2",
      [workspaceId, connectionId],
    );

    for (const binding of bindings) {
      await client.query(
        `insert into connection_triggers
           (workspace_id, connection_id, trigger_id, events, filters, payload, enabled)
         values ($1, $2, $3, $4, $5, $6, $7)`,
        [
          workspaceId,
          connectionId,
          binding.trigger_id,
          binding.events,
          parseEventFilters(binding.filters),
          parseBindingPayload(binding.payload),
          binding.enabled ?? true,
        ],
      );
    }

    return (
      await client.query<ConnectionTriggerRow>(
        `select * from connection_triggers
         where workspace_id = $1 and connection_id = $2
         order by created_at, trigger_id`,
        [workspaceId, connectionId],
      )
    ).rows;
  });
}

export async function listTriggerSummaries(db: Db, workspaceId: string): Promise<TriggerSummary[]> {
  return (
    await db.query<TriggerSummary>(
      `select t.*,
              (select count(*)::int from connection_triggers ct where ct.trigger_id = t.id) as used_by,
              (select count(*)::int from event_deliveries d
               where d.trigger_id = t.id and d.status in ('pending', 'failed', 'delivering')) as pending_deliveries,
              (select count(*)::int from event_deliveries d
               where d.trigger_id = t.id and d.status = 'dead') as dead_deliveries,
              (select max(d.created_at) from event_deliveries d where d.trigger_id = t.id) as last_delivery_at
       from alert_channels t
       where t.workspace_id = $1
       order by t.name`,
      [workspaceId],
    )
  ).rows;
}

export async function listTriggerUsage(
  db: Db,
  workspaceId: string,
  triggerId: string,
): Promise<TriggerUsage[]> {
  return (
    await db.query<TriggerUsage>(
      `select ct.connection_id, c.name as connection_name, ct.events, ct.enabled
       from connection_triggers ct
       join connections c on c.id = ct.connection_id
       where ct.workspace_id = $1 and ct.trigger_id = $2
       order by c.name`,
      [workspaceId, triggerId],
    )
  ).rows;
}

/**
 * Persist an event and fan it out to matching trigger bindings. Callers inside
 * a transaction should use emitEventSafe with savepoint=true so a trigger
 * bookkeeping error cannot roll back the business transition.
 */
export async function emitEvent(executor: Queryable, event: PendingEvent): Promise<number> {
  if (!isEventType(event.type)) throw new Error(`unknown event type "${event.type}"`);
  const eventId = randomUUID();
  const occurredAt = event.occurredAt ?? new Date();

  await executor.query(
    `insert into event_log (id, workspace_id, type, connection_id, job_id, occurred_at, data)
     values ($1, $2, $3, $4, $5, $6, $7)`,
    [
      eventId,
      event.workspaceId,
      event.type,
      event.connectionId ?? null,
      event.jobId ?? null,
      occurredAt,
      event.data ?? {},
    ],
  );

  const triggers = await executor.query<TriggerRow>(
    "select * from alert_channels where workspace_id = $1 and enabled order by name",
    [event.workspaceId],
  );
  if (triggers.rows.length === 0) return 0;

  const bindings =
    event.connectionId === null || event.connectionId === undefined
      ? []
      : (
          await executor.query<ConnectionTriggerRow>(
            `select * from connection_triggers
             where workspace_id = $1 and connection_id = $2 and enabled`,
            [event.workspaceId, event.connectionId],
          )
        ).rows;

  const bound = new Set(
    (
      await executor.query<{ trigger_id: string }>(
        "select distinct trigger_id from connection_triggers where workspace_id = $1",
        [event.workspaceId],
      )
    ).rows.map((row) => row.trigger_id),
  );

  let inserted = 0;
  for (const trigger of triggers.rows) {
    const matched = bound.has(trigger.id)
      ? bindings.some(
          (binding) =>
            binding.trigger_id === trigger.id &&
            binding.events.some((pattern) => eventPatternMatches(pattern, event.type)) &&
            eventMatchesFilters(parseEventFilters(binding.filters), event.data ?? {}),
        )
      : trigger.events.some((pattern) => eventPatternMatches(pattern, event.type));
    if (!matched) continue;

    const delivery = await executor.query(
      `insert into event_deliveries (id, workspace_id, trigger_id, event_id)
       values ($1, $2, $3, $4)
       on conflict (trigger_id, event_id) do nothing`,
      [randomUUID(), event.workspaceId, trigger.id, eventId],
    );
    inserted += delivery.rowCount ?? 0;
  }
  if (inserted > 0) await notify(executor, NOTIFY_CHANNELS.events);
  return inserted;
}

function logEmitError(error: unknown): void {
  console.error(
    JSON.stringify({
      level: "WARN",
      msg: "event emit failed",
      error: error instanceof Error ? error.message : String(error),
    }),
  );
}

export async function emitEventSafe(
  executor: Queryable,
  event: PendingEvent,
  options: { savepoint?: boolean } = {},
): Promise<number> {
  if (!options.savepoint) {
    try {
      return await emitEvent(executor, event);
    } catch (error) {
      logEmitError(error);
      return 0;
    }
  }

  const savepoint = "gasbyte_event_emit";
  await executor.query(`savepoint ${savepoint}`);
  try {
    const inserted = await emitEvent(executor, event);
    await executor.query(`release savepoint ${savepoint}`);
    return inserted;
  } catch (error) {
    await executor.query(`rollback to savepoint ${savepoint}`);
    logEmitError(error);
    return 0;
  }
}

export async function claimDueDeliveries(db: Db, limit = 20): Promise<DeliveryContext[]> {
  const rows = await db.query<DeliveryContext>(
    `with due as (
       select d.id
       from event_deliveries d
       join alert_channels t on t.id = d.trigger_id and t.enabled
       where (d.status in ('pending', 'failed') and d.next_attempt_at <= now())
          or (d.status = 'delivering' and d.locked_until < now())
       order by d.next_attempt_at, d.id
       for update of d skip locked
       limit $1
     ), claimed as (
       update event_deliveries d
       set status = 'delivering',
           attempts = d.attempts + 1,
           locked_until = now() + interval '60 seconds'
       from due
       where d.id = due.id
       returning d.*
     )
     select c.*,
            t.name as trigger_name,
            t.kind as trigger_kind,
            t.url as trigger_url,
            t.config as trigger_config,
            t.secret_name as trigger_secret_name,
            t.payload_format as trigger_payload_format,
            t.timeout_ms as trigger_timeout_ms,
            t.max_attempts as trigger_max_attempts,
            t.allow_private_network as trigger_allow_private_network,
            ct.payload as binding_payload,
            e.type as event_type,
            e.data as event_data,
            e.occurred_at as event_occurred_at,
            e.connection_id as event_connection_id,
            conn.name as event_connection_name,
            e.job_id as event_job_id,
            e.workspace_id as event_workspace_id
     from claimed c
     join alert_channels t on t.id = c.trigger_id
     join event_log e on e.id = c.event_id
     left join connection_triggers ct
       on ct.trigger_id = c.trigger_id
      and ct.connection_id = e.connection_id
      and ct.workspace_id = e.workspace_id
     left join connections conn on conn.id = e.connection_id
     order by c.next_attempt_at, c.id`,
    [limit],
  );
  return rows.rows;
}

export async function markDeliveryDelivered(
  db: Db,
  id: string,
  statusCode: number,
  durationMs: number,
): Promise<void> {
  await db.query(
    `update event_deliveries
     set status = 'delivered', locked_until = null, last_status_code = $2,
         last_error = null, duration_ms = $3, finished_at = now()
     where id = $1`,
    [id, statusCode, durationMs],
  );
}

export async function finishDelivery(
  db: Db,
  id: string,
  outcome: {
    statusCode: number | null;
    error: string | null;
    durationMs: number;
    retryAt: Date | null;
  },
): Promise<void> {
  if (outcome.retryAt) {
    await db.query(
      `update event_deliveries
       set status = 'failed', locked_until = null, next_attempt_at = $2,
           last_status_code = $3, last_error = $4, duration_ms = $5, finished_at = null
       where id = $1`,
      [id, outcome.retryAt, outcome.statusCode, outcome.error, outcome.durationMs],
    );
    return;
  }
  await db.query(
    `update event_deliveries
     set status = 'dead', locked_until = null, last_status_code = $2,
         last_error = $3, duration_ms = $4, finished_at = now()
     where id = $1`,
    [id, outcome.statusCode, outcome.error, outcome.durationMs],
  );
}

export async function replayDelivery(
  db: Db,
  workspaceId: string,
  triggerId: string,
  deliveryId: string,
): Promise<boolean> {
  const result = await db.query(
    `update event_deliveries d
     set status = 'pending', attempts = 0, next_attempt_at = now(), locked_until = null,
         last_status_code = null, last_error = null, duration_ms = null, finished_at = null
     where d.workspace_id = $1 and d.trigger_id = $2 and d.id = $3
       and d.status in ('failed', 'dead')`,
    [workspaceId, triggerId, deliveryId],
  );
  const replayed = (result.rowCount ?? 0) > 0;
  if (replayed) await notify(db, NOTIFY_CHANNELS.events);
  return replayed;
}

export async function listDeliveries(
  db: Db,
  workspaceId: string,
  options: {
    triggerId?: string;
    status?: string;
    eventType?: string;
    limit?: number;
    offset?: number;
  } = {},
): Promise<{ deliveries: DeliveryRow[]; total: number }> {
  const limit = Math.min(Math.max(options.limit ?? 50, 1), 200);
  const offset = Math.max(options.offset ?? 0, 0);
  const [rows, total] = await Promise.all([
    db.query<DeliveryRow>(
      `select d.* from event_deliveries d
       join event_log e on e.id = d.event_id
       where d.workspace_id = $1
         and ($2::uuid is null or d.trigger_id = $2::uuid)
         and ($3::text is null or d.status = $3)
         and ($4::text is null or e.type = $4)
       order by d.created_at desc, d.id desc
       limit $5 offset $6`,
      [workspaceId, options.triggerId ?? null, options.status ?? null, options.eventType ?? null, limit, offset],
    ),
    db.query<{ total: number }>(
      `select count(*)::int as total from event_deliveries d
       join event_log e on e.id = d.event_id
       where d.workspace_id = $1
         and ($2::uuid is null or d.trigger_id = $2::uuid)
         and ($3::text is null or d.status = $3)
         and ($4::text is null or e.type = $4)`,
      [workspaceId, options.triggerId ?? null, options.status ?? null, options.eventType ?? null],
    ),
  ]);
  return { deliveries: rows.rows, total: total.rows[0]?.total ?? 0 };
}

export async function pendingDeliveryCount(db: Db, workspaceId: string): Promise<number> {
  const row = await db.query<{ n: number }>(
    `select count(*)::int as n from event_deliveries
     where workspace_id = $1 and status in ('pending', 'failed', 'delivering')`,
    [workspaceId],
  );
  return row.rows[0]?.n ?? 0;
}

export async function pruneEventHistory(
  db: Queryable,
  retentionDays: number,
): Promise<{ deliveries: number; events: number }> {
  if (!Number.isFinite(retentionDays) || retentionDays <= 0) return { deliveries: 0, events: 0 };
  const cutoff = new Date(Date.now() - retentionDays * 86_400_000);
  const deliveries = await db.query(
    `delete from event_deliveries
     where status in ('delivered', 'dead') and created_at < $1`,
    [cutoff],
  );
  const events = await db.query(
    `delete from event_log e
     where e.created_at < $1
       and not exists (select 1 from event_deliveries d where d.event_id = e.id)`,
    [cutoff],
  );
  return { deliveries: deliveries.rowCount ?? 0, events: events.rowCount ?? 0 };
}
