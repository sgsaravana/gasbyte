import { createHash, randomBytes, randomUUID, timingSafeEqual } from "node:crypto";
import type { Db } from "./client.ts";
import { enqueueJobInTransaction } from "./queue.ts";

export interface InboundTriggerRow {
  id: string;
  workspace_id: string;
  connection_id: string;
  name: string;
  enabled: boolean;
  rate_limit_per_minute: number;
  last_used_at: Date | null;
  created_by: string | null;
  created_at: Date;
  updated_at: Date;
}

export interface InboundTriggerSecretRow extends InboundTriggerRow {
  token_hash: string;
}

export interface InboundRequestRow {
  id: string;
  inbound_id: string;
  idempotency_key: string;
  job_id: string | null;
  created_at: Date;
}

export function hashInboundToken(token: string): string {
  return createHash("sha256").update(token).digest("hex");
}

export function verifyInboundToken(token: string, expectedHash: string): boolean {
  const actual = Buffer.from(hashInboundToken(token), "hex");
  const expected = Buffer.from(expectedHash, "hex");
  return actual.length === expected.length && timingSafeEqual(actual, expected);
}

export async function createInboundTrigger(
  db: Db,
  workspaceId: string,
  connectionId: string,
  input: { name: string; rate_limit_per_minute?: number; created_by?: string | null },
): Promise<{ inbound: InboundTriggerRow; token: string }> {
  const connection = await db.query<{ id: string }>(
    "select id from connections where workspace_id = $1 and id = $2",
    [workspaceId, connectionId],
  );
  if (!connection.rows[0]) throw new Error("connection not found");
  const token = `inb_${randomBytes(24).toString("base64url")}`;
  const row = await db.query<InboundTriggerRow>(
    `insert into inbound_triggers
       (id, workspace_id, connection_id, name, token_hash, rate_limit_per_minute, created_by)
     values ($1, $2, $3, $4, $5, $6, $7)
     returning id, workspace_id, connection_id, name, enabled, rate_limit_per_minute,
               last_used_at, created_by, created_at, updated_at`,
    [
      randomUUID(),
      workspaceId,
      connectionId,
      input.name,
      hashInboundToken(token),
      input.rate_limit_per_minute ?? 60,
      input.created_by ?? null,
    ],
  );
  return { inbound: row.rows[0]!, token };
}

export async function listInboundTriggers(
  db: Db,
  workspaceId: string,
  connectionId?: string,
): Promise<Array<InboundTriggerRow & { connection_name: string }>> {
  return (
    await db.query<InboundTriggerRow & { connection_name: string }>(
      `select it.id, it.workspace_id, it.connection_id, it.name, it.enabled,
              it.rate_limit_per_minute, it.last_used_at, it.created_by, it.created_at, it.updated_at,
              c.name as connection_name
       from inbound_triggers it
       join connections c on c.id = it.connection_id
       where it.workspace_id = $1 and ($2::uuid is null or it.connection_id = $2::uuid)
       order by it.name`,
      [workspaceId, connectionId ?? null],
    )
  ).rows;
}

export async function getInboundTrigger(
  db: Db,
  workspaceId: string,
  id: string,
): Promise<InboundTriggerRow | null> {
  const row = await db.query<InboundTriggerRow>(
    `select id, workspace_id, connection_id, name, enabled, rate_limit_per_minute,
            last_used_at, created_by, created_at, updated_at
     from inbound_triggers where workspace_id = $1 and id = $2`,
    [workspaceId, id],
  );
  return row.rows[0] ?? null;
}

export async function findInboundByName(
  db: Db,
  workspaceId: string,
  name: string,
): Promise<InboundTriggerSecretRow | null> {
  const row = await db.query<InboundTriggerSecretRow>(
    `select id, workspace_id, connection_id, name, token_hash, enabled, rate_limit_per_minute,
            last_used_at, created_by, created_at, updated_at
     from inbound_triggers where workspace_id = $1 and name = $2`,
    [workspaceId, name],
  );
  return row.rows[0] ?? null;
}

export async function updateInboundTrigger(
  db: Db,
  workspaceId: string,
  id: string,
  patch: { enabled?: boolean; rate_limit_per_minute?: number },
): Promise<InboundTriggerRow | null> {
  const sets: string[] = [];
  const values: unknown[] = [workspaceId, id];
  const add = (column: string, value: unknown): void => {
    values.push(value);
    sets.push(`${column} = $${values.length}`);
  };
  if (patch.enabled !== undefined) add("enabled", patch.enabled);
  if (patch.rate_limit_per_minute !== undefined) add("rate_limit_per_minute", patch.rate_limit_per_minute);
  if (sets.length === 0) return getInboundTrigger(db, workspaceId, id);
  add("updated_at", new Date());
  const row = await db.query<InboundTriggerRow>(
    `update inbound_triggers set ${sets.join(", ")}
     where workspace_id = $1 and id = $2
     returning id, workspace_id, connection_id, name, enabled, rate_limit_per_minute,
               last_used_at, created_by, created_at, updated_at`,
    values,
  );
  return row.rows[0] ?? null;
}

export async function deleteInboundTrigger(
  db: Db,
  workspaceId: string,
  id: string,
): Promise<boolean> {
  const result = await db.query(
    "delete from inbound_triggers where workspace_id = $1 and id = $2",
    [workspaceId, id],
  );
  return (result.rowCount ?? 0) > 0;
}

export async function findInboundRequest(
  db: Db,
  inboundId: string,
  idempotencyKey: string,
): Promise<InboundRequestRow | null> {
  const row = await db.query<InboundRequestRow>(
    `select * from inbound_requests where inbound_id = $1 and idempotency_key = $2`,
    [inboundId, idempotencyKey],
  );
  return row.rows[0] ?? null;
}

export async function countInboundRequestsSince(
  db: Db,
  inboundId: string,
  since: Date,
): Promise<number> {
  const row = await db.query<{ n: number }>(
    `select count(*)::int as n from inbound_requests
     where inbound_id = $1 and created_at >= $2`,
    [inboundId, since],
  );
  return row.rows[0]?.n ?? 0;
}

export async function recordInboundRequest(
  db: Db,
  inboundId: string,
  idempotencyKey: string,
  jobId: string,
): Promise<void> {
  await db.query(
    `insert into inbound_requests (id, inbound_id, idempotency_key, job_id)
     values ($1, $2, $3, $4)
     on conflict (inbound_id, idempotency_key) do nothing`,
    [randomUUID(), inboundId, idempotencyKey, jobId],
  );
}

export async function touchInboundTrigger(db: Db, id: string): Promise<void> {
  await db.query("update inbound_triggers set last_used_at = now() where id = $1", [id]);
}

export interface AcceptInboundRequestInput {
  workspaceId: string;
  inboundId: string;
  connectionId: string;
  rateLimitPerMinute: number;
  idempotencyKey: string;
}

export type AcceptInboundRequestResult =
  | { status: "existing"; jobId: string }
  | { status: "in_progress" }
  | { status: "rate_limited" }
  | { status: "queued"; jobId: string; existing: boolean };

export async function acceptInboundRequest(
  db: Db,
  input: AcceptInboundRequestInput,
): Promise<AcceptInboundRequestResult> {
  return db.transaction(async (client) => {
    await client.query("select pg_advisory_xact_lock(hashtext('gasbyte.inbound:' || $1::text))", [
      input.inboundId,
    ]);

    const existing = await client.query<InboundRequestRow>(
      "select * from inbound_requests where inbound_id = $1 and idempotency_key = $2",
      [input.inboundId, input.idempotencyKey],
    );
    if (existing.rows[0]) {
      return existing.rows[0].job_id
        ? { status: "existing", jobId: existing.rows[0].job_id }
        : { status: "in_progress" };
    }

    const count = await client.query<{ n: number }>(
      `select count(*)::int as n from inbound_requests
       where inbound_id = $1 and created_at >= now() - interval '60 seconds'`,
      [input.inboundId],
    );
    if ((count.rows[0]?.n ?? 0) >= input.rateLimitPerMinute) {
      return { status: "rate_limited" };
    }

    const queued = await enqueueJobInTransaction(
      client,
      input.workspaceId,
      input.connectionId,
      "manual",
      {},
    );
    const inserted = await client.query<InboundRequestRow>(
      `insert into inbound_requests (id, inbound_id, idempotency_key, job_id)
       values ($1, $2, $3, $4)
       on conflict (inbound_id, idempotency_key) do nothing
       returning *`,
      [randomUUID(), input.inboundId, input.idempotencyKey, queued.job.id],
    );
    if (!inserted.rows[0]) {
      const conflict = await client.query<InboundRequestRow>(
        "select * from inbound_requests where inbound_id = $1 and idempotency_key = $2",
        [input.inboundId, input.idempotencyKey],
      );
      const row = conflict.rows[0];
      return row?.job_id
        ? { status: "existing", jobId: row.job_id }
        : { status: "in_progress" };
    }

    await client.query("update inbound_triggers set last_used_at = now() where id = $1", [
      input.inboundId,
    ]);
    return { status: "queued", jobId: queued.job.id, existing: queued.existing };
  });
}
