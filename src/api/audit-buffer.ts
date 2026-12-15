import type { Db } from "../db/client.ts";

interface PendingAuditFinish {
  status: number | null;
  durationMs: number | null;
}

interface AuditBuffer {
  db: Db;
  pending: Map<number, PendingAuditFinish>;
  timer: NodeJS.Timeout | null;
  chain: Promise<void>;
}

const AUTO_FLUSH_DELAY_MS = 250;
const AUTO_FLUSH_THRESHOLD = 200;
const FLUSH_BATCH_SIZE = 200;
const MAX_PENDING = 10_000;

const UPDATE_SQL = `update audit_log a
set status = coalesce(v.status, a.status),
    duration_ms = coalesce(v.duration_ms, a.duration_ms)
from json_to_recordset($1::json) as v(id bigint, status integer, duration_ms integer)
where a.id = v.id`;

const buffers = new WeakMap<Db, AuditBuffer>();
const activeBuffers = new Set<AuditBuffer>();

function logFlushError(error: unknown, count: number): void {
  console.error(
    JSON.stringify({
      level: "ERROR",
      msg: "audit completion flush failed",
      count,
      error: error instanceof Error ? error.message : String(error),
    }),
  );
}

function getBuffer(db: Db): AuditBuffer {
  let buffer = buffers.get(db);
  if (!buffer) {
    buffer = { db, pending: new Map(), timer: null, chain: Promise.resolve() };
    buffers.set(db, buffer);
  }
  return buffer;
}

function clearTimer(buffer: AuditBuffer): void {
  if (buffer.timer) {
    clearTimeout(buffer.timer);
    buffer.timer = null;
  }
}

function scheduleTimer(buffer: AuditBuffer): void {
  if (buffer.timer || buffer.pending.size === 0) return;
  const timer = setTimeout(() => {
    buffer.timer = null;
    void flushBuffer(buffer);
  }, AUTO_FLUSH_DELAY_MS);
  timer.unref();
  buffer.timer = timer;
}

function flushBuffer(buffer: AuditBuffer): Promise<void> {
  clearTimer(buffer);
  activeBuffers.add(buffer);
  const run = async (): Promise<void> => {
    try {
      while (buffer.pending.size > 0) {
        const batch = Array.from(buffer.pending.entries()).slice(0, FLUSH_BATCH_SIZE);
        for (const [id] of batch) buffer.pending.delete(id);
        const rows = batch.map(([id, entry]) => ({
          id,
          status: entry.status,
          duration_ms: entry.durationMs,
        }));
        try {
          await buffer.db.query(UPDATE_SQL, [JSON.stringify(rows)]);
        } catch (error) {
          logFlushError(error, rows.length);
          for (const [id, entry] of batch) {
            if (!buffer.pending.has(id)) buffer.pending.set(id, entry);
          }
          scheduleTimer(buffer);
          break;
        }
      }
    } catch (error) {
      logFlushError(error, 0);
    } finally {
      if (buffer.pending.size === 0) {
        clearTimer(buffer);
        activeBuffers.delete(buffer);
      }
    }
  };
  const next = buffer.chain.then(run, run);
  buffer.chain = next;
  return next;
}

/** Queue a completion update for an audit row; flushed in batches later. */
export function queueAuditFinish(
  db: Db,
  id: number | string,
  status: number,
  durationMs: number,
): void {
  const normalizedId = typeof id === "number" ? id : Number(id);
  if (!Number.isFinite(normalizedId) || !Number.isInteger(normalizedId)) return;
  try {
    const buffer = getBuffer(db);
    activeBuffers.add(buffer);
    if (buffer.pending.size >= MAX_PENDING) {
      const oldest = buffer.pending.keys().next().value;
      if (oldest !== undefined) buffer.pending.delete(oldest);
    }
    buffer.pending.set(normalizedId, { status, durationMs });
    if (buffer.pending.size >= AUTO_FLUSH_THRESHOLD) {
      clearTimer(buffer);
      void flushBuffer(buffer);
    } else {
      scheduleTimer(buffer);
    }
  } catch (error) {
    logFlushError(error, 1);
  }
}

/** Flush pending completion updates for one database, or all buffered databases. */
export async function flushAuditUpdates(db?: Db): Promise<void> {
  if (db) {
    const buffer = buffers.get(db);
    if (buffer) await flushBuffer(buffer);
    return;
  }
  const targets = Array.from(activeBuffers);
  await Promise.all(targets.map((buffer) => flushBuffer(buffer)));
}
