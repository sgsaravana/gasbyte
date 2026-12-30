import type { Db } from "../db/client.ts";
import type { ConnectionRow } from "../db/repo.ts";
import { audit, setNextRunAt } from "../db/repo.ts";
import { enqueueJob, enqueueTransformJob, errorCode } from "../db/queue.ts";
import {
  listDueScheduledTransformModels,
  setTransformNextRunAt,
} from "../db/transform-repo.ts";
import { nextRunAt, parseSchedule } from "../core/schedule.ts";

export interface SchedulerOptions {
  /** Skip runs older than this many seconds instead of firing a burst (default 300). */
  graceSeconds?: number;
  now?: Date;
}

export interface SchedulerResult {
  due: number;
  enqueued: number;
  skippedMissed: number;
  initialized: number;
  transformDue: number;
  transformEnqueued: number;
  transformSkippedMissed: number;
  transformInitialized: number;
}

/**
 * One scheduling pass. Safe to run on many replicas: a session advisory lock makes only one
 * replica act, and the job queue itself is idempotent per connection.
 */
export async function runSchedulerOnce(db: Db, options: SchedulerOptions = {}): Promise<SchedulerResult> {
  const client = await db.pool.connect();
  const result: SchedulerResult = {
    due: 0,
    enqueued: 0,
    skippedMissed: 0,
    initialized: 0,
    transformDue: 0,
    transformEnqueued: 0,
    transformSkippedMissed: 0,
    transformInitialized: 0,
  };
  let acquired = false;
  try {
    const lock = await client.query<{ locked: boolean }>("select pg_try_advisory_lock(hashtext('gasbyte.scheduler')) as locked");
    if (!lock.rows[0]?.locked) return result;
    acquired = true;

    const now = options.now ?? new Date();
    const grace = (options.graceSeconds ?? 300) * 1000;
    const due = await client.query<ConnectionRow>(
      `select * from connections
       where status = 'active'
         and schedule->>'type' <> 'manual'
         and (next_run_at is null or next_run_at <= $1)
       order by next_run_at nulls first
       limit 100`,
      [now],
    );
    result.due = due.rows.length;

    for (const connection of due.rows) {
      const schedule = parseSchedule(connection.schedule);
      const computed = nextRunAt(schedule, now);
      if (!computed) {
        await setNextRunAt(db, connection.id, null);
        continue;
      }

      if (connection.next_run_at === null) {
        // New schedule (or one added retroactively): arm it, do not backfill immediately.
        await setNextRunAt(db, connection.id, computed);
        result.initialized += 1;
        continue;
      }

      const lateBy = now.getTime() - new Date(connection.next_run_at).getTime();
      if (lateBy > grace) {
        await setNextRunAt(db, connection.id, computed);
        result.skippedMissed += 1;
        await audit(db, {
          workspaceId: connection.workspace_id,
          actor: "scheduler",
          action: "schedule.missed",
          objectType: "connection",
          objectId: connection.id,
          detail: { late_seconds: Math.round(lateBy / 1000) },
        });
        continue;
      }

      // Advance first so a failure below cannot hot-loop the schedule.
      await setNextRunAt(db, connection.id, computed);
      try {
        const { existing } = await enqueueJob(db, connection.workspace_id, connection.id, "schedule");
        if (!existing) result.enqueued += 1;
      } catch (error) {
        // One connection's conflict must not block the rest of the pass.
        if (errorCode(error) !== "23505") throw error;
      }
    }

    const dueTransformModels = await listDueScheduledTransformModels(db, now);
    result.transformDue = dueTransformModels.length;
    const transformTargets = new Map<
      string,
      { workspaceId: string; connectionId: string; targets: string[] }
    >();
    for (const model of dueTransformModels) {
      const schedule = parseSchedule(model.schedule);
      const computed = nextRunAt(schedule, now);
      if (!computed) {
        await setTransformNextRunAt(db, model.id, null);
        continue;
      }

      if (model.next_run_at === null) {
        // New schedule (or one added retroactively): arm it, do not backfill immediately.
        await setTransformNextRunAt(db, model.id, computed);
        result.transformInitialized += 1;
        continue;
      }

      const lateBy = now.getTime() - new Date(model.next_run_at).getTime();
      if (lateBy > grace) {
        await setTransformNextRunAt(db, model.id, computed);
        result.transformSkippedMissed += 1;
        await audit(db, {
          workspaceId: model.workspace_id,
          actor: "scheduler",
          action: "transform.schedule.missed",
          objectType: "transform",
          objectId: model.id,
          detail: {
            connection: model.connection_id,
            model: model.name,
            late_seconds: Math.round(lateBy / 1000),
          },
        });
        continue;
      }

      // Advance first so a failure below cannot hot-loop the schedule.
      await setTransformNextRunAt(db, model.id, computed);
      const group = transformTargets.get(model.connection_id) ?? {
        workspaceId: model.workspace_id,
        connectionId: model.connection_id,
        targets: [],
      };
      group.targets.push(model.name);
      transformTargets.set(model.connection_id, group);
    }

    for (const group of transformTargets.values()) {
      try {
        const { existing } = await enqueueTransformJob(
          db,
          group.workspaceId,
          group.connectionId,
          group.targets,
          "schedule",
        );
        if (!existing) result.transformEnqueued += 1;
      } catch (error) {
        // One connection's conflict must not block the rest of the pass.
        if (errorCode(error) !== "23505") throw error;
      }
    }
  } finally {
    if (acquired) {
      await client.query("select pg_advisory_unlock(hashtext('gasbyte.scheduler'))").catch(() => undefined);
    }
    client.release();
  }
  return result;
}
