import { randomUUID } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "bun:test";
import type { TestEnv } from "../helpers/env.ts";
import { createPgEndpoints, seedItems, startEnv } from "../helpers/env.ts";
import { createConnectionFromSelection } from "../../src/runtime/connections.ts";
import { exportWorkspace, importWorkspace, type BackupBundle } from "../../src/runtime/backup.ts";
import { FileBlobStore } from "../../src/runtime/blob-store.ts";
import {
  appendLog,
  loadStates,
  saveState,
  updateConnectionSettings,
} from "../../src/db/repo.ts";
import {
  claimJob,
  enqueueJob,
  finishAttempt,
  finishJob,
  markRunningWithStart,
  startAttempt,
} from "../../src/db/queue.ts";
import { createQualityCheck, getQualityCheck } from "../../src/db/quality-repo.ts";
import { createInboundTrigger, getInboundTrigger } from "../../src/db/inbound-repo.ts";

let env: TestEnv;
let sourceId: string;
let destinationId: string;
let connectionId: string;

async function recordHistory(targetConnectionId: string, label: string): Promise<string> {
  const { job } = await enqueueJob(env.db, env.workspace.id, targetConnectionId);
  const claimed = await claimJob(env.db);
  const attempt = await startAttempt(env.db, claimed!);
  await markRunningWithStart(env.db, claimed!.id, claimed!.attempts, claimed!.lease_id!);
  await finishAttempt(env.db, attempt.id, "succeeded", { records: 1, bytes: 10 });
  await finishJob(env.db, claimed!.id, "succeeded", undefined, claimed!.attempts, claimed!.lease_id!);
  await appendLog(env.db, job.id, 1, "INFO", label);
  return job.id;
}

describe("backup integrity", () => {
  beforeAll(async () => {
    env = await startEnv();
    await seedItems(env, 1, 0);
    const endpoints = await createPgEndpoints(env);
    sourceId = endpoints.source.id;
    destinationId = endpoints.destination.id;
    const bundle = await createConnectionFromSelection(
      { db: env.db, secretBox: env.secretBox },
      env.workspace.id,
      {
        name: "history-pipeline",
        source: sourceId,
        destination: destinationId,
        streams: [{ namespace: "src", stream: "items", read: "full_refresh", write: "append" }],
      },
    );
    connectionId = bundle.connection.id;
  }, 120_000);

  beforeEach(async () => {
    await env.db.query("delete from event_log");
    await env.db.query("delete from inbound_requests");
    await env.db.query("delete from inbound_triggers");
    await env.db.query("delete from quality_results");
    await env.db.query("delete from quality_checks");
    await env.db.query("delete from transform_models");
    await env.db.query("delete from job_logs");
    await env.db.query("delete from attempts");
    await env.db.query("delete from jobs");
    await env.db.query("delete from connections where workspace_id = $1 and id <> $2", [
      env.workspace.id,
      connectionId,
    ]);
    await env.db.query("update connections set name = 'history-pipeline' where id = $1", [connectionId]);
    await env.db.query("delete from states where connection_id = $1", [connectionId]);
  });

  afterAll(async () => {
    await env?.stop();
  });

  it("exports a versioned snapshot including inbound_triggers and no operational history", async () => {
    const jobId = await recordHistory(connectionId, "snapshot-log");
    const backup = await exportWorkspace(env.db, env.workspace);

    expect(backup.version).toBe(1);
    expect(Number.isNaN(Date.parse(backup.exported_at))).toBe(false);
    expect(Object.keys(backup.tables).sort()).toEqual(
      [
        "alert_channels",
        "api_tokens",
        "connection_triggers",
        "connections",
        "destinations",
        "inbound_triggers",
        "payload_transforms",
        "quality_checks",
        "secrets",
        "sources",
        "states",
        "stream_configs",
        "stream_transformations",
        "transform_models",
      ].sort(),
    );
    expect(backup.tables.inbound_triggers).toEqual([]);
    expect(backup.tables.connections).toHaveLength(1);
    expect(jobId).toBeTruthy();
    const jobs = await env.db.query("select id from jobs where id = $1", [jobId]);
    expect(jobs.rows).toHaveLength(1);
  });

  it("restores configuration while preserving jobs, attempts, logs, and absent connections", async () => {
    const flowState = { cursor: "backup-cursor", pages: 4 };
    await saveState(env.db, connectionId, "src", "items", { version: 1, data: flowState });
    const historyJob = await recordHistory(connectionId, "preserved-history-log");
    const backup = await exportWorkspace(env.db, env.workspace);

    // Diverge configuration after the backup.
    await updateConnectionSettings(env.db, connectionId, { name: "renamed-after-backup" });
    await saveState(env.db, connectionId, "src", "items", {
      version: 9,
      data: { cursor: "diverged", pages: 99 },
    });

    // A connection created after the backup, with operational history and config.
    const extra = await createConnectionFromSelection(
      { db: env.db, secretBox: env.secretBox },
      env.workspace.id,
      {
        name: "extra-history",
        source: sourceId,
        destination: destinationId,
        streams: [{ namespace: "src", stream: "items", read: "full_refresh", write: "append" }],
      },
    );
    const extraJob = await recordHistory(extra.connection.id, "extra-history-log");

    const check = await createQualityCheck(env.db, env.workspace.id, connectionId, {
      namespace: "src",
      stream: "items",
      name: "post-backup-check",
      kind: "row_count",
      columnName: null,
      config: { min_rows: 1 },
    });
    await env.db.query(
      `insert into quality_results (workspace_id, check_id, status, observed)
       values ($1, $2, 'passed', 5)`,
      [env.workspace.id, check.id],
    );
    const { inbound } = await createInboundTrigger(env.db, env.workspace.id, connectionId, {
      name: "post-backup-inbound",
      rate_limit_per_minute: 12,
    });
    await env.db.query(
      `insert into inbound_requests (id, inbound_id, idempotency_key)
       values ($1, $2, 'already-seen')`,
      [randomUUID(), inbound.id],
    );

    const counts = await importWorkspace(env.db, env.workspace.id, backup);
    expect(counts.connections).toBe(1);
    expect(counts.stream_configs).toBe(1);
    expect(counts.states).toBe(1);
    expect(counts.quality_checks).toBe(0);
    expect(counts.inbound_triggers).toBe(0);

    const restoredConnection = await env.db.query<{ name: string }>(
      "select name from connections where id = $1",
      [connectionId],
    );
    expect(restoredConnection.rows[0]?.name).toBe("history-pipeline");
    const states = await loadStates(env.db, connectionId);
    expect(states.get("src.items")).toEqual({ version: 1, data: flowState });

    const preservedJobs = await env.db.query<{ id: string }>(
      "select id from jobs where connection_id = $1",
      [connectionId],
    );
    expect(preservedJobs.rows.map((row) => row.id)).toEqual([historyJob]);
    const preservedAttempts = await env.db.query<{ status: string }>(
      "select status from attempts where job_id = $1",
      [historyJob],
    );
    expect(preservedAttempts.rows).toEqual([{ status: "succeeded" }]);
    const preservedLogs = await env.db.query<{ message: string }>(
      "select message from job_logs where job_id = $1",
      [historyJob],
    );
    expect(preservedLogs.rows.map((row) => row.message)).toEqual(["preserved-history-log"]);

    // The connection absent from the backup survives with its config and history.
    const extraConnection = await env.db.query<{ name: string }>(
      "select name from connections where id = $1",
      [extra.connection.id],
    );
    expect(extraConnection.rows[0]?.name).toBe("extra-history");
    const extraStreams = await env.db.query(
      "select 1 from stream_configs where connection_id = $1",
      [extra.connection.id],
    );
    expect(extraStreams.rows).toHaveLength(1);
    const extraJobs = await env.db.query<{ id: string }>(
      "select id from jobs where connection_id = $1",
      [extra.connection.id],
    );
    expect(extraJobs.rows.map((row) => row.id)).toEqual([extraJob]);
    const extraLogs = await env.db.query<{ message: string }>(
      "select message from job_logs where job_id = $1",
      [extraJob],
    );
    expect(extraLogs.rows.map((row) => row.message)).toEqual(["extra-history-log"]);

    // Rows protected by operational references are not deleted even though absent from backup.
    expect(await getQualityCheck(env.db, env.workspace.id, check.id)).not.toBeNull();
    expect(await getInboundTrigger(env.db, env.workspace.id, inbound.id)).not.toBeNull();
    const results = await env.db.query("select 1 from quality_results where check_id = $1", [check.id]);
    expect(results.rows).toHaveLength(1);
    const requests = await env.db.query("select 1 from inbound_requests where inbound_id = $1", [inbound.id]);
    expect(requests.rows).toHaveLength(1);
  });

  it("round-trips inbound triggers and imports old backups without the table", async () => {
    const { inbound, token } = await createInboundTrigger(env.db, env.workspace.id, connectionId, {
      name: "roundtrip-inbound",
      rate_limit_per_minute: 25,
    });
    const originalHash = await env.db.query<{ token_hash: string }>(
      "select token_hash from inbound_triggers where id = $1",
      [inbound.id],
    );
    const backup = await exportWorkspace(env.db, env.workspace);
    const exportedInbound = backup.tables.inbound_triggers as Array<Record<string, unknown>>;
    expect(exportedInbound).toHaveLength(1);
    expect(exportedInbound[0]).toMatchObject({
      id: inbound.id,
      workspace_id: env.workspace.id,
      connection_id: connectionId,
      name: "roundtrip-inbound",
      rate_limit_per_minute: 25,
      token_hash: originalHash.rows[0]!.token_hash,
    });
    expect(token.startsWith("inb_")).toBe(true);

    await env.db.query("delete from inbound_triggers where id = $1", [inbound.id]);
    const counts = await importWorkspace(env.db, env.workspace.id, backup);
    expect(counts.inbound_triggers).toBe(1);
    const restored = await getInboundTrigger(env.db, env.workspace.id, inbound.id);
    expect(restored).toMatchObject({
      id: inbound.id,
      connection_id: connectionId,
      name: "roundtrip-inbound",
      rate_limit_per_minute: 25,
      enabled: true,
    });
    const restoredHash = await env.db.query<{ token_hash: string }>(
      "select token_hash from inbound_triggers where id = $1",
      [inbound.id],
    );
    expect(restoredHash.rows[0]?.token_hash).toBe(originalHash.rows[0]!.token_hash);

    const legacy: BackupBundle = {
      ...backup,
      tables: { ...backup.tables, inbound_triggers: undefined },
    };
    await env.db.query("delete from inbound_triggers where id = $1", [inbound.id]);
    const legacyCounts = await importWorkspace(env.db, env.workspace.id, legacy);
    expect(legacyCounts.inbound_triggers).toBe(0);
    expect(await getInboundTrigger(env.db, env.workspace.id, inbound.id)).toBeNull();
  });

  it("stages restored blobs under immutable content-addressed keys", async () => {
    const dir = mkdtempSync(join(tmpdir(), "gasbyte-backup-blobs-"));
    try {
      const store = new FileBlobStore(dir);
      const backupPayload = JSON.stringify({ payload: "backup-content" });
      const currentPayload = JSON.stringify({ payload: "current-content" });
      await saveState(
        env.db,
        connectionId,
        "src",
        "items",
        { version: 2, data: { payload: "backup-content" } },
        { blobs: store, thresholdBytes: 10 },
      );
      const backup = await exportWorkspace(env.db, env.workspace, store);
      expect(Object.keys(backup.blobs ?? {})).toHaveLength(1);

      // Diverge the current checkpoint with different blob content.
      await saveState(
        env.db,
        connectionId,
        "src",
        "items",
        { version: 3, data: { payload: "current-content" } },
        { blobs: store, thresholdBytes: 10 },
      );
      const currentRow = await env.db.query<{ blob_uri: string }>(
        "select blob_uri from states where connection_id = $1 and namespace = 'src' and stream = 'items'",
        [connectionId],
      );
      const currentUri = currentRow.rows[0]!.blob_uri;
      expect(await store.get(currentUri)).toBe(currentPayload);

      // Simulate a legacy backup using a mutable key whose live blob differs.
      const legacyKey = `states/${connectionId}/src/items.json`;
      const legacyUri = await store.put(legacyKey, JSON.stringify({ payload: "existing-content" }));
      const stateRows = backup.tables.states as Array<Record<string, unknown>>;
      stateRows[0]!.blob_uri = legacyUri;
      backup.blobs = { [legacyKey]: backupPayload };

      const counts = await importWorkspace(env.db, env.workspace.id, backup, store);
      expect(counts.states).toBe(1);

      const restoredRow = await env.db.query<{ blob_uri: string }>(
        "select blob_uri from states where connection_id = $1 and namespace = 'src' and stream = 'items'",
        [connectionId],
      );
      const restoredUri = restoredRow.rows[0]!.blob_uri;
      expect(restoredUri).not.toBe(legacyUri);
      expect(restoredUri).not.toBe(currentUri);
      expect(restoredUri).toMatch(
        new RegExp(`^blob://states/${connectionId}/[0-9a-f]{64}/[0-9a-f]{64}/[0-9a-f]{64}\\.json$`),
      );

      // The legacy target keeps its existing content; the previous checkpoint blob remains intact.
      expect(await store.get(legacyUri)).toBe(JSON.stringify({ payload: "existing-content" }));
      expect(await store.get(currentUri)).toBe(currentPayload);
      const states = await loadStates(env.db, connectionId, store);
      expect(states.get("src.items")).toEqual({
        version: 2,
        data: { payload: "backup-content" },
      });
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
