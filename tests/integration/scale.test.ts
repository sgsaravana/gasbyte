import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { FastifyInstance } from "fastify";
import type { TestEnv } from "../helpers/env.ts";
import { createPgEndpoints, destCount, fakeJob, seedItems, startEnv } from "../helpers/env.ts";
import { createConnectionFromSelection } from "../../src/runtime/connections.ts";
import { runSync } from "../../src/runtime/engine.ts";
import { processNextJob } from "../../src/runtime/worker.ts";
import { createDestination, loadStates, saveState } from "../../src/db/repo.ts";
import { exportWorkspace, importWorkspace } from "../../src/runtime/backup.ts";
import { claimJob, enqueueJob, finishJob, getJob } from "../../src/db/queue.ts";
import { FileBlobStore } from "../../src/runtime/blob-store.ts";
import { buildServer } from "../../src/api/server.ts";
import type { ConnectionBundle } from "../../src/db/repo.ts";

let env: TestEnv;
let sourceId: string;
let destinationId: string;
let parallel: ConnectionBundle;
let blobDir: string;

async function makeConnection(name: string, streams: string[]): Promise<ConnectionBundle> {
  const destination = await createDestination(env.db, env.workspace.id, {
    connector: "destination-postgres",
    name: `dw-${name}`,
    config: { url: env.url, schema: `dest_${name.replaceAll("-", "_")}` },
  });
  return createConnectionFromSelection({ db: env.db, secretBox: env.secretBox }, env.workspace.id, {
    name,
    source: sourceId,
    destination: destination.id,
    streams: streams.map((stream) => ({
      namespace: "src",
      stream,
      read: "full_refresh",
      write: "append",
    })),
  });
}

describe("phase 4: scale and reliability", () => {
  beforeAll(async () => {
    env = await startEnv();
    const endpoints = await createPgEndpoints(env);
    sourceId = endpoints.source.id;
    destinationId = endpoints.destination.id;
    await seedItems(env, 20, 0);
    await env.db.query(
      "create table src.orders (id bigint generated always as identity primary key, total numeric(10,2), updated_at timestamptz not null default now())",
    );
    await env.db.query("insert into src.orders (total) select g * 1.25 from generate_series(1, 30) g");
    parallel = await makeConnection("parallel", ["items", "orders"]);
    blobDir = mkdtempSync(join(tmpdir(), "gasbyte-blobs-"));
  }, 120_000);

  afterAll(async () => {
    rmSync(blobDir, { recursive: true, force: true });
    await env?.stop();
  });

  it("syncs multiple streams concurrently", async () => {
    const result = await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 3, streamConcurrency: 2 },
      fakeJob(parallel.connection.id, env.workspace.id),
      new AbortController().signal,
    );
    expect(result.status).toBe("succeeded");
    expect(await destCount(env, "items", "dest_parallel")).toBe(20);
    expect(await destCount(env, "orders", "dest_parallel")).toBe(30);
  }, 60_000);

  it("offloads large state to the blob store and restores it", async () => {
    const store = new FileBlobStore(blobDir);
    const payload = "x".repeat(100_000);
    await saveState(
      env.db,
      parallel.connection.id,
      "src",
      "items",
      { version: 1, data: { payload } },
      { blobs: store, thresholdBytes: 1024 },
    );
    const row = await env.db.query<{ data: unknown; blob_uri: string | null }>(
      "select data, blob_uri from states where connection_id = $1 and namespace = 'src' and stream = 'items'",
      [parallel.connection.id],
    );
    expect(row.rows[0]!.data).toBeNull();
    expect(row.rows[0]!.blob_uri).toMatch(/^blob:\/\//);

    const loaded = await loadStates(env.db, parallel.connection.id, store);
    expect((loaded.get("src.items")!.data as { payload: string }).payload).toBe(payload);

    const backup = await exportWorkspace(env.db, env.workspace, store);
    expect(Object.keys(backup.blobs ?? {}).length).toBeGreaterThan(0);
    const counts = await importWorkspace(env.db, env.workspace.id, backup, store);
    expect(counts.connections).toBeGreaterThan(0);
    const restored = await loadStates(env.db, parallel.connection.id, store);
    expect((restored.get("src.items")!.data as { payload: string }).payload).toBe(payload);
  }, 60_000);

  it("claims higher-priority jobs first and enforces queue depth", async () => {
    const low = await makeConnection("queue-low", ["items"]);
    const high = await makeConnection("queue-high", ["orders"]);
    const first = await enqueueJob(env.db, env.workspace.id, low.connection.id, "manual", { priority: 1 });
    const second = await enqueueJob(env.db, env.workspace.id, high.connection.id, "manual", { priority: 9 });
    const claimed = await claimJob(env.db);
    expect(claimed?.id).toBe(second.job.id);
    await finishJob(env.db, claimed!.id, "cancelled");

    const claimedLow = await claimJob(env.db);
    expect(claimedLow?.id).toBe(first.job.id);
    await finishJob(env.db, claimedLow!.id, "cancelled");

    const pending = await enqueueJob(env.db, env.workspace.id, low.connection.id, "manual", { priority: 1 });
    await expect(
      enqueueJob(env.db, env.workspace.id, high.connection.id, "manual", { maxQueueDepth: 1 }),
    ).rejects.toThrow(/queue is full/);
    await finishJob(env.db, pending.job.id, "cancelled");
  }, 60_000);

  it("exposes Prometheus metrics derived from the database", async () => {
    const queued = await enqueueJob(env.db, env.workspace.id, parallel.connection.id, "manual");
    const processed = await processNextJob({
      db: env.db,
      secretBox: env.secretBox,
      blobs: new FileBlobStore(blobDir),
      logToConsole: false,
      batchSize: 5,
    });
    expect(processed.status).toBe("succeeded");

    const attempt = await env.db.query<{ records: string; planned_records: string | null }>(
      "select records, planned_records from attempts where job_id = $1 order by n desc limit 1",
      [queued.job.id],
    );
    expect(Number(attempt.rows[0]?.records)).toBe(50);
    expect(Number(attempt.rows[0]?.planned_records)).toBe(50);
    const finishedJob = await getJob(env.db, env.workspace.id, queued.job.id);
    expect(finishedJob?.progress_done).toBe(50);
    expect(finishedJob?.progress_total).toBe(50);
    expect(finishedJob?.attempt_number).toBe(1);

    const api: FastifyInstance = await buildServer({
      db: env.db,
      secretBox: env.secretBox,
      workspaceId: env.workspace.id,
      apiToken: "metrics-token",
      logger: false,
      webRoot: "/nonexistent",
    });
    try {
      const response = await api.inject({
        method: "GET",
        url: "/api/metrics",
        headers: { authorization: "Bearer metrics-token" },
      });
      expect(response.statusCode).toBe(200);
      expect(response.body).toContain('gasbyte_jobs{status="succeeded"}');
      expect(response.body).toContain("gasbyte_records_total");
      expect(response.body).toContain("gasbyte_queue_depth");
    } finally {
      await api.close();
    }
    await finishJob(env.db, queued.job.id, "cancelled");
  }, 60_000);
});
