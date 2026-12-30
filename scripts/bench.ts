/**
 * Postgres -> Postgres throughput benchmark using an embedded server.
 * Run: BENCH_ROWS=100000 bun run scripts/bench.ts
 */
import { randomUUID } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import EmbeddedPostgres from "embedded-postgres";
import { Db } from "../src/db/client.ts";
import { migrate } from "../src/db/migrate.ts";
import {
  createDestination,
  createSource,
  ensureDefaultWorkspace,
  seedConnectorDefs,
  type JobRow,
} from "../src/db/repo.ts";
import { SecretBox } from "../src/core/crypto.ts";
import { listConnectorSpecs } from "../src/connectors/registry.ts";
import { createConnectionFromSelection } from "../src/runtime/connections.ts";
import { runSync } from "../src/runtime/engine.ts";
import { FileBlobStore } from "../src/runtime/blob-store.ts";

const rows = Number(process.env.BENCH_ROWS ?? 100_000);
const batchSize = Number(process.env.BENCH_BATCH ?? 5_000);
const setBased = process.env.BENCH_SET_BASED !== "false";
const dir = mkdtempSync(join(tmpdir(), "gasbyte-bench-"));
const server = new EmbeddedPostgres({
  databaseDir: join(dir, "pg"),
  user: "postgres",
  password: "pw",
  port: 26000 + Math.floor(Math.random() * 2000),
  persistent: false,
  autoRehydrateSymlinks: true,
});
await server.initialise();
await server.start();
const url = `postgres://postgres:pw@127.0.0.1:${server.getPgClient().port}/postgres`;
const db = new Db({ connectionString: url, max: 8 });
await migrate(db);
const workspace = await ensureDefaultWorkspace(db);
await seedConnectorDefs(db, listConnectorSpecs());
const secretBox = SecretBox.withKey(Buffer.alloc(32, 1));

try {
  await db.query("create schema bench");
  await db.query(`
    create table bench.items (
      id bigint generated always as identity primary key,
      name text not null,
      amount numeric(12,2),
      updated_at timestamptz not null default now()
    )
  `);
  const seedStart = performance.now();
  await db.query(
    `insert into bench.items (name, amount, updated_at)
     select 'item-' || g, g * 1.5, now() - (g || ' seconds')::interval
     from generate_series(1, $1::int) g`,
    [rows],
  );
  const seedSeconds = (performance.now() - seedStart) / 1000;

  const source = await createSource(db, workspace.id, {
    connector: "source-postgres",
    name: "bench-src",
    config: { url, schemas: ["bench"], batch_size: batchSize },
  });
  const destination = await createDestination(db, workspace.id, {
    connector: "destination-postgres",
    name: "bench-dw",
    config: { url, schema: "bench_dest", set_based_writes: setBased },
  });
  const bundle = await createConnectionFromSelection({ db, secretBox }, workspace.id, {
    name: "bench",
    source: source.id,
    destination: destination.id,
    streams: [{ namespace: "bench", stream: "items", read: "full_refresh", write: "append" }],
  });

  const job: JobRow = {
    id: randomUUID(),
    workspace_id: workspace.id,
    connection_id: bundle.connection.id,
    kind: "sync",
    trigger: "manual",
    transform_targets: null,
    status: "running",
    visible_at: new Date(),
    lease_expires_at: null,
    lease_id: null,
    attempts: 1,
    max_attempts: 10,
    priority: 10,
    timeout_seconds: 86_400,
    cancel_requested: false,
    start_notified: false,
    error_class: null,
    error_message: null,
    streams: null,
    created_at: new Date(),
    started_at: new Date(),
    finished_at: null,
  };

  let peakRss = process.memoryUsage().rss;
  const sampler = setInterval(() => {
    peakRss = Math.max(peakRss, process.memoryUsage().rss);
  }, 100);

  const started = performance.now();
  const result = await runSync(
    { db, secretBox, batchSize, blobs: new FileBlobStore(join(dir, "blobs")) },
    job,
    new AbortController().signal,
  );
  const seconds = (performance.now() - started) / 1000;
  clearInterval(sampler);
  peakRss = Math.max(peakRss, process.memoryUsage().rss);

  const count = await db.query<{ n: string }>("select count(*)::text as n from bench_dest.items");
  console.log(
    JSON.stringify(
      {
        rows,
        synced: Number(count.rows[0]?.n ?? 0),
        status: result.status,
        batch_size: batchSize,
        set_based_writes: setBased,
        seed_seconds: Number(seedSeconds.toFixed(2)),
        sync_seconds: Number(seconds.toFixed(2)),
        rows_per_second: Math.round(rows / seconds),
        peak_rss_mb: Math.round(peakRss / 1024 / 1024),
      },
      null,
      2,
    ),
  );
  if (result.status !== "succeeded" || Number(count.rows[0]?.n ?? 0) !== rows) process.exitCode = 1;
} finally {
  await db.close();
  await server.stop();
  rmSync(dir, { recursive: true, force: true });
}
