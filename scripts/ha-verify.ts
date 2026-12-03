/**
 * Process-level HA verification against a real Postgres.
 *
 * Covers the control-plane failure semantics that do not require Kubernetes:
 * - API readiness flips to 503 while an in-flight SSE request survives the drain.
 * - A killed worker's lease is recovered by a peer and one job completion wins.
 * - A killed scheduler leader releases the advisory lock for a peer.
 *
 * Cluster-only checks (Service routing, pod termination, Helm install) are not covered.
 * Run: bun run verify:ha-process
 */
import { randomBytes } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { startBareEnv } from "../tests/helpers/env.ts";
import { migrate } from "../src/db/migrate.ts";
import { createDestination, createSource, ensureDefaultWorkspace, seedConnectorDefs } from "../src/db/repo.ts";
import { listConnectorSpecs } from "../src/connectors/registry.ts";
import { SecretBox } from "../src/core/crypto.ts";
import { createConnectionFromSelection } from "../src/runtime/connections.ts";
import { enqueueJob } from "../src/db/queue.ts";
import type { Db } from "../src/db/client.ts";

const bun = process.execPath;
const token = "ha-verify-token";
const secretKey = randomBytes(32).toString("base64");
const dataDir = mkdtempSync(join(tmpdir(), "gasbyte-ha-data-"));
const ROWS = 10_000;

interface Child {
  name: string;
  proc: Bun.Subprocess<"ignore", "pipe", "pipe">;
  logs: string[];
}

const children: Child[] = [];
let sseAbort: AbortController | null = null;

function sleep(ms: number): Promise<void> {
  const { promise, resolve } = Promise.withResolvers<void>();
  setTimeout(resolve, ms);
  return promise;
}

function childEnv(databaseUrl: string): Record<string, string> {
  return {
    ...(process.env as Record<string, string>),
    DATABASE_URL: databaseUrl,
    GASBYTE_API_TOKEN: token,
    GASBYTE_SECRET_KEY: secretKey,
    GASBYTE_DATA_DIR: dataDir,
    GASBYTE_WEB_ROOT: "/nonexistent",
  };
}

async function pump(stream: ReadableStream<Uint8Array> | null | undefined, logs: string[]): Promise<void> {
  if (!stream) return;
  const reader = stream.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      let newline = buffer.indexOf("\n");
      while (newline >= 0) {
        logs.push(buffer.slice(0, newline));
        buffer = buffer.slice(newline + 1);
        newline = buffer.indexOf("\n");
      }
    }
    if (buffer) logs.push(buffer);
  } catch {
    // The process exited while its pipe was being read.
  }
}

function spawnChild(name: string, script: string, env: Record<string, string>): Child {
  const proc = Bun.spawn([bun, script], {
    cwd: process.cwd(),
    env,
    stdout: "pipe",
    stderr: "pipe",
  });
  const child: Child = { name, proc, logs: [] };
  children.push(child);
  void pump(proc.stdout, child.logs);
  void pump(proc.stderr, child.logs);
  return child;
}

async function waitFor(
  label: string,
  timeoutMs: number,
  predicate: () => Promise<boolean> | boolean,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      if (await predicate()) return;
    } catch {
      // Retry while a process is starting.
    }
    await sleep(100);
  }
  throw new Error(`timed out waiting for ${label}`);
}

async function status(port: number, path: string): Promise<number> {
  try {
    const response = await fetch(`http://127.0.0.1:${port}${path}`);
    return response.status;
  } catch {
    return 0;
  }
}

async function waitForReady(port: number, expected: number, label: string): Promise<void> {
  await waitFor(label, 20_000, async () => (await status(port, "/api/ready")) === expected);
}

type Chunk = { kind: "data"; text: string } | { kind: "done" } | { kind: "timeout" };

async function readChunk(
  reader: ReadableStreamDefaultReader<Uint8Array>,
  timeoutMs: number,
): Promise<Chunk> {
  const result = await Promise.race([
    reader.read().then(({ done, value }): Chunk => {
      if (done) return { kind: "done" };
      return { kind: "data", text: new TextDecoder().decode(value) };
    }),
    sleep(timeoutMs).then((): Chunk => ({ kind: "timeout" })),
  ]);
  return result;
}

async function jobStatus(db: Db, jobId: string): Promise<string | null> {
  const row = await db.query<{ status: string }>("select status from jobs where id = $1", [jobId]);
  return row.rows[0]?.status ?? null;
}

async function main(): Promise<void> {
  const env = await startBareEnv();
  try {
    await migrate(env.db);
    const workspace = await ensureDefaultWorkspace(env.db);
    await seedConnectorDefs(env.db, listConnectorSpecs());
    const secretBox = SecretBox.fromEnvironment({
      env: { ...process.env, GASBYTE_SECRET_KEY: secretKey, GASBYTE_DATA_DIR: dataDir },
      dataDir,
    });

    await env.db.query("create schema if not exists src");
    await env.db.query(`
      create table src.items (
        id bigint generated always as identity primary key,
        name text not null,
        amount numeric(12,2),
        updated_at timestamptz not null default now()
      )
    `);
    await env.db.query(
      `insert into src.items (name, amount, updated_at)
       select 'ha-' || g, g * 1.5, now() - (g || ' seconds')::interval
       from generate_series(1, $1::int) g`,
      [ROWS],
    );

    const source = await createSource(env.db, workspace.id, {
      connector: "source-postgres",
      name: "ha-source",
      config: { url: env.url, schemas: ["src"], batch_size: 100 },
    });
    const destination = await createDestination(env.db, workspace.id, {
      connector: "destination-postgres",
      name: "ha-destination",
      config: { url: env.url, schema: "ha_dest", batch_size: 100 },
    });
    const connection = await createConnectionFromSelection({ db: env.db, secretBox }, workspace.id, {
      name: "ha-items",
      source: source.id,
      destination: destination.id,
      streams: [
        {
          namespace: "src",
          stream: "items",
          read: "incremental",
          write: "append_deduped",
          cursor: "updated_at",
          primaryKeys: ["id"],
        },
      ],
    });

    const shared = childEnv(env.url);
    const apiPortA = 3400 + Math.floor(Math.random() * 500);
    const apiPortB = apiPortA + 1;
    const apiEnv = (port: number) => ({
      ...shared,
      GASBYTE_PORT: String(port),
      GASBYTE_HOST: "127.0.0.1",
      GASBYTE_DRAIN_MS: "1500",
    });

    const apiA = spawnChild("api-a", "src/api/main.ts", apiEnv(apiPortA));
    const apiB = spawnChild("api-b", "src/api/main.ts", apiEnv(apiPortB));
    await Promise.all([
      waitForReady(apiPortA, 200, "api-a ready"),
      waitForReady(apiPortB, 200, "api-b ready"),
    ]);

    const { job } = await enqueueJob(env.db, workspace.id, connection.connection.id);
    sseAbort = new AbortController();
    const sse = await fetch(`http://127.0.0.1:${apiPortA}/api/jobs/${job.id}/events`, {
      headers: { authorization: `Bearer ${token}` },
      signal: sseAbort.signal,
    });
    if (!sse.ok || !sse.body) throw new Error(`SSE open failed: ${sse.status}`);
    const sseReader = sse.body.getReader();
    const before = await readChunk(sseReader, 5_000);
    if (before.kind !== "data") throw new Error(`SSE did not deliver before drain: ${before.kind}`);

    apiA.proc.kill("SIGTERM");
    await waitForReady(apiPortA, 503, "api-a draining readiness");
    const duringDrain = await readChunk(sseReader, 3_000);
    if (duringDrain.kind !== "data") {
      throw new Error("in-flight SSE request did not survive the API drain");
    }
    if ((await status(apiPortB, "/api/ready")) !== 200) {
      throw new Error("healthy API replica stopped reporting ready during peer drain");
    }

    await sseReader.cancel();
    sseAbort.abort();
    const apiExit = await Promise.race([
      apiA.proc.exited,
      sleep(10_000).then(() => {
        throw new Error("api-a did not exit after its in-flight request finished");
      }),
    ]);
    if (apiExit !== 0) throw new Error(`api-a exited with ${apiExit}`);
    if ((await status(apiPortA, "/api/ready")) !== 0) {
      throw new Error("api-a still accepts requests after shutdown");
    }
    console.log("[ha] PASS api drain: readiness 503, in-flight SSE survived, peer stayed ready");

    const workerEnv = {
      ...shared,
      GASBYTE_WORKER_POLL_MS: "50",
      GASBYTE_WORKER_CONCURRENCY: "1",
      GASBYTE_BATCH_SIZE: "1",
    };
    const workerA = spawnChild("worker-a", "src/worker/main.ts", workerEnv);
    await waitFor("worker-a claim", 30_000, async () => (await jobStatus(env.db, job.id)) === "running");

    workerA.proc.kill("SIGKILL");
    await workerA.proc.exited;
    if ((await jobStatus(env.db, job.id)) !== "running") {
      throw new Error("job finished before the worker could be killed");
    }

    await env.db.query("update jobs set lease_expires_at = now() - interval '1 minute' where id = $1", [job.id]);
    const workerB = spawnChild("worker-b", "src/worker/main.ts", workerEnv);
    await waitFor("worker-b completion", 180_000, async () => (await jobStatus(env.db, job.id)) === "succeeded");

    const rows = await env.db.query<{ n: string }>("select count(*)::text as n from ha_dest.items");
    if (Number(rows.rows[0]?.n) !== ROWS) {
      throw new Error(`destination row count mismatch: ${rows.rows[0]?.n} != ${ROWS}`);
    }
    const successes = await env.db.query<{ n: string }>(
      "select count(*)::text as n from attempts where job_id = $1 and status = 'succeeded'",
      [job.id],
    );
    if (Number(successes.rows[0]?.n) !== 1) {
      throw new Error(`expected exactly one successful attempt, got ${successes.rows[0]?.n}`);
    }
    console.log("[ha] PASS worker kill: peer recovered the lease and exactly one completion won");
    workerB.proc.kill("SIGKILL");
    await workerB.proc.exited;

    await env.db.query(
      `update connections
       set schedule = '{"type":"interval","minutes":5}'::jsonb,
           next_run_at = now() - interval '1 minute'
       where id = $1`,
      [connection.connection.id],
    );

    const schedulerEnv = {
      ...shared,
      GASBYTE_SCHEDULER_INTERVAL_MS: "500",
    };
    const schedulers = [
      spawnChild("scheduler-a", "src/scheduler/main.ts", schedulerEnv),
      spawnChild("scheduler-b", "src/scheduler/main.ts", schedulerEnv),
    ];
    await waitFor(
      "scheduler startup",
      20_000,
      () => schedulers.every((child) => child.logs.some((line) => line.includes("scheduler started"))),
    );

    const enqueued = (line: string) =>
      line.includes('"msg":"scheduler pass"') && line.includes('"enqueued":1');
    await waitFor("scheduler leader enqueue", 20_000, () =>
      schedulers.some((child) => child.logs.some(enqueued)),
    );
    const leader = schedulers.find((child) => child.logs.some(enqueued));
    if (!leader) throw new Error("scheduler leader not identified");
    const survivor = schedulers.find((child) => child !== leader)!;

    leader.proc.kill("SIGKILL");
    await leader.proc.exited;
    await env.db.query(
      "update jobs set status = 'cancelled', finished_at = now() where connection_id = $1 and trigger = 'schedule' and status = 'pending'",
      [connection.connection.id],
    );
    const survivorPasses = survivor.logs.filter(enqueued).length;
    await env.db.query("update connections set next_run_at = now() - interval '1 minute' where id = $1", [
      connection.connection.id,
    ]);
    await waitFor("scheduler failover enqueue", 20_000, () => survivor.logs.filter(enqueued).length > survivorPasses);

    const scheduled = await env.db.query<{ n: string }>(
      "select count(*)::text as n from jobs where connection_id = $1 and trigger = 'schedule'",
      [connection.connection.id],
    );
    if (Number(scheduled.rows[0]?.n) !== 2) {
      throw new Error(`expected exactly two scheduled jobs, got ${scheduled.rows[0]?.n}`);
    }
    console.log("[ha] PASS scheduler kill: peer acquired leadership and enqueued exactly once");
  } finally {
    sseAbort?.abort();
    for (const child of children) {
      try {
        child.proc.kill("SIGKILL");
      } catch {
        // already exited
      }
    }
    await Promise.allSettled(children.map((child) => child.proc.exited));
    await env.stop();
    rmSync(dataDir, { recursive: true, force: true });
  }
}

try {
  await main();
  console.log("[ha] PASS process-level HA verification");
} catch (error) {
  for (const child of children) {
    const tail = child.logs.slice(-20).join("\n");
    if (tail) console.error(`[ha] ${child.name} log tail:\n${tail}`);
  }
  console.error(`[ha] FAIL ${error instanceof Error ? error.message : String(error)}`);
  process.exit(1);
}
