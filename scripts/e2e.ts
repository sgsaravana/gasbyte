/**
 * End-to-end smoke: real Postgres, API process, worker process, CLI process.
 * Run: bun run scripts/e2e.ts
 */
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import EmbeddedPostgres from "embedded-postgres";
import { Db } from "../src/db/client.ts";
import { migrate } from "../src/db/migrate.ts";

const port = 3200 + Math.floor(Math.random() * 2000);
const apiPort = port + 1000;
const dir = mkdtempSync(join(tmpdir(), "gasbyte-e2e-"));
const dataDir = join(dir, "data");
const token = "e2e-token";
const bun = process.execPath;

function log(message: string): void {
  console.log(`[e2e] ${message}`);
}

function childEnv(databaseUrl: string): Record<string, string> {
  return {
    ...process.env as Record<string, string>,
    DATABASE_URL: databaseUrl,
    GASBYTE_API_TOKEN: token,
    GASBYTE_API_URL: `http://127.0.0.1:${apiPort}/api`,
    GASBYTE_PORT: String(apiPort),
    GASBYTE_DATA_DIR: dataDir,
    GASBYTE_SECRET_KEY: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
    GASBYTE_WORKER_POLL_MS: "100",
  };
}

async function run(args: string[], env: Record<string, string>): Promise<{ code: number; out: string; err: string }> {
  const proc = Bun.spawn([bun, ...args], { env, cwd: process.cwd(), stdout: "pipe", stderr: "pipe" });
  const [out, err, code] = await Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
    proc.exited,
  ]);
  return { code, out, err };
}

async function waitForHealth(): Promise<void> {
  for (let attempt = 0; attempt < 100; attempt++) {
    try {
      const response = await fetch(`http://127.0.0.1:${apiPort}/api/health`);
      if (response.ok) return;
    } catch {
      // not up yet
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  throw new Error("API did not become healthy");
}

const server = new EmbeddedPostgres({
  databaseDir: join(dir, "pg"),
  user: "postgres",
  password: "pw",
  port,
  persistent: false,
  autoRehydrateSymlinks: true,
});
await server.initialise();
await server.start();
const databaseUrl = `postgres://postgres:pw@127.0.0.1:${port}/postgres`;

const db = new Db({ connectionString: databaseUrl, max: 4 });
await migrate(db);
await db.query("create schema if not exists src");
await db.query(`
  create table src.items (
    id bigint generated always as identity primary key,
    name text not null,
    amount numeric(12,2),
    updated_at timestamptz not null default now()
  )
`);
await db.query(`
  insert into src.items (name, amount, updated_at)
  select 'e2e-' || g, g * 3.25, now() - (g || ' seconds')::interval
  from generate_series(1, 30) g
`);

const env = childEnv(databaseUrl);
const api = Bun.spawn([bun, "src/api/main.ts"], { env, cwd: process.cwd(), stdout: "pipe", stderr: "pipe" });
const worker = Bun.spawn([bun, "src/worker/main.ts"], { env, cwd: process.cwd(), stdout: "pipe", stderr: "pipe" });

let failed = false;
try {
  await waitForHealth();
  log(`API healthy on :${apiPort}`);

  const cliBase = ["src/cli/main.ts", "--api", `http://127.0.0.1:${apiPort}/api`, "--token", token];

  const source = await run([...cliBase, "source", "add", "--name", "e2e-src", "--url", databaseUrl, "--schemas", "src"], env);
  if (source.code !== 0) throw new Error(`source add failed: ${source.err || source.out}`);
  log("source created");

  const destination = await run(
    [...cliBase, "dest", "add", "--name", "e2e-dw", "--url", databaseUrl, "--schema", "e2e_dest"],
    env,
  );
  if (destination.code !== 0) throw new Error(`dest add failed: ${destination.err || destination.out}`);
  log("destination created");

  const connection = await run(
    [
      ...cliBase,
      "connection",
      "create",
      "--name",
      "e2e-items",
      "--source",
      "e2e-src",
      "--destination",
      "e2e-dw",
      "--stream",
      "items",
      "--read",
      "incremental",
      "--write",
      "append_deduped",
      "--cursor",
      "updated_at",
      "--pk",
      "id",
    ],
    env,
  );
  if (connection.code !== 0) throw new Error(`connection create failed: ${connection.err || connection.out}`);
  log("connection created");

  const sync = await run([...cliBase, "connection", "sync", "e2e-items", "--follow"], env);
  if (sync.code !== 0) {
    console.log(sync.out);
    console.error(sync.err);
    throw new Error("sync failed");
  }
  log("sync succeeded");
  if (!sync.out.includes("succeeded")) throw new Error("missing success status in output");

  const rows = await db.query<{ n: string }>("select count(*)::text as n from e2e_dest.items");
  if (Number(rows.rows[0]?.n) !== 30) throw new Error(`expected 30 rows, got ${rows.rows[0]?.n}`);
  log("destination row count verified: 30");

  const jobs = await run([...cliBase, "job", "list"], env);
  if (jobs.code !== 0 || !jobs.out.includes("succeeded")) throw new Error("job list did not show success");
  log("job history verified");

  console.log("\nE2E PASS");
} catch (error) {
  failed = true;
  console.error("\nE2E FAIL:", error instanceof Error ? error.message : error);
  const apiOut = await new Response(api.stdout).text().catch(() => "");
  const apiErr = await new Response(api.stderr).text().catch(() => "");
  console.error("api stdout:", apiOut.slice(-2000));
  console.error("api stderr:", apiErr.slice(-2000));
} finally {
  api.kill();
  worker.kill();
  await Promise.all([api.exited, worker.exited]);
  await db.close();
  await server.stop();
  rmSync(dir, { recursive: true, force: true });
  process.exit(failed ? 1 : 0);
}
