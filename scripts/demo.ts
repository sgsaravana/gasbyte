/**
 * Local demo: embedded Postgres + API + worker, serving the built web UI.
 * Run: bun run scripts/demo.ts   (http://127.0.0.1:3500, token printed)
 */
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import EmbeddedPostgres from "embedded-postgres";
import { bootstrap } from "../src/runtime/bootstrap.ts";
import { buildServer } from "../src/api/server.ts";
import { authConfigFromEnv } from "../src/api/auth.ts";
import { runWorker } from "../src/runtime/worker.ts";

const port = Number(process.env.DEMO_PORT ?? 3500);
const dir = mkdtempSync(join(tmpdir(), "gasbyte-demo-"));
const server = new EmbeddedPostgres({
  databaseDir: join(dir, "pg"),
  user: "postgres",
  password: "pw",
  port: port + 1,
  persistent: false,
  autoRehydrateSymlinks: true,
});
await server.initialise();
await server.start();

const databaseUrl = `postgres://postgres:pw@127.0.0.1:${port + 1}/postgres`;
const runtime = await bootstrap({
  ...process.env,
  DATABASE_URL: databaseUrl,
  GASBYTE_API_TOKEN: "demo-token",
  GASBYTE_SECRET_KEY: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
  GASBYTE_DATA_DIR: join(dir, "data"),
});

const secretBox = runtime.secretBox;
const apiToken = runtime.apiToken;
if (!secretBox || !apiToken) throw new Error("demo bootstrap did not create a secret box and token");
await runtime.db.query("create schema if not exists src");
await runtime.db.query(`
  create table src.events (
    id bigint generated always as identity primary key,
    kind text not null,
    payload jsonb,
    updated_at timestamptz not null default now()
  )
`);
await runtime.db.query(`
  insert into src.events (kind, payload, updated_at)
  select 'event-' || g, jsonb_build_object('n', g), now() - (g || ' seconds')::interval
  from generate_series(1, 120) g
`);

const app = await buildServer({
  db: runtime.db,
  secretBox,
  workspaceId: runtime.workspace.id,
  apiToken,
  auth: authConfigFromEnv(process.env),
  webRoot: join(process.cwd(), "web/dist"),
});
await app.listen({ port, host: "127.0.0.1" });

let stopping = false;
void runWorker({
  db: runtime.db,
  secretBox,
  pollMs: 250,
  batchSize: 25,
  logToConsole: false,
  shouldStop: () => stopping,
});

console.log(JSON.stringify({ level: "INFO", msg: "demo ready", url: `http://127.0.0.1:${port}`, token: apiToken }));

const shutdown = async (): Promise<void> => {
  stopping = true;
  await app.close();
  await runtime.db.close();
  await server.stop();
  rmSync(dir, { recursive: true, force: true });
  process.exit(0);
};
process.on("SIGINT", () => void shutdown());
process.on("SIGTERM", () => void shutdown());
