import { randomBytes, randomUUID } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import EmbeddedPostgres from "embedded-postgres";
import { Db } from "../../src/db/client.ts";
import { migrate } from "../../src/db/migrate.ts";
import {
  createDestination,
  createSource,
  ensureDefaultWorkspace,
  seedConnectorDefs,
  type DestinationRow,
  type SourceRow,
  type WorkspaceRow,
} from "../../src/db/repo.ts";
import { SecretBox } from "../../src/core/crypto.ts";
import { listConnectorSpecs } from "../../src/connectors/registry.ts";
import type { JobRow } from "../../src/db/repo.ts";

export interface TestEnv {
  db: Db;
  workspace: WorkspaceRow;
  secretBox: SecretBox;
  url: string;
  stop: () => Promise<void>;
}

let nextPort = 24000 + (process.pid % 2000);

async function startServer(options: { logicalReplication?: boolean } = {}): Promise<{ server: EmbeddedPostgres; url: string; dir: string }> {
  let lastError: unknown;
  for (let attempt = 0; attempt < 4; attempt++) {
    const port = nextPort++;
    const dir = mkdtempSync(join(tmpdir(), "gasbyte-pg-"));
    const server = new EmbeddedPostgres({
      databaseDir: dir,
      user: "postgres",
      password: "pw",
      port,
      persistent: false,
      autoRehydrateSymlinks: true,
      postgresFlags: options.logicalReplication
        ? ["-c", "wal_level=logical", "-c", "max_replication_slots=10", "-c", "max_wal_senders=10"]
        : [],
    });
    try {
      await server.initialise();
      await server.start();
      return { server, url: `postgres://postgres:pw@127.0.0.1:${port}/postgres`, dir };
    } catch (error) {
      lastError = error;
      try {
        await server.stop();
      } catch {
        // best effort
      }
      rmSync(dir, { recursive: true, force: true });
    }
  }
  throw lastError;
}

export interface BareTestEnv {
  db: Db;
  url: string;
  stop: () => Promise<void>;
}

/** Start an embedded Postgres with no schema applied, for migration tests. */
export async function startBareEnv(options: { logicalReplication?: boolean } = {}): Promise<BareTestEnv> {
  const { server, url, dir } = await startServer(options);
  const db = new Db({ connectionString: url, max: 8 });
  return {
    db,
    url,
    stop: async () => {
      await db.close();
      try {
        await server.stop();
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    },
  };
}

export async function startEnv(options: { logicalReplication?: boolean } = {}): Promise<TestEnv> {
  const { server, url, dir } = await startServer(options);
  const db = new Db({ connectionString: url, max: 8 });
  await migrate(db);
  const workspace = await ensureDefaultWorkspace(db);
  await seedConnectorDefs(db, listConnectorSpecs());
  await db.query("create schema if not exists src");
  await db.query(`
    create table src.items (
      id bigint generated always as identity primary key,
      name text not null,
      amount numeric(12,2),
      updated_at timestamptz not null default now()
    )
  `);
  const secretBox = SecretBox.withKey(randomBytes(32));
  return {
    db,
    workspace,
    secretBox,
    url,
    stop: async () => {
      await db.close();
      try {
        await server.stop();
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    },
  };
}

export async function seedItems(env: TestEnv, count: number, offsetSeconds = 0): Promise<void> {
  await env.db.query(
    `insert into src.items (name, amount, updated_at)
     select 'item-' || g || '-' || $1, g * 1.5, now() + ($1 || ' seconds')::interval - (g || ' seconds')::interval
     from generate_series(1, $2::int) g`,
    [offsetSeconds, count],
  );
}

export async function addItems(env: TestEnv, count: number, startAt: number): Promise<void> {
  await env.db.query(
    `insert into src.items (name, amount, updated_at)
     select 'late-' || g, g * 2.5, now() + interval '1 hour' + (g || ' milliseconds')::interval
     from generate_series($1::int, $2::int) g`,
    [startAt, startAt + count - 1],
  );
}

export async function createPgEndpoints(env: TestEnv): Promise<{ source: SourceRow; destination: DestinationRow }> {
  const source = await createSource(env.db, env.workspace.id, {
    connector: "source-postgres",
    name: "prod-db",
    config: { url: env.url, schemas: ["src"], batch_size: 100 },
  });
  const destination = await createDestination(env.db, env.workspace.id, {
    connector: "destination-postgres",
    name: "warehouse",
    config: { url: env.url, schema: "dest" },
  });
  return { source, destination };
}

export function fakeJob(connectionId: string, workspaceId: string): JobRow {
  return {
    id: randomUUID(),
    workspace_id: workspaceId,
    connection_id: connectionId,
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
}

export async function destCount(env: TestEnv, table: string, schema = "dest"): Promise<number> {
  const row = await env.db.query<{ n: string }>(`select count(*)::text as n from "${schema}"."${table}"`);
  return Number(row.rows[0]?.n ?? 0);
}

export async function tableExists(env: TestEnv, schema: string, table: string): Promise<boolean> {
  const row = await env.db.query(
    `select 1 from information_schema.tables where table_schema = $1 and table_name = $2`,
    [schema, table],
  );
  return row.rows.length > 0;
}
