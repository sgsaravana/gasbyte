import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import type { Db } from "./client.ts";

const MIGRATIONS_DIR = fileURLToPath(new URL("./migrations/", import.meta.url));
const LOCK_KEY = "gasbyte.migrate";

interface Migration {
  version: number;
  name: string;
  sql: string;
}

function loadMigrations(dir: string): Migration[] {
  return readdirSync(dir)
    .filter((file) => /^\d+_.+\.sql$/.test(file))
    .sort((a, b) => Number.parseInt(a, 10) - Number.parseInt(b, 10))
    .map((file) => ({
      version: Number.parseInt(file, 10),
      name: file,
      sql: readFileSync(join(dir, file), "utf8"),
    }));
}

/**
 * Run pending migrations under a session advisory lock so API and worker can boot
 * concurrently without racing DDL.
 */
export async function migrate(db: Db, dir: string = MIGRATIONS_DIR): Promise<number[]> {
  const client = await db.pool.connect();
  try {
    await client.query("select pg_advisory_lock(hashtext($1))", [LOCK_KEY]);
    await client.query(`create table if not exists schema_migrations (
      version integer primary key,
      applied_at timestamptz not null default now()
    )`);
    const applied = new Set(
      (await client.query<{ version: number }>("select version from schema_migrations order by version")).rows.map(
        (row) => row.version,
      ),
    );
    const ran: number[] = [];
    for (const migration of loadMigrations(dir)) {
      if (applied.has(migration.version)) continue;
      await client.query("begin");
      try {
        await client.query(migration.sql);
        await client.query("insert into schema_migrations (version) values ($1) on conflict do nothing", [
          migration.version,
        ]);
        await client.query("commit");
      } catch (error) {
        await client.query("rollback");
        throw error;
      }
      ran.push(migration.version);
    }
    return ran;
  } finally {
    await client.query("select pg_advisory_unlock(hashtext($1))", [LOCK_KEY]).catch(() => undefined);
    client.release();
  }
}
