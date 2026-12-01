import pg from "pg";

const { Pool } = pg;
export type { PoolClient, QueryResult, QueryResultRow } from "pg";

export interface DbOptions {
  connectionString: string;
  max?: number;
  applicationName?: string;
}

export class Db {
  readonly pool: pg.Pool;

  constructor(options: DbOptions) {
    this.pool = new Pool({
      connectionString: options.connectionString,
      max: options.max ?? 10,
      application_name: options.applicationName ?? "gasbyte",
      // Fail fast instead of hanging the worker forever on a dead database.
      connectionTimeoutMillis: 10_000,
      idleTimeoutMillis: 30_000,
    });
    this.pool.on("error", (err) => {
      // Pool-level errors are surfaced per-query; keep the process alive.
      console.error(JSON.stringify({ level: "ERROR", msg: "pg pool error", error: err.message }));
    });
  }

  query<T extends pg.QueryResultRow = pg.QueryResultRow>(
    text: string,
    values: unknown[] = [],
  ): Promise<pg.QueryResult<T>> {
    return this.pool.query<T>(text, values as never[]);
  }

  async transaction<T>(fn: (client: pg.PoolClient) => Promise<T>): Promise<T> {
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      const result = await fn(client);
      await client.query("COMMIT");
      return result;
    } catch (error) {
      try {
        await client.query("ROLLBACK");
      } catch {
        // connection may already be broken; the original error is what matters
      }
      throw error;
    } finally {
      client.release();
    }
  }

  async close(): Promise<void> {
    await this.pool.end();
  }
}

export function dbFromEnv(env: NodeJS.ProcessEnv = process.env): Db {
  const connectionString = env.DATABASE_URL ?? env.GASBYTE_DATABASE_URL;
  if (!connectionString) {
    throw new Error("DATABASE_URL is required (postgres://user:pass@host:5432/db)");
  }
  return new Db({ connectionString });
}
