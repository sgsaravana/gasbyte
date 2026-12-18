import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { BigQuery } from "@google-cloud/bigquery";
import type { ConnectionBundle } from "../../src/db/repo.ts";
import type { TestEnv } from "../helpers/env.ts";
import { fakeJob, startEnv } from "../helpers/env.ts";
import { createConnectionFromSelection } from "../../src/runtime/connections.ts";
import { runSync } from "../../src/runtime/engine.ts";
import { createDestination, createSource } from "../../src/db/repo.ts";
import { createQualityCheck } from "../../src/db/quality-repo.ts";
import { createTransformModel } from "../../src/db/transform-repo.ts";

const project = process.env.BIGQUERY_TEST_PROJECT;
const dataset = process.env.BIGQUERY_TEST_DATASET ?? "gasbyte_test";
const location = process.env.BIGQUERY_TEST_LOCATION;
const describeBigQuery = project ? describe : describe.skip;
const prefix = "gasbyte_it_";
const tables = [
  `${prefix}quality_items`,
  `_raw_${prefix}quality_items`,
  `${prefix}quality_items__history`,
  `${prefix}mart`,
  `${prefix}mart_counts`,
];

describeBigQuery("BigQuery destination post-load transforms and quality", () => {
  let env: TestEnv;
  let client: BigQuery;
  let bundle: ConnectionBundle;

  async function deleteTables(): Promise<void> {
    for (const name of tables) {
      await client.dataset(dataset).table(name).delete().catch(() => undefined);
    }
  }

  beforeAll(async () => {
    env = await startEnv();
    client = new BigQuery({ projectId: project });
    const ds = client.dataset(dataset);
    const [exists] = await ds.exists();
    if (!exists) await ds.create(location ? { location } : {});
    await deleteTables();

    await env.db.query(`create table src.bq_quality_items (
      id integer primary key,
      amount numeric(12,2),
      updated_at timestamptz not null default now()
    )`);
    await env.db.query(`insert into src.bq_quality_items (id, amount, updated_at) values
      (1, 10.00, now()),
      (2, 10.00, now()),
      (3, null, now())`);

    const source = await createSource(env.db, env.workspace.id, {
      connector: "source-postgres",
      name: "bq-post-load-source",
      config: { url: env.url, schemas: ["src"], batch_size: 100 },
    });
    const destination = await createDestination(env.db, env.workspace.id, {
      connector: "destination-bigquery",
      name: "bq-post-load-dest",
      config: {
        project_id: project!,
        dataset,
        ...(location ? { location } : {}),
        prefix,
      },
    });
    bundle = await createConnectionFromSelection(
      { db: env.db, secretBox: env.secretBox },
      env.workspace.id,
      {
        name: "bq-post-load",
        source: source.id,
        destination: destination.id,
        streams: [
          {
            namespace: "src",
            stream: "bq_quality_items",
            read: "full_refresh",
            write: "overwrite_deduped",
            primaryKeys: ["id"],
            columnRenames: { amount: "total_amount" },
          },
        ],
      },
    );

    const connectionId = bundle.connection.id;
    await createQualityCheck(env.db, env.workspace.id, connectionId, {
      namespace: "src",
      stream: "bq_quality_items",
      name: "items-count",
      kind: "row_count",
      columnName: null,
      config: { min: 1 },
    });
    await createQualityCheck(env.db, env.workspace.id, connectionId, {
      namespace: "src",
      stream: "bq_quality_items",
      name: "items-fresh",
      kind: "freshness",
      columnName: "updated_at",
      config: { max_age_seconds: 3_600 },
    });
    await createQualityCheck(env.db, env.workspace.id, connectionId, {
      namespace: "src",
      stream: "bq_quality_items",
      name: "amount-not-null",
      kind: "null_fraction",
      columnName: "amount",
      config: { max_fraction: 0 },
    });
    await createQualityCheck(env.db, env.workspace.id, connectionId, {
      namespace: "src",
      stream: "bq_quality_items",
      name: "amount-duplicate",
      kind: "duplicate_count",
      columnName: "amount",
      config: { max_duplicates: 0, columns: ["amount"] },
    });
    await createTransformModel(env.db, env.workspace.id, connectionId, {
      name: "base_mart",
      sql: `create or replace table ${prefix}mart as
        select id, total_amount
        from ${prefix}quality_items
        where not coalesce(_deleted, false) and total_amount = 10`,
    });
    await createTransformModel(env.db, env.workspace.id, connectionId, {
      name: "dependent_mart",
      dependsOn: ["base_mart"],
      sql: `create or replace table ${prefix}mart_counts as
        select count(*) as n from ${prefix}mart`,
    });
  }, 120_000);

  afterAll(async () => {
    if (client) await deleteTables().catch(() => undefined);
    await env?.stop();
  });

  it("runs transforms and quality checks against the BigQuery destination", async () => {
    const logs: Array<{ level: string; message: string }> = [];
    const result = await runSync(
      {
        db: env.db,
        secretBox: env.secretBox,
        batchSize: 100,
        logger: (level, message) => logs.push({ level, message }),
      },
      fakeJob(bundle.connection.id, env.workspace.id),
      new AbortController().signal,
    );

    expect(result.status).toBe("succeeded");
    expect(result.records).toBe(3);
    expect(
      logs.some(
        (entry) =>
          entry.level === "WARN" &&
          /(transforms|quality checks) skipped/i.test(entry.message) &&
          entry.message.includes("destination-bigquery"),
      ),
    ).toBe(false);
    expect(result.transformations?.models).toBe(2);
    expect(result.transformations?.succeeded).toBe(2);
    expect(result.transformations?.failed).toBe(0);
    expect(result.quality?.checks).toBe(4);
    expect(result.quality?.passed).toBe(2);
    expect(result.quality?.failed).toBe(2);
    expect(result.quality?.errors).toBe(0);

    const results = await env.db.query<{
      name: string;
      status: string;
      observed: number | null;
      sample: unknown;
      message: string | null;
    }>(
      `select q.name, r.status, r.observed, r.sample, r.message
       from quality_results r
       join quality_checks q on q.id = r.check_id
       where q.connection_id = $1
       order by q.name`,
      [bundle.connection.id],
    );
    expect(results.rows.map((row) => row.name)).toEqual([
      "amount-duplicate",
      "amount-not-null",
      "items-count",
      "items-fresh",
    ]);
    const duplicate = results.rows.find((row) => row.name === "amount-duplicate");
    const notNull = results.rows.find((row) => row.name === "amount-not-null");
    const count = results.rows.find((row) => row.name === "items-count");
    const freshness = results.rows.find((row) => row.name === "items-fresh");
    expect(duplicate?.status).toBe("failed");
    expect(Number(duplicate?.observed)).toBe(1);
    expect(Array.isArray(duplicate?.sample)).toBe(true);
    expect((duplicate?.sample as Array<{ count?: number }>)[0]?.count).toBe(2);
    expect(notNull?.status).toBe("failed");
    expect(Number(notNull?.observed)).toBeCloseTo(1 / 3, 5);
    expect(JSON.stringify(notNull?.sample)).toContain("total_amount");
    expect(count?.status).toBe("passed");
    expect(Number(count?.observed)).toBe(3);
    expect(freshness?.status).toBe("passed");

    const [martRows] = await client.query({
      query: `select id from \`${project}.${dataset}.${prefix}mart\` order by id`,
      location,
    });
    expect(martRows.map((row: { id: unknown }) => Number(row.id))).toEqual([1, 2]);
    const [countRows] = await client.query({
      query: `select n from \`${project}.${dataset}.${prefix}mart_counts\``,
      location,
    });
    expect(Number(countRows[0]?.n)).toBe(2);
  }, 120_000);
});
