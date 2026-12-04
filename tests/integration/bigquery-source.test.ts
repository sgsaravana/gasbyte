import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { BigQuery } from "@google-cloud/bigquery";
import { buildConfiguredStream } from "../../src/core/catalog.ts";
import type { ConfiguredStream, StreamState } from "../../src/core/types.ts";
import { sourceBigQuery } from "../../src/connectors/source-bigquery.ts";

const project = process.env.BIGQUERY_TEST_PROJECT;
const dataset = process.env.BIGQUERY_TEST_DATASET ?? "gasbyte_test";
const location = process.env.BIGQUERY_TEST_LOCATION;
const describeBigQuery = project ? describe : describe.skip;
const table = "gasbyte_source_items";

async function read(stream: ConfiguredStream, state?: StreamState): Promise<{ ids: number[]; state: StreamState | null }> {
  const states = new Map<string, StreamState>();
  if (state) states.set(`${stream.namespace}.${stream.name}`, state);
  const ids: number[] = [];
  let lastState: StreamState | null = null;
  for await (const batch of sourceBigQuery.read(
    { project_id: project!, dataset, ...(location ? { location } : {}) },
    [stream],
    states,
    { signal: new AbortController().signal, logger: () => {}, batchSize: 2 },
  )) {
    for (const record of batch.records) ids.push(Number(record.data.id));
    if (batch.state) lastState = batch.state;
  }
  return { ids, state: lastState };
}

describeBigQuery("BigQuery source against a real project", () => {
  let client: BigQuery;

  beforeAll(async () => {
    client = new BigQuery({ projectId: project });
    const ds = client.dataset(dataset);
    const [exists] = await ds.exists();
    if (!exists) await ds.create(location ? { location } : {});
    try {
      await ds.table(table).delete();
    } catch {
      // first run
    }
    await client.query({
      query: `create table \`${project}.${dataset}.${table}\` (
        id INT64,
        name STRING,
        updated_at TIMESTAMP
      )`,
      location,
    });
    await client.query({
      query: `insert into \`${project}.${dataset}.${table}\` (id, name, updated_at) values
        (1, 'one', TIMESTAMP '2026-01-01T00:00:01Z'),
        (2, 'two', TIMESTAMP '2026-01-01T00:00:02Z'),
        (3, 'three', TIMESTAMP '2026-01-01T00:00:03Z')`,
      location,
    });
  }, 120_000);

  afterAll(async () => {
    await client?.dataset(dataset).table(table).delete().catch(() => undefined);
  });

  it("discovers tables and reads a full refresh", async () => {
    const catalog = await sourceBigQuery.discover({ project_id: project!, dataset });
    const discovered = catalog.streams.find((stream) => stream.name === table);
    expect(discovered).toBeDefined();
    expect(discovered!.jsonSchema.properties?.id).toMatchObject({ type: ["integer", "null"] });
    expect(discovered!.cursorFields).toContain("updated_at");

    const stream = buildConfiguredStream({ discovered: discovered!, syncMode: { read: "full_refresh", write: "append" } });
    expect((await read(stream)).ids).toEqual([1, 2, 3]);
  }, 120_000);

  it("counts records for a full refresh and an incremental checkpoint", async () => {
    const catalog = await sourceBigQuery.discover({ project_id: project!, dataset });
    const discovered = catalog.streams.find((entry) => entry.name === table)!;
    const ctx = { signal: new AbortController().signal, logger: () => {}, batchSize: 2 };
    const full = buildConfiguredStream({ discovered, syncMode: { read: "full_refresh", write: "append" } });
    expect(
      await sourceBigQuery.countRecords!(
        { project_id: project!, dataset, ...(location ? { location } : {}) },
        full,
        undefined,
        ctx,
      ),
    ).toBe(3);

    const incremental = buildConfiguredStream({
      discovered,
      syncMode: { read: "incremental", write: "append" },
      cursor: "updated_at",
    });
    const result = await read(incremental);
    expect(
      await sourceBigQuery.countRecords!(
        { project_id: project!, dataset, ...(location ? { location } : {}) },
        incremental,
        result.state!,
        ctx,
      ),
    ).toBe(0);
  }, 120_000);

  it("resumes an incremental read from cursor state", async () => {
    const catalog = await sourceBigQuery.discover({ project_id: project!, dataset });
    const discovered = catalog.streams.find((stream) => stream.name === table)!;
    const stream = buildConfiguredStream({
      discovered,
      syncMode: { read: "incremental", write: "append" },
      cursor: "updated_at",
    });
    const first = await read(stream);
    expect(first.ids).toEqual([1, 2, 3]);

    await client.query({
      query: `insert into \`${project}.${dataset}.${table}\` (id, name, updated_at)
        values (4, 'four', TIMESTAMP '2026-01-01T00:00:04Z')`,
      location,
    });
    expect((await read(stream, first.state!)).ids).toEqual([4]);
  }, 120_000);
});
