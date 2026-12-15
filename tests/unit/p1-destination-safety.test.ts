import { describe, expect, it } from "bun:test";
import type { ConfiguredStream, ConnectorContext, RecordMessage } from "../../src/core/types.ts";
import { CancelledError } from "../../src/core/errors.ts";
import {
  destinationPostgres,
  destinationTableName as postgresTableName,
  resolveTarget as postgresResolveTarget,
} from "../../src/connectors/destination-postgres.ts";
import {
  destinationMysql,
  destinationTableName as mysqlTableName,
  resolveTarget as mysqlResolveTarget,
} from "../../src/connectors/destination-mysql.ts";
import {
  destinationBigQuery,
  resolveTarget as bigQueryResolveTarget,
} from "../../src/connectors/destination-bigquery.ts";
import { destinationTableName as bigQueryTableName } from "../../src/connectors/bigquery/common.ts";
import { destinationS3 } from "../../src/connectors/destination-s3.ts";
import { destinationGcs } from "../../src/connectors/destination-gcs.ts";
import { streamPrefix } from "../../src/connectors/object-storage.ts";

function stream(namespace = "one", name = "orders"): ConfiguredStream {
  return {
    name,
    namespace,
    jsonSchema: {
      type: "object",
      properties: { id: { type: "integer" }, name: { type: "string" } },
    },
    primaryKey: [["id"]],
    cursor: null,
    selectedFields: null,
    isResumable: true,
    deleteMode: "soft",
    syncMode: { read: "full_refresh", write: "overwrite" },
  };
}

function record(): RecordMessage {
  return {
    stream: "orders",
    namespace: "one",
    emittedAt: "2026-01-01T00:00:00.000Z",
    data: { id: 1, name: "one" },
  };
}

function abortedContext(): ConnectorContext {
  const controller = new AbortController();
  controller.abort();
  return { signal: controller.signal, logger: () => {} };
}

async function expectCancelled(action: () => Promise<unknown>): Promise<void> {
  try {
    await action();
  } catch (error) {
    expect(error).toBeInstanceOf(CancelledError);
    return;
  }
  throw new Error("expected CancelledError");
}

describe("destination target identity", () => {
  it("resolves Postgres table targets without the stream namespace", () => {
    const config = { url: "postgres://user:pass@localhost/db", schema: "analytics", prefix: "pre_" };
    const first = postgresResolveTarget(config, stream("alpha"));
    const second = postgresResolveTarget(config, stream("beta"));
    const table = postgresTableName(config, "orders");
    expect(first).toBe("analytics.pre_orders");
    expect(second).toBe(first);
    expect(destinationPostgres.resolveTarget?.(config, stream("alpha"))).toBe(first);
    expect(postgresTableName(config, { namespace: "alpha", stream: "orders" })).toEqual(table);
    expect(postgresResolveTarget({ ...config, prefix: "other_" }, stream("alpha"))).not.toBe(first);
  });

  it("resolves MySQL and BigQuery table targets without the stream namespace", () => {
    const mysqlConfig = { url: "mysql://user:pass@localhost/warehouse", prefix: "pre_" };
    const mysqlFirst = mysqlResolveTarget(mysqlConfig, stream("alpha"));
    const mysqlSecond = mysqlResolveTarget(mysqlConfig, stream("beta"));
    const mysqlTable = mysqlTableName(mysqlConfig, "orders");
    expect(mysqlFirst).toBe("warehouse.pre_orders");
    expect(mysqlSecond).toBe(mysqlFirst);
    expect(destinationMysql.resolveTarget?.(mysqlConfig, stream("alpha"))).toBe(mysqlFirst);
    expect(mysqlTableName(mysqlConfig, { namespace: "alpha", stream: "orders" })).toEqual(mysqlTable);

    const bigQueryConfig = { project_id: "project", dataset: "analytics", prefix: "pre_" };
    const bigQueryFirst = bigQueryResolveTarget(bigQueryConfig, stream("alpha"));
    const bigQuerySecond = bigQueryResolveTarget(bigQueryConfig, stream("beta"));
    const bigQueryTable = bigQueryTableName(bigQueryConfig, "orders");
    expect(bigQueryFirst).toBe("analytics.pre_orders");
    expect(bigQuerySecond).toBe(bigQueryFirst);
    expect(destinationBigQuery.resolveTarget?.(bigQueryConfig, stream("alpha"))).toBe(bigQueryFirst);
    expect(bigQueryTableName(bigQueryConfig, { namespace: "alpha", stream: "orders" })).toEqual(bigQueryTable);
  });

  it("includes the stream namespace in object storage prefixes", () => {
    const config = { bucket: "bucket", prefix: "/exports/", compression: "none" as const };
    const alpha = stream("alpha", "orders");
    const beta = stream("beta", "orders");
    expect(streamPrefix(config, alpha)).toBe("exports/alpha/orders/");
    expect(streamPrefix(config, beta)).toBe("exports/beta/orders/");
    expect(destinationS3.resolveTarget?.({ bucket: "bucket", prefix: "/exports/" }, alpha)).toBe("exports/alpha/orders/");
    expect(destinationS3.resolveTarget?.({ bucket: "bucket", prefix: "/exports/" }, beta)).toBe("exports/beta/orders/");
    expect(destinationGcs.resolveTarget?.({ bucket: "bucket", prefix: "/exports/" }, alpha)).toBe("exports/alpha/orders/");
    expect(destinationGcs.resolveTarget?.({ bucket: "bucket", prefix: "/exports/" }, beta)).toBe("exports/beta/orders/");
  });
});

describe("destination cancellation", () => {
  it("refuses Postgres begin, write, and clear before connecting", async () => {
    const ctx = abortedContext();
    await expectCancelled(() => destinationPostgres.beginStream({}, stream(), ctx));
    await expectCancelled(() => destinationPostgres.writeBatch({}, stream(), [record()], ctx));
    await expectCancelled(() => destinationPostgres.clearStream!({}, stream(), ctx));
  });

  it("refuses MySQL begin, write, and clear before connecting", async () => {
    const ctx = abortedContext();
    await expectCancelled(() => destinationMysql.beginStream({}, stream(), ctx));
    await expectCancelled(() => destinationMysql.writeBatch({}, stream(), [record()], ctx));
    await expectCancelled(() => destinationMysql.clearStream!({}, stream(), ctx));
  });

  it("refuses BigQuery begin, write, and clear before creating a client", async () => {
    const ctx = abortedContext();
    await expectCancelled(() => destinationBigQuery.beginStream({}, stream(), ctx));
    await expectCancelled(() => destinationBigQuery.writeBatch({}, stream(), [record()], ctx));
    await expectCancelled(() => destinationBigQuery.clearStream!({}, stream(), ctx));
  });
});
