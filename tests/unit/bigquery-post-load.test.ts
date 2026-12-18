import { describe, expect, it } from "bun:test";
import { CancelledError } from "../../src/core/errors.ts";
import {
  bigQueryDuplicateCountSql,
  bigQueryDuplicateSampleSql,
  bigQueryFreshnessSql,
  bigQueryNullFractionSql,
  bigQueryNullSampleSql,
  bigQueryPostLoadTable,
  bigQueryRowCountSql,
  openBigQueryPostLoadClient,
} from "../../src/connectors/bigquery/post-load.ts";

const table = "`demo-project`.`analytics`.`src_orders`";

describe("BigQuery post-load SQL", () => {
  it("resolves the destination typed table with prefix and dataset", () => {
    expect(
      bigQueryPostLoadTable(
        { project_id: "demo-project", dataset: "analytics", prefix: "src_" },
        { stream: "orders" },
      ),
    ).toBe(table);
    expect(
      bigQueryPostLoadTable(
        { project_id: "demo-project", dataset: "analytics" },
        { namespace: "public", stream: "orders" },
      ),
    ).toBe("`demo-project`.`analytics`.`orders`");
  });

  it("builds checks that exclude soft-deleted rows", () => {
    expect(bigQueryRowCountSql(table)).toContain("NOT COALESCE(`_deleted`, FALSE)");
    expect(bigQueryFreshnessSql(table, "updated_at")).toContain(
      "TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), TIMESTAMP(MAX(`updated_at`)), MILLISECOND) / 1000.0 AS value",
    );
    expect(bigQueryFreshnessSql(table, "updated_at")).toContain("NOT COALESCE(`_deleted`, FALSE)");
    expect(bigQueryNullFractionSql(table, "total_amount")).toContain(
      "AVG(CASE WHEN `total_amount` IS NULL THEN 1.0 ELSE 0 END) AS value",
    );
    expect(bigQueryNullFractionSql(table, "total_amount")).toContain("NOT COALESCE(`_deleted`, FALSE)");
  });

  it("builds failure samples that preserve renamed column names", () => {
    const nullSample = bigQueryNullSampleSql(table, "total_amount");
    expect(nullSample).toContain("SELECT TO_JSON_STRING(t) AS row FROM");
    expect(nullSample).toContain("NOT COALESCE(t.`_deleted`, FALSE) AND t.`total_amount` IS NULL LIMIT 5");

    const duplicateSample = bigQueryDuplicateSampleSql(table, ["a", "b"], 1);
    expect(duplicateSample).toContain("JSON_ARRAY(`a`, `b`) AS columns");
    expect(duplicateSample).toContain("COUNT(*) AS `count`");
    expect(duplicateSample).toContain("GROUP BY `a`, `b`");
    expect(duplicateSample).toContain("HAVING COUNT(*) > 2");
    expect(duplicateSample).toContain("ORDER BY COUNT(*) DESC LIMIT 5");
  });

  it("counts duplicate rows with the configured threshold", () => {
    const sql = bigQueryDuplicateCountSql(table, ["a", "b"], 1);
    expect(sql).toContain("SELECT COALESCE(SUM(n - 1), 0) AS value FROM (");
    expect(sql).toContain("GROUP BY `a`, `b` HAVING COUNT(*) > 2");
  });

  it("rejects immediately when the signal is already aborted", async () => {
    const client = openBigQueryPostLoadClient({ project_id: "demo-project", dataset: "analytics" });
    const controller = new AbortController();
    controller.abort();
    await expect(
      client.query("SELECT 1", { signal: controller.signal, timeoutMs: 1_000 }),
    ).rejects.toBeInstanceOf(CancelledError);
    await client.close();
  });
});
