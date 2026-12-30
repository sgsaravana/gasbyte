import { describe, expect, it } from "bun:test";
import {
  checkTransformModelStreamDependencies,
  parseTransformSql,
} from "../../src/runtime/transform-dependencies.ts";

const pgContext = {
  destinationConnector: "destination-postgres",
  destinationConfig: { url: "postgres://localhost/test", schema: "dest" },
  allStreams: [
    { namespace: "src", stream: "orders" },
    { namespace: "src", stream: "customers" },
  ],
  freshStreams: [{ namespace: "src", stream: "orders" }],
};

describe("parseTransformSql", () => {
  it("extracts select, CTAS, quoted, and joined table references", () => {
    expect(parseTransformSql('select id from "dest"."orders"').inputs.map((item) => item.raw)).toEqual([
      "dest.orders",
    ]);
    const ctas = parseTransformSql(
      "create table if not exists dest.order_summary as select id from dest.orders join dest.customers on true",
    );
    expect(ctas.uncertain).toBeNull();
    expect(ctas.outputs.map((item) => item.raw)).toEqual(["dest.order_summary"]);
    expect(ctas.inputs.map((item) => item.raw)).toEqual(["dest.orders", "dest.customers"]);
  });

  it("excludes CTE names while retaining underlying stream tables", () => {
    const parsed = parseTransformSql(
      "with recent as (select * from dest.orders), customers_cte as (select * from dest.customers) select * from recent join customers_cte on true",
    );
    expect(parsed.inputs.map((item) => item.raw)).toEqual(["dest.orders", "dest.customers"]);
  });

  it("handles comma lists, subqueries, and ignores SQL functions and EXTRACT FROM", () => {
    const parsed = parseTransformSql(
      "select extract(year from created_at), generate_series(1, 2) from dest.orders o, dest.customers c where o.id in (select id from dest.orders)",
    );
    expect(parsed.inputs.map((item) => item.raw)).toEqual([
      "dest.orders",
      "dest.customers",
      "dest.orders",
    ]);
  });

  it("extracts insert, merge, update, and delete dependencies", () => {
    const insert = parseTransformSql("insert into dest.out select * from dest.orders");
    expect(insert.outputs.map((item) => item.raw)).toEqual(["dest.out"]);
    expect(insert.inputs.map((item) => item.raw)).toEqual(["dest.orders"]);

    const merge = parseTransformSql(
      "merge into dest.orders t using dest.customers s on t.id = s.id when matched then update set id = s.id when not matched then insert (id) values (s.id)",
    );
    expect(merge.uncertain).toBeNull();
    expect(merge.outputs.map((item) => item.raw)).toEqual(["dest.orders"]);
    expect(merge.inputs.map((item) => item.raw)).toEqual(["dest.orders", "dest.customers"]);

    const update = parseTransformSql(
      "update dest.orders set id = 1 from dest.customers where true",
    );
    expect(update.inputs.map((item) => item.raw)).toEqual(["dest.orders", "dest.customers"]);

    const deleted = parseTransformSql("delete from dest.orders where id = 1");
    expect(deleted.inputs.map((item) => item.raw)).toEqual(["dest.orders"]);
  });

  it("ignores comments, strings, dollar quotes, and function arguments", () => {
    const parsed = parseTransformSql(
      "select 'from dest.orders' as note, $$from dest.customers$$ as body from generate_series(1, 2) -- from dest.orders",
    );
    expect(parsed.inputs).toEqual([]);
    expect(parsed.uncertain).toBeNull();
  });

  it("recognizes BigQuery backtick names and flags unsupported statements", () => {
    const bigQuery = parseTransformSql("select * from `proj.ds.events`");
    expect(bigQuery.inputs.map((item) => item.parts)).toEqual([["proj", "ds", "events"]]);
    expect(bigQuery.uncertain).toBeNull();

    const unsupported = parseTransformSql("do $$ begin end $$");
    expect(unsupported.uncertain).toContain("cannot be analyzed");
  });
});

describe("checkTransformModelStreamDependencies", () => {
  it("allows models reading only fresh streams and skips unselected dependencies", () => {
    const checks = checkTransformModelStreamDependencies(
      [
        { name: "orders_mart", sql: "select * from dest.orders", depends_on: [] },
        { name: "summary", sql: "select * from dest.orders join dest.customers on true", depends_on: [] },
        { name: "constant", sql: "select 1", depends_on: [] },
      ],
      pgContext,
    );
    expect(checks.get("orders_mart")?.skipReason).toBeNull();
    expect(checks.get("orders_mart")?.streamDependencies).toEqual(["src.orders"]);
    expect(checks.get("summary")?.skipReason).toContain('requires unselected stream "src.customers"');
    expect(checks.get("constant")?.skipReason).toBeNull();
  });

  it("skips unresolved tables and undeclared model outputs", () => {
    const checks = checkTransformModelStreamDependencies(
      [
        { name: "base", sql: "create table dest.base as select * from dest.orders", depends_on: [] },
        { name: "declared", sql: "select * from dest.base", depends_on: ["base"] },
        { name: "undeclared", sql: "select * from dest.base", depends_on: [] },
        { name: "missing", sql: "select * from dest.external_table", depends_on: [] },
        { name: "unsupported", sql: "do $$ begin end $$", depends_on: [] },
      ],
      pgContext,
    );
    expect(checks.get("base")?.skipReason).toBeNull();
    expect(checks.get("declared")?.skipReason).toBeNull();
    expect(checks.get("undeclared")?.skipReason).toContain(
      'references output of model "base" without declaring depends_on',
    );
    expect(checks.get("missing")?.skipReason).toContain('references table "dest.external_table"');
    expect(checks.get("unsupported")?.skipReason).toContain("cannot determine stream dependencies");
  });

  it("resolves BigQuery unqualified, dataset-qualified, and fully qualified names", () => {
    const context = {
      destinationConnector: "destination-bigquery",
      destinationConfig: { project_id: "proj", dataset: "ds", prefix: "" },
      allStreams: [{ namespace: "src", stream: "events" }],
      freshStreams: [{ namespace: "src", stream: "events" }],
    };
    const checks = checkTransformModelStreamDependencies(
      [
        { name: "a", sql: "select * from events", depends_on: [] },
        { name: "b", sql: "select * from ds.events", depends_on: [] },
        { name: "c", sql: "select * from `proj.ds.events`", depends_on: [] },
        { name: "wildcard", sql: "select * from `proj.ds.events_*`", depends_on: [] },
      ],
      context,
    );
    expect(checks.get("a")?.skipReason).toBeNull();
    expect(checks.get("b")?.skipReason).toBeNull();
    expect(checks.get("c")?.skipReason).toBeNull();
    expect(checks.get("wildcard")?.skipReason).toContain("do not map");
  });
});
