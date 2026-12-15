import { describe, expect, it } from "bun:test";
import { quoteIdent as bigQueryQuoteIdent } from "../../src/connectors/bigquery/common.ts";
import { jsonPath, jsonTableSource } from "../../src/connectors/destination-mysql.ts";
import { assertSingleSqlStatement } from "../../src/runtime/transforms.ts";

describe("SQL identifier escaping", () => {
  it("escapes backslashes before backticks in BigQuery identifiers", () => {
    const name = "a\\`b";
    const quoted = bigQueryQuoteIdent(name);
    expect(quoted).toBe("`" + "a" + "\\\\" + "\\`" + "b" + "`");
  });

  it("escapes single quotes and backslashes in MySQL JSON_TABLE paths", () => {
    const sql = jsonTableSource([{ name: "x' OR 1=1 --", type: "text" }]);
    expect(sql).toContain("path '$.\"x'' OR 1=1 --\"'");
    expect(sql).not.toContain("path '$.\"x' OR 1=1");
    expect(jsonPath("a\\b")).toBe('$."a\\\\b"');
    expect(jsonTableSource([{ name: "a\\b", type: "text" }])).toContain("path '$.\"a\\\\\\\\b\"'");
  });

  it("rejects NUL bytes in MySQL JSON paths", () => {
    expect(() => jsonPath("bad\u0000name")).toThrow(/NUL/);
  });
});

describe("transform SQL statement validation", () => {
  it("accepts one statement with a trailing semicolon", () => {
    expect(() => assertSingleSqlStatement("select 1;")).not.toThrow();
    expect(() => assertSingleSqlStatement("create table x as select 1")).not.toThrow();
    expect(() => assertSingleSqlStatement("select ';' as semi; -- trailing")).not.toThrow();
    expect(() => assertSingleSqlStatement("select $$a;b$$ as body")).not.toThrow();
  });

  it("rejects multiple statements and empty SQL", () => {
    expect(() => assertSingleSqlStatement("select 1; drop table users")).toThrow(/one SQL statement/);
    expect(() => assertSingleSqlStatement("select 1; select 2")).toThrow(/one SQL statement/);
    expect(() => assertSingleSqlStatement("select '\\'; drop table users; --'")).toThrow(/one SQL statement/);
    expect(() => assertSingleSqlStatement("-- only a comment")).toThrow(/empty/);
  });
});
