import { describe, expect, it } from "bun:test";
import {
  columnJsonSchema,
  databaseName,
  isCursorCandidate,
  parseMysqlConnection,
  quoteIdent,
  sortCursorCandidates,
} from "../../src/connectors/mysql/common.ts";
import { sourceMysql } from "../../src/connectors/source-mysql.ts";
import { getSourceConnector } from "../../src/connectors/registry.ts";
import { ConnectorError } from "../../src/core/errors.ts";

describe("MySQL source helpers", () => {
  it("maps MySQL column types to JSON schema", () => {
    expect(columnJsonSchema({ data_type: "int", column_type: "int", is_nullable: "NO" })).toEqual({
      type: "integer",
    });
    expect(columnJsonSchema({ data_type: "decimal", column_type: "decimal(12,2)", is_nullable: "YES" })).toEqual({
      type: ["number", "null"],
    });
    expect(columnJsonSchema({ data_type: "datetime", column_type: "datetime", is_nullable: "NO" })).toEqual({
      type: "string",
      format: "date-time",
    });
    expect(columnJsonSchema({ data_type: "json", column_type: "json", is_nullable: "NO" })).toEqual({
      type: "object",
    });
    expect(columnJsonSchema({ data_type: "blob", column_type: "blob", is_nullable: "NO" })).toEqual({
      type: "string",
      format: "binary",
    });
    expect(columnJsonSchema({ data_type: "bigint", column_type: "bigint unsigned", is_nullable: "YES" })).toEqual({
      type: ["integer", "null"],
    });
  });

  it("selects cursor candidates by type and name priority", () => {
    expect(isCursorCandidate({ data_type: "bigint" })).toBe(true);
    expect(isCursorCandidate({ data_type: "datetime" })).toBe(true);
    expect(isCursorCandidate({ data_type: "varchar" })).toBe(false);
    expect(isCursorCandidate({ data_type: "json" })).toBe(false);
    expect(sortCursorCandidates(["id", "name", "created_at", "updated_at"])).toEqual([
      "updated_at",
      "created_at",
      "id",
      "name",
    ]);
  });

  it("quotes identifiers and resolves the database from a URL", () => {
    expect(quoteIdent("orders`archive")).toBe("`orders``archive`");
    expect(() => quoteIdent("bad\u0000name")).toThrow(ConnectorError);
    expect(databaseName({ url: "mysql://user:secret@db.example:3307/analytics" })).toBe("analytics");
    expect(databaseName({ url: "mysql://user:secret@db.example", database: "fallback" })).toBe("fallback");
  });

  it("requires a URL or a complete host connection", () => {
    expect(parseMysqlConnection({ url: "mysql://user:pass@host/db" }).url).toBe("mysql://user:pass@host/db");
    expect(() => parseMysqlConnection({ host: "localhost" })).toThrow();
    expect(() =>
      parseMysqlConnection({ host: "localhost", database: "app", user: "reader" }),
    ).not.toThrow();
  });
});

describe("MySQL source connector", () => {
  it("advertises full-refresh and incremental reads and is registered", () => {
    expect(sourceMysql.spec.name).toBe("source-mysql");
    expect(sourceMysql.spec.actorType).toBe("source");
    expect(sourceMysql.spec.capabilities.readModes).toEqual(["full_refresh", "incremental"]);
    expect(sourceMysql.spec.capabilities.transport).toEqual(["stdio"]);
    expect(getSourceConnector("source-mysql")).toBe(sourceMysql);
  });

  it("rejects an empty config before connecting", async () => {
    await expect(sourceMysql.check({})).rejects.toThrow();
    await expect(sourceMysql.discover({})).rejects.toThrow();
  });
});
