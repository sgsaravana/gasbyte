import { describe, expect, it } from "bun:test";
import {
  columnJsonSchema,
  databaseName,
  isCursorCandidate,
  mysqlCdcConnectionBudget,
  mysqlConnectionBudget,
  mysqlConnectionOptions,
  parseMysqlConnection,
  quoteIdent,
  sortCursorCandidates,
} from "../../src/connectors/mysql/common.ts";
import { sourceMysql } from "../../src/connectors/source-mysql.ts";
import {
  destinationMysql,
  destinationTableName,
  mysqlDateTimeString,
  mysqlJsonTableSource,
  mysqlSqlType,
  mysqlUpsertClause,
  supportsJsonTable,
} from "../../src/connectors/destination-mysql.ts";
import { getDestinationConnector, getSourceConnector } from "../../src/connectors/registry.ts";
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

describe("MySQL connection options", () => {
  it("sends the bare username and never appends the host", () => {
    const fields = mysqlConnectionOptions({ host: "db.example", database: "app", user: "app" });
    expect(fields.user).toBe("app");
    expect(fields.host).toBe("db.example");

    const fromUrl = mysqlConnectionOptions({ url: "mysql://app:secret@db.example:3307/analytics" });
    expect(fromUrl.user).toBe("app");
    expect(fromUrl.host).toBe("db.example");
  });

  it("normalizes pasted account notation but preserves real @ usernames", () => {
    expect(mysqlConnectionOptions({ host: "db", database: "app", user: "app@%" }).user).toBe("app");
    expect(mysqlConnectionOptions({ host: "db", database: "app", user: "'app'@'%'" }).user).toBe("app");
    expect(mysqlConnectionOptions({ host: "db", database: "app", user: "`app`@`%`" }).user).toBe("app");
    expect(mysqlConnectionOptions({ url: "mysql://app%40%25:secret@db.example/app" }).user).toBe("app");
    expect(mysqlConnectionOptions({ host: "db", database: "app", user: "reporting@analytics" }).user).toBe(
      "reporting@analytics",
    );
  });

  it("reports an account budget with one connection per stream", () => {
    expect(
      mysqlConnectionBudget({
        host: "db.example",
        database: "app",
        user: "app",
        max_connections: 4,
      }),
    ).toEqual({
      account: "db.example:3306/app",
      maxConnections: 4,
      perStream: 1,
      transientConnections: 1,
    });

    expect(
      mysqlConnectionBudget({ url: "mysql://app:secret@DB.EXAMPLE:3307/analytics" }),
    ).toMatchObject({
      account: "db.example:3307/app",
      perStream: 1,
      transientConnections: 1,
    });
    expect(mysqlConnectionBudget({ url: "mysql://app:secret@db.example/analytics" }).maxConnections).toBeUndefined();
  });

  it("treats CDC as one fixed connection instead of one per stream", () => {
    expect(
      mysqlCdcConnectionBudget({
        host: "db.example",
        database: "app",
        user: "app",
        max_connections: 4,
      }),
    ).toMatchObject({
      account: "db.example:3306/app",
      maxConnections: 4,
      fixedConnections: 1,
      perStream: 0,
      transientConnections: 1,
    });
  });

  it("rejects a max_connections below two", () => {
    expect(() =>
      mysqlConnectionBudget({ host: "db", database: "app", user: "app", max_connections: 1 }),
    ).toThrow();
  });
});

describe("MySQL source connector", () => {
  it("advertises full-refresh and incremental reads and is registered", () => {
    expect(sourceMysql.spec.name).toBe("source-mysql");
    expect(sourceMysql.spec.actorType).toBe("source");
    expect(sourceMysql.spec.capabilities.readModes).toEqual(["full_refresh", "incremental"]);
    expect(sourceMysql.spec.capabilities.transport).toEqual(["stdio"]);
    expect(sourceMysql.spec.connectionSpecification.properties?.max_connections).toMatchObject({
      type: "integer",
      minimum: 2,
    });
    expect(getSourceConnector("source-mysql")).toBe(sourceMysql);
  });

  it("rejects an empty config before connecting", async () => {
    await expect(sourceMysql.check({})).rejects.toThrow();
    await expect(sourceMysql.discover({})).rejects.toThrow();
  });
});

describe("MySQL destination connector", () => {
  it("is registered with the expected write modes", () => {
    expect(destinationMysql.spec.name).toBe("destination-mysql");
    expect(destinationMysql.spec.actorType).toBe("destination");
    expect(destinationMysql.spec.capabilities.writeModes).toEqual([
      "append",
      "overwrite",
      "append_deduped",
      "overwrite_deduped",
    ]);
    expect(destinationMysql.spec.connectionSpecification.properties?.max_connections).toMatchObject({
      type: "integer",
      minimum: 2,
    });
    expect(getDestinationConnector("destination-mysql")).toBe(destinationMysql);
  });

  it("maps JSON schema types to MySQL column types", () => {
    expect(mysqlSqlType({ type: "integer" })).toBe("bigint");
    expect(mysqlSqlType({ type: ["number", "null"] })).toBe("double");
    expect(mysqlSqlType({ type: "boolean" })).toBe("tinyint(1)");
    expect(mysqlSqlType({ type: "object" })).toBe("json");
    expect(mysqlSqlType({ type: "array" })).toBe("json");
    expect(mysqlSqlType({ type: "string", format: "date-time" })).toBe("datetime(6)");
    expect(mysqlSqlType({ type: "string", format: "date" })).toBe("date");
    expect(mysqlSqlType({ type: "string" })).toBe("longtext");
  });

  it("resolves the destination database and table name", () => {
    expect(destinationTableName({ url: "mysql://user:pass@db/warehouse" }, "Orders")).toEqual({
      schema: "warehouse",
      table: "orders",
    });
    expect(
      destinationTableName(
        { url: "mysql://user:pass@db/source", schema: "analytics", prefix: "raw_" },
        "Items",
      ),
    ).toEqual({ schema: "analytics", table: "raw_items" });
    expect(() => destinationTableName({}, "items")).toThrow();
  });

  it("normalizes timestamps for MySQL temporal columns", () => {
    expect(mysqlDateTimeString("2026-01-02T03:04:05.678Z")).toBe("2026-01-02 03:04:05.678");
    expect(mysqlDateTimeString("2026-01-02 03:04:05")).toBe("2026-01-02 03:04:05");
    expect(mysqlDateTimeString("2026-01-02T03:04:05+02:00")).toBe("2026-01-02 01:04:05.000");
  });

  it("detects JSON_TABLE support by server version", () => {
    expect(supportsJsonTable("8.0.4")).toBe(true);
    expect(supportsJsonTable("8.4.0")).toBe(true);
    expect(supportsJsonTable("9.0.0")).toBe(true);
    expect(supportsJsonTable("8.0.3")).toBe(false);
    expect(supportsJsonTable("5.7.44")).toBe(false);
    expect(supportsJsonTable("10.11.0-MariaDB")).toBe(false);
  });

  it("builds a JSON_TABLE source for typed records", () => {
    const source = mysqlJsonTableSource([
      { name: "id", type: "bigint" },
      { name: "payload", type: "json" },
      { name: "_meta", type: "json" },
    ]);
    expect(source).toContain("json_table(?, '$[*]' columns");
    expect(source).toContain("`id` bigint path '$.id'");
    expect(source).toContain("`payload` json path '$.payload'");
    expect(source).toContain("`_meta` json path '$._meta'");
  });

  it("builds a guarded upsert that leaves the primary key alone", () => {
    const clause = mysqlUpsertClause(["id", "name"], ["id"], false);
    expect(clause).toContain("`name` = if(values(`_extracted_at`) >= `_extracted_at`");
    expect(clause).not.toContain("`id` = if(");
    expect(clause).toContain("`_deleted` = if(");
    expect(clause).toContain("`_extracted_at` = greatest(");
    expect(mysqlUpsertClause(["id", "name"], ["id"], true)).toContain("true");

    const aliased = mysqlUpsertClause(["id", "name"], ["id"], false, (column) => quoteIdent(`incoming_${column}`));
    expect(aliased).toContain("`name` = if(`incoming__extracted_at` >= `_extracted_at`, `incoming_name`, `name`)");
    expect(aliased).not.toContain("values(");
  });

  it("rejects an empty config before connecting", async () => {
    await expect(destinationMysql.check({})).rejects.toThrow();
  });
});
