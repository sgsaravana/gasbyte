import { describe, expect, it } from "bun:test";
import {
  evaluateMysqlCdcPreflight,
  parseMysqlGrants,
  type MysqlCdcPreflightInput,
} from "../../src/connectors/mysql/cdc-preflight.ts";
import { sourceMysqlCdc } from "../../src/connectors/source-mysql-cdc.ts";
import { getSourceConnector } from "../../src/connectors/registry.ts";

function input(overrides: Partial<MysqlCdcPreflightInput> = {}): MysqlCdcPreflightInput {
  return {
    version: "8.4.5",
    isMariaDb: false,
    logBin: true,
    binlogFormat: "ROW",
    binlogRowImage: "FULL",
    binlogRowMetadata: "MINIMAL",
    gtidMode: "ON",
    transactionCompression: "OFF",
    rowValueOptions: "",
    binlogExpireLogsSeconds: 2_592_000,
    expireLogsDays: 0,
    grants: ["GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO `sync`@`%`"],
    ...overrides,
  };
}

describe("MySQL CDC preflight", () => {
  it("passes with the required binlog settings and privileges", () => {
    const result = evaluateMysqlCdcPreflight(input());
    expect(result.status).toBe("SUCCEEDED");
    expect(result.message).toContain("GTID resume");
    expect(result.message).toContain("30 days binlog retention");
    expect(result.message).toContain("information_schema");
  });

  it("rejects disabled logging and non-row or partial row images", () => {
    expect(evaluateMysqlCdcPreflight(input({ logBin: false })).message).toContain("log_bin");
    expect(evaluateMysqlCdcPreflight(input({ binlogFormat: "STATEMENT" })).message).toContain(
      "binlog_format=ROW",
    );
    expect(evaluateMysqlCdcPreflight(input({ binlogRowImage: "MINIMAL" })).message).toContain(
      "binlog_row_image=FULL",
    );
  });

  it("rejects binlog formats the reader cannot decode", () => {
    expect(evaluateMysqlCdcPreflight(input({ transactionCompression: "ON" })).message).toContain(
      "binlog_transaction_compression",
    );
    expect(evaluateMysqlCdcPreflight(input({ rowValueOptions: "PARTIAL_JSON" })).message).toContain(
      "PARTIAL_JSON",
    );
  });

  it("requires global replication privileges", () => {
    const missing = evaluateMysqlCdcPreflight(input({ grants: ["GRANT SELECT ON `app`.* TO `sync`@`%`"] }));
    expect(missing.status).toBe("FAILED");
    expect(missing.message).toContain("REPLICATION SLAVE");

    const clientOnly = evaluateMysqlCdcPreflight(
      input({ grants: ["GRANT REPLICATION SLAVE ON *.* TO `sync`@`%`"] }),
    );
    expect(clientOnly.message).toContain("REPLICATION CLIENT");
  });

  it("does not treat a database-scoped ALL PRIVILEGES as global replication", () => {
    const summary = parseMysqlGrants(["GRANT ALL PRIVILEGES ON `app`.* TO `sync`@`%`"]);
    expect(summary.allPrivileges).toBe(false);
    expect(summary.replication).toBe(false);
    expect(summary.replicationClient).toBe(false);
  });

  it("accepts global ALL PRIVILEGES and the RDS rds_replication role", () => {
    const all = parseMysqlGrants(["GRANT ALL PRIVILEGES ON *.* TO `root`@`%` WITH GRANT OPTION"]);
    expect(all).toEqual({
      replication: true,
      replicationClient: true,
      allPrivileges: true,
      rdsReplication: false,
    });

    const rds = evaluateMysqlCdcPreflight(
      input({ grants: ["GRANT rds_replication TO `sync`@`%`", "GRANT SELECT ON `app`.* TO `sync`@`%`"] }),
    );
    expect(rds.status).toBe("SUCCEEDED");
  });

  it("reports file/position resume when GTID is not fully enabled and MariaDB flavor", () => {
    expect(evaluateMysqlCdcPreflight(input({ gtidMode: "OFF" })).message).toContain(
      "file/position resume",
    );
    expect(
      evaluateMysqlCdcPreflight(input({ isMariaDb: true, gtidMode: null, version: "11.8.2-MariaDB" })).message,
    ).toContain("GTID resume");
  });

  it("reports missing retention and FULL row metadata", () => {
    const result = evaluateMysqlCdcPreflight(
      input({ binlogExpireLogsSeconds: 0, expireLogsDays: 0, binlogRowMetadata: "FULL" }),
    );
    expect(result.message).toContain("no automatic binlog purge");
    expect(result.message).toContain("row metadata from the binlog");
  });
});

describe("MySQL CDC connector", () => {
  it("is registered as a CDC-only source", () => {
    expect(sourceMysqlCdc.spec.name).toBe("source-mysql-cdc");
    expect(sourceMysqlCdc.spec.actorType).toBe("source");
    expect(sourceMysqlCdc.spec.capabilities.readModes).toEqual(["cdc"]);
    expect(sourceMysqlCdc.spec.capabilities.cdc).toBe(true);
    expect(getSourceConnector("source-mysql-cdc")).toBe(sourceMysqlCdc);
  });

  it("rejects an empty config before connecting", async () => {
    await expect(sourceMysqlCdc.check({})).rejects.toThrow();
    await expect(sourceMysqlCdc.discover({})).rejects.toThrow();
  });
});
