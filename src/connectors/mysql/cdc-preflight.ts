import type { CheckResult } from "../../core/types.ts";

export interface MysqlCdcPreflightInput {
  version: string;
  isMariaDb: boolean;
  logBin: boolean;
  binlogFormat: string;
  binlogRowImage: string;
  binlogRowMetadata: string | null;
  gtidMode: string | null;
  transactionCompression: string | null;
  rowValueOptions: string | null;
  binlogExpireLogsSeconds: number | null;
  expireLogsDays: number | null;
  grants: string[];
}

export interface MysqlGrantSummary {
  replication: boolean;
  replicationClient: boolean;
  allPrivileges: boolean;
  rdsReplication: boolean;
}

function failed(message: string): CheckResult {
  return { status: "FAILED", message };
}

/**
 * Summarize `SHOW GRANTS` output for the privileges binlog CDC needs.
 * `ALL PRIVILEGES` only counts at the global level (`ON *.*`): a
 * database-scoped ALL does not include the global replication privileges.
 */
export function parseMysqlGrants(grants: string[]): MysqlGrantSummary {
  let replication = false;
  let replicationClient = false;
  let allPrivileges = false;
  let rdsReplication = false;

  for (const grant of grants) {
    if (/\bALL\s+PRIVILEGES\s+ON\s+\*\.\*/i.test(grant)) allPrivileges = true;
    if (/\bREPLICATION\s+(SLAVE|REPLICA)\b/i.test(grant)) replication = true;
    if (/\bREPLICATION\s+CLIENT\b/i.test(grant)) replicationClient = true;
    if (/\brds_replication\b/i.test(grant)) rdsReplication = true;
  }

  if (allPrivileges) {
    replication = true;
    replicationClient = true;
  }
  // The RDS rds_replication role grants the replication privileges; RDS does
  // not allow granting REPLICATION SLAVE directly on a non-admin user.
  if (rdsReplication) {
    replication = true;
    replicationClient = true;
  }

  return { replication, replicationClient, allPrivileges, rdsReplication };
}

function retentionText(seconds: number | null, days: number | null): string {
  let effective: number | null = null;
  if (seconds !== null && seconds > 0) effective = seconds;
  else if (days !== null && days > 0) effective = days * 86_400;
  else if (seconds !== null || days !== null) return "no automatic binlog purge";

  if (effective === null) return "binlog retention unknown";
  if (effective >= 86_400) {
    const wholeDays = Math.round(effective / 86_400);
    return `${wholeDays} day${wholeDays === 1 ? "" : "s"} binlog retention`;
  }
  const hours = Math.max(1, Math.round(effective / 3_600));
  return `${hours} hour${hours === 1 ? "" : "s"} binlog retention`;
}

function resumeText(input: MysqlCdcPreflightInput): string {
  if (input.isMariaDb) return "GTID resume";
  if ((input.gtidMode ?? "").toUpperCase() === "ON") return "GTID resume";
  const mode = (input.gtidMode ?? "").toUpperCase();
  return mode && mode !== "OFF" ? `file/position resume (gtid_mode=${mode})` : "file/position resume";
}

/**
 * Validate every prerequisite that can make a binlog CDC run fail before it
 * snapshots or opens the binlog stream. Keep this pure so the settings matrix
 * is testable without a live MySQL server.
 */
export function evaluateMysqlCdcPreflight(input: MysqlCdcPreflightInput): CheckResult {
  if (!input.logBin) {
    return failed(
      "binary logging is disabled; set log_bin=ON and restart MySQL, or enable binlog on the managed service",
    );
  }
  if ((input.binlogFormat || "").toUpperCase() !== "ROW") {
    return failed(
      `binlog_format is ${input.binlogFormat || "unknown"}; set binlog_format=ROW (SET GLOBAL binlog_format=ROW)`,
    );
  }
  if ((input.binlogRowImage || "").toUpperCase() !== "FULL") {
    return failed(
      `binlog_row_image is ${input.binlogRowImage || "unknown"}; set binlog_row_image=FULL so updates and deletes carry complete before/after row images`,
    );
  }
  if ((input.transactionCompression ?? "").toUpperCase() === "ON") {
    return failed(
      "binlog_transaction_compression=ON is not supported by the binlog reader; set it OFF (SET GLOBAL binlog_transaction_compression=OFF)",
    );
  }
  if ((input.rowValueOptions ?? "").toUpperCase().includes("PARTIAL_JSON")) {
    return failed(
      "binlog_row_value_options includes PARTIAL_JSON, which the binlog reader cannot decode; clear it (SET GLOBAL binlog_row_value_options='')",
    );
  }

  const grants = parseMysqlGrants(input.grants);
  if (!grants.replication) {
    return failed(
      "current user needs REPLICATION SLAVE/REPLICA or rds_replication membership; for example: GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO <user>",
    );
  }
  if (!grants.replicationClient) {
    return failed(
      "current user needs REPLICATION CLIENT to read SHOW BINARY LOG STATUS; for example: GRANT REPLICATION CLIENT ON *.* TO <user>",
    );
  }

  const metadata =
    (input.binlogRowMetadata ?? "").toUpperCase() === "FULL"
      ? "row metadata from the binlog"
      : "column metadata from information_schema";
  const retention = retentionText(input.binlogExpireLogsSeconds, input.expireLogsDays);
  return {
    status: "SUCCEEDED",
    message: `binlog CDC available (${resumeText(input)}; ${metadata}; ${retention})`,
  };
}
