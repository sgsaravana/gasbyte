import type { CheckResult } from "../../core/types.ts";

export interface CdcSlotState {
  slotType: string;
  plugin: string | null;
  active: boolean;
  walStatus: string | null;
}

export interface CdcPreflightInput {
  walLevel: string;
  maxReplicationSlots: number;
  maxWalSenders: number;
  usedReplicationSlots: number;
  /** `rdsReplication` is membership in the AWS RDS `rds_replication` role. */
  role: { rolreplication: boolean; rolsuper: boolean; rdsReplication: boolean } | null;
  inRecovery: boolean;
  /** `max_slot_wal_keep_size` in MB; -1 means unlimited, null means unavailable. */
  maxSlotWalKeepSizeMb: number | null;
  configuredSlot: string;
  slot: CdcSlotState | null;
}

function failed(message: string): CheckResult {
  return { status: "FAILED", message };
}

/**
 * Preflight every prerequisite that can make a logical replication run fail
 * before snapshotting or creating a slot. Keep this pure so the settings matrix
 * is testable without a live Postgres server.
 */
export function evaluateCdcPreflight(input: CdcPreflightInput): CheckResult {
  if (input.inRecovery) {
    return failed("source is a standby; connect to the primary for logical replication");
  }
  if (input.walLevel !== "logical") {
    return failed("wal_level must be logical; set postgres -c wal_level=logical and restart");
  }
  if (!Number.isFinite(input.maxReplicationSlots) || input.maxReplicationSlots < 1) {
    return failed("max_replication_slots must be at least 1; raise it and restart Postgres");
  }
  if (!Number.isFinite(input.maxWalSenders) || input.maxWalSenders < 1) {
    return failed("max_wal_senders must be at least 1; raise it and restart Postgres");
  }
  if (!input.role?.rolreplication && !input.role?.rolsuper && !input.role?.rdsReplication) {
    return failed("current user needs REPLICATION, superuser, or rds_replication membership");
  }

  if (input.slot) {
    if (input.slot.slotType !== "logical" || input.slot.plugin !== "pgoutput") {
      return failed(
        `slot ${input.configuredSlot} exists but is not a pgoutput logical slot; drop it or choose another slot`,
      );
    }
    if (input.slot.active) {
      return failed(`slot ${input.configuredSlot} is active; stop the other consumer or choose another slot`);
    }
    if (input.slot.walStatus === "lost") {
      return failed(`slot ${input.configuredSlot} was invalidated (wal_status=lost); recreate the slot and re-snapshot`);
    }
  } else if (input.usedReplicationSlots >= input.maxReplicationSlots) {
    return failed(
      `no free replication slots (${input.usedReplicationSlots}/${input.maxReplicationSlots} used); raise max_replication_slots or remove unused slots`,
    );
  }

  if (input.maxSlotWalKeepSizeMb === 0) {
    return failed(
      "max_slot_wal_keep_size=0 prevents WAL retention; set it to -1 or a size large enough for the sync interval",
    );
  }

  const retention =
    input.maxSlotWalKeepSizeMb === null
      ? "WAL retention setting unavailable"
      : input.maxSlotWalKeepSizeMb < 0
        ? "unbounded WAL retention"
        : `${input.maxSlotWalKeepSizeMb} MB WAL retention per slot`;
  const slot = input.slot ? `slot ${input.configuredSlot}` : `slot ${input.configuredSlot} will be created`;
  return {
    status: "SUCCEEDED",
    message: `logical replication available (${slot}; ${retention})`,
  };
}
