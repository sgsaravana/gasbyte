import { describe, expect, it } from "bun:test";
import { evaluateCdcPreflight, type CdcPreflightInput } from "../../src/connectors/postgres/cdc-preflight.ts";

function input(overrides: Partial<CdcPreflightInput> = {}): CdcPreflightInput {
  return {
    walLevel: "logical",
    maxReplicationSlots: 10,
    maxWalSenders: 10,
    usedReplicationSlots: 0,
    role: { rolreplication: true, rolsuper: false, rdsReplication: false },
    inRecovery: false,
    maxSlotWalKeepSizeMb: -1,
    configuredSlot: "gasbyte_slot",
    slot: null,
    ...overrides,
  };
}

describe("CDC preflight", () => {
  it("passes when logical replication prerequisites are present", () => {
    const result = evaluateCdcPreflight(input());
    expect(result.status).toBe("SUCCEEDED");
    expect(result.message).toContain("gasbyte_slot will be created");
    expect(result.message).toContain("unbounded WAL retention");
  });

  it("rejects a standby source", () => {
    const result = evaluateCdcPreflight(input({ inRecovery: true }));
    expect(result.status).toBe("FAILED");
    expect(result.message).toContain("standby");
  });

  it("rejects invalid server settings and privileges", () => {
    expect(evaluateCdcPreflight(input({ walLevel: "replica" })).message).toContain("wal_level");
    expect(evaluateCdcPreflight(input({ maxReplicationSlots: 0 })).message).toContain("max_replication_slots");
    expect(evaluateCdcPreflight(input({ maxWalSenders: 0 })).message).toContain("max_wal_senders");
    expect(evaluateCdcPreflight(input({ role: null })).message).toContain("REPLICATION");
    expect(
      evaluateCdcPreflight(input({ role: { rolreplication: false, rolsuper: false, rdsReplication: false } }))
        .message,
    ).toContain("rds_replication");
    expect(
      evaluateCdcPreflight(input({ role: { rolreplication: false, rolsuper: false, rdsReplication: false } })).status,
    ).toBe("FAILED");
  });

  it("accepts RDS rds_replication membership without the REPLICATION attribute", () => {
    const result = evaluateCdcPreflight(
      input({ role: { rolreplication: false, rolsuper: false, rdsReplication: true } }),
    );
    expect(result.status).toBe("SUCCEEDED");
    expect(result.message).toContain("logical replication available");
  });

  it("rejects unavailable or incompatible existing slots", () => {
    const wrongType = evaluateCdcPreflight(
      input({ slot: { slotType: "physical", plugin: null, active: false, walStatus: "reserved" } }),
    );
    expect(wrongType.message).toContain("pgoutput logical slot");

    const wrongPlugin = evaluateCdcPreflight(
      input({ slot: { slotType: "logical", plugin: "test_decoding", active: false, walStatus: "reserved" } }),
    );
    expect(wrongPlugin.status).toBe("FAILED");

    const active = evaluateCdcPreflight(
      input({ slot: { slotType: "logical", plugin: "pgoutput", active: true, walStatus: "reserved" } }),
    );
    expect(active.message).toContain("active");

    const lost = evaluateCdcPreflight(
      input({ slot: { slotType: "logical", plugin: "pgoutput", active: false, walStatus: "lost" } }),
    );
    expect(lost.message).toContain("invalidated");
  });

  it("rejects slot exhaustion only when the configured slot does not exist", () => {
    const exhausted = evaluateCdcPreflight(input({ maxReplicationSlots: 2, usedReplicationSlots: 2 }));
    expect(exhausted.status).toBe("FAILED");
    expect(exhausted.message).toContain("no free replication slots");

    const existing = evaluateCdcPreflight(
      input({
        maxReplicationSlots: 2,
        usedReplicationSlots: 2,
        slot: { slotType: "logical", plugin: "pgoutput", active: false, walStatus: "reserved" },
      }),
    );
    expect(existing.status).toBe("SUCCEEDED");
    expect(existing.message).toContain("slot gasbyte_slot");
  });

  it("rejects a zero WAL retention budget and reports finite retention", () => {
    const zero = evaluateCdcPreflight(input({ maxSlotWalKeepSizeMb: 0 }));
    expect(zero.status).toBe("FAILED");
    expect(zero.message).toContain("max_slot_wal_keep_size=0");

    const finite = evaluateCdcPreflight(input({ maxSlotWalKeepSizeMb: 2048 }));
    expect(finite.status).toBe("SUCCEEDED");
    expect(finite.message).toContain("2048 MB WAL retention");

    const unavailable = evaluateCdcPreflight(input({ maxSlotWalKeepSizeMb: null }));
    expect(unavailable.status).toBe("SUCCEEDED");
    expect(unavailable.message).toContain("retention setting unavailable");
  });
});
