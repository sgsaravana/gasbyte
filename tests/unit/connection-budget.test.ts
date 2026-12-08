import { describe, expect, it } from "bun:test";
import type { ConnectionBudget } from "../../src/core/types.ts";
import { ConnectorError } from "../../src/core/errors.ts";
import { assertCdcStreamCount, resolveStreamConcurrency } from "../../src/runtime/connection-budget.ts";

const account = "db.example:3306/app";

function streamBudget(overrides: Partial<ConnectionBudget> = {}): ConnectionBudget {
  return {
    account,
    maxConnections: 4,
    perStream: 1,
    transientConnections: 1,
    ...overrides,
  };
}

describe("connection budgets", () => {
  it("leaves concurrency unchanged when no connector sets a limit", () => {
    expect(resolveStreamConcurrency(4, [undefined, undefined])).toBe(4);
    expect(resolveStreamConcurrency(4, [streamBudget({ maxConnections: undefined })])).toBe(4);
  });

  it("leaves room for transient DDL on one account", () => {
    expect(resolveStreamConcurrency(4, [streamBudget()])).toBe(3);
  });

  it("overrides the app default when a budget is configured", () => {
    expect(resolveStreamConcurrency(2, [streamBudget({ maxConnections: 8 })])).toBe(7);
    expect(resolveStreamConcurrency(8, [streamBudget({ maxConnections: 4 })])).toBe(3);
  });

  it("keeps the app default for a fixed-connection limit", () => {
    expect(
      resolveStreamConcurrency(4, [
        streamBudget({ fixedConnections: 1, perStream: 0, maxConnections: 4 }),
      ]),
    ).toBe(4);
  });

  it("combines source and destination requirements for the same account", () => {
    expect(resolveStreamConcurrency(4, [streamBudget(), streamBudget()])).toBe(1);
  });

  it("caps at the smaller account when source and destination differ", () => {
    expect(
      resolveStreamConcurrency(4, [
        streamBudget({ maxConnections: 3 }),
        streamBudget({ account: "other.example:3306/app" }),
      ]),
    ).toBe(2);
  });

  it("counts CDC's fixed replication connection against the account", () => {
    expect(
      resolveStreamConcurrency(4, [
        streamBudget({ fixedConnections: 1, perStream: 0 }),
        streamBudget(),
      ]),
    ).toBe(2);
  });

  it("rejects a CDC stream selection beyond the destination allowance", () => {
    const cdc = streamBudget({ fixedConnections: 1, perStream: 1, maxConnections: 4 });
    expect(() => assertCdcStreamCount(3, [cdc])).toThrow(/supports 2 concurrent stream/);
    expect(() => assertCdcStreamCount(2, [cdc])).not.toThrow();
    expect(() =>
      assertCdcStreamCount(3, [streamBudget({ fixedConnections: 1, perStream: 0 })]),
    ).not.toThrow();
  });

  it("rejects a budget that cannot support one stream with DDL headroom", () => {
    expect(() => resolveStreamConcurrency(4, [streamBudget(), streamBudget({ maxConnections: 2 })])).toThrow(
      ConnectorError,
    );
    expect(() =>
      resolveStreamConcurrency(4, [streamBudget({ fixedConnections: 1, perStream: 0, maxConnections: 1 })]),
    ).toThrow(/fixed and transient/);
  });

  it("clamps the result to the engine bounds", () => {
    expect(resolveStreamConcurrency(100, [streamBudget({ maxConnections: 100 })])).toBe(32);
    expect(resolveStreamConcurrency(0, [])).toBe(1);
  });
});
