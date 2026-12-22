import { describe, expect, it } from "bun:test";
import {
  bindPgAbort,
  connectorStatementTimeoutMs as pgStatementTimeoutMs,
  DEFAULT_CONNECTOR_STATEMENT_TIMEOUT_MS,
  isPgConnectionLost,
} from "../../src/connectors/postgres/common.ts";
import {
  connectorStatementTimeoutMs as mysqlStatementTimeoutMs,
} from "../../src/connectors/mysql/common.ts";
import { jobLeaseSeconds, LEASE_SECONDS } from "../../src/db/queue.ts";

describe("connector statement timeouts", () => {
  it("defaults to five minutes and parses finite positive values", () => {
    for (const parse of [pgStatementTimeoutMs, mysqlStatementTimeoutMs]) {
      expect(parse(undefined)).toBe(DEFAULT_CONNECTOR_STATEMENT_TIMEOUT_MS);
      expect(parse("")).toBe(300_000);
      expect(parse("1500")).toBe(1500);
      expect(parse("12.9")).toBe(12);
      expect(parse("0")).toBe(300_000);
      expect(parse("-5")).toBe(300_000);
      expect(parse("not-a-number")).toBe(300_000);
      expect(parse("Infinity")).toBe(300_000);
      expect(parse("999999999999")).toBe(2_147_483_647);
    }
  });
});

describe("job lease duration", () => {
  it("defaults to 90 seconds and honors a valid environment override", () => {
    expect(LEASE_SECONDS).toBe(90);
    expect(jobLeaseSeconds(undefined)).toBe(90);
    expect(jobLeaseSeconds("")).toBe(90);
    expect(jobLeaseSeconds("300")).toBe(300);
    expect(jobLeaseSeconds("300.9")).toBe(300);
    expect(jobLeaseSeconds("0")).toBe(90);
    expect(jobLeaseSeconds("-5")).toBe(90);
    expect(jobLeaseSeconds("not-a-number")).toBe(90);
    expect(jobLeaseSeconds("Infinity")).toBe(90);
    expect(jobLeaseSeconds("999999999999")).toBe(86_400);
  });
});

describe("isPgConnectionLost", () => {
  it("recognizes pg client and socket connection failures", () => {
    expect(isPgConnectionLost(new Error("Client has encountered a connection error and is not queryable"))).toBe(true);
    expect(isPgConnectionLost(new Error("Connection terminated unexpectedly"))).toBe(true);
    expect(isPgConnectionLost(Object.assign(new Error("read ECONNRESET"), { code: "ECONNRESET" }))).toBe(true);
    expect(isPgConnectionLost(Object.assign(new Error("terminating connection"), { code: "57P01" }))).toBe(true);
  });

  it("does not treat query timeouts as lost connections", () => {
    expect(isPgConnectionLost(new Error("Query read timeout"))).toBe(false);
    expect(isPgConnectionLost(new Error("canceling statement due to statement timeout"))).toBe(false);
    expect(isPgConnectionLost(new Error("syntax error at or near"))).toBe(false);
  });
});

describe("bindPgAbort", () => {
  it("destroys the connection when the signal aborts and cleans up the listener", () => {
    let ended = false;
    let destroyed = false;
    const fakeClient = {
      end: () => {
        ended = true;
        return Promise.resolve();
      },
      connection: {
        stream: {
          destroyed: false,
          destroy() {
            destroyed = true;
            this.destroyed = true;
          },
        },
      },
    };
    const controller = new AbortController();
    const unbind = bindPgAbort(fakeClient as never, controller.signal);
    controller.abort();
    expect(ended).toBe(true);
    expect(destroyed).toBe(true);
    unbind();
  });

  it("does not touch the client when the signal is never aborted", () => {
    let ended = false;
    let destroyed = false;
    const fakeClient = {
      end: () => {
        ended = true;
        return Promise.resolve();
      },
      connection: {
        stream: {
          destroyed: false,
          destroy() {
            destroyed = true;
            this.destroyed = true;
          },
        },
      },
    };
    const controller = new AbortController();
    const unbind = bindPgAbort(fakeClient as never, controller.signal);
    unbind();
    expect(ended).toBe(false);
    expect(destroyed).toBe(false);
  });
});
