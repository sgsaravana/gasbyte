import { describe, expect, it } from "bun:test";
import {
  bindPgAbort,
  connectorStatementTimeoutMs as pgStatementTimeoutMs,
  DEFAULT_CONNECTOR_STATEMENT_TIMEOUT_MS,
} from "../../src/connectors/postgres/common.ts";
import {
  connectorStatementTimeoutMs as mysqlStatementTimeoutMs,
} from "../../src/connectors/mysql/common.ts";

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
