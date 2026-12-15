import { describe, expect, it } from "bun:test";
import { HttpError, InlineWorkGate } from "../../src/api/inline-work.ts";

describe("InlineWorkGate", () => {
  it("rejects immediately with 503 and retry-after when concurrency is full", async () => {
    const gate = new InlineWorkGate({ maxConcurrency: 1, timeoutMs: 5_000 });
    const release = Promise.withResolvers<void>();
    const first = gate.run("first", async () => {
      await release.promise;
      return "done";
    });
    await Promise.resolve();

    let error: unknown;
    try {
      await gate.run("second", async () => "never");
    } catch (caught) {
      error = caught;
    }
    expect(error).toBeInstanceOf(HttpError);
    expect((error as HttpError).statusCode).toBe(503);
    expect((error as HttpError).retryAfterSeconds).toBe(1);

    release.resolve();
    expect(await first).toBe("done");
    expect(await gate.run("third", async () => "ok")).toBe("ok");
  });

  it("aborts the signal on timeout, rejects 504, and holds the slot until work settles", async () => {
    const gate = new InlineWorkGate({ maxConcurrency: 1, timeoutMs: 20 });
    const work = Promise.withResolvers<void>();
    let observedSignal: AbortSignal | undefined;
    const first = gate.run("slow", async (signal) => {
      observedSignal = signal;
      await work.promise;
      return "settled";
    });

    let error: unknown;
    try {
      await first;
    } catch (caught) {
      error = caught;
    }
    expect(error).toBeInstanceOf(HttpError);
    expect((error as HttpError).statusCode).toBe(504);
    expect(observedSignal?.aborted).toBe(true);

    let busy: unknown;
    try {
      await gate.run("busy", async () => "never");
    } catch (caught) {
      busy = caught;
    }
    expect(busy).toBeInstanceOf(HttpError);
    expect((busy as HttpError).statusCode).toBe(503);

    work.resolve();
    while (gate.activeCount > 0) await Bun.sleep(1);
    expect(await gate.run("next", async () => "ok")).toBe("ok");
  });

  it("releases the slot after normal completion and clears the timeout", async () => {
    const gate = new InlineWorkGate({ maxConcurrency: 1, timeoutMs: 30 });
    let signal: AbortSignal | undefined;
    expect(
      await gate.run("fast", async (inner) => {
        signal = inner;
        return 42;
      }),
    ).toBe(42);
    await Bun.sleep(50);
    expect(signal?.aborted).toBe(false);
    expect(gate.activeCount).toBe(0);
  });

  it("parses env bounds and clamps concurrency to at least one", () => {
    const clamped = new InlineWorkGate({}, { GASBYTE_API_INLINE_MAX_CONCURRENCY: "0" });
    expect(clamped.capacity).toBe(1);
    const envGate = new InlineWorkGate(
      {},
      { GASBYTE_API_INLINE_MAX_CONCURRENCY: "3", GASBYTE_API_INLINE_TIMEOUT_MS: "250" },
    );
    expect(envGate.capacity).toBe(3);
    const invalid = new InlineWorkGate(
      {},
      { GASBYTE_API_INLINE_MAX_CONCURRENCY: "nope", GASBYTE_API_INLINE_TIMEOUT_MS: "-1" },
    );
    expect(invalid.capacity).toBe(8);
  });
});
