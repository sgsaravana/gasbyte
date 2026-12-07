import { describe, expect, it } from "bun:test";
import { mapLimit, prefetch } from "../../src/runtime/concurrency.ts";

describe("mapLimit", () => {
  it("bounds concurrency and preserves order", async () => {
    let active = 0;
    let peak = 0;
    const results = await mapLimit([1, 2, 3, 4, 5, 6, 7], 3, async (item) => {
      active += 1;
      peak = Math.max(peak, active);
      await Bun.sleep(5);
      active -= 1;
      return item * 2;
    });
    expect(results).toEqual([2, 4, 6, 8, 10, 12, 14]);
    expect(peak).toBe(3);
  });

  it("propagates the first failure", async () => {
    await expect(
      mapLimit([1, 2, 3], 2, async (item) => {
        if (item === 2) throw new Error("boom");
        return item;
      }),
    ).rejects.toThrow("boom");
  });
});

describe("prefetch", () => {
  it("reads ahead and preserves source order", async () => {
    let started = 0;
    const thirdStarted = Promise.withResolvers<void>();
    const thirdGate = Promise.withResolvers<void>();

    async function* source(): AsyncGenerator<number> {
      for (let value = 0; value < 4; value++) {
        started += 1;
        if (value === 2) {
          thirdStarted.resolve();
          await thirdGate.promise;
        }
        yield value;
      }
    }

    const iterator = prefetch(source(), 2);
    const first = await iterator.next();
    expect(first.value).toBe(0);
    await thirdStarted.promise;
    expect(started).toBe(3);
    thirdGate.resolve();

    const values = [first.value!];
    for (;;) {
      const next = await iterator.next();
      if (next.done) break;
      values.push(next.value);
    }
    expect(values).toEqual([0, 1, 2, 3]);
  });

  it("disables prefetch at depth zero and closes the source", async () => {
    let closed = false;
    async function* source(): AsyncGenerator<number> {
      try {
        yield 1;
        yield 2;
      } finally {
        closed = true;
      }
    }

    const values: number[] = [];
    for await (const value of prefetch(source(), 0)) values.push(value);
    expect(values).toEqual([1, 2]);
    expect(closed).toBe(true);
  });
});
