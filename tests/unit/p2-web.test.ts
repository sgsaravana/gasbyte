import { describe, expect, it } from "bun:test";
import { appendLogLines } from "../../web/src/log-lines.ts";

interface Line {
  id: number;
  message: string;
}

function line(id: number): Line {
  return { id, message: `line ${id}` };
}

describe("appendLogLines", () => {
  it("appends incoming lines in order while under the cap", () => {
    expect(appendLogLines([line(1)], [line(2), line(3)], 10)).toEqual([line(1), line(2), line(3)]);
  });

  it("keeps only the newest lines when the combined list exceeds the cap", () => {
    expect(appendLogLines([line(1), line(2)], [line(3), line(4), line(5)], 3)).toEqual([
      line(3),
      line(4),
      line(5),
    ]);
  });

  it("truncates an incoming batch that is larger than the cap", () => {
    expect(appendLogLines([], [line(1), line(2), line(3), line(4)], 2)).toEqual([line(3), line(4)]);
  });

  it("keeps exactly max lines at the boundary", () => {
    expect(appendLogLines([line(1)], [line(2), line(3)], 3)).toEqual([line(1), line(2), line(3)]);
    expect(appendLogLines([line(1), line(2)], [line(3), line(4)], 3)).toEqual([line(2), line(3), line(4)]);
  });

  it("truncates an existing list that already exceeds the cap", () => {
    expect(appendLogLines([line(1), line(2), line(3), line(4)], [], 2)).toEqual([line(3), line(4)]);
    expect(appendLogLines([line(1), line(2), line(3), line(4)], [line(5)], 2)).toEqual([line(4), line(5)]);
  });

  it("returns no lines when the cap is zero or negative", () => {
    expect(appendLogLines([line(1)], [line(2)], 0)).toEqual([]);
    expect(appendLogLines([line(1)], [line(2)], -5)).toEqual([]);
  });

  it("does not mutate the input arrays", () => {
    const current = [line(1), line(2)];
    const incoming = [line(3), line(4)];
    const result = appendLogLines(current, incoming, 3);
    expect(result).toEqual([line(2), line(3), line(4)]);
    expect(current).toEqual([line(1), line(2)]);
    expect(incoming).toEqual([line(3), line(4)]);
  });

  it("uses a default cap of 2000 lines", () => {
    const many = Array.from({ length: 2001 }, (_, index) => line(index + 1));
    const result = appendLogLines(many.slice(0, 1999), many.slice(1999));
    expect(result).toHaveLength(2000);
    expect(result[0]?.id).toBe(2);
    expect(result[result.length - 1]?.id).toBe(2001);
  });

  it("keeps a rolling window as batches wrap past the cap", () => {
    let lines: Line[] = [];
    for (let start = 1; start <= 4500; start += 300) {
      const batch = Array.from({ length: 300 }, (_, index) => line(start + index));
      lines = appendLogLines(lines, batch, 1000);
    }
    expect(lines).toHaveLength(1000);
    expect(lines[0]?.id).toBe(3501);
    expect(lines[999]?.id).toBe(4500);
  });
});
