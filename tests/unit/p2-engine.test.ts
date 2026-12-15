import { describe, expect, it } from "bun:test";
import { jsonBatchByteLength } from "../../src/core/json.ts";

describe("jsonBatchByteLength", () => {
  it("measures the serialized batch data in bytes", () => {
    const records = [
      { data: { id: 1, name: "alpha" } },
      { data: { id: 2, name: "beta" } },
    ];
    const expected = Buffer.byteLength(JSON.stringify(records.map((record) => record.data)));
    expect(jsonBatchByteLength(records)).toBe(expected);
    expect(jsonBatchByteLength(records)).toBeGreaterThan(0);
  });

  it("scales with the number of records in the batch", () => {
    const record = { data: { id: 1, payload: "x".repeat(500) } };
    const one = jsonBatchByteLength([record]);
    const ten = jsonBatchByteLength(Array.from({ length: 10 }, (_, index) => ({
      data: { ...record.data, id: index },
    })));
    expect(ten).toBeGreaterThan(one * 5);
  });

  it("includes JSON framing and UTF-8 byte width", () => {
    const records = [{ data: { text: "héllo" } }];
    expect(jsonBatchByteLength(records)).toBe(
      Buffer.byteLength(JSON.stringify([{ text: "héllo" }])),
    );
    expect(jsonBatchByteLength([{ data: "abc" }])).toBe(Buffer.byteLength('["abc"]'));
  });
});
