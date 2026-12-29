import { expect, test } from "bun:test";
import { stableJson } from "../../web/src/lib/stable-json.ts";

test("stableJson ignores object key insertion order", () => {
  const saved = {
    transformation: {
      transformId: "transform-1",
      attributeValues: {
        keys: { source: "static", value: "pii" },
        items: { source: "batch" },
      },
    },
  };
  const reloadedFromJsonb = {
    transformation: {
      attributeValues: {
        items: { source: "batch" },
        keys: { value: "pii", source: "static" },
      },
      transformId: "transform-1",
    },
  };

  expect(JSON.stringify(saved)).not.toBe(JSON.stringify(reloadedFromJsonb));
  expect(stableJson(saved)).toBe(stableJson(reloadedFromJsonb));
});

test("stableJson preserves array order and omits undefined properties", () => {
  expect(stableJson({ items: [1, 2] })).not.toBe(stableJson({ items: [2, 1] }));
  expect(stableJson({ a: 1, ignored: undefined })).toBe('{"a":1}');
  expect(stableJson({ b: [true, null], a: "x" })).toBe('{"a":"x","b":[true,null]}');
});
