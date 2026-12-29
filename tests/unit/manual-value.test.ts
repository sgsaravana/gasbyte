import { describe, expect, it } from "bun:test";
import {
  defaultManualType,
  isManualValueTypeCompatible,
  manualDraftFromValue,
  manualValueTypesForAttribute,
  parseManualValue,
} from "../../web/src/manual-value.ts";

describe("manual transformation value types", () => {
  it("parses every supported manual value type", () => {
    expect(parseManualValue("string", "  raw text  ")).toEqual({ value: "  raw text  " });
    expect(parseManualValue("number", "42.5")).toEqual({ value: 42.5 });
    expect(parseManualValue("boolean", "false")).toEqual({ value: false });
    expect(parseManualValue("object", '{"key":"value"}')).toEqual({ value: { key: "value" } });
    expect(parseManualValue("string_array", '["a","b"]')).toEqual({ value: ["a", "b"] });
    expect(parseManualValue("number_array", "[1,2.5]")).toEqual({ value: [1, 2.5] });
    expect(parseManualValue("json_array", '[{"id":1},null]')).toEqual({
      value: [{ id: 1 }, null],
    });
  });

  it("rejects values that do not match the selected manual type", () => {
    expect(parseManualValue("number", "")).toEqual({ error: "must be a number" });
    expect(parseManualValue("number", "nope")).toEqual({ error: "must be a number" });
    expect(parseManualValue("boolean", "yes")).toEqual({ error: 'must be "true" or "false"' });
    expect(parseManualValue("object", "[]")).toEqual({ error: "must be a JSON object" });
    expect(parseManualValue("string_array", '["a",1]')).toEqual({
      error: "must be an array of strings",
    });
    expect(parseManualValue("number_array", '[1,"2"]')).toEqual({
      error: "must be an array of numbers",
    });
    expect(parseManualValue("json_array", '{"id":1}')).toEqual({
      error: "must be a JSON array",
    });
  });

  it("restricts manual types to those compatible with the declared attribute type", () => {
    expect(manualValueTypesForAttribute("string")).toEqual(["string"]);
    expect(manualValueTypesForAttribute("number")).toEqual(["number"]);
    expect(manualValueTypesForAttribute("boolean")).toEqual(["boolean"]);
    expect(manualValueTypesForAttribute("object")).toEqual(["object"]);
    expect(manualValueTypesForAttribute("array")).toEqual([
      "string_array",
      "number_array",
      "json_array",
    ]);
    expect(manualValueTypesForAttribute("any")).toHaveLength(7);
    expect(isManualValueTypeCompatible("array", "string_array")).toBe(true);
    expect(isManualValueTypeCompatible("array", "object")).toBe(false);
    expect(isManualValueTypeCompatible("any", "number")).toBe(true);
  });

  it("infers the manual type and preserves existing static values", () => {
    expect(defaultManualType("array")).toBe("string_array");
    expect(manualDraftFromValue("any", ["one", "two"])).toEqual({
      manualType: "string_array",
      text: '["one","two"]',
    });
    expect(manualDraftFromValue("any", [1, 2])).toEqual({
      manualType: "number_array",
      text: "[1,2]",
    });
    expect(manualDraftFromValue("any", [{ id: 1 }])).toEqual({
      manualType: "json_array",
      text: '[{"id":1}]',
    });
    expect(manualDraftFromValue("any", { key: "value" })).toEqual({
      manualType: "object",
      text: '{"key":"value"}',
    });
    expect(manualDraftFromValue("string", "pii")).toEqual({
      manualType: "string",
      text: "pii",
    });
  });
});
