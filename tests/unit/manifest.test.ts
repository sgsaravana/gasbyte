import { describe, expect, it } from "bun:test";
import {
  manifestBreaking,
  parseManifest,
  renderTemplate,
  manifestToSpec,
} from "../../src/cdk/manifest.ts";
import { extractRecords, inferSchema, valueAt, compareCursor } from "../../src/cdk/jsonpath.ts";
import { ConnectorError } from "../../src/core/errors.ts";

const base = {
  manifest_version: "1",
  name: "source-demo",
  version: "1.0.0",
  connection_specification: {
    type: "object",
    properties: { base_url: { type: "string" }, token: { type: "string" } },
    required: ["base_url", "token"],
  },
  auth: { type: "bearer", token: "{{ config.token }}" },
  streams: [
    {
      name: "users",
      namespace: "demo",
      path: "/users",
      records: "$.data[*]",
      primary_key: ["id"],
      cursor: { field: "updated_at", param: "updated_since", type: "date-time" },
      pagination: { type: "page", param: "page", size_param: "per_page", size: 2, start: 1 },
    },
  ],
};

describe("connector manifest", () => {
  it("parses a valid manifest and derives a source spec", () => {
    const manifest = parseManifest(base);
    const spec = manifestToSpec(manifest);
    expect(spec.name).toBe("source-demo");
    expect(spec.actorType).toBe("source");
    expect(spec.supportLevel).toBe("custom");
    expect(spec.capabilities.readModes).toEqual(["full_refresh", "incremental"]);
    expect(manifest.streams[0]!.pagination).toEqual({
      type: "page",
      param: "page",
      size_param: "per_page",
      size: 2,
      start: 1,
    });
  });

  it("rejects duplicate streams and dangling schema references", () => {
    expect(() => parseManifest({ ...base, streams: [...base.streams, ...base.streams] })).toThrow(/duplicate stream/i);
    expect(() =>
      parseManifest({
        ...base,
        streams: [
          {
            ...base.streams[0],
            schema: { type: "object", properties: { id: { type: "integer" } } },
          },
        ],
      }),
    ).toThrow(ConnectorError);
  });

  it("renders config templates and rejects missing values", () => {
    const manifest = parseManifest(base);
    expect(renderTemplate(manifest.auth.type === "bearer" ? manifest.auth.token : "", { config: { token: "abc" } })).toBe(
      "abc",
    );
    expect(() => renderTemplate("{{ config.missing }}", { config: {} })).toThrow(/missing value/);
  });

  it("classifies breaking manifest changes", () => {
    const before = parseManifest(base);
    const additive = parseManifest({
      ...base,
      version: "1.1.0",
      streams: [{ ...base.streams[0], name: "payments" }],
    });
    expect(manifestBreaking(before, additive)).toBe(false);

    const changedKey = parseManifest({
      ...base,
      version: "2.0.0",
      streams: [{ ...base.streams[0], primary_key: ["id", "tenant"] }],
    });
    expect(manifestBreaking(before, changedKey)).toBe(true);

    const removed = parseManifest({ ...base, version: "2.0.0", streams: [] as never });
    expect(() => parseManifest({ ...base, streams: [] })).toThrow();
  });

  it("extracts records and compares cursors", () => {
    const payload = { data: [{ id: 1 }, { id: 2 }], next: "abc" };
    expect(extractRecords(payload, "$.data[*]")).toEqual([{ id: 1 }, { id: 2 }]);
    expect(valueAt(payload, "$.next")).toBe("abc");
    expect(compareCursor("2026-01-02T00:00:00Z", "2026-01-01T00:00:00Z", "date-time")).toBeGreaterThan(0);
    expect(inferSchema([{ id: 1, name: "a" }]).properties?.id).toEqual({ type: "integer" });
  });
});
