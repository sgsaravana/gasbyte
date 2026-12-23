import { describe, expect, it } from "bun:test";
import { hashFromRoute, routeFromHash } from "../../web/src/routing.ts";

describe("hash routing", () => {
  it("defaults to the dashboard", () => {
    expect(routeFromHash("")).toEqual({ tab: "dashboard", connection: null, newConnection: false });
    expect(routeFromHash("#")).toEqual({ tab: "dashboard", connection: null, newConnection: false });
    expect(routeFromHash("#/")).toEqual({ tab: "dashboard", connection: null, newConnection: false });
  });

  it("parses top-level tabs", () => {
    expect(routeFromHash("#/sources")).toMatchObject({ tab: "sources" });
    expect(routeFromHash("#/destinations")).toMatchObject({ tab: "destinations" });
    expect(routeFromHash("#/connectors")).toMatchObject({ tab: "connectors" });
    expect(routeFromHash("#/secrets")).toMatchObject({ tab: "secrets" });
    expect(routeFromHash("#/triggers")).toMatchObject({ tab: "triggers" });
    expect(routeFromHash("#/transformations")).toMatchObject({ tab: "transformations" });
    expect(routeFromHash("#/audit")).toMatchObject({ tab: "audit" });
  });

  it("parses connection list, new, and detail routes", () => {
    expect(routeFromHash("#/connections")).toEqual({
      tab: "connections",
      connection: null,
      newConnection: false,
    });
    expect(routeFromHash("#/connections/new")).toEqual({
      tab: "connections",
      connection: null,
      newConnection: true,
    });
    expect(routeFromHash("#/connections/abc%2Fdef")).toEqual({
      tab: "connections",
      connection: "abc/def",
      newConnection: false,
    });
  });

  it("falls back to the dashboard for unknown, malformed, or legacy routes", () => {
    expect(routeFromHash("#/bogus")).toEqual({
      tab: "dashboard",
      connection: null,
      newConnection: false,
    });
    expect(routeFromHash("#/jobs")).toEqual({
      tab: "dashboard",
      connection: null,
      newConnection: false,
    });
    expect(routeFromHash("#/dashboard")).toEqual({
      tab: "dashboard",
      connection: null,
      newConnection: false,
    });
    expect(routeFromHash("#/connections/%E0%A4%A")).toEqual({
      tab: "dashboard",
      connection: null,
      newConnection: false,
    });
  });

  it("serializes routes canonically", () => {
    expect(hashFromRoute({ tab: "dashboard", connection: null, newConnection: false })).toBe("");
    expect(hashFromRoute({ tab: "sources", connection: null, newConnection: false })).toBe("#/sources");
    expect(hashFromRoute({ tab: "connections", connection: "abc/def", newConnection: false })).toBe(
      "#/connections/abc%2Fdef",
    );
    expect(hashFromRoute({ tab: "connections", connection: null, newConnection: true })).toBe(
      "#/connections/new",
    );
    expect(hashFromRoute({ tab: "connections", connection: null, newConnection: false })).toBe(
      "#/connections",
    );
  });

  it("round trips routes", () => {
    for (const route of [
      { tab: "dashboard" as const, connection: null, newConnection: false },
      { tab: "connections" as const, connection: null, newConnection: false },
      { tab: "connections" as const, connection: "a b", newConnection: false },
      { tab: "connections" as const, connection: null, newConnection: true },
      { tab: "secrets" as const, connection: null, newConnection: false },
      { tab: "triggers" as const, connection: null, newConnection: false },
      { tab: "transformations" as const, connection: null, newConnection: false },
    ]) {
      expect(routeFromHash(hashFromRoute(route))).toEqual(route);
    }
  });
});
