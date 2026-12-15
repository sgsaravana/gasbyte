import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import type { Server } from "bun";
import type { FastifyInstance } from "fastify";
import type { TestEnv } from "../helpers/env.ts";
import { createPgEndpoints, destCount, fakeJob, seedItems, startEnv } from "../helpers/env.ts";
import { buildServer } from "../../src/api/server.ts";
import { createConnectionFromSelection, discoverSource } from "../../src/runtime/connections.ts";
import { runSync } from "../../src/runtime/engine.ts";
import { createSource } from "../../src/db/repo.ts";
import { resolveSourceConnector } from "../../src/connectors/registry.ts";
import { certifySource } from "../../src/cdk/certify.ts";
import { deleteCustomConnector, upsertCustomConnector } from "../../src/connectors/custom.ts";
import type { ConfiguredStream } from "../../src/core/types.ts";
import { buildConfiguredStream } from "../../src/core/catalog.ts";

const token = "mock-secret";
let env: TestEnv;
let mock: Server<undefined>;
let api: FastifyInstance;
let baseUrl: string;
const previousPrivateNetwork = process.env.GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK;

const users = Array.from({ length: 5 }, (_, index) => ({
  id: index + 1,
  name: `user-${index + 1}`,
  updated_at: `2026-01-0${index + 1}T00:00:00.000Z`,
}));

const manifest = {
  manifest_version: "1",
  name: "source-mock",
  version: "1.0.0",
  description: "mock paginated API",
  connection_specification: {
    type: "object",
    properties: { base_url: { type: "string" }, token: { type: "string" } },
    required: ["base_url", "token"],
  },
  auth: { type: "bearer", token: "{{ config.token }}" },
  streams: [
    {
      name: "users",
      namespace: "mock",
      path: "/users",
      records: "$.data[*]",
      primary_key: ["id"],
      cursor: { field: "updated_at", param: "updated_since", type: "date-time" },
      pagination: { type: "page", param: "page", size_param: "per_page", size: 2, start: 1 },
    },
  ],
};

function config(): Record<string, string> {
  return { base_url: baseUrl, token };
}

describe("declarative connector (YAML CDK)", () => {
  beforeAll(async () => {
    process.env.GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK = "true";
    env = await startEnv();
    await seedItems(env, 1, 0);
    mock = Bun.serve({
      port: 0,
      fetch(request) {
        const url = new URL(request.url);
        if (url.pathname !== "/users") return new Response("not found", { status: 404 });
        if (request.headers.get("authorization") !== `Bearer ${token}`) {
          return new Response("unauthorized", { status: 401 });
        }
        const page = Number(url.searchParams.get("page") ?? "1");
        const size = Number(url.searchParams.get("per_page") ?? "100");
        const since = url.searchParams.get("updated_since");
        const filtered = since ? users.filter((user) => user.updated_at > since) : users;
        const start = (page - 1) * size;
        return Response.json({ data: filtered.slice(start, start + size) });
      },
    });
    baseUrl = `http://127.0.0.1:${mock.port}`;
    api = await buildServer({
      db: env.db,
      secretBox: env.secretBox,
      workspaceId: env.workspace.id,
      apiToken: "admin-token",
      logger: false,
      webRoot: "/nonexistent",
    });
  }, 120_000);

  afterAll(async () => {
    await api?.close();
    mock?.stop(true);
    await env?.stop();
    if (previousPrivateNetwork === undefined) delete process.env.GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK;
    else process.env.GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK = previousPrivateNetwork;
  });

  it("validates manifests and enforces version rules", async () => {
    const created = await upsertCustomConnector(env.db, { manifest });
    expect(created.created).toBe(true);
    expect(created.spec.supportLevel).toBe("custom");

    await expect(upsertCustomConnector(env.db, { manifest })).resolves.toBeDefined();

    await expect(
      upsertCustomConnector(env.db, {
        manifest: { ...manifest, streams: [{ ...manifest.streams[0], path: "/v2/users" }] },
      }),
    ).rejects.toThrow(/bump the version/);

    await expect(
      upsertCustomConnector(env.db, {
        manifest: {
          ...manifest,
          version: "1.1.0",
          streams: [{ ...manifest.streams[0], primary_key: ["id", "name"] }],
        },
      }),
    ).rejects.toThrow(/breaking changes/);

    const forced = await upsertCustomConnector(env.db, {
      manifest: {
        ...manifest,
        version: "1.1.0",
        streams: [{ ...manifest.streams[0], primary_key: ["id", "name"] }],
      },
      force: true,
    });
    expect(forced.breaking).toBe(true);
  }, 60_000);

  it("discovers and reads through the manifest engine", async () => {
    await upsertCustomConnector(env.db, { manifest, force: true });
    const connector = await resolveSourceConnector(env.db, "source-mock");
    const catalog = await connector.discover(config());
    expect(catalog.streams).toHaveLength(1);
    const stream = catalog.streams[0]!;
    expect(stream.primaryKey).toEqual([["id"]]);
    expect(stream.cursorFields).toEqual(["updated_at"]);
    expect(stream.jsonSchema.properties?.name).toEqual({ type: "string" });

    const configured = buildConfiguredStream({
      discovered: stream,
      syncMode: { read: "full_refresh", write: "append" },
      cursor: null,
      primaryKeys: ["id"],
    });
    const records: string[] = [];
    for await (const batch of connector.read(config(), [configured], new Map(), {
      signal: new AbortController().signal,
      logger: () => {},
      batchSize: 2,
    })) {
      for (const record of batch.records) records.push(String(record.data.name));
    }
    expect(records).toEqual(["user-1", "user-2", "user-3", "user-4", "user-5"]);
  }, 60_000);

  it("syncs into Postgres and resumes incrementally", async () => {
    // Reset manifest to the non-breaking version before syncing.
    await upsertCustomConnector(env.db, {
      manifest: { ...manifest, version: "2.0.0" },
      force: true,
    });

    const source = await createSource(env.db, env.workspace.id, {
      connector: "source-mock",
      name: "mock-source",
      config: config(),
    });
    const endpoints = await createPgEndpoints(env);
    const target = await createConnectionFromSelection(
      { db: env.db, secretBox: env.secretBox },
      env.workspace.id,
      {
        name: "mock-to-pg",
        source: source.id,
        destination: endpoints.destination.id,
        streams: [{ stream: "users", namespace: "mock", read: "incremental", write: "append_deduped", cursor: "updated_at", primaryKeys: ["id"] }],
      },
    );

    const first = await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 2 },
      fakeJob(target.connection.id, env.workspace.id),
      new AbortController().signal,
    );
    expect(first.status).toBe("succeeded");
    expect(await destCount(env, "users", "dest")).toBe(5);

    const second = await runSync(
      { db: env.db, secretBox: env.secretBox, batchSize: 2 },
      fakeJob(target.connection.id, env.workspace.id),
      new AbortController().signal,
    );
    expect(second.status).toBe("succeeded");
    expect(second.records).toBe(0);
    expect(await destCount(env, "users", "dest")).toBe(5);
  }, 120_000);

  it("certifies a connector and reports a pass", async () => {
    const connector = await resolveSourceConnector(env.db, "source-mock");
    const result = await certifySource(connector, config(), { maxBatches: 10 });
    expect(result.ok).toBe(true);
    expect(result.checks.map((check) => check.name)).toContain("incremental-state");
  }, 60_000);

  it("creates, tests and deletes custom connectors through the API with YAML", async () => {
    const yaml = `manifest_version: "1"
name: source-api-yaml
version: "1.0.0"
connection_specification:
  type: object
  properties:
    base_url: {type: string}
    token: {type: string}
auth:
  type: bearer
  token: "{{ config.token }}"
streams:
  - name: users
    namespace: mock
    path: /users
    records: "$.data[*]"
    primary_key: [id]
    cursor: {field: updated_at, param: updated_since, type: date-time}
    pagination: {type: page, param: page, size_param: per_page, size: 2, start: 1}
`;
    const created = await api.inject({
      method: "POST",
      url: "/api/connectors",
      headers: { authorization: "Bearer admin-token" },
      payload: { manifest: yaml },
    });
    expect(created.statusCode).toBe(201);

    const list = await api.inject({
      method: "GET",
      url: "/api/connectors",
      headers: { authorization: "Bearer admin-token" },
    });
    expect(list.body).toContain("source-api-yaml");

    const tested = await api.inject({
      method: "POST",
      url: "/api/connectors/source-api-yaml/test",
      headers: { authorization: "Bearer admin-token" },
      payload: { config: config() },
    });
    expect(tested.statusCode).toBe(200);
    expect((JSON.parse(tested.body) as { ok: boolean }).ok).toBe(true);

    const deleted = await api.inject({
      method: "DELETE",
      url: "/api/connectors/source-api-yaml",
      headers: { authorization: "Bearer admin-token" },
    });
    expect(deleted.statusCode).toBe(204);
    await deleteCustomConnector(env.db, "source-api-yaml");
  }, 60_000);
});
