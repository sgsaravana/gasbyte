import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import type { TestEnv } from "../helpers/env.ts";
import { createPgEndpoints, startEnv } from "../helpers/env.ts";
import { exportWorkspace, importWorkspace } from "../../src/runtime/backup.ts";
import {
  createApiToken,
  deleteApiToken,
  deleteConnection,
  deleteDestination,
  deleteSecret,
  deleteSource,
  getConnectionBundle,
  getDestination,
  getSource,
  listApiTokens,
  loadSecrets,
  loadStates,
  putSecret,
  saveState,
} from "../../src/db/repo.ts";
import type { ConnectionBundle, SourceRow } from "../../src/db/repo.ts";
import {
  createTrigger,
  deleteTrigger,
  listConnectionBindings,
  listTriggers,
  replaceConnectionBindings,
} from "../../src/db/event-repo.ts";
import { createConnectionFromSelection } from "../../src/runtime/connections.ts";
import { createQualityCheck, getQualityCheck } from "../../src/db/quality-repo.ts";
import type { QualityCheckRow } from "../../src/db/quality-repo.ts";
import { createTransformModel, getTransformModel } from "../../src/db/transform-repo.ts";
import type { TransformModelRow } from "../../src/db/transform-repo.ts";

const SECRET_VALUE = "round-trip-secret-value";

let env: TestEnv;
let source: SourceRow;
let bundle: ConnectionBundle;
let qualityCheck: QualityCheckRow;
let transformModel: TransformModelRow;
let alertId: string;
let tokenId: string;
let stateData: { cursor: string; pages: number; nested: { finished: boolean } };

function rowIds(rows: unknown[]): string[] {
  return rows.map((row) => {
    if (row === null || typeof row !== "object" || !("id" in row) || typeof row.id !== "string") {
      throw new Error("expected backup row with a string id");
    }
    return row.id;
  });
}

describe("workspace backup and restore", () => {
  beforeAll(async () => {
    env = await startEnv();
    const endpoints = await createPgEndpoints(env);
    source = endpoints.source;
    bundle = await createConnectionFromSelection(
      { db: env.db, secretBox: env.secretBox },
      env.workspace.id,
      {
        name: "backup-pipeline",
        source: source.id,
        destination: endpoints.destination.id,
        streams: [{ namespace: "src", stream: "items", read: "full_refresh", write: "append" }],
      },
    );

    stateData = { cursor: "2026-12-03T00:00:00.000Z", pages: 7, nested: { finished: true } };
    await saveState(env.db, bundle.connection.id, "src", "items", { version: 3, data: stateData });
    await putSecret(env.db, env.workspace.id, "api-key", "API key", env.secretBox.encrypt(SECRET_VALUE), "string");

    const alert = await createTrigger(env.db, env.workspace.id, {
      name: "on-call",
      url: "https://hooks.example.test/on-call",
      events: ["job_failed", "schema_change"],
      payload_format: "legacy_alert",
      enabled: true,
    });
    alertId = alert.id;
    await replaceConnectionBindings(env.db, env.workspace.id, bundle.connection.id, [
      { trigger_id: alertId, events: ["sync.failed"] },
    ]);
    const token = await createApiToken(env.db, env.workspace.id, {
      name: "ci-token",
      role: "editor",
      tokenHash: "hash-of-the-ci-token",
    });
    tokenId = token.id;
    qualityCheck = await createQualityCheck(env.db, env.workspace.id, bundle.connection.id, {
      namespace: "src",
      stream: "items",
      name: "items have rows",
      kind: "row_count",
      columnName: null,
      config: { min_rows: 10 },
    });
    transformModel = await createTransformModel(env.db, env.workspace.id, bundle.connection.id, {
      name: "items_totals",
      sql: "select sum(amount) as total from dest.items",
      dependsOn: [],
    });
  }, 120_000);

  afterAll(async () => {
    await env?.stop();
  });

  it("exports every configuration table with the right row counts", async () => {
    const backup = await exportWorkspace(env.db, env.workspace);

    expect(backup.version).toBe(1);
    expect(backup.workspace.id).toBe(env.workspace.id);
    expect(backup.blobs).toBeUndefined();
    expect(rowIds(backup.tables.sources)).toEqual([source.id]);
    expect(rowIds(backup.tables.destinations)).toEqual([bundle.destination.id]);
    expect(rowIds(backup.tables.connections)).toEqual([bundle.connection.id]);
    expect(backup.tables.stream_configs).toHaveLength(1);
    expect(backup.tables.states).toHaveLength(1);
    expect(backup.tables.secrets).toHaveLength(1);
    expect(rowIds(backup.tables.alert_channels)).toEqual([alertId]);
    expect(backup.tables.connection_triggers).toHaveLength(1);
    expect(rowIds(backup.tables.api_tokens)).toEqual([tokenId]);
    expect(rowIds(backup.tables.quality_checks)).toEqual([qualityCheck.id]);
    expect(rowIds(backup.tables.transform_models)).toEqual([transformModel.id]);
    expect(backup.tables.payload_transforms).toHaveLength(0);
    expect(backup.tables.stream_transformations).toHaveLength(0);
  });

  it("restores IDs, values, secrets, and checkpoints after destructive changes", async () => {
    const backup = await exportWorkspace(env.db, env.workspace);
    const originalSource = await getSource(env.db, env.workspace.id, source.id);
    const originalStream = bundle.streams[0]!;

    // Remove all workspace configuration, including rows that cascade from the connection.
    await deleteConnection(env.db, env.workspace.id, bundle.connection.id);
    await deleteSource(env.db, env.workspace.id, source.id);
    await deleteDestination(env.db, env.workspace.id, bundle.destination.id);
    await deleteSecret(env.db, env.workspace.id, "api-key");
    await deleteTrigger(env.db, env.workspace.id, alertId);
    await deleteApiToken(env.db, env.workspace.id, tokenId);

    expect(await getConnectionBundle(env.db, env.workspace.id, bundle.connection.id)).toBeNull();
    expect(await getQualityCheck(env.db, env.workspace.id, qualityCheck.id)).toBeNull();
    expect(await getTransformModel(env.db, env.workspace.id, transformModel.id)).toBeNull();

    const counts = await importWorkspace(env.db, env.workspace.id, backup);
    expect(counts).toEqual({
      sources: 1,
      destinations: 1,
      connections: 1,
      stream_configs: 1,
      states: 1,
      secrets: 1,
      alert_channels: 1,
      connection_triggers: 1,
      api_tokens: 1,
      quality_checks: 1,
      transform_models: 1,
      payload_transforms: 0,
      stream_transformations: 0,
      inbound_triggers: 0,
    });

    const restoredSource = await getSource(env.db, env.workspace.id, source.id);
    expect(restoredSource).not.toBeNull();
    expect(restoredSource!.name).toBe(originalSource!.name);
    expect(restoredSource!.connector).toBe(originalSource!.connector);
    expect(restoredSource!.config).toEqual(originalSource!.config);

    const restoredDestination = await getDestination(env.db, env.workspace.id, bundle.destination.id);
    expect(restoredDestination?.name).toBe(bundle.destination.name);

    const restored = await getConnectionBundle(env.db, env.workspace.id, bundle.connection.id);
    expect(restored).not.toBeNull();
    expect(restored!.connection.id).toBe(bundle.connection.id);
    expect(restored!.connection.source_id).toBe(source.id);
    expect(restored!.connection.destination_id).toBe(bundle.destination.id);
    expect(restored!.connection.name).toBe(bundle.connection.name);
    expect(restored!.streams).toHaveLength(1);
    expect(restored!.streams[0]!.read_mode).toBe(originalStream.read_mode);
    expect(restored!.streams[0]!.write_mode).toBe(originalStream.write_mode);
    expect(restored!.streams[0]!.primary_keys).toEqual(originalStream.primary_keys);
    expect(restored!.streams[0]!.schema).toEqual(originalStream.schema);

    const states = await loadStates(env.db, bundle.connection.id);
    expect(states.get("src.items")!.version).toBe(3);
    expect(states.get("src.items")!.data).toEqual(stateData);

    const secrets = await loadSecrets(env.db, env.workspace.id);
    expect(secrets.has("api-key")).toBe(true);
    expect(env.secretBox.decrypt(secrets.get("api-key")!)).toBe(SECRET_VALUE);

    const alerts = await listTriggers(env.db, env.workspace.id);
    expect(alerts).toHaveLength(1);
    expect(alerts[0]!.id).toBe(alertId);
    expect(alerts[0]!.url).toBe("https://hooks.example.test/on-call");
    expect(alerts[0]!.events).toEqual(["job_failed", "schema_change"]);
    expect(alerts[0]!.enabled).toBe(true);
    const bindings = await listConnectionBindings(env.db, env.workspace.id, bundle.connection.id);
    expect(bindings).toHaveLength(1);
    expect(bindings[0]!.trigger_id).toBe(alertId);
    expect(bindings[0]!.events).toEqual(["sync.failed"]);

    const tokens = await listApiTokens(env.db, env.workspace.id);
    expect(tokens).toHaveLength(1);
    expect(tokens[0]!.id).toBe(tokenId);
    expect(tokens[0]!.name).toBe("ci-token");
    expect(tokens[0]!.role).toBe("editor");
    expect(tokens[0]!.token_hash).toBe("hash-of-the-ci-token");

    const restoredCheck = await getQualityCheck(env.db, env.workspace.id, qualityCheck.id);
    expect(restoredCheck).not.toBeNull();
    expect(restoredCheck!.connection_id).toBe(bundle.connection.id);
    expect(restoredCheck!.stream).toBe("items");
    expect(restoredCheck!.kind).toBe("row_count");
    expect(restoredCheck!.config).toEqual({ min_rows: 10 });
    expect(restoredCheck!.enabled).toBe(true);

    const restoredModel = await getTransformModel(env.db, env.workspace.id, transformModel.id);
    expect(restoredModel).not.toBeNull();
    expect(restoredModel!.connection_id).toBe(bundle.connection.id);
    expect(restoredModel!.name).toBe("items_totals");
    expect(restoredModel!.sql).toBe("select sum(amount) as total from dest.items");
    expect(restoredModel!.depends_on).toEqual([]);
    expect(restoredModel!.enabled).toBe(true);
  });

  it("restores legacy secret backups that lack updated_at and labels", async () => {
    const backup = await exportWorkspace(env.db, env.workspace);
    for (const row of backup.tables.secrets as Array<Record<string, unknown>>) {
      delete row.updated_at;
      delete row.label;
    }

    await importWorkspace(env.db, env.workspace.id, backup);
    const secret = await env.db.query<{ updated_at: Date; label: string }>(
      "select updated_at, label from secrets where workspace_id = $1 and name = 'api-key'",
      [env.workspace.id],
    );
    expect(secret.rows[0]?.updated_at).toBeInstanceOf(Date);
    expect(secret.rows[0]?.label).toBe("api-key");
  });
});
