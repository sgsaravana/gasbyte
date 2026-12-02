import type { Db } from "../db/client.ts";
import type { ConnectorSpec } from "../core/types.ts";
import { ConnectorError } from "../core/errors.ts";
import { canonicalJson, toJsonValue } from "../core/json.ts";
import { manifestToSpec, parseManifest, type Manifest } from "../cdk/manifest.ts";

export interface ConnectorDefRow {
  name: string;
  actor_type: "source" | "destination";
  version: string;
  protocol_version: string;
  spec: ConnectorSpec;
  capabilities: unknown;
  manifest: Manifest | null;
  builtin: boolean;
  description: string | null;
  support_level: "certified" | "community" | "custom";
  created_at: Date;
  updated_at: Date;
}

export interface UpsertResult {
  row: ConnectorDefRow;
  spec: ConnectorSpec;
  breaking: boolean;
  created: boolean;
}

function streamKey(stream: { namespace: string; name: string }): string {
  return `${stream.namespace}.${stream.name}`;
}

/** Breaking when a stream disappears, or its key or cursor changes. Additions are safe. */
export function manifestBreaking(previous: Manifest, next: Manifest): boolean {
  if (next.name !== previous.name) return true;
  const before = new Map(previous.streams.map((stream) => [streamKey(stream), stream]));
  const after = new Map(next.streams.map((stream) => [streamKey(stream), stream]));
  for (const [key, stream] of before) {
    const candidate = after.get(key);
    if (!candidate) return true;
    if (canonicalJson(toJsonValue(stream.primary_key)) !== canonicalJson(toJsonValue(candidate.primary_key))) return true;
    if (canonicalJson(toJsonValue(stream.cursor ?? null)) !== canonicalJson(toJsonValue(candidate.cursor ?? null))) return true;
  }
  return false;
}

function major(version: string): number {
  const value = Number.parseInt(version.split(".")[0] ?? "0", 10);
  return Number.isFinite(value) ? value : 0;
}

export async function upsertCustomConnector(
  db: Db,
  input: { manifest: unknown; force?: boolean },
): Promise<UpsertResult> {
  const manifest = parseManifest(input.manifest);
  const spec = manifestToSpec(manifest);
  const existing = await getConnectorDef(db, manifest.name);

  if (existing?.builtin) {
    throw new ConnectorError("config", `"${manifest.name}" is a built-in connector and cannot be replaced`);
  }

  let breaking = false;
  if (existing?.manifest) {
    breaking = manifestBreaking(existing.manifest, manifest);
    const unchanged = canonicalJson(toJsonValue(existing.manifest)) === canonicalJson(toJsonValue(manifest));
    if (existing.version === manifest.version && !unchanged && !input.force) {
      throw new ConnectorError(
        "config",
        `connector version ${manifest.version} already exists with a different manifest; bump the version`,
      );
    }
    if (breaking && major(manifest.version) <= major(existing.version) && !input.force) {
      throw new ConnectorError(
        "config",
        `this manifest has breaking changes; bump the major version (currently ${existing.version}) or pass force`,
      );
    }
  }

  const row = await db.query<ConnectorDefRow>(
    `insert into connector_defs
       (name, actor_type, version, protocol_version, spec, capabilities,
        manifest, builtin, description, support_level, updated_at)
     values ($1, 'source', $2, $3, $4, $5, $6, false, $7, 'custom', now())
     on conflict (name) do update set
       actor_type = excluded.actor_type,
       version = excluded.version,
       protocol_version = excluded.protocol_version,
       spec = excluded.spec,
       capabilities = excluded.capabilities,
       manifest = excluded.manifest,
       description = excluded.description,
       support_level = 'custom',
       updated_at = now()
     where connector_defs.builtin = false
     returning *`,
    [
      manifest.name,
      manifest.version,
      spec.protocolVersion,
      JSON.stringify(spec),
      JSON.stringify(spec.capabilities),
      JSON.stringify(manifest),
      manifest.description ?? null,
    ],
  );
  if (!row.rows[0]) {
    throw new ConnectorError("config", `"${manifest.name}" is a built-in connector and cannot be replaced`);
  }
  return { row: row.rows[0], spec, breaking, created: !existing };
}

export async function getConnectorDef(db: Db, name: string): Promise<ConnectorDefRow | null> {
  const row = await db.query<ConnectorDefRow>("select * from connector_defs where name = $1", [name]);
  return row.rows[0] ?? null;
}

export async function listCustomConnectorDefs(db: Db): Promise<ConnectorDefRow[]> {
  return (
    await db.query<ConnectorDefRow>(
      "select * from connector_defs where builtin = false and manifest is not null order by name",
    )
  ).rows;
}

export async function deleteCustomConnector(db: Db, name: string): Promise<boolean> {
  const result = await db.query("delete from connector_defs where name = $1 and builtin = false", [name]);
  return (result.rowCount ?? 0) > 0;
}
