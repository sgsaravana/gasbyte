import { randomBytes } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { dbFromEnv, type Db } from "../db/client.ts";
import { migrate } from "../db/migrate.ts";
import { ensureDefaultWorkspace, seedConnectorDefs, type WorkspaceRow } from "../db/repo.ts";
import { SecretBox } from "../core/crypto.ts";
import { listConnectorSpecs } from "../connectors/registry.ts";

export interface Runtime {
  db: Db;
  workspace: WorkspaceRow;
  secretBox: SecretBox;
  apiToken: string;
  generatedToken: boolean;
}

function resolveToken(env: NodeJS.ProcessEnv, dataDir: string): { token: string; generated: boolean } {
  if (env.GASBYTE_API_TOKEN) return { token: env.GASBYTE_API_TOKEN, generated: false };
  const file = join(dataDir, "api_token");
  if (existsSync(file)) return { token: readFileSync(file, "utf8").trim(), generated: false };
  mkdirSync(dirname(file), { recursive: true, mode: 0o700 });
  const token = randomBytes(32).toString("hex");
  writeFileSync(file, token, { mode: 0o600 });
  return { token, generated: true };
}

export async function bootstrap(env: NodeJS.ProcessEnv = process.env): Promise<Runtime> {
  const dataDir = env.GASBYTE_DATA_DIR ?? "data";
  const db = dbFromEnv(env);
  await migrate(db);
  const workspace = await ensureDefaultWorkspace(db);
  await seedConnectorDefs(db, listConnectorSpecs());
  const secretBox = SecretBox.fromEnvironment({ env, dataDir });
  const { token, generated } = resolveToken(env, dataDir);
  return { db, workspace, secretBox, apiToken: token, generatedToken: generated };
}
