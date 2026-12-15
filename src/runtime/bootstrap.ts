import { randomBytes } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { dbFromEnv, type Db } from "../db/client.ts";
import { migrate } from "../db/migrate.ts";
import { ensureDefaultWorkspace, seedConnectorDefs, type WorkspaceRow } from "../db/repo.ts";
import { SecretBox } from "../core/crypto.ts";
import { listConnectorSpecs } from "../connectors/registry.ts";

const PLACEHOLDER_API_TOKEN = "dev-token-change-me";

export interface Runtime {
  db: Db;
  workspace: WorkspaceRow;
  secretBox: SecretBox | null;
  apiToken: string | null;
  generatedToken: boolean;
  tokenPath: string;
}

export interface BootstrapOptions {
  /** API and worker need the secret box; the scheduler does not. */
  createSecretBox?: boolean;
  /** Only the API needs the bootstrap bearer token. */
  createToken?: boolean;
}

function resolveToken(
  env: NodeJS.ProcessEnv,
  dataDir: string,
  createToken: boolean,
): { token: string | null; generated: boolean; path: string } {
  const path = join(dataDir, "api_token");
  const configured = env.GASBYTE_API_TOKEN;
  if (configured?.trim() === PLACEHOLDER_API_TOKEN) {
    throw new Error("GASBYTE_API_TOKEN uses the shipped example value; generate a new token before starting");
  }
  if (!createToken) return { token: null, generated: false, path };
  if (configured) return { token: configured, generated: false, path };
  if (existsSync(path)) return { token: readFileSync(path, "utf8").trim(), generated: false, path };
  mkdirSync(dirname(path), { recursive: true, mode: 0o700 });
  const token = randomBytes(32).toString("hex");
  writeFileSync(path, token, { mode: 0o600 });
  return { token, generated: true, path };
}

export async function bootstrap(
  env: NodeJS.ProcessEnv = process.env,
  options: BootstrapOptions = {},
): Promise<Runtime> {
  const dataDir = env.GASBYTE_DATA_DIR ?? "data";
  const db = dbFromEnv(env);
  await migrate(db);
  const workspace = await ensureDefaultWorkspace(db);
  await seedConnectorDefs(db, listConnectorSpecs());
  const secretBox = options.createSecretBox === false
    ? null
    : SecretBox.fromEnvironment({ env, dataDir });
  const { token, generated, path } = resolveToken(env, dataDir, options.createToken !== false);
  return {
    db,
    workspace,
    secretBox,
    apiToken: token,
    generatedToken: generated,
    tokenPath: path,
  };
}
