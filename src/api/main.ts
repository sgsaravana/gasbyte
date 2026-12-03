import { buildServer } from "./server.ts";
import { authConfigFromEnv } from "./auth.ts";
import { bootstrap } from "../runtime/bootstrap.ts";

const auth = authConfigFromEnv(process.env);
const runtime = await bootstrap();
const port = Number(process.env.GASBYTE_PORT ?? 3000);
const host = process.env.GASBYTE_HOST ?? "0.0.0.0";
const drainMs = Math.max(0, Number(process.env.GASBYTE_DRAIN_MS ?? 10000));
let draining = false;

if (auth.mode === "proxy" && auth.trustedProxies.allowAll) {
  console.warn("GASBYTE_AUTH_TRUSTED_PROXIES=* trusts any peer; only use this on a trusted network");
}
if (auth.mode === "none") {
  console.warn("GASBYTE_AUTH_MODE=none disables authentication; only use this on a trusted network");
}

const app = await buildServer({
  db: runtime.db,
  secretBox: runtime.secretBox,
  workspaceId: runtime.workspace.id,
  apiToken: runtime.apiToken,
  auth,
  isDraining: () => draining,
  webRoot: process.env.GASBYTE_WEB_ROOT,
});

await app.listen({ port, host });

if (runtime.generatedToken) {
  console.log(`gasbyte API token (generated, stored in data/api_token): ${runtime.apiToken}`);
}
console.log(`gasbyte API listening on http://${host}:${port}`);

let shuttingDown = false;
const shutdown = async (signal: string): Promise<void> => {
  if (shuttingDown) return;
  shuttingDown = true;
  draining = true;
  console.log(`received ${signal}, draining for ${drainMs}ms`);
  if (drainMs > 0) {
    const { promise, resolve } = Promise.withResolvers<void>();
    setTimeout(resolve, drainMs);
    await promise;
  }
  await app.close();
  await runtime.db.close();
  process.exit(0);
};
process.on("SIGINT", () => void shutdown("SIGINT"));
process.on("SIGTERM", () => void shutdown("SIGTERM"));
