import { bootstrap } from "../runtime/bootstrap.ts";
import { runSchedulerOnce } from "./scheduler.ts";

const runtime = await bootstrap(process.env, { createToken: false, createSecretBox: false });
const intervalMs = Number(process.env.GASBYTE_SCHEDULER_INTERVAL_MS ?? 15_000);
const graceSeconds = Number(process.env.GASBYTE_SCHEDULE_GRACE_SECONDS ?? 300);

let stopping = false;
const stop = (signal: string): void => {
  if (stopping) return;
  stopping = true;
  console.log(JSON.stringify({ level: "INFO", msg: `received ${signal}, scheduler stopping` }));
};
process.on("SIGINT", () => stop("SIGINT"));
process.on("SIGTERM", () => stop("SIGTERM"));

console.log(JSON.stringify({ level: "INFO", msg: "scheduler started", intervalMs, graceSeconds }));
while (!stopping) {
  try {
    const result = await runSchedulerOnce(runtime.db, { graceSeconds });
    if (result.enqueued > 0 || result.skippedMissed > 0 || result.initialized > 0) {
      console.log(JSON.stringify({ level: "INFO", msg: "scheduler pass", ...result }));
    }
  } catch (error) {
    console.error(
      JSON.stringify({
        level: "ERROR",
        msg: "scheduler pass failed",
        error: error instanceof Error ? error.message : String(error),
      }),
    );
  }
  const { promise, resolve } = Promise.withResolvers<void>();
  setTimeout(resolve, intervalMs);
  await promise;
}
await runtime.db.close();
