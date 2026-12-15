import { bootstrap } from "../runtime/bootstrap.ts";
import { runWorker } from "../runtime/worker.ts";
import { runEventDispatcher } from "../runtime/event-dispatcher.ts";
import { blobStoreFromEnv } from "../runtime/blob-store.ts";

const runtime = await bootstrap(process.env, { createToken: false });
if (!runtime.secretBox) throw new Error("worker bootstrap did not create a secret box");
const secretBox = runtime.secretBox;
const pollMs = Number(process.env.GASBYTE_WORKER_POLL_MS ?? 1000);

function optionalBatchSize(): number | undefined {
  const raw = process.env.GASBYTE_BATCH_SIZE;
  if (raw === undefined || raw.trim() === "") return undefined;
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < 1) {
    throw new Error("GASBYTE_BATCH_SIZE must be a positive integer");
  }
  return value;
}
const batchSize = optionalBatchSize();

let stopping = false;
const stop = (signal: string): void => {
  if (stopping) return;
  stopping = true;
  console.log(JSON.stringify({ level: "INFO", msg: `received ${signal}, finishing current job then exiting` }));
};
process.on("SIGINT", () => stop("SIGINT"));
process.on("SIGTERM", () => stop("SIGTERM"));

console.log(JSON.stringify({ level: "INFO", msg: "gasbyte worker started", pollMs, batchSize }));
await Promise.all([
  runWorker({
    db: runtime.db,
    secretBox,
    pollMs,
    batchSize,
    blobs: blobStoreFromEnv(),
    shouldStop: () => stopping,
  }),
  runEventDispatcher({
    db: runtime.db,
    secretBox,
    pollMs,
    shouldStop: () => stopping,
  }),
]);
await runtime.db.close();
console.log(JSON.stringify({ level: "INFO", msg: "worker stopped" }));
