#!/usr/bin/env bun
import { readFileSync } from "node:fs";

const args = process.argv.slice(2);
const configIndex = args.indexOf("--config");
if (configIndex === -1) {
  console.error("missing --config");
  process.exit(2);
}
const config = JSON.parse(readFileSync(args[configIndex + 1]!, "utf8")) as { start?: number; count?: number };
const schema = {
  type: "object",
  properties: {
    id: { type: "integer" },
    name: { type: "string" },
    updated_at: { type: "string", format: "date-time" },
  },
};

if (args.includes("--discover")) {
  console.log(JSON.stringify({ type: "SCHEMA", stream: "users", schema, key_properties: ["id"] }));
  process.exit(0);
}

const stateIndex = args.indexOf("--state");
const state =
  stateIndex >= 0
    ? (JSON.parse(readFileSync(args[stateIndex + 1]!, "utf8")) as { last_id?: number })
    : null;
const start = state?.last_id ?? config.start ?? 1;
const count = config.count ?? 3;

console.log(JSON.stringify({ type: "SCHEMA", stream: "users", schema, key_properties: ["id"] }));
for (let id = start; id < start + count; id++) {
  console.log(
    JSON.stringify({
      type: "RECORD",
      stream: "users",
      record: { id, name: `user-${id}`, updated_at: `2026-01-01T00:00:${String(id % 60).padStart(2, "0")}Z` },
      emitted_at: Date.now(),
    }),
  );
}
console.log(JSON.stringify({ type: "STATE", value: { last_id: start + count } }));
