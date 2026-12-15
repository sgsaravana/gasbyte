import { spawn, type ChildProcessByStdio } from "node:child_process";
import type { Readable } from "node:stream";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface, type Interface } from "node:readline";
import { z } from "zod";
import type {
  Catalog,
  CheckResult,
  ConfiguredStream,
  ConnectorContext,
  ConnectorSpec,
  JsonObject,
  JsonValue,
  ReadBatch,
  SourceConnector,
  StreamSchema,
  StreamState,
} from "../core/types.ts";
import { streamKey } from "../core/types.ts";
import { CancelledError, ConnectorError, errorMessage } from "../core/errors.ts";
import { pickFields, toJsonObject } from "../core/json.ts";
import { redact } from "../core/crypto.ts";

const INHERITED_ENV_KEYS = ["PATH", "HOME", "LANG", "LC_ALL", "TMPDIR", "TMP", "TEMP"] as const;

/** Only pass the runtime essentials plus explicit tap env; never the worker's secrets. */
function tapEnvironment(config: SingerConfig): NodeJS.ProcessEnv {
  const env: NodeJS.ProcessEnv = {};
  for (const key of INHERITED_ENV_KEYS) {
    const value = process.env[key];
    if (value !== undefined) env[key] = value;
  }
  return { ...env, ...config.env };
}

function tapSecrets(config: SingerConfig): string[] {
  const values: string[] = [];
  const visit = (value: unknown): void => {
    if (typeof value === "string") {
      if (value.length >= 4) values.push(value);
      return;
    }
    if (Array.isArray(value)) {
      for (const item of value) visit(item);
      return;
    }
    if (value !== null && typeof value === "object") {
      for (const item of Object.values(value)) visit(item);
    }
  };
  visit(config.tap_config);
  visit(config.env);
  return values;
}

function redactTapText(text: string, config: SingerConfig): string {
  return redact(text, tapSecrets(config));
}

const singerConfigSchema = z.object({
  command: z.string().min(1),
  args: z.array(z.string()).default([]),
  env: z.record(z.string(), z.string()).default({}),
  tap_config: z.record(z.string(), z.unknown()).default({}),
  namespace: z.string().min(1).default("singer"),
  timeout_ms: z.number().int().min(100).max(600_000).default(60_000),
});

type SingerConfig = z.infer<typeof singerConfigSchema>;

const spec: ConnectorSpec = {
  name: "source-singer",
  actorType: "source",
  version: "0.1.0",
  protocolVersion: "0.1",
  description: "Runs any Singer tap (SCHEMA/RECORD/STATE) as a source",
  supportLevel: "certified",
  connectionSpecification: {
    type: "object",
    properties: {
      command: { type: "string", description: "Tap executable, e.g. tap-github" },
      args: { type: "array", items: { type: "string" } },
      env: { type: "object", additionalProperties: { type: "string" } },
      tap_config: { type: "object", description: "JSON written to the tap's --config file" },
      namespace: { type: "string", default: "singer" },
      timeout_ms: { type: "integer", default: 60000 },
    },
    required: ["command"],
  },
  capabilities: { readModes: ["full_refresh", "incremental"], transport: ["stdio"] },
};

function parseConfig(config: JsonObject): SingerConfig {
  return singerConfigSchema.parse(config);
}

interface TapMessage {
  type?: string;
  stream?: string;
  schema?: { properties?: Record<string, { type?: string | string[]; format?: string }> };
  key_properties?: string[];
  record?: JsonObject;
  value?: JsonValue;
}

interface TapSession {
  child: ChildProcessByStdio<null, Readable, Readable>;
  lines: Interface;
  stderr: () => string;
  done: Promise<number>;
  cleanup: () => Promise<void>;
}

async function openTap(
  config: SingerConfig,
  extraArgs: string[],
  ctx: ConnectorContext,
  options: { state?: JsonValue; timeoutMs?: number } = {},
): Promise<TapSession> {
  const dir = mkdtempSync(join(tmpdir(), "gasbyte-singer-"));
  const configPath = join(dir, "config.json");
  writeFileSync(configPath, JSON.stringify(config.tap_config), { mode: 0o600 });
  const args = [...config.args];
  args.push("--config", configPath);
  if (options.state !== undefined) {
    const statePath = join(dir, "state.json");
    writeFileSync(statePath, JSON.stringify(options.state), { mode: 0o600 });
    args.push("--state", statePath);
  }
  args.push(...extraArgs);

  let child: ChildProcessByStdio<null, Readable, Readable>;
  try {
    child = spawn(config.command, args, {
      env: tapEnvironment(config),
      stdio: ["ignore", "pipe", "pipe"],
    });
  } catch (error) {
    rmSync(dir, { recursive: true, force: true });
    throw new ConnectorError("config", `could not start tap: ${errorMessage(error)}`);
  }

  let lines: Interface | undefined;
  let spawnError: Error | null = null;
  // Attach the error listener before any other child setup: Bun can emit the
  // spawn failure synchronously, and an 'error' event without a listener throws.
  const { promise: done, resolve, reject } = Promise.withResolvers<number>();
  child.on("error", (error) => {
    spawnError = error;
    lines?.close();
    reject(new ConnectorError("config", `tap failed to start: ${error.message}`));
  });
  child.on("close", (code) => resolve(code ?? 1));
  // The caller may not await `done` until cleanup; keep a missing executable from
  // surfacing as an unhandled rejection in the meantime.
  void done.catch(() => undefined);
  if (child.pid === undefined) {
    const error = await done.catch((reason: unknown) => reason);
    rmSync(dir, { recursive: true, force: true });
    throw new ConnectorError("config", `could not start tap: ${errorMessage(error)}`);
  }

  let stderrText = "";
  child.stderr.on("data", (chunk: Buffer) => {
    if (stderrText.length < 16_000) stderrText += chunk.toString("utf8");
  });
  lines = createInterface({ input: child.stdout, crlfDelay: Infinity });
  if (spawnError) lines.close();

  let hardKillTimer: ReturnType<typeof setTimeout> | undefined;
  const terminate = (): void => {
    child.kill("SIGTERM");
    hardKillTimer ??= setTimeout(() => {
      if (child.exitCode === null) child.kill("SIGKILL");
    }, 5_000);
  };
  const timer = options.timeoutMs
    ? setTimeout(terminate, options.timeoutMs)
    : undefined;
  const onAbort = (): void => {
    terminate();
  };
  ctx.signal.addEventListener("abort", onAbort, { once: true });

  const cleanup = async (): Promise<void> => {
    if (timer) clearTimeout(timer);
    if (hardKillTimer) clearTimeout(hardKillTimer);
    ctx.signal.removeEventListener("abort", onAbort);
    lines.close();
    if (child.exitCode === null) child.kill("SIGKILL");
    await done.catch(() => undefined);
    rmSync(dir, { recursive: true, force: true });
  };

  return {
    child,
    lines,
    stderr: () => stderrText.trim(),
    done,
    cleanup,
  };
}

function parseLine(line: string): TapMessage | null {
  const trimmed = line.trim();
  if (!trimmed) return null;
  try {
    return JSON.parse(trimmed) as TapMessage;
  } catch {
    throw new ConnectorError("config", `tap wrote non-JSON to stdout: ${trimmed.slice(0, 200)}`);
  }
}

function cursorCandidates(schema: TapMessage["schema"]): string[] {
  const properties = schema?.properties ?? {};
  return Object.entries(properties)
    .filter(([name, value]) => {
      const type = Array.isArray(value.type) ? value.type[0] : value.type;
      return value.format === "date-time" || (type === "string" && /(^|_)(updated|modified)_at$/.test(name));
    })
    .map(([name]) => name);
}

async function discoverTap(config: SingerConfig, ctx: ConnectorContext): Promise<Catalog> {
  const session = await openTap(config, ["--discover"], ctx, { timeoutMs: config.timeout_ms });
  const streams = new Map<string, StreamSchema>();
  try {
    for await (const line of session.lines) {
      const message = parseLine(line);
      if (!message || message.type !== "SCHEMA" || !message.stream) continue;
      const key = streamKey(config.namespace, message.stream);
      if (streams.has(key)) continue;
      streams.set(key, {
        name: message.stream,
        namespace: config.namespace,
        jsonSchema: { type: "object", properties: (message.schema?.properties ?? {}) as never },
        primaryKey: message.key_properties && message.key_properties.length > 0 ? [message.key_properties] : [],
        cursorFields: cursorCandidates(message.schema),
        supportedReadModes: ["full_refresh", "incremental"],
        isResumable: false,
      });
    }
    const code = await session.done;
    if (code !== 0 && !ctx.signal.aborted) {
      throw new ConnectorError("config", `tap discovery exited ${code}: ${redactTapText(session.stderr(), config)}`);
    }
  } finally {
    await session.cleanup();
  }
  if (streams.size === 0) throw new ConnectorError("config", "tap discovery produced no SCHEMA messages");
  return { streams: [...streams.values()] };
}

async function check(config: JsonObject): Promise<CheckResult> {
  const parsed = parseConfig(config);
  const controller = new AbortController();
  try {
    await discoverTap(parsed, { signal: controller.signal, logger: () => {}, batchSize: 100 });
    return { status: "SUCCEEDED", message: "tap discovery succeeded" };
  } catch (error) {
    return { status: "FAILED", message: errorMessage(error) };
  }
}

async function discover(config: JsonObject): Promise<Catalog> {
  return discoverTap(parseConfig(config), {
    signal: new AbortController().signal,
    logger: () => {},
    batchSize: 100,
  });
}

async function* read(
  config: JsonObject,
  streams: ConfiguredStream[],
  states: Map<string, StreamState>,
  ctx: ConnectorContext,
): AsyncIterable<ReadBatch> {
  const parsed = parseConfig(config);
  const batchSize = ctx.batchSize ?? 100;
  for (const stream of streams) {
    if (ctx.signal.aborted) throw new CancelledError();
    const stored = states.get(streamKey(stream.namespace, stream.name));
    const session = await openTap(parsed, [], ctx, { state: stored?.data, timeoutMs: parsed.timeout_ms });
    let pending = [] as ReadBatch["records"];
    let lastState: JsonValue | undefined;
    try {
      for await (const line of session.lines) {
        if (ctx.signal.aborted) throw new CancelledError();
        const message = parseLine(line);
        if (!message) continue;
        if (message.type === "RECORD" && message.record && message.stream === stream.name) {
          pending.push({
            stream: stream.name,
            namespace: stream.namespace,
            data: pickFields(toJsonObject(message.record), stream.selectedFields),
            emittedAt: new Date(Number((message as { emitted_at?: number }).emitted_at ?? Date.now())).toISOString(),
          });
          if (pending.length >= batchSize) {
            yield { records: pending, state: null };
            pending = [];
          }
        } else if (message.type === "STATE" && "value" in message) {
          lastState = message.value;
          yield {
            records: pending,
            state: { version: 1, data: (message.value ?? null) as JsonValue },
          };
          pending = [];
        }
      }
      const code = await session.done;
      if (code !== 0 && !ctx.signal.aborted) {
        throw new ConnectorError("transient", `tap exited ${code}: ${redactTapText(session.stderr(), parsed)}`);
      }
      if (pending.length > 0) {
        yield {
          records: pending,
          state: lastState === undefined ? null : { version: 1, data: lastState },
        };
      }
    } finally {
      await session.cleanup();
    }
  }
}

export const sourceSinger: SourceConnector = {
  spec,
  check,
  discover,
  read,
};
