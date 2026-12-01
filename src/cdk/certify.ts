import type { ConfiguredStream, JsonObject, SourceConnector, StreamSchema } from "../core/types.ts";
import { buildConfiguredStream } from "../core/catalog.ts";
import { classifyError, publicError } from "../core/errors.ts";

export interface CertifyCheck {
  name: string;
  ok: boolean;
  detail: string;
}

export interface CertifyResult {
  ok: boolean;
  checks: CertifyCheck[];
}

export interface CertifyOptions {
  maxBatches?: number;
}

function asStream(discovered: StreamSchema): ConfiguredStream {
  return buildConfiguredStream({
    discovered,
    syncMode: { read: "full_refresh", write: "append" },
    cursor: null,
    primaryKeys: discovered.primaryKey[0] ?? [],
    selectedFields: null,
  });
}

/**
 * Contract checks for any source connector. Deliberately bounded: certification must finish,
 * so a broken pagination loop fails rather than hangs.
 */
export async function certifySource(
  connector: SourceConnector,
  config: JsonObject,
  options: CertifyOptions = {},
): Promise<CertifyResult> {
  const checks: CertifyCheck[] = [];
  const add = (name: string, ok: boolean, detail: string): void => {
    checks.push({ name, ok, detail });
  };
  const maxBatches = options.maxBatches ?? 20;

  add(
    "spec",
    connector.spec.actorType === "source" && connector.spec.name.length > 0,
    `${connector.spec.name} v${connector.spec.version}`,
  );

  let discovered: StreamSchema[] = [];
  try {
    const catalog = await connector.discover(config);
    discovered = catalog.streams;
    add(
      "discover",
      discovered.length > 0 &&
        discovered.every((stream) => stream.name.length > 0 && typeof stream.jsonSchema === "object") &&
        new Set(discovered.map((stream) => `${stream.namespace}.${stream.name}`)).size === discovered.length,
      `${discovered.length} stream(s)`,
    );
  } catch (error) {
    add("discover", false, publicError(error));
  }

  try {
    const result = await connector.check(config);
    add("check", result.status === "SUCCEEDED", result.message);
  } catch (error) {
    add("check", false, publicError(error));
  }

  if (discovered.length > 0) {
    const controller = new AbortController();
    const first = discovered[0]!;
    let batches = 0;
    let records = 0;
    let wellFormed = true;
    let terminated = true;
    try {
      for await (const batch of connector.read(config, [asStream(first)], new Map(), {
        signal: controller.signal,
        logger: () => {},
        batchSize: 100,
      })) {
        batches += 1;
        records += batch.records.length;
        if (batch.records.some((record) => record.stream !== first.name || typeof record.data !== "object")) {
          wellFormed = false;
        }
        if (batches >= maxBatches) {
          terminated = false;
          break;
        }
      }
      add("read", wellFormed, `${records} record(s) in ${batches} batch(es)`);
      add("pagination", terminated, terminated ? "completed within the batch budget" : "still producing batches; check pagination stop conditions");
    } catch (error) {
      add("read", false, publicError(error));
    }

    if (first.supportedReadModes.includes("incremental") && first.cursorFields.length > 0) {
      const incremental = buildConfiguredStream({
        discovered: first,
        syncMode: { read: "incremental", write: "append" },
        cursor: first.cursorFields[0] ?? null,
        primaryKeys: first.primaryKey[0] ?? [],
        selectedFields: null,
      });
      const stateController = new AbortController();
      let sawState = false;
      try {
        for await (const batch of connector.read(config, [incremental], new Map(), {
          signal: stateController.signal,
          logger: () => {},
          batchSize: 100,
        })) {
          if (batch.state) {
            sawState = true;
            break;
          }
        }
        add("incremental-state", sawState, sawState ? "STATE emitted" : "no STATE emitted");
      } catch (error) {
        add("incremental-state", false, publicError(error));
      }
    }
  }

  return { ok: checks.every((check) => check.ok), checks };
}

export function certifyFailureMessage(result: CertifyResult): string {
  const failed = result.checks.filter((check) => !check.ok);
  if (failed.length === 0) return "ok";
  return failed.map((check) => `${check.name}: ${check.detail}`).join("; ");
}

export { classifyError };
