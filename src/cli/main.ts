#!/usr/bin/env bun
import { Command } from "commander";
import { readFileSync, existsSync, writeFileSync, chmodSync } from "node:fs";
import { ApiClient, resolveCliConfig } from "./client.ts";
import type { JobRow } from "../db/repo.ts";
import { VERSION } from "../core/version.ts";

interface GlobalOptions {
  api?: string;
  token?: string;
  json?: boolean;
}

interface JobResponse {
  job: JobRow & { connection_name?: string };
}

const program = new Command();
program
  .name("gb")
  .description("Gasbyte CLI")
  .version(VERSION)
  .option("--api <url>", "API base URL (default http://localhost:3000/api)")
  .option("--token <token>", "API token")
  .option("--json", "print raw JSON");

function client(): ApiClient {
  const options = program.opts<GlobalOptions>();
  return new ApiClient(resolveCliConfig({ apiUrl: options.api, token: options.token }));
}

function print(value: unknown, rows?: Array<Record<string, unknown>>): void {
  if (program.opts<GlobalOptions>().json) {
    console.log(JSON.stringify(value, null, 2));
    return;
  }
  if (rows) {
    if (rows.length === 0) {
      console.log("(none)");
      return;
    }
    console.table(rows);
    return;
  }
  console.log(JSON.stringify(value, null, 2));
}

function parseJsonOption(value: string | undefined, what: string): Record<string, unknown> | null {
  if (!value) return null;
  const source = value.startsWith("@") ? value.slice(1) : existsSync(value) ? value : null;
  const text = source ? readFileSync(source, "utf8") : value;
  try {
    const parsed = JSON.parse(text) as unknown;
    if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
      throw new Error("must be a JSON object");
    }
    return parsed as Record<string, unknown>;
  } catch (error) {
    throw new Error(`invalid ${what}: ${error instanceof Error ? error.message : String(error)}`);
  }
}

function splitList(value: string | undefined): string[] | undefined {
  if (!value) return undefined;
  return value.split(",").map((item) => item.trim()).filter(Boolean);
}

function parseJsonArrayOption(value: string | undefined, what: string): unknown[] {
  if (!value) throw new Error(`provide --${what}`);
  const source = value.startsWith("@") ? value.slice(1) : existsSync(value) ? value : null;
  const text = source ? readFileSync(source, "utf8") : value;
  try {
    const parsed = JSON.parse(text) as unknown;
    if (!Array.isArray(parsed)) throw new Error("must be a JSON array");
    return parsed;
  } catch (error) {
    throw new Error(`invalid ${what}: ${error instanceof Error ? error.message : String(error)}`);
  }
}

interface TriggerBinding {
  trigger_id: string;
  events: string[];
  enabled?: boolean;
}

interface TriggerCliOptions {
  name?: string;
  description?: string;
  kind?: string;
  url?: string;
  secret?: string;
  format?: string;
  maxAttempts?: string;
  timeoutMs?: string;
  allowPrivate?: boolean;
  denyPrivate?: boolean;
  tokenSecret?: string;
  tokenHeader?: string;
  tokenPrefix?: string;
  query?: string;
  headers?: string;
  config?: string;
  payload?: string;
  payloadTemplate?: string;
}

function triggerFields(options: TriggerCliOptions): Record<string, unknown> {
  const fields: Record<string, unknown> = {};
  if (options.name !== undefined) fields.name = options.name;
  if (options.description !== undefined) fields.description = options.description;
  if (options.kind !== undefined) fields.kind = options.kind;
  if (options.url !== undefined) fields.url = options.url;
  if (options.secret !== undefined) fields.secret_name = options.secret;
  if (options.format !== undefined) fields.payload_format = options.format;
  if (options.maxAttempts !== undefined) fields.max_attempts = Number(options.maxAttempts);
  if (options.timeoutMs !== undefined) fields.timeout_ms = Number(options.timeoutMs);
  if (options.denyPrivate) fields.allow_private_network = false;
  else if (options.allowPrivate) fields.allow_private_network = true;

  const config: Record<string, unknown> = {};
  if (options.tokenSecret !== undefined) {
    config.token = {
      secret: options.tokenSecret,
      ...(options.tokenHeader === undefined ? {} : { header: options.tokenHeader }),
      ...(options.tokenPrefix === undefined ? {} : { prefix: options.tokenPrefix }),
    };
  }
  const query = parseJsonOption(options.query, "query");
  if (query) config.query = query;
  const headers = parseJsonOption(options.headers, "headers");
  if (headers) config.headers = headers;
  const extraConfig = parseJsonOption(options.config, "config");
  if (extraConfig) Object.assign(config, extraConfig);
  if (options.payload !== undefined) {
    if (options.payload !== "event" && options.payload !== "template") {
      throw new Error("payload must be event or template");
    }
    if (options.payload === "template") {
      if (!options.payloadTemplate) throw new Error("provide --payload-template");
      config.payload = {
        mode: "template",
        template: parseJsonOption(options.payloadTemplate, "payload-template"),
      };
    } else {
      config.payload = { mode: "event" };
    }
  }
  if (Object.keys(config).length > 0) fields.config = config;
  return fields;
}

function triggerAddBody(options: TriggerCliOptions & { disabled?: boolean }): Record<string, unknown> {
  return {
    ...triggerFields({
      ...options,
      kind: options.kind ?? "http",
      format: options.format ?? "cloudevents",
      maxAttempts: options.maxAttempts ?? "8",
      timeoutMs: options.timeoutMs ?? "10000",
      payload: options.payload ?? "event",
    }),
    enabled: options.disabled !== true,
  };
}

function printBindings(response: { bindings: TriggerBinding[] }): void {
  print(
    response,
    response.bindings.map((binding) => ({
      trigger_id: binding.trigger_id,
      events: binding.events.join(","),
      enabled: binding.enabled ?? true,
    })),
  );
}

function collect(value: string, previous: string[]): string[] {
  return [...previous, value];
}

async function followJob(api: ApiClient, jobId: string): Promise<void> {
  let after = 0;
  let lastStatus = "";
  for (;;) {
    const { job } = await api.request<JobResponse>("GET", `/jobs/${jobId}`);
    if (job.status !== lastStatus) {
      console.log(`job ${job.id}: ${job.status}${job.error_message ? ` (${job.error_class}: ${job.error_message})` : ""}`);
      lastStatus = job.status;
    }
    const logs = await api.request<{ logs: Array<{ id: number; level: string; message: string; ts: string }> }>(
      "GET",
      `/jobs/${jobId}/logs?after=${after}&limit=500`,
    );
    for (const log of logs.logs) {
      after = log.id;
      console.log(`${new Date(log.ts).toISOString()} ${log.level.padEnd(5)} ${log.message}`);
    }
    if (["succeeded", "failed", "cancelled"].includes(job.status) && logs.logs.length === 0) {
      if (job.status !== "succeeded") process.exitCode = 1;
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 400));
  }
}

const source = program.command("source").description("manage source connectors");
source
  .command("add")
  .description("create a source")
  .requiredOption("--name <name>")
  .option("--connector <name>", "connector definition", "source-postgres")
  .option("--config <json|@file>", "connector config JSON")
  .option("--url <url>", "Database connection URL shortcut")
  .option("--schemas <list>", "Postgres schemas or MySQL databases")
  .action(async (options) => {
    const schemas =
      splitList(options.schemas) ?? (options.connector === "source-mysql" ? undefined : ["public"]);
    const config =
      parseJsonOption(options.config, "config") ??
      (options.url ? { url: options.url, ...(schemas ? { schemas } : {}) } : null);
    if (!config) throw new Error("provide --config or --url");
    const response = await client().request<{ source: Record<string, unknown> }>("POST", "/sources", {
      name: options.name,
      connector: options.connector,
      config,
    });
    print(response.source);
  });

source
  .command("list")
  .action(async () => {
    const response = await client().request<{ sources: Array<Record<string, unknown>> }>("GET", "/sources");
    print(response, response.sources.map((row) => ({ id: row.id, name: row.name, connector: row.connector })));
  });

source
  .command("discover <ref>")
  .action(async (ref) => {
    const response = await client().request<{ catalog: { streams: Array<Record<string, unknown>> } }>(
      "POST",
      `/sources/${encodeURIComponent(ref)}/discover`,
    );
    print(response.catalog, response.catalog.streams.map((stream) => ({
      namespace: stream.namespace,
      stream: stream.name,
      columns: Object.keys((stream.jsonSchema as { properties?: Record<string, unknown> }).properties ?? {}).length,
      primaryKey: (stream.primaryKey as string[][]).flat().join(","),
      cursors: (stream.cursorFields as string[]).join(","),
    })));
  });

source
  .command("rm <id>")
  .action(async (id) => {
    await client().request("DELETE", `/sources/${encodeURIComponent(id)}`);
    console.log("deleted");
  });

const destination = program.command("dest").description("manage destination connectors");
destination
  .command("add")
  .description("create a destination")
  .requiredOption("--name <name>")
  .option("--connector <name>", "connector definition", "destination-postgres")
  .option("--config <json|@file>", "connector config JSON")
  .option("--url <url>", "Postgres URL shortcut")
  .option("--schema <schema>", "destination schema", "public")
  .action(async (options) => {
    const config =
      parseJsonOption(options.config, "config") ?? (options.url ? { url: options.url, schema: options.schema } : null);
    if (!config) throw new Error("provide --config or --url");
    const response = await client().request<{ destination: Record<string, unknown> }>("POST", "/destinations", {
      name: options.name,
      connector: options.connector,
      config,
    });
    print(response.destination);
  });

destination
  .command("list")
  .action(async () => {
    const response = await client().request<{ destinations: Array<Record<string, unknown>> }>("GET", "/destinations");
    print(
      response,
      response.destinations.map((row) => ({ id: row.id, name: row.name, connector: row.connector })),
    );
  });

const secret = program.command("secret").description("manage encrypted secrets");
secret
  .command("set <key>")
  .option("--value <value>", "secret value (omit to read stdin)")
  .option("--name <label>", "readable label (defaults to the key)")
  .option("--description <text>", "optional description")
  .action(async (key, options) => {
    const value = options.value ?? readFileSync(0, "utf8").trim();
    if (!value) throw new Error("secret value is empty");
    await client().request("POST", "/secrets", {
      key,
      ...(options.name ? { name: options.name } : {}),
      value,
      ...(options.description ? { description: options.description } : {}),
    });
    console.log(`stored ${key}`);
  });
secret.command("list").action(async () => {
  const response = await client().request<{
    secrets: Array<{ key: string; name: string; kind: string; description: string }>;
  }>("GET", "/secrets");
  console.log(
    response.secrets.map((secret) => `${secret.key}\t${secret.name}\t${secret.kind}\t${secret.description}`).join("\n") ||
      "(none)",
  );
});
secret.command("rm <key>").action(async (key) => {
  await client().request("DELETE", `/secrets/${encodeURIComponent(key)}`);
  console.log("deleted");
});

const token = program.command("token").description("manage API tokens");
token
  .command("create")
  .requiredOption("--name <name>")
  .option("--role <role>", "admin | editor | viewer", "viewer")
  .action(async (options) => {
    const response = await client().request<{ token: string; token_info: Record<string, unknown> }>("POST", "/tokens", {
      name: options.name,
      role: options.role,
    });
    console.log(`token (shown once): ${response.token}`);
    print(response.token_info);
  });
token.command("list").action(async () => {
  const response = await client().request<{ tokens: Array<Record<string, unknown>> }>("GET", "/tokens");
  print(response, response.tokens);
});
token.command("rm <id>").action(async (id) => {
  await client().request("DELETE", `/tokens/${encodeURIComponent(id)}`);
  console.log("deleted");
});

const alert = program.command("alert").description("manage alert webhooks");
alert
  .command("add")
  .requiredOption("--name <name>")
  .requiredOption("--url <url>")
  .option("--events <list>", "comma list: job_failed,schema_change,connection_paused,sync_succeeded,*", "job_failed,schema_change")
  .action(async (options) => {
    const response = await client().request<{ channel: Record<string, unknown> }>("POST", "/alerts", {
      name: options.name,
      url: options.url,
      events: splitList(options.events),
    });
    print(response.channel);
  });
alert.command("list").action(async () => {
  const response = await client().request<{ channels: Array<Record<string, unknown>> }>("GET", "/alerts");
  print(response, response.channels);
});
alert.command("rm <id>").action(async (id) => {
  await client().request("DELETE", `/alerts/${encodeURIComponent(id)}`);
  console.log("deleted");
});

const trigger = program.command("trigger").description("manage reusable event triggers");
trigger
  .command("add")
  .requiredOption("--name <name>")
  .requiredOption("--url <url>")
  .option("--description <text>")
  .option("--kind <kind>", "http | chat | incident | object_storage", "http")
  .option("--secret <name>", "HMAC signing secret name")
  .option("--format <format>", "cloudevents | legacy_alert", "cloudevents")
  .option("--token-secret <name>", "optional auth secret name")
  .option("--token-header <header>", "auth header (default Authorization)")
  .option("--token-prefix <text>", "auth value prefix (default 'Bearer ')")
  .option("--query <json|@file>", "static query parameters")
  .option("--headers <json|@file>", "static request headers")
  .option("--config <json|@file>", "provider-specific config, including object storage")
  .option("--payload <mode>", "event | template", "event")
  .option("--payload-template <json|@file>", "JSON payload template")
  .option("--max-attempts <n>", "1-10", "8")
  .option("--timeout-ms <n>", "1000-30000", "10000")
  .option("--allow-private", "allow private network targets")
  .option("--disabled", "create the trigger disabled")
  .action(async (options: TriggerCliOptions & { disabled?: boolean }) => {
    const response = await client().request<{ trigger: Record<string, unknown> }>(
      "POST",
      "/triggers",
      triggerAddBody(options),
    );
    print(response.trigger);
  });

trigger.command("list").action(async () => {
  const response = await client().request<{ triggers: Array<Record<string, unknown>> }>("GET", "/triggers");
  print(
    response,
    response.triggers.map((row) => ({
      id: row.id,
      name: row.name,
      kind: row.kind,
      enabled: row.enabled,
      used_by: row.used_by,
      pending: row.pending_deliveries,
      dead: row.dead_deliveries,
      last_delivery: row.last_delivery_at,
    })),
  );
});

trigger
  .command("show <id>")
  .action(async (id) => {
    print(await client().request("GET", `/triggers/${encodeURIComponent(id)}`));
  });

trigger
  .command("edit <id>")
  .option("--name <name>")
  .option("--description <text>")
  .option("--kind <kind>", "http | chat | incident | object_storage")
  .option("--url <url>")
  .option("--secret <name>")
  .option("--format <format>", "cloudevents | legacy_alert")
  .option("--token-secret <name>")
  .option("--token-header <header>")
  .option("--token-prefix <text>")
  .option("--query <json|@file>")
  .option("--headers <json|@file>")
  .option("--config <json|@file>")
  .option("--payload <mode>", "event | template")
  .option("--payload-template <json|@file>")
  .option("--max-attempts <n>")
  .option("--timeout-ms <n>")
  .option("--allow-private")
  .option("--deny-private")
  .action(async (id, options: TriggerCliOptions) => {
    const response = await client().request<{ trigger: Record<string, unknown> }>(
      "PATCH",
      `/triggers/${encodeURIComponent(id)}`,
      triggerFields(options),
    );
    print(response.trigger);
  });

trigger
  .command("enable <id>")
  .action(async (id) => {
    const response = await client().request<{ trigger: Record<string, unknown> }>(
      "PATCH",
      `/triggers/${encodeURIComponent(id)}`,
      { enabled: true },
    );
    print(response.trigger);
  });

trigger
  .command("disable <id>")
  .action(async (id) => {
    const response = await client().request<{ trigger: Record<string, unknown> }>(
      "PATCH",
      `/triggers/${encodeURIComponent(id)}`,
      { enabled: false },
    );
    print(response.trigger);
  });

trigger
  .command("test <id>")
  .action(async (id) => {
    print(await client().request("POST", `/triggers/${encodeURIComponent(id)}/test`));
  });

trigger
  .command("connections <id>")
  .action(async (id) => {
    const response = await client().request<{ connections: Array<Record<string, unknown>> }>(
      "GET",
      `/triggers/${encodeURIComponent(id)}/connections`,
    );
    print(response, response.connections);
  });

trigger
  .command("deliveries <id>")
  .option("--status <status>", "pending | delivering | delivered | failed | dead")
  .option("--event-type <type>")
  .option("--limit <n>", "1-200", "50")
  .action(async (id, options) => {
    const params = new URLSearchParams();
    if (options.status) params.set("status", options.status);
    if (options.eventType) params.set("event_type", options.eventType);
    params.set("limit", options.limit);
    const response = await client().request<{ deliveries: Array<Record<string, unknown>> }>(
      "GET",
      `/triggers/${encodeURIComponent(id)}/deliveries?${params.toString()}`,
    );
    print(
      response,
      response.deliveries.map((row) => ({
        id: row.id,
        status: row.status,
        attempts: row.attempts,
        status_code: row.last_status_code,
        error: row.last_error,
        created: row.created_at,
      })),
    );
  });

trigger
  .command("replay <id> <delivery-id>")
  .action(async (id, deliveryId) => {
    print(
      await client().request(
        "POST",
        `/triggers/${encodeURIComponent(id)}/deliveries/${encodeURIComponent(deliveryId)}/replay`,
      ),
    );
  });

trigger
  .command("rm <id>")
  .action(async (id) => {
    await client().request("DELETE", `/triggers/${encodeURIComponent(id)}`);
    console.log("deleted");
  });

const event = program.command("event").description("inspect event types");
event
  .command("types")
  .action(async () => {
    const response = await client().request<{ events: Array<Record<string, unknown>> }>("GET", "/event-types");
    print(response, response.events);
  });

const connection = program.command("connection").description("manage connections");
connection
  .command("create")
  .requiredOption("--name <name>")
  .requiredOption("--source <ref>")
  .requiredOption("--destination <ref>")
  .option("--stream <ns.name>", "stream to sync (repeatable)", collect, [])
  .option("--read <mode>", "full_refresh | incremental | cdc", "full_refresh")
  .option("--write <mode>", "append | overwrite | append_deduped | overwrite_deduped", "append")
  .option("--cursor <field>", "incremental cursor field")
  .option("--pk <fields>", "comma-separated primary key fields")
  .option("--fields <fields>", "comma-separated selected fields")
  .option("--hashed-fields <fields>", "comma-separated fields to HMAC-hash")
  .option("--delete-mode <mode>", "soft | hard | ignore", "soft")
  .action(async (options) => {
    if (options.stream.length === 0) throw new Error("provide at least one --stream");
    const streams = options.stream.map((spec: string) => {
      const [namespace, stream] = spec.includes(".") ? spec.split(".", 2) : [undefined, spec];
      return {
        ...(namespace ? { namespace } : {}),
        stream,
        read: options.read,
        write: options.write,
        ...(options.cursor ? { cursor: options.cursor } : {}),
        ...(options.pk ? { primaryKeys: splitList(options.pk) } : {}),
        ...(options.fields ? { selectedFields: splitList(options.fields) } : {}),
        ...(options.hashedFields ? { hashedFields: splitList(options.hashedFields) } : {}),
        deleteMode: options.deleteMode,
      };
    });
    const response = await client().request<{ connection: Record<string, unknown> }>("POST", "/connections", {
      name: options.name,
      source: options.source,
      destination: options.destination,
      streams,
    });
    print(response.connection);
  });

connection
  .command("list")
  .action(async () => {
    const response = await client().request<{ connections: Array<Record<string, unknown>> }>("GET", "/connections");
    print(
      response,
      response.connections.map((row) => ({
        id: row.id,
        name: row.name,
        source: row.source_name,
        destination: row.destination_name,
        streams: row.stream_count,
        status: row.status,
      })),
    );
  });

connection
  .command("show <ref>")
  .action(async (ref) => {
    const response = await client().request<{ connection: Record<string, unknown>; streams: Array<Record<string, unknown>> }>(
      "GET",
      `/connections/${encodeURIComponent(ref)}`,
    );
    if (program.opts<GlobalOptions>().json) {
      print(response);
      return;
    }
    print(response.connection);
    console.table(
      response.streams.map((stream) => ({
        namespace: stream.namespace,
        stream: stream.stream,
        read: stream.read_mode,
        write: stream.write_mode,
        cursor: stream.cursor_field,
        pk: (stream.primary_keys as string[]).join(","),
        hashed: ((stream.hashed_fields as string[] | undefined) ?? []).join(","),
        delete: stream.delete_mode,
      })),
    );
  });

connection
  .command("check <ref>")
  .action(async (ref) => {
    const response = await client().request("POST", `/connections/${encodeURIComponent(ref)}/check`);
    print(response);
  });

connection
  .command("discover <ref>")
  .action(async (ref) => {
    const response = await client().request("POST", `/connections/${encodeURIComponent(ref)}/discover`);
    print(response);
  });

connection
  .command("sync <ref>")
  .option("--follow", "stream logs until the job finishes")
  .action(async (ref, options) => {
    const response = await client().request<JobResponse>("POST", `/connections/${encodeURIComponent(ref)}/sync`);
    console.log(`job ${response.job.id} ${response.job.status}`);
    if (options.follow) await followJob(client(), response.job.id);
  });

connection
  .command("refresh <ref>")
  .requiredOption("--stream <ns.name>", "stream to clear and re-snapshot")
  .action(async (ref, options) => {
    const [namespace, stream] = options.stream.includes(".")
      ? options.stream.split(".", 2)
      : ["public", options.stream];
    const response = await client().request<JobResponse>(
      "POST",
      `/connections/${encodeURIComponent(ref)}/streams/${encodeURIComponent(namespace)}/${encodeURIComponent(stream)}/refresh`,
    );
    console.log(`job ${response.job.id} ${response.job.status}`);
  });

connection
  .command("rm <ref>")
  .action(async (ref) => {
    await client().request("DELETE", `/connections/${encodeURIComponent(ref)}`);
    console.log("deleted");
  });

const connectionTriggers = connection
  .command("triggers")
  .description("manage connection event trigger bindings");

connectionTriggers
  .command("list <connection>")
  .action(async (connectionRef) => {
    const response = await client().request<{
      bindings: TriggerBinding[];
      triggers: Array<Record<string, unknown>>;
    }>("GET", `/connections/${encodeURIComponent(connectionRef)}/triggers`);
    printBindings(response);
  });

connectionTriggers
  .command("set <connection>")
  .requiredOption("--bindings <json|@file>", "JSON array of {trigger_id, events, enabled}")
  .action(async (connectionRef, options) => {
    const bindings = parseJsonArrayOption(options.bindings, "bindings");
    const response = await client().request<{ bindings: TriggerBinding[] }>(
      "PUT",
      `/connections/${encodeURIComponent(connectionRef)}/triggers`,
      { bindings },
    );
    printBindings(response);
  });

connectionTriggers
  .command("add <connection>")
  .requiredOption("--trigger <id>")
  .option("--events <list>", "comma list of event types", "sync.failed")
  .action(async (connectionRef, options) => {
    const current = await client().request<{ bindings: TriggerBinding[] }>(
      "GET",
      `/connections/${encodeURIComponent(connectionRef)}/triggers`,
    );
    const events = splitList(options.events) ?? ["sync.failed"];
    const existing = current.bindings.find((binding) => binding.trigger_id === options.trigger);
    if (existing) {
      existing.events = [...new Set([...existing.events, ...events])];
    } else {
      current.bindings.push({ trigger_id: options.trigger, events, enabled: true });
    }
    const response = await client().request<{ bindings: TriggerBinding[] }>(
      "PUT",
      `/connections/${encodeURIComponent(connectionRef)}/triggers`,
      { bindings: current.bindings },
    );
    printBindings(response);
  });

connectionTriggers
  .command("rm <connection>")
  .requiredOption("--trigger <id>")
  .action(async (connectionRef, options) => {
    const current = await client().request<{ bindings: TriggerBinding[] }>(
      "GET",
      `/connections/${encodeURIComponent(connectionRef)}/triggers`,
    );
    const bindings = current.bindings.filter((binding) => binding.trigger_id !== options.trigger);
    const response = await client().request<{ bindings: TriggerBinding[] }>(
      "PUT",
      `/connections/${encodeURIComponent(connectionRef)}/triggers`,
      { bindings },
    );
    printBindings(response);
  });

const job = program.command("job").description("inspect jobs");
job
  .command("list")
  .option("--connection <id>")
  .action(async (options) => {
    const query = options.connection ? `?connection_id=${encodeURIComponent(options.connection)}` : "";
    const response = await client().request<{ jobs: Array<Record<string, unknown>> }>("GET", `/jobs${query}`);
    print(
      response,
      response.jobs.map((row) => ({
        id: row.id,
        connection: row.connection_name,
        status: row.status,
        attempts: row.attempts,
        created: row.created_at,
        error: row.error_message,
      })),
    );
  });

job
  .command("show <id>")
  .action(async (id) => {
    print(await client().request("GET", `/jobs/${id}`));
  });

job
  .command("logs <id>")
  .option("--follow", "keep streaming")
  .action(async (id, options) => {
    if (options.follow) {
      await followJob(client(), id);
      return;
    }
    const response = await client().request<{ logs: Array<Record<string, unknown>> }>("GET", `/jobs/${id}/logs?limit=2000`);
    for (const log of response.logs) {
      console.log(`${log.ts} ${log.level} ${log.message}`);
    }
  });

job
  .command("cancel <id>")
  .action(async (id) => {
    print(await client().request("POST", `/jobs/${id}/cancel`));
  });

const connector = program.command("connector").description("connector catalog and custom connectors");
connector
  .command("list")
  .action(async () => {
    const response = await client().request<{ connectors: Array<Record<string, unknown>> }>("GET", "/connectors");
    print(
      response,
      response.connectors.map((item) => ({
        name: item.name,
        type: item.actorType,
        version: item.version,
        support: item.supportLevel ?? "certified",
        description: item.description ?? "",
      })),
    );
  });
connector
  .command("get <name>")
  .action(async (name) => {
    print(await client().request("GET", `/connectors/${encodeURIComponent(name)}`));
  });
connector
  .command("create")
  .requiredOption("--file <path>", "manifest YAML or JSON")
  .option("--force", "allow same-version or breaking changes")
  .action(async (options) => {
    const text = await Bun.file(options.file).text();
    const manifest = /\.json$/i.test(options.file) ? JSON.parse(text) : Bun.YAML.parse(text);
    const response = await client().request("POST", "/connectors", {
      manifest,
      force: Boolean(options.force),
    });
    print(response);
  });
connector
  .command("rm <name>")
  .action(async (name) => {
    await client().request("DELETE", `/connectors/${encodeURIComponent(name)}`);
    console.log("deleted");
  });
connector
  .command("test <name>")
  .requiredOption("--config <json|@file>", "connector config JSON")
  .action(async (name, options) => {
    const config = parseJsonOption(options.config, "config");
    if (!config) throw new Error("config is required");
    const response = await client().request<{
      ok: boolean;
      checks: Array<{ name: string; ok: boolean; detail: string }>;
    }>("POST", `/connectors/${encodeURIComponent(name)}/test`, { config });
    print(
      response,
      response.checks.map((check) => ({ check: check.name, ok: check.ok ? "yes" : "no", detail: check.detail })),
    );
    if (!response.ok) process.exitCode = 1;
  });

const admin = program.command("admin").description("backup and restore workspace configuration");
admin
  .command("export")
  .requiredOption("--out <file>", "write backup JSON to this file")
  .action(async (options) => {
    const { dbFromEnv } = await import("../db/client.ts");
    const { migrate } = await import("../db/migrate.ts");
    const { ensureDefaultWorkspace } = await import("../db/repo.ts");
    const { exportWorkspace } = await import("../runtime/backup.ts");
    const { blobStoreFromEnv } = await import("../runtime/blob-store.ts");
    if (!process.env.DATABASE_URL && !process.env.GASBYTE_DATABASE_URL) {
      throw new Error("DATABASE_URL is required for admin export");
    }
    const db = dbFromEnv();
    try {
      await migrate(db);
      const workspace = await ensureDefaultWorkspace(db);
      const bundle = await exportWorkspace(db, workspace, blobStoreFromEnv());
      writeFileSync(options.out, JSON.stringify(bundle, null, 2), { mode: 0o600 });
      chmodSync(options.out, 0o600);
      const total = Object.values(bundle.tables).reduce((sum, table) => sum + table.length, 0);
      console.log(`exported ${total} rows to ${options.out}`);
    } finally {
      await db.close();
    }
  });
admin
  .command("import <file>")
  .action(async (file) => {
    const { dbFromEnv } = await import("../db/client.ts");
    const { migrate } = await import("../db/migrate.ts");
    const { ensureDefaultWorkspace } = await import("../db/repo.ts");
    const { importWorkspace } = await import("../runtime/backup.ts");
    const { blobStoreFromEnv } = await import("../runtime/blob-store.ts");
    if (!process.env.DATABASE_URL && !process.env.GASBYTE_DATABASE_URL) {
      throw new Error("DATABASE_URL is required for admin import");
    }
    const db = dbFromEnv();
    try {
      await migrate(db);
      const workspace = await ensureDefaultWorkspace(db);
      const bundle = JSON.parse(await Bun.file(file).text());
      const counts = await importWorkspace(db, workspace.id, bundle, blobStoreFromEnv());
      console.log(JSON.stringify(counts, null, 2));
      console.log("restore complete; restart API/worker to drop cached connections");
    } finally {
      await db.close();
    }
  });

try {
  await program.parseAsync(process.argv);
} catch (error) {
  console.error(error instanceof Error ? error.message : String(error));
  process.exit(1);
}
