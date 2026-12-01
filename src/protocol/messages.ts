import { z } from "zod";

export const PROTOCOL_VERSION = "0.1";

const jsonObject = z.record(z.string(), z.unknown());

const envelope = {
  protocol_version: z.string().default(PROTOCOL_VERSION),
};

export const SpecMessage = z.object({
  type: z.literal("SPEC"),
  ...envelope,
  spec: z.object({
    name: z.string(),
    actor_type: z.enum(["source", "destination"]),
    version: z.string(),
    documentation_url: z.string().optional(),
    connection_specification: jsonObject,
    capabilities: jsonObject,
  }),
});

export const ConnectionStatusMessage = z.object({
  type: z.literal("CONNECTION_STATUS"),
  ...envelope,
  status: z.enum(["SUCCEEDED", "FAILED"]),
  message: z.string(),
});

export const CatalogMessage = z.object({
  type: z.literal("CATALOG"),
  ...envelope,
  catalog: z.object({
    streams: z.array(
      z.object({
        name: z.string(),
        namespace: z.string(),
        json_schema: jsonObject,
        supported_sync_modes: z.array(z.enum(["full_refresh", "incremental"])),
        source_defined_primary_key: z.array(z.array(z.string())).optional(),
        default_cursor_field: z.array(z.string()).optional(),
        is_resumable: z.boolean().optional(),
      }),
    ),
  }),
});

export const RecordMessage = z.object({
  type: z.literal("RECORD"),
  ...envelope,
  stream: z.string(),
  namespace: z.string(),
  data: jsonObject,
  emitted_at: z.string(),
  meta: jsonObject.optional(),
});

export const StateMessage = z.object({
  type: z.literal("STATE"),
  ...envelope,
  stream: z.string(),
  namespace: z.string(),
  partition_id: z.string().optional(),
  seq: z.number().int().nonnegative().optional(),
  version: z.number().int().positive(),
  data: z.unknown(),
});

export const StateCommittedMessage = z.object({
  type: z.literal("STATE_COMMITTED"),
  ...envelope,
  stream: z.string(),
  namespace: z.string(),
  partition_id: z.string().optional(),
  seq: z.number().int().nonnegative().optional(),
});

export const LogMessage = z.object({
  type: z.literal("LOG"),
  ...envelope,
  level: z.enum(["DEBUG", "INFO", "WARN", "ERROR"]),
  message: z.string(),
});

export const TraceMessage = z.object({
  type: z.literal("TRACE"),
  ...envelope,
  failure_type: z.enum(["transient_error", "config_error", "schema_error", "destination_error", "platform_error"]),
  error: z.object({
    message: z.string(),
    stack_trace: z.string().optional(),
  }),
});

export const ConnectorMessage = z.discriminatedUnion("type", [
  SpecMessage,
  ConnectionStatusMessage,
  CatalogMessage,
  RecordMessage,
  StateMessage,
  StateCommittedMessage,
  LogMessage,
  TraceMessage,
]);

export type SpecMessage = z.infer<typeof SpecMessage>;
export type CatalogMessage = z.infer<typeof CatalogMessage>;
export type RecordMessage = z.infer<typeof RecordMessage>;
export type StateMessage = z.infer<typeof StateMessage>;
export type LogMessage = z.infer<typeof LogMessage>;
export type TraceMessage = z.infer<typeof TraceMessage>;
export type ConnectorMessage = z.infer<typeof ConnectorMessage>;

export function encodeMessage(message: ConnectorMessage): string {
  return `${JSON.stringify(message)}\n`;
}

export function decodeMessage(line: string): ConnectorMessage {
  const trimmed = line.trim();
  if (!trimmed) throw new Error("empty protocol line");
  return ConnectorMessage.parse(JSON.parse(trimmed));
}

export function decodeMessages(text: string): ConnectorMessage[] {
  return text
    .split("\n")
    .filter((line) => line.trim().length > 0)
    .map((line) => decodeMessage(line));
}
