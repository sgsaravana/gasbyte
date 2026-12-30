import { VERSION } from "../core/version.ts";

const errorSchema = {
  type: "object",
  properties: { error: { type: "string" }, class: { type: "string" } },
  required: ["error"],
};

const streamConfigSchema = {
  type: "object",
  properties: {
    namespace: { type: "string" },
    stream: { type: "string" },
    read: { type: "string", enum: ["full_refresh", "incremental", "cdc"] },
    write: { type: "string", enum: ["append", "overwrite", "append_deduped", "overwrite_deduped"] },
    cursor: { type: ["string", "null"] },
    primaryKeys: { type: ["array", "null"], items: { type: "string" } },
    selectedFields: { type: ["array", "null"], items: { type: "string" } },
    columnRenames: {
      type: "object",
      additionalProperties: { type: "string" },
      description: "Source column name to destination column name; omitted columns keep their name.",
    },
    hashedFields: { type: "array", items: { type: "string" } },
    deleteMode: { type: "string", enum: ["soft", "hard", "ignore"] },
  },
  required: ["stream"],
};

export const openApiDocument = {
  openapi: "3.1.0",
  info: {
    title: "Gasbyte API",
    version: VERSION,
    description:
      "Self-hosted ELT control plane. Authentication is configured with GASBYTE_AUTH_MODE: bearer tokens (token), a trusted ingress identity header (proxy), or disabled (none).",
  },
  servers: [{ url: "/api" }],
  components: {
    securitySchemes: { bearerAuth: { type: "http", scheme: "bearer" } },
    schemas: { Error: errorSchema, StreamConfig: streamConfigSchema },
  },
  security: [{ bearerAuth: [] }],
  paths: {
    "/health": { get: { summary: "Health check", responses: { "200": { description: "ok" } } } },
    "/auth/config": {
      get: {
        summary: "Public authentication configuration for clients",
        security: [],
        responses: { "200": { description: "auth mode and proxy header name" } },
      },
    },
    "/auth/me": {
      get: { summary: "Current actor, role, and auth mode", responses: { "200": { description: "identity" } } },
    },
    "/metrics": { get: { summary: "Prometheus metrics", responses: { "200": { description: "text exposition format" } } } },
    "/connectors": {
      get: { summary: "List connector definitions", responses: { "200": { description: "connector specs" } } },
    },
    "/connectors/{name}/options": {
      post: {
        summary: "List selectable values for a connector configuration field",
        requestBody: {
          required: true,
          content: {
            "application/json": {
              schema: {
                type: "object",
                properties: {
                  field: { type: "string" },
                  config: { type: "object" },
                },
                required: ["field", "config"],
              },
            },
          },
        },
        responses: { "200": { description: "selectable options" }, "400": { description: "invalid" } },
      },
    },
    "/connectors/{name}/check": {
      post: {
        summary: "Check connector connectivity without saving",
        requestBody: {
          required: true,
          content: {
            "application/json": {
              schema: {
                type: "object",
                properties: { config: { type: "object" } },
                required: ["config"],
              },
            },
          },
        },
        responses: { "200": { description: "check result" }, "400": { description: "invalid" } },
      },
    },
    "/sources": {
      get: { summary: "List sources", responses: { "200": { description: "sources" } } },
      post: {
        summary: "Create a source",
        requestBody: {
          required: true,
          content: {
            "application/json": {
              schema: {
                type: "object",
                properties: {
                  name: { type: "string" },
                  connector: { type: "string" },
                  config: { type: "object" },
                  check: { type: "boolean" },
                },
                required: ["name", "connector", "config"],
              },
            },
          },
        },
        responses: { "201": { description: "created" }, "400": { description: "invalid", content: { "application/json": { schema: errorSchema } } } },
      },
    },
    "/sources/{id}": {
      get: { summary: "Get a source", responses: { "200": { description: "source" } } },
      put: { summary: "Update a source", responses: { "200": { description: "updated" }, "404": { description: "not found" } } },
      delete: { summary: "Delete a source", responses: { "204": { description: "deleted" }, "404": { description: "not found" } } },
    },
    "/sources/{id}/discover": {
      post: { summary: "Discover a source catalog", responses: { "200": { description: "catalog" } } },
    },
    "/destinations": {
      get: { summary: "List destinations", responses: { "200": { description: "destinations" } } },
      post: { summary: "Create a destination", responses: { "201": { description: "created" } } },
    },
    "/destinations/{id}": {
      get: { summary: "Get a destination", responses: { "200": { description: "destination" } } },
      put: { summary: "Update a destination", responses: { "200": { description: "updated" }, "404": { description: "not found" } } },
      delete: { summary: "Delete a destination", responses: { "204": { description: "deleted" }, "404": { description: "not found" } } },
    },
    "/connections": {
      get: { summary: "List connections", responses: { "200": { description: "connections" } } },
      post: {
        summary: "Create a connection (runs destination check and source discovery)",
        requestBody: {
          required: true,
          content: {
            "application/json": {
              schema: {
                type: "object",
                properties: {
                  name: { type: "string" },
                  source: { type: "string" },
                  destination: { type: "string" },
                  streams: { type: "array", items: streamConfigSchema },
                },
                required: ["name", "source", "destination", "streams"],
              },
            },
          },
        },
        responses: { "201": { description: "created" }, "400": { description: "invalid" } },
      },
    },
    "/connections/{id}": {
      get: { summary: "Connection with source, destination and streams", responses: { "200": { description: "bundle" } } },
      patch: { summary: "Update name, status, schema policy or schedule", responses: { "200": { description: "updated" } } },
      delete: { summary: "Delete a connection", responses: { "204": { description: "deleted" } } },
    },
    "/connections/{id}/check": {
      post: { summary: "Check source and destination connectivity", responses: { "200": { description: "checks" } } },
    },
    "/connections/{id}/discover": {
      post: { summary: "Refresh catalog and return the schema diff", responses: { "200": { description: "catalog and diff" } } },
    },
    "/connections/{id}/streams": {
      post: {
        summary: "Add newly discovered streams to an existing connection",
        requestBody: {
          required: true,
          content: {
            "application/json": {
              schema: {
                type: "object",
                properties: { streams: { type: "array", items: { $ref: "#/components/schemas/StreamConfig" } } },
                required: ["streams"],
              },
            },
          },
        },
        responses: { "201": { description: "added streams" }, "400": { description: "invalid or already configured" } },
      },
    },
    "/connections/{id}/sync": {
      post: { summary: "Enqueue a manual sync, optionally limited to selected streams", responses: { "200": { description: "existing job" }, "202": { description: "queued" } } },
    },
    "/jobs": {
      get: {
        summary: "List jobs (paginated with limit and offset)",
        responses: { "200": { description: "jobs and total count" } },
      },
    },
    "/jobs/stats": {
      get: {
        summary: "Job counts and bucketed summary for a range (1h, 6h, 24h, 7d, 30d)",
        responses: { "200": { description: "totals and time buckets" } },
      },
    },
    "/jobs/{id}": { get: { summary: "Get a job", responses: { "200": { description: "job" } } } },
    "/jobs/{id}/logs": { get: { summary: "Job logs (after id)", responses: { "200": { description: "logs" } } } },
    "/jobs/{id}/events": { get: { summary: "Server-sent events stream of logs and terminal status", responses: { "200": { description: "event stream" } } } },
    "/jobs/{id}/cancel": { post: { summary: "Cancel a pending or running job", responses: { "200": { description: "result" } } } },
    "/secrets": {
      get: { summary: "List secret keys, labels, kinds, and last-updated timestamps", responses: { "200": { description: "secrets" } } },
      post: {
        summary: "Create or replace a secret using an immutable key and optional readable label",
        responses: { "201": { description: "created" } },
      },
    },
    "/secrets/{key}": {
      delete: { summary: "Delete a secret by key", responses: { "204": { description: "deleted" } } },
      patch: {
        summary: "Overwrite a secret value or edit its label; key and kind are fixed",
        responses: { "200": { description: "updated" }, "404": { description: "not found" } },
      },
    },
    "/tokens": {
      get: { summary: "List API tokens (admin)", responses: { "200": { description: "tokens" } } },
      post: { summary: "Create an API token (admin); plaintext returned once", responses: { "201": { description: "created" } } },
    },
    "/tokens/{id}": { delete: { summary: "Delete an API token (admin)", responses: { "204": { description: "deleted" } } } },
    "/alerts": {
      get: { summary: "List alert webhooks", responses: { "200": { description: "channels" } } },
      post: { summary: "Create an alert webhook", responses: { "201": { description: "created" } } },
    },
    "/alerts/{id}": { delete: { summary: "Delete an alert webhook (deprecated)", responses: { "204": { description: "deleted" } } } },
    "/event-types": {
      get: { summary: "List canonical event types and legacy aliases", responses: { "200": { description: "events" } } },
    },
    "/transformations": {
      get: { summary: "List pre-load payload transformations with usage counts (viewers get redacted headers)", responses: { "200": { description: "transformations" } } },
      post: { summary: "Create an external HTTP API or inline TypeScript payload transformation", responses: { "201": { description: "created" } } },
    },
    "/transformations/{id}": {
      get: { summary: "Get a payload transformation and the streams that bind it", responses: { "200": { description: "transformation and usage" } } },
      patch: { summary: "Update a payload transformation or toggle it when unused", responses: { "200": { description: "updated" } } },
      delete: { summary: "Delete an unused payload transformation", responses: { "204": { description: "deleted" }, "409": { description: "still bound" } } },
    },
    "/transformations/{id}/test": {
      post: { summary: "Send a sample row or batch synchronously to the API or inline script and return the transformed response", responses: { "200": { description: "test result" } } },
    },
    "/transformations/{id}/executions": {
      get: {
        summary: "List persisted sync execution history and redacted failure diagnostics for a payload transformation",
        responses: { "200": { description: "executions" } },
      },
    },
    "/connections/{id}/streams/{namespace}/{stream}/transformation/preview": {
      post: {
        summary: "Fetch a random source record, run the configured transformation once, and show the destination row without writing",
        responses: { "200": { description: "preview result" } },
      },
    },
    "/sources/{id}/streams/{namespace}/{stream}/transformation/preview": {
      post: {
        summary: "Preview a draft transformation using a random record from a source stream without writing to a destination",
        responses: { "200": { description: "preview result" } },
      },
    },
    "/triggers": {
      get: { summary: "List reusable event trigger definitions with usage and delivery counts", responses: { "200": { description: "triggers" } } },
      post: { summary: "Create an event trigger definition", responses: { "201": { description: "created" } } },
    },
    "/triggers/{id}": {
      get: { summary: "Get a trigger definition, usage, and delivery counts", responses: { "200": { description: "trigger" } } },
      patch: { summary: "Update a trigger definition or toggle it", responses: { "200": { description: "updated" } } },
      delete: { summary: "Delete a trigger and its bindings and delivery history", responses: { "204": { description: "deleted" } } },
    },
    "/triggers/{id}/connections": {
      get: { summary: "List connections and event groups using a trigger", responses: { "200": { description: "connections" } } },
    },
    "/triggers/{id}/deliveries": {
      get: { summary: "List a trigger's deliveries with status and event filters", responses: { "200": { description: "deliveries" } } },
    },
    "/triggers/{id}/deliveries/{deliveryId}/replay": {
      post: { summary: "Replay a failed or dead delivery", responses: { "200": { description: "replayed" }, "404": { description: "not found or not replayable" } } },
    },
    "/triggers/{id}/test": {
      post: { summary: "Send a synchronous test event to the trigger", responses: { "200": { description: "test result" } } },
    },
    "/connections/{id}/triggers": {
      get: { summary: "List a connection's trigger bindings and available triggers", responses: { "200": { description: "bindings and triggers" } } },
      put: { summary: "Replace a connection's trigger bindings", responses: { "200": { description: "bindings" } } },
    },
    "/connections/{id}/inbound-triggers": {
      get: { summary: "List inbound webhooks for a connection", responses: { "200": { description: "inbound triggers" } } },
      post: { summary: "Create an inbound webhook and return its token once", responses: { "201": { description: "created" } } },
    },
    "/inbound-triggers/{id}": {
      patch: { summary: "Update an inbound webhook", responses: { "200": { description: "updated" } } },
      delete: { summary: "Delete an inbound webhook", responses: { "204": { description: "deleted" } } },
    },
    "/inbound/{name}": {
      post: { summary: "Start a sync from an inbound webhook token", responses: { "202": { description: "job queued" }, "401": { description: "invalid token" }, "429": { description: "rate limited" } } },
    },
    "/audit": {
      get: {
        summary: "Filtered, paginated audit events (admin)",
        responses: { "200": { description: "events and pagination metadata" } },
      },
    },
    "/audit/filters": {
      get: {
        summary: "Distinct audit actors and actions for filter dropdowns (admin)",
        responses: { "200": { description: "actor and action values" } },
      },
    },
    "/connections/{id}/streams/{namespace}/{stream}": {
      patch: {
        summary: "Update stream mode, cursor, keys, selected columns, column renames, PII hashing or delete policy",
        responses: { "200": { description: "updated" } },
      },
      delete: { summary: "Remove a stream, its checkpoint, CDC status, and quality checks", responses: { "204": { description: "removed" } } },
    },
    "/connections/{id}/streams/{namespace}/{stream}/refresh": {
      post: { summary: "Clear a stream and re-enqueue a full snapshot", responses: { "200": { description: "queued" } } },
    },
    "/connections/{id}/schema/apply": {
      post: { summary: "Approve the pending schema diff", responses: { "200": { description: "applied" } } },
    },
    "/connections/{id}/quality": {
      get: { summary: "List data quality checks and their latest results", responses: { "200": { description: "checks" } } },
      post: { summary: "Create a data quality check", responses: { "201": { description: "created" } } },
    },
    "/connections/{id}/quality/run": {
      post: { summary: "Run all enabled quality checks for a connection", responses: { "200": { description: "results" } } },
    },
    "/quality/{id}": {
      patch: { summary: "Update a quality check", responses: { "200": { description: "updated" } } },
      delete: { summary: "Delete a quality check", responses: { "204": { description: "deleted" } } },
    },
    "/quality/results": {
      get: { summary: "Recent quality results", responses: { "200": { description: "results" } } },
    },
    "/connections/{id}/transforms": {
      get: { summary: "List SQL transform models and recent runs", responses: { "200": { description: "models and runs" } } },
      post: { summary: "Create a SQL transform model with optional schedule and post-sync trigger", responses: { "201": { description: "created" } } },
    },
    "/connections/{id}/transforms/run": {
      post: { summary: "Run all enabled transform models in dependency order", responses: { "200": { description: "run summary" } } },
    },
    "/transforms/{id}": {
      patch: { summary: "Update a transform model, schedule, or trigger mode", responses: { "200": { description: "updated" } } },
      delete: { summary: "Delete a transform model", responses: { "204": { description: "deleted" } } },
    },
    "/transforms/{id}/run": {
      post: { summary: "Run a transform model and its declared upstream dependencies now", responses: { "200": { description: "run summary" } } },
    },
    "/lineage": {
      get: { summary: "Derived source/stream/dataset/transform graph", responses: { "200": { description: "nodes and edges" } } },
    },
    "/usage": {
      get: { summary: "Records, bytes, runtime and optional cost per connection", responses: { "200": { description: "usage report" } } },
    },
    "/jobs/{id}/logs/download": { get: { summary: "Download job logs as text", responses: { "200": { description: "log file" } } } },
  },
} as const;
