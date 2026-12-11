import { describe, expect, it } from "bun:test";
import {
  buildCloudEvent,
  eventMatchesFilters,
  eventPatternMatches,
  legacyEventName,
  parseEventFilters,
  validateEventPatterns,
} from "../../src/core/events.ts";
import {
  buildDeliveryBody,
  objectStorageKey,
  parseObjectStorageTarget,
} from "../../src/runtime/event-delivery.ts";
import type { DeliveryContext } from "../../src/db/event-repo.ts";

function context(overrides: Partial<DeliveryContext> = {}): DeliveryContext {
  return {
    id: "delivery-1",
    workspace_id: "workspace-1",
    trigger_id: "trigger-1",
    event_id: "event-1",
    status: "delivering",
    attempts: 1,
    next_attempt_at: new Date(),
    locked_until: null,
    last_status_code: null,
    last_error: null,
    duration_ms: null,
    created_at: new Date(),
    finished_at: null,
    trigger_name: "ops",
    trigger_kind: "http",
    trigger_url: "https://example.test/hook",
    trigger_config: {},
    trigger_secret_name: null,
    trigger_payload_format: "cloudevents",
    trigger_timeout_ms: 10_000,
    trigger_max_attempts: 8,
    trigger_allow_private_network: false,
    binding_payload: null,
    event_type: "sync.failed",
    event_data: { connection: { id: "connection-1" }, error: { class: "source", message: "boom" } },
    event_occurred_at: new Date("2026-01-01T00:00:00.000Z"),
    event_connection_id: "connection-1",
    event_connection_name: "Orders",
    event_job_id: "job-1",
    event_workspace_id: "workspace-1",
    ...overrides,
  };
}

describe("event matching", () => {
  it("matches exact, hierarchical, wildcard, and legacy patterns", () => {
    expect(eventPatternMatches("sync.failed", "sync.failed")).toBe(true);
    expect(eventPatternMatches("sync.*", "sync.failed")).toBe(true);
    expect(eventPatternMatches("sync.*", "quality.failed")).toBe(false);
    expect(eventPatternMatches("*", "quality.failed")).toBe(true);
    expect(eventPatternMatches("job_failed", "sync.failed")).toBe(true);
    expect(eventPatternMatches("schema_change", "schema.change_applied")).toBe(true);
  });

  it("rejects unknown patterns", () => {
    expect(() => validateEventPatterns(["sync.unknown"])).toThrow(/unknown event pattern/);
    expect(() => validateEventPatterns([])).toThrow(/at least one event/);
    expect(() => validateEventPatterns(["sync.*", "job_failed", "*"])).not.toThrow();
  });

  it("maps canonical names to legacy names", () => {
    expect(legacyEventName("sync.failed")).toBe("job_failed");
    expect(legacyEventName("sync.succeeded")).toBe("sync_succeeded");
    expect(legacyEventName("sync.started")).toBeUndefined();
  });
});

describe("event filters", () => {
  it("rejects malformed filters", () => {
    expect(() => parseEventFilters({ streams: "orders" })).toThrow(/array of strings/);
    expect(() => parseEventFilters({ payload: { "error.class": ["source"] } })).toThrow(/string, number/);
    expect(() => parseEventFilters({ typo: [] })).toThrow(/unknown filter/);
  });

  it("matches stream, error class, and payload filters", () => {
    const filters = parseEventFilters({
      streams: ["orders", "src.customers"],
      error_classes: ["source"],
      payload: { "error.retryable": true },
    });
    expect(
      eventMatchesFilters(filters, {
        streams: [{ namespace: "src", stream: "orders" }],
        error: { class: "source", retryable: true, message: "boom" },
      }),
    ).toBe(true);
    expect(
      eventMatchesFilters(filters, {
        streams: [{ namespace: "src", stream: "orders" }],
        error: { class: "destination", retryable: true },
      }),
    ).toBe(false);
    expect(
      eventMatchesFilters(filters, {
        streams: [{ namespace: "src", stream: "invoices" }],
        error: { class: "source", retryable: true },
      }),
    ).toBe(false);
    expect(
      eventMatchesFilters(filters, {
        streams: [{ namespace: "src", stream: "customers" }],
        error: { class: "source", retryable: false },
      }),
    ).toBe(false);
  });
});

describe("event payloads", () => {
  it("builds a CloudEvents envelope", () => {
    const event = buildCloudEvent({
      id: "event-1",
      type: "sync.failed",
      workspaceId: "workspace-1",
      connectionId: "connection-1",
      occurredAt: new Date("2026-01-01T00:00:00.000Z"),
      data: { connection: { id: "connection-1" } },
    });
    expect(event.specversion).toBe("1.0");
    expect(event.type).toBe("sync.failed");
    expect(event.source).toBe("urn:gasbyte:workspace:workspace-1");
    expect(event.subject).toBe("connection/connection-1");
    expect(event.time).toBe("2026-01-01T00:00:00.000Z");
  });

  it("builds a legacy alert body by default for legacy triggers", () => {
    const body = JSON.parse(
      buildDeliveryBody(context({ trigger_payload_format: "legacy_alert" })),
    ) as Record<string, unknown>;
    expect(body.event).toBe("job_failed");
    expect(body.workspace_id).toBe("workspace-1");
    expect((body.error as { message: string }).message).toBe("boom");
  });

  it("renders a JSON payload template with the event context", () => {
    const body = JSON.parse(
      buildDeliveryBody(
        context({
          trigger_config: {
            severity_map: { "sync.failed": "error" },
            payload: {
              mode: "template",
              template: { text: "{{connection.id}} {{event.type}} {{event.severity}}" },
            },
          },
        }),
      ),
    ) as { text: string };
    expect(body.text).toBe("connection-1 sync.failed error");
  });

  it("renders the human-readable job duration in a template", () => {
    const body = JSON.parse(
      buildDeliveryBody(
        context({
          event_data: {
            connection: { id: "connection-1" },
            job: { id: "job-1", duration_ms: 65_000, duration: "1m 5s" },
          },
          trigger_config: {
            payload: {
              mode: "template",
              template: { text: "{{job.duration}} ({{job.duration_ms}} ms)" },
            },
          },
        }),
      ),
    ) as { text: string };
    expect(body.text).toBe("1m 5s (65000 ms)");
  });

  it("prefers a binding message for the matching event and exposes connection name and vars", () => {
    const body = JSON.parse(
      buildDeliveryBody(
        context({
          trigger_config: {
            payload: { mode: "template", template: { text: "trigger default" } },
          },
          binding_payload: {
            vars: { env: "prod", team: "data-ops" },
            templates: {
              "sync.failed": "{{connection.name}} failed: {{error.message}} ({{vars.env}}/{{vars.team}})",
              default: "fallback",
            },
          },
        }),
      ),
    ) as { text: string };
    expect(body.text).toBe("Orders failed: boom (prod/data-ops)");
  });

  it("falls back to the binding default message and pattern templates", () => {
    const fallback = JSON.parse(
      buildDeliveryBody(
        context({
          binding_payload: {
            templates: { default: "{{connection.name}} {{event.type}}" },
          },
        }),
      ),
    ) as { text: string };
    expect(fallback.text).toBe("Orders sync.failed");

    const pattern = JSON.parse(
      buildDeliveryBody(
        context({
          binding_payload: {
            templates: { "sync.*": { text: "{{event.type}} via pattern" } },
          },
        }),
      ),
    ) as { text: string };
    expect(pattern.text).toBe("sync.failed via pattern");
  });

  it("uses the configured message key for binding message strings", () => {
    const body = JSON.parse(
      buildDeliveryBody(
        context({
          binding_payload: {
            message_key: "message",
            templates: { "sync.failed": "{{connection.name}} failed: {{error.message}}" },
          },
        }),
      ),
    ) as { message?: string; text?: string };
    expect(body.message).toBe("Orders failed: boom");
    expect(body.text).toBeUndefined();
  });

  it("renders the trigger template with binding vars when no binding template matches", () => {
    const body = JSON.parse(
      buildDeliveryBody(
        context({
          trigger_config: {
            payload: { mode: "template", template: { text: "{{vars.env}} {{connection.name}}" } },
          },
          binding_payload: { vars: { env: "prod" } },
        }),
      ),
    ) as { text: string };
    expect(body.text).toBe("prod Orders");
  });

  it("uses a default chat message", () => {
    const body = JSON.parse(
      buildDeliveryBody(
        context({
          trigger_kind: "chat",
          event_data: {
            connection: { id: "connection-1", name: "Orders" },
            error: { message: "connection reset" },
          },
        }),
      ),
    ) as { text: string };
    expect(body.text).toBe("Orders sync.failed: connection reset");
  });

  it("uses default incident trigger and resolve actions", () => {
    const failed = JSON.parse(
      buildDeliveryBody(context({ trigger_kind: "incident" })),
    ) as {
      event_action: string;
      dedup_key: string;
      payload: { severity: string; custom_details: { job?: string } };
    };
    expect(failed.event_action).toBe("trigger");
    expect(failed.dedup_key).toBe("connection-1/sync");
    expect(failed.payload.severity).toBe("error");
    expect(failed.payload.custom_details.job).toBe("job-1");

    const succeeded = JSON.parse(
      buildDeliveryBody(context({ trigger_kind: "incident", event_type: "sync.succeeded" })),
    ) as { event_action: string; payload: { severity: string } };
    expect(succeeded.event_action).toBe("resolve");
    expect(succeeded.payload.severity).toBe("info");
  });
});

describe("object storage event archive", () => {
  it("parses s3 and gcs targets and combines prefixes", () => {
    expect(parseObjectStorageTarget("s3://bucket/exports", { prefix: "daily" })).toEqual({
      provider: "s3",
      bucket: "bucket",
      prefix: "exports/daily",
    });
    expect(parseObjectStorageTarget("gcs://archive/events", {})).toEqual({
      provider: "gcs",
      bucket: "archive",
      prefix: "events",
    });
    expect(() => parseObjectStorageTarget("https://example.test", {})).toThrow(/s3:\/\/ or gcs:\/\//);
  });

  it("builds a date-partitioned, idempotent object key", () => {
    expect(
      objectStorageKey({
        prefix: "exports",
        eventType: "sync.failed",
        occurredAt: new Date("2026-02-03T12:00:00.000Z"),
        triggerId: "trigger-1",
        eventId: "event-1",
        compression: "gzip",
      }),
    ).toBe("exports/sync.failed/2026/02/03/trigger-1/event-1.jsonl.gz");
  });
});
