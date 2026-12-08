import { describe, expect, it } from "bun:test";
import {
  isRetryableStatus,
  retryDelaySeconds,
  signWebhook,
} from "../../src/runtime/event-delivery.ts";

describe("webhook signatures", () => {
  it("matches a known HMAC-SHA256 vector", () => {
    const secret = "whsec_dGVzdC1zZWNyZXQ=";
    const body = '{"hello":"world"}';
    expect(signWebhook(secret, "evt_1", "1700000000", body)).toBe(
      "v1,rhMt0O9B+740q6NiWIZyMmyqWHdIMfCb1Qml0PR7dw8=",
    );
  });

  it("uses raw UTF-8 bytes when the secret has no whsec_ prefix", () => {
    expect(signWebhook("plain-secret", "evt_1", "1700000000", "{}")).toContain("v1,");
  });
});

describe("delivery retry classification", () => {
  it("retries throttling, timeouts, and server failures", () => {
    expect(isRetryableStatus(408)).toBe(true);
    expect(isRetryableStatus(425)).toBe(true);
    expect(isRetryableStatus(429)).toBe(true);
    expect(isRetryableStatus(500)).toBe(true);
    expect(isRetryableStatus(503)).toBe(true);
    expect(isRetryableStatus(400)).toBe(false);
    expect(isRetryableStatus(410)).toBe(false);
    expect(isRetryableStatus(302)).toBe(false);
  });

  it("backs off with bounded jitter and caps at one day", () => {
    const first = retryDelaySeconds(1);
    expect(first).toBeGreaterThanOrEqual(24);
    expect(first).toBeLessThanOrEqual(36);

    const last = retryDelaySeconds(8);
    expect(last).toBeGreaterThanOrEqual(69_120);
    expect(last).toBeLessThanOrEqual(103_680);

    const capped = retryDelaySeconds(99);
    expect(capped).toBeGreaterThanOrEqual(69_120);
    expect(capped).toBeLessThanOrEqual(103_680);
  });
});
