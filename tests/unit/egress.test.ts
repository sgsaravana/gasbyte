import { describe, expect, it } from "bun:test";
import { BlockedTargetError, assertSafeOutboundUrl, isBlockedAddress, sameOrigin } from "../../src/core/egress.ts";

describe("outbound egress guard", () => {
  it("blocks loopback, private, link-local, metadata, and IPv6 special ranges", () => {
    for (const address of [
      "127.0.0.1",
      "10.1.2.3",
      "169.254.169.254",
      "172.16.5.4",
      "192.168.1.1",
      "::1",
      "fe80::1",
      "fd00::1",
      "::ffff:127.0.0.1",
      "64:ff9b::7f00:1",
    ]) {
      expect(isBlockedAddress(address)).toBe(true);
    }
    expect(isBlockedAddress("8.8.8.8")).toBe(false);
  });

  it("rejects private URLs unless the operator opt-in is set", async () => {
    await expect(assertSafeOutboundUrl("http://127.0.0.1:8080/hook")).rejects.toBeInstanceOf(BlockedTargetError);
    await expect(assertSafeOutboundUrl("http://169.254.169.254/latest/meta-data")).rejects.toBeInstanceOf(
      BlockedTargetError,
    );
    await expect(assertSafeOutboundUrl("ftp://example.test/file")).rejects.toBeInstanceOf(BlockedTargetError);
    const allowed = await assertSafeOutboundUrl("http://127.0.0.1:8080/hook", { allowPrivateNetwork: true });
    expect(allowed.hostname).toBe("127.0.0.1");
    const publicAddress = await assertSafeOutboundUrl("https://8.8.8.8/");
    expect(publicAddress.hostname).toBe("8.8.8.8");
  });

  it("compares origins by protocol and host", () => {
    expect(sameOrigin("https://api.example.test/v1", "https://api.example.test/v2")).toBe(true);
    expect(sameOrigin("https://api.example.test/v1", "http://api.example.test/v1")).toBe(false);
    expect(sameOrigin("https://api.example.test/v1", "https://evil.example.test/v1")).toBe(false);
  });
});
