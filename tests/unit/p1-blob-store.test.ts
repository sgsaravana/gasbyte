import { describe, expect, it } from "bun:test";
import { createHash } from "node:crypto";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  blobKeyFromUri,
  blobStoreFromEnv,
  FileBlobStore,
  GcsBlobStore,
  S3BlobStore,
  stateBlobKey,
} from "../../src/runtime/blob-store.ts";

function sha256(value: string): string {
  return createHash("sha256").update(value).digest("hex");
}

describe("blob store backends and keys", () => {
  it("derives collision-free content-addressed state keys", () => {
    const connectionId = "11111111-1111-1111-1111-111111111111";
    const payload = JSON.stringify({ cursor: "2026-01-01T00:00:00.000Z" });
    const key = stateBlobKey(connectionId, "src", "items", payload);

    expect(key).toBe(
      `states/${connectionId}/${sha256("src")}/${sha256("items")}/${sha256(payload)}.json`,
    );
    expect(stateBlobKey(connectionId, "src", "items", payload)).toBe(key);
    expect(stateBlobKey(connectionId, "other", "items", payload)).not.toBe(key);
    expect(stateBlobKey(connectionId, "src", "orders", payload)).not.toBe(key);
    expect(stateBlobKey(connectionId, "src", "items", "{\"cursor\":\"next\"}")).not.toBe(key);
    expect(stateBlobKey("22222222-2222-2222-2222-222222222222", "src", "items", payload)).not.toBe(key);
    expect(key).not.toContain("..");
  });

  it("writes and reads file blobs safely without traversal", async () => {
    const dir = mkdtempSync(join(tmpdir(), "gasbyte-blob-test-"));
    try {
      const store = new FileBlobStore(dir);
      const uri = await store.put("states/../evil//a b.json", "hello");
      expect(uri).toBe("blob://states/evil/a_b.json");
      expect(await store.get(uri)).toBe("hello");
      expect(existsSync(join(dir, "states", "evil", "a_b.json"))).toBe(true);

      expect(blobKeyFromUri(uri)).toBe("states/evil/a_b.json");
      expect(() => blobKeyFromUri("file:///etc/passwd")).toThrow(/unsupported blob uri/);
      await expect(store.get("file:///etc/passwd")).rejects.toThrow(/unsupported blob uri/);
      await expect(store.put("../../", "x")).rejects.toThrow(/invalid blob key/);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("selects backends from the environment and validates required configuration", () => {
    const dir = mkdtempSync(join(tmpdir(), "gasbyte-blob-env-"));
    try {
      expect(
        blobStoreFromEnv({ GASBYTE_BLOB_BACKEND: "file", GASBYTE_BLOB_DIR: dir }),
      ).toBeInstanceOf(FileBlobStore);
      expect(
        blobStoreFromEnv({ GASBYTE_BLOB_BACKEND: "FILE", GASBYTE_BLOB_DIR: dir }),
      ).toBeInstanceOf(FileBlobStore);

      expect(() => blobStoreFromEnv({ GASBYTE_BLOB_BACKEND: "s3" })).toThrow(
        /GASBYTE_BLOB_S3_BUCKET/,
      );
      expect(() =>
        blobStoreFromEnv({ GASBYTE_BLOB_BACKEND: "s3", GASBYTE_BLOB_S3_BUCKET: "bucket" }),
      ).toThrow(/GASBYTE_BLOB_S3_REGION/);
      expect(
        blobStoreFromEnv({
          GASBYTE_BLOB_BACKEND: "s3",
          GASBYTE_BLOB_S3_BUCKET: "bucket",
          GASBYTE_BLOB_S3_REGION: "us-east-1",
          GASBYTE_BLOB_S3_PREFIX: "gasbyte/blobs/",
        }),
      ).toBeInstanceOf(S3BlobStore);

      expect(() => blobStoreFromEnv({ GASBYTE_BLOB_BACKEND: "gcs" })).toThrow(
        /GASBYTE_BLOB_GCS_BUCKET/,
      );
      expect(
        blobStoreFromEnv({
          GASBYTE_BLOB_BACKEND: "gcs",
          GASBYTE_BLOB_GCS_BUCKET: "bucket",
          GASBYTE_BLOB_GCS_PREFIX: "gasbyte",
        }),
      ).toBeInstanceOf(GcsBlobStore);

      expect(() => blobStoreFromEnv({ GASBYTE_BLOB_BACKEND: "azure" })).toThrow(
        /unsupported GASBYTE_BLOB_BACKEND/,
      );
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("rejects missing object-store buckets/regions in constructors", () => {
    expect(() => new S3BlobStore({ bucket: " ", region: "us-east-1" })).toThrow(/bucket/);
    expect(() => new S3BlobStore({ bucket: "bucket", region: "" })).toThrow(/region/);
    expect(() => new GcsBlobStore({ bucket: "" })).toThrow(/bucket/);
  });
});
