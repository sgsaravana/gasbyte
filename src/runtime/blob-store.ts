import { createHash } from "node:crypto";
import { mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { GetObjectCommand, PutObjectCommand, S3Client } from "@aws-sdk/client-s3";
import { Storage } from "@google-cloud/storage";

export interface BlobStore {
  put(key: string, data: string): Promise<string>;
  get(uri: string): Promise<string>;
}

const PREFIX = "blob://";

function safeKey(key: string): string {
  const cleaned = key
    .split("/")
    .filter((part) => part.length > 0 && part !== "." && part !== "..")
    .map((part) => part.replaceAll(/[^A-Za-z0-9._-]/g, "_"))
    .join("/");
  if (!cleaned) throw new Error("invalid blob key");
  return cleaned;
}

function sha256(value: string): string {
  return createHash("sha256").update(value).digest("hex");
}

/**
 * Collision-free, immutable key for a large stream state blob. Includes the
 * stream identity and a digest of the serialized payload, so concurrent streams
 * and backup restores never overwrite one another.
 */
export function stateBlobKey(
  connectionId: string,
  namespace: string,
  stream: string,
  serialized: string,
): string {
  return `states/${connectionId}/${sha256(namespace)}/${sha256(stream)}/${sha256(serialized)}.json`;
}

function normalizePrefix(prefix: string | undefined): string {
  if (prefix === undefined || prefix.trim() === "") return "";
  return safeKey(prefix);
}

function objectKey(prefix: string, cleanKey: string): string {
  return prefix ? `${prefix}/${cleanKey}` : cleanKey;
}

/** Filesystem blob store for large connector state. Atomic writes, no traversal. */
export class FileBlobStore implements BlobStore {
  constructor(private readonly root: string) {
    mkdirSync(root, { recursive: true });
  }

  async put(key: string, data: string): Promise<string> {
    const clean = safeKey(key);
    const target = join(this.root, clean);
    mkdirSync(dirname(target), { recursive: true });
    const temp = `${target}.${process.pid}.${Date.now()}.tmp`;
    writeFileSync(temp, data, { mode: 0o600 });
    renameSync(temp, target);
    return `${PREFIX}${clean}`;
  }

  async get(uri: string): Promise<string> {
    if (!uri.startsWith(PREFIX)) throw new Error(`unsupported blob uri: ${uri}`);
    const clean = safeKey(uri.slice(PREFIX.length));
    return readFileSync(join(this.root, clean), "utf8");
  }
}

export interface S3BlobStoreOptions {
  bucket: string;
  region: string;
  prefix?: string;
}

async function s3BodyToString(body: unknown): Promise<string> {
  if (typeof body === "string") return body;
  if (body instanceof Uint8Array) return Buffer.from(body).toString("utf8");
  const candidate = body as {
    transformToString?: () => Promise<string>;
    transformToByteArray?: () => Promise<Uint8Array>;
  };
  if (typeof candidate.transformToString === "function") return candidate.transformToString();
  if (typeof candidate.transformToByteArray === "function") {
    return Buffer.from(await candidate.transformToByteArray()).toString("utf8");
  }
  throw new Error("unsupported S3 object body");
}

/** AWS S3 blob store. Uses the default AWS credential chain. */
export class S3BlobStore implements BlobStore {
  private readonly bucket: string;
  private readonly prefix: string;
  private readonly client: S3Client;

  constructor(options: S3BlobStoreOptions) {
    const bucket = options.bucket?.trim();
    if (!bucket) throw new Error("S3 blob store requires a bucket (GASBYTE_BLOB_S3_BUCKET)");
    const region = options.region?.trim();
    if (!region) throw new Error("S3 blob store requires a region (GASBYTE_BLOB_S3_REGION)");
    this.bucket = bucket;
    this.prefix = normalizePrefix(options.prefix);
    this.client = new S3Client({ region });
  }

  async put(key: string, data: string): Promise<string> {
    const clean = safeKey(key);
    await this.client.send(
      new PutObjectCommand({
        Bucket: this.bucket,
        Key: objectKey(this.prefix, clean),
        Body: data,
        ContentType: "application/json",
      }),
    );
    return `${PREFIX}${clean}`;
  }

  async get(uri: string): Promise<string> {
    const clean = safeKey(blobKeyFromUri(uri));
    const result = await this.client.send(
      new GetObjectCommand({
        Bucket: this.bucket,
        Key: objectKey(this.prefix, clean),
      }),
    );
    if (result.Body === undefined || result.Body === null) {
      throw new Error(`blob not found: ${uri}`);
    }
    return s3BodyToString(result.Body);
  }
}

export interface GcsBlobStoreOptions {
  bucket: string;
  prefix?: string;
  projectId?: string;
}

/** Google Cloud Storage blob store. Uses application default credentials. */
export class GcsBlobStore implements BlobStore {
  private readonly bucketName: string;
  private readonly prefix: string;
  private readonly storage: Storage;

  constructor(options: GcsBlobStoreOptions) {
    const bucket = options.bucket?.trim();
    if (!bucket) throw new Error("GCS blob store requires a bucket (GASBYTE_BLOB_GCS_BUCKET)");
    this.bucketName = bucket;
    this.prefix = normalizePrefix(options.prefix);
    this.storage = new Storage(options.projectId ? { projectId: options.projectId } : undefined);
  }

  async put(key: string, data: string): Promise<string> {
    const clean = safeKey(key);
    await this.storage
      .bucket(this.bucketName)
      .file(objectKey(this.prefix, clean))
      .save(data, { contentType: "application/json", resumable: false });
    return `${PREFIX}${clean}`;
  }

  async get(uri: string): Promise<string> {
    const clean = safeKey(blobKeyFromUri(uri));
    const [contents] = await this.storage
      .bucket(this.bucketName)
      .file(objectKey(this.prefix, clean))
      .download();
    return contents.toString("utf8");
  }
}

export function blobStoreFromEnv(env: NodeJS.ProcessEnv = process.env): BlobStore {
  const backend = (env.GASBYTE_BLOB_BACKEND ?? "file").trim().toLowerCase() || "file";
  if (backend === "file") {
    return new FileBlobStore(env.GASBYTE_BLOB_DIR ?? "data/blobs");
  }
  if (backend === "s3") {
    const bucket = env.GASBYTE_BLOB_S3_BUCKET?.trim();
    if (!bucket) {
      throw new Error("GASBYTE_BLOB_S3_BUCKET is required when GASBYTE_BLOB_BACKEND=s3");
    }
    const region = (
      env.GASBYTE_BLOB_S3_REGION ??
      env.AWS_REGION ??
      env.AWS_DEFAULT_REGION
    )?.trim();
    if (!region) {
      throw new Error("GASBYTE_BLOB_S3_REGION is required when GASBYTE_BLOB_BACKEND=s3");
    }
    return new S3BlobStore({
      bucket,
      region,
      prefix: env.GASBYTE_BLOB_S3_PREFIX,
    });
  }
  if (backend === "gcs") {
    const bucket = env.GASBYTE_BLOB_GCS_BUCKET?.trim();
    if (!bucket) {
      throw new Error("GASBYTE_BLOB_GCS_BUCKET is required when GASBYTE_BLOB_BACKEND=gcs");
    }
    return new GcsBlobStore({
      bucket,
      prefix: env.GASBYTE_BLOB_GCS_PREFIX,
      projectId: env.GASBYTE_BLOB_GCS_PROJECT_ID,
    });
  }
  throw new Error(`unsupported GASBYTE_BLOB_BACKEND "${backend}" (expected file, s3, or gcs)`);
}

export function blobKeyFromUri(uri: string): string {
  if (!uri.startsWith(PREFIX)) throw new Error(`unsupported blob uri: ${uri}`);
  return uri.slice(PREFIX.length);
}
