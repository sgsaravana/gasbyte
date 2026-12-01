import { mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";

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

export function blobStoreFromEnv(env: NodeJS.ProcessEnv = process.env): FileBlobStore {
  return new FileBlobStore(env.GASBYTE_BLOB_DIR ?? "data/blobs");
}

export function blobKeyFromUri(uri: string): string {
  if (!uri.startsWith(PREFIX)) throw new Error(`unsupported blob uri: ${uri}`);
  return uri.slice(PREFIX.length);
}
