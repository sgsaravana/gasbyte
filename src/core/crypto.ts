import { createCipheriv, createDecipheriv, createHmac, randomBytes } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import type { JsonObject, JsonValue } from "./types.ts";
import { ConnectorError } from "./errors.ts";

export interface EncryptedValue {
  v: 1;
  /** nonce, base64 */
  n: string;
  /** ciphertext, base64 */
  c: string;
  /** auth tag, base64 */
  t: string;
}

const KEY_BYTES = 32;
/** Shipped example value; rejected so an unedited .env cannot encrypt workspace secrets. */
const PLACEHOLDER_SECRET_KEY = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

export class SecretBox {
  private readonly key: Buffer;

  private constructor(key: Buffer) {
    this.key = key;
  }

  static fromEnvironment(options: { env?: NodeJS.ProcessEnv; dataDir?: string } = {}): SecretBox {
    const env = options.env ?? process.env;
    const dataDir = options.dataDir ?? env.GASBYTE_DATA_DIR ?? "data";
    const configured = env.GASBYTE_SECRET_KEY;
    if (configured) {
      if (configured.trim().toLowerCase() === PLACEHOLDER_SECRET_KEY) {
        throw new Error("GASBYTE_SECRET_KEY uses the shipped example value; generate a new key with: openssl rand -base64 32");
      }
      const key = parseKey(configured);
      return new SecretBox(key);
    }
    const keyFile = env.GASBYTE_SECRET_KEY_FILE ?? join(dataDir, "secret.key");
    if (existsSync(keyFile)) {
      return new SecretBox(parseKey(readFileSync(keyFile, "utf8").trim()));
    }
    mkdirSync(dirname(keyFile), { recursive: true, mode: 0o700 });
    const key = randomBytes(KEY_BYTES);
    writeFileSync(keyFile, key.toString("base64"), { mode: 0o600 });
    return new SecretBox(key);
  }

  static withKey(key: Buffer): SecretBox {
    if (key.length !== KEY_BYTES) throw new Error(`secret key must be ${KEY_BYTES} bytes`);
    return new SecretBox(Buffer.from(key));
  }

  encrypt(plaintext: string): EncryptedValue {
    const nonce = randomBytes(12);
    const cipher = createCipheriv("aes-256-gcm", this.key, nonce);
    const ciphertext = Buffer.concat([cipher.update(plaintext, "utf8"), cipher.final()]);
    return {
      v: 1,
      n: nonce.toString("base64"),
      c: ciphertext.toString("base64"),
      t: cipher.getAuthTag().toString("base64"),
    };
  }

  decrypt(value: EncryptedValue): string {
    const decipher = createDecipheriv("aes-256-gcm", this.key, Buffer.from(value.n, "base64"));
    decipher.setAuthTag(Buffer.from(value.t, "base64"));
    return Buffer.concat([decipher.update(Buffer.from(value.c, "base64")), decipher.final()]).toString("utf8");
  }
}

function parseKey(raw: string): Buffer {
  const trimmed = raw.trim();
  const key = /^[0-9a-fA-F]{64}$/.test(trimmed) ? Buffer.from(trimmed, "hex") : Buffer.from(trimmed, "base64");
  if (key.length !== KEY_BYTES) {
    throw new Error(`GASBYTE_SECRET_KEY must decode to ${KEY_BYTES} bytes`);
  }
  return key;
}

export type SecretLookup = (name: string) => string | null;

export const SECRET_PREFIX = "secret://";

export function isSecretRef(value: JsonValue): value is string {
  return typeof value === "string" && value.startsWith(SECRET_PREFIX);
}

/** True when a config tree contains at least one `secret://` reference. */
export function containsSecretRef(value: JsonValue): boolean {
  if (typeof value === "string") return value.startsWith(SECRET_PREFIX);
  if (Array.isArray(value)) return value.some(containsSecretRef);
  if (value !== null && typeof value === "object") return Object.values(value).some(containsSecretRef);
  return false;
}

/** Replace every `secret://key` string in a config tree with its value. */
export function resolveSecretRefs(value: JsonValue, lookup: SecretLookup): JsonValue {
  if (typeof value === "string") {
    if (!value.startsWith(SECRET_PREFIX)) return value;
    const key = value.slice(SECRET_PREFIX.length);
    const resolved = lookup(key);
    if (resolved === null) {
      throw new ConnectorError("config", `missing secret "${key}"; create it with: gb secret set ${key} --value ...`);
    }
    return resolved;
  }
  if (Array.isArray(value)) return value.map((item) => resolveSecretRefs(item, lookup));
  if (value !== null && typeof value === "object") {
    const out: Record<string, JsonValue> = {};
    for (const [key, item] of Object.entries(value)) out[key] = resolveSecretRefs(item, lookup);
    return out;
  }
  return value;
}

export function collectSecretValues(value: JsonValue): string[] {
  const found: string[] = [];
  const visit = (node: JsonValue): void => {
    if (typeof node === "string") {
      if (!node.startsWith(SECRET_PREFIX) && node.length >= 4) found.push(node);
      return;
    }
    if (Array.isArray(node)) {
      for (const item of node) visit(item);
      return;
    }
    if (node !== null && typeof node === "object") {
      for (const item of Object.values(node)) visit(item);
    }
  };
  visit(value);
  return found;
}

export function redact(text: string, secrets: string[]): string {
  let out = text;
  for (const secret of secrets) {
    if (secret.length < 4) continue;
    out = out.split(secret).join("[REDACTED]");
  }
  return out.replace(/(password|token|secret|api[_-]?key)"?\s*[:=]\s*"[^"]+"/gi, '$1: "[REDACTED]"');
}

/** Replace configured fields with a stable HMAC so joins remain possible without storing the value. */
export function hashRecordFields(data: JsonObject, fields: string[], salt: string): void {
  for (const field of fields) {
    const value = data[field];
    if (value === null || value === undefined) continue;
    const text = typeof value === "string" ? value : JSON.stringify(value);
    data[field] = createHmac("sha256", salt).update(text).digest("hex");
  }
}
