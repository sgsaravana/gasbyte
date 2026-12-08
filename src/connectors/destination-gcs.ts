import { Storage } from "@google-cloud/storage";
import { z } from "zod";
import type { ConnectorSpec, JsonObject } from "../core/types.ts";
import { ConnectorError } from "../core/errors.ts";
import {
  createObjectStorageDestination,
  type ObjectStorageConfig,
  type ObjectStore,
} from "./object-storage.ts";

const gcsConfigSchema = z.object({
  bucket: z.string().min(1),
  prefix: z.string().default(""),
  compression: z.enum(["none", "gzip"]).default("none"),
  project_id: z.string().min(1).optional(),
  credentials_json: z.string().min(1).optional(),
  key_file: z.string().min(1).optional(),
});

export type GcsDestinationConfig = z.infer<typeof gcsConfigSchema> & ObjectStorageConfig;

export function parseGcsConfig(config: JsonObject): GcsDestinationConfig {
  const parsed = gcsConfigSchema.parse(config);
  if (parsed.credentials_json) {
    try {
      JSON.parse(parsed.credentials_json);
    } catch (error) {
      throw new ConnectorError(
        "config",
        `credentials_json is not valid JSON: ${error instanceof Error ? error.message : String(error)}`,
      );
    }
  }
  return parsed;
}

const spec: ConnectorSpec = {
  name: "destination-gcs",
  actorType: "destination",
  version: "0.1.0",
  protocolVersion: "0.1",
  description: "Google Cloud Storage object-storage destination (JSONL)",
  supportLevel: "community",
  connectionSpecification: {
    type: "object",
    properties: {
      bucket: { type: "string", title: "Bucket", description: "GCS bucket name" },
      prefix: { type: "string", title: "Prefix", default: "", description: "Optional key prefix" },
      project_id: { type: "string", title: "Project ID", description: "Optional Google Cloud project id" },
      credentials_json: {
        type: "string",
        title: "Service account JSON",
        format: "password",
        description: "Optional service account credentials JSON; otherwise uses ADC",
      },
      key_file: {
        type: "string",
        title: "Service account key file",
        description: "Optional path to a service account key file",
      },
      compression: {
        type: "string",
        title: "Compression",
        enum: ["none", "gzip"],
        default: "none",
      },
    },
    required: ["bucket"],
  },
  capabilities: {
    writeModes: ["append", "overwrite"],
    transport: ["stdio"],
  },
};

export function createGcsStore(config: GcsDestinationConfig): ObjectStore {
  const credentials = config.credentials_json
    ? (JSON.parse(config.credentials_json) as Record<string, unknown>)
    : undefined;
  const storage = new Storage({
    ...(config.project_id ? { projectId: config.project_id } : {}),
    ...(config.key_file ? { keyFilename: config.key_file } : {}),
    ...(credentials ? { credentials } : {}),
  });
  const bucket = storage.bucket(config.bucket);

  return {
    async check(): Promise<void> {
      const [exists] = await bucket.exists();
      if (!exists) {
        throw new ConnectorError("config", `bucket ${config.bucket} does not exist or is not accessible`);
      }
    },

    async put(
      key: string,
      body: Buffer,
      contentType: string,
      contentEncoding?: string,
    ): Promise<void> {
      await bucket.file(key).save(body, {
        contentType,
        resumable: false,
        ...(contentEncoding ? { metadata: { contentEncoding } } : {}),
      });
    },

    async deletePrefix(prefix: string): Promise<void> {
      const [files] = await bucket.getFiles({ prefix });
      for (let index = 0; index < files.length; index += 20) {
        await Promise.all(
          files.slice(index, index + 20).map((file) => file.delete({ ignoreNotFound: true })),
        );
      }
    },
  };
}

export const destinationGcs = createObjectStorageDestination({
  spec,
  parseConfig: parseGcsConfig,
  createStore: (config) => createGcsStore(config),
});
