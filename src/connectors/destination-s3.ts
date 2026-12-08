import {
  DeleteObjectsCommand,
  HeadBucketCommand,
  ListObjectsV2Command,
  PutObjectCommand,
  S3Client,
} from "@aws-sdk/client-s3";
import { z } from "zod";
import type { ConnectorSpec, JsonObject } from "../core/types.ts";
import {
  createObjectStorageDestination,
  type ObjectStorageConfig,
  type ObjectStore,
} from "./object-storage.ts";

const s3ConfigSchema = z.object({
  bucket: z.string().min(1),
  prefix: z.string().default(""),
  compression: z.enum(["none", "gzip"]).default("none"),
  region: z.string().min(1).default("us-east-1"),
  endpoint: z.string().url().optional(),
  force_path_style: z.boolean().default(false),
  access_key_id: z.string().min(1).optional(),
  secret_access_key: z.string().min(1).optional(),
  session_token: z.string().min(1).optional(),
});

export type S3DestinationConfig = z.infer<typeof s3ConfigSchema> & ObjectStorageConfig;

export function parseS3Config(config: JsonObject): S3DestinationConfig {
  return s3ConfigSchema.parse(config);
}

const spec: ConnectorSpec = {
  name: "destination-s3",
  actorType: "destination",
  version: "0.1.0",
  protocolVersion: "0.1",
  description: "Amazon S3 object-storage destination (JSONL)",
  supportLevel: "community",
  connectionSpecification: {
    type: "object",
    properties: {
      bucket: { type: "string", title: "Bucket", description: "S3 bucket name" },
      prefix: { type: "string", title: "Prefix", default: "", description: "Optional key prefix" },
      region: { type: "string", title: "Region", default: "us-east-1" },
      endpoint: { type: "string", title: "Endpoint", description: "Optional S3-compatible endpoint" },
      force_path_style: {
        type: "boolean",
        title: "Force path-style addressing",
        default: false,
        description: "Enable for MinIO and some S3-compatible services",
      },
      access_key_id: { type: "string", title: "Access key ID" },
      secret_access_key: { type: "string", title: "Secret access key", format: "password" },
      session_token: { type: "string", title: "Session token", format: "password" },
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

export function createS3Store(config: S3DestinationConfig): ObjectStore {
  const client = new S3Client({
    region: config.region,
    ...(config.endpoint ? { endpoint: config.endpoint } : {}),
    forcePathStyle: config.force_path_style,
    ...(config.access_key_id && config.secret_access_key
      ? {
          credentials: {
            accessKeyId: config.access_key_id,
            secretAccessKey: config.secret_access_key,
            ...(config.session_token ? { sessionToken: config.session_token } : {}),
          },
        }
      : {}),
  });

  return {
    close(): void {
      client.destroy();
    },

    async check(): Promise<void> {
      await client.send(new HeadBucketCommand({ Bucket: config.bucket }));
    },

    async put(
      key: string,
      body: Buffer,
      contentType: string,
      contentEncoding?: string,
    ): Promise<void> {
      await client.send(
        new PutObjectCommand({
          Bucket: config.bucket,
          Key: key,
          Body: body,
          ContentType: contentType,
          ...(contentEncoding ? { ContentEncoding: contentEncoding } : {}),
        }),
      );
    },

    async deletePrefix(prefix: string): Promise<void> {
      let token: string | undefined;
      do {
        const page = await client.send(
          new ListObjectsV2Command({
            Bucket: config.bucket,
            Prefix: prefix,
            ...(token ? { ContinuationToken: token } : {}),
          }),
        );
        const keys = (page.Contents ?? [])
          .map((object) => object.Key)
          .filter((key): key is string => Boolean(key));
        for (let index = 0; index < keys.length; index += 1000) {
          const objects = keys.slice(index, index + 1000).map((Key) => ({ Key }));
          if (objects.length > 0) {
            await client.send(
              new DeleteObjectsCommand({
                Bucket: config.bucket,
                Delete: { Objects: objects, Quiet: true },
              }),
            );
          }
        }
        token = page.IsTruncated ? page.NextContinuationToken : undefined;
      } while (token);
    },
  };
}

export const destinationS3 = createObjectStorageDestination({
  spec,
  parseConfig: parseS3Config,
  createStore: (config) => createS3Store(config),
});
