import { existsSync, readFileSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";

export interface CliConfig {
  baseUrl: string;
  token: string;
}

interface ConfigFile {
  apiUrl?: string;
  token?: string;
}

function readConfigFile(): ConfigFile {
  const file = process.env.GASBYTE_CONFIG ?? join(homedir(), ".gasbyte", "config.json");
  if (!existsSync(file)) return {};
  try {
    return JSON.parse(readFileSync(file, "utf8")) as ConfigFile;
  } catch {
    return {};
  }
}

export function resolveCliConfig(overrides: { apiUrl?: string; token?: string } = {}): CliConfig {
  const file = readConfigFile();
  const tokenFile = join(process.cwd(), "data", "api_token");
  const token =
    overrides.token ??
    process.env.GASBYTE_API_TOKEN ??
    file.token ??
    (existsSync(tokenFile) ? readFileSync(tokenFile, "utf8").trim() : "");
  const baseUrl =
    overrides.apiUrl ??
    process.env.GASBYTE_API_URL ??
    file.apiUrl ??
    `http://localhost:${process.env.GASBYTE_PORT ?? "3000"}/api`;
  return { baseUrl: baseUrl.replace(/\/$/, ""), token };
}

export class ApiError extends Error {
  readonly status: number;
  constructor(status: number, message: string) {
    super(message);
    this.name = "ApiError";
    this.status = status;
  }
}

export class ApiClient {
  constructor(private readonly config: CliConfig) {}

  async request<T>(method: string, path: string, body?: unknown): Promise<T> {
    const response = await fetch(`${this.config.baseUrl}${path}`, {
      method,
      headers: {
        accept: "application/json",
        ...(body === undefined ? {} : { "content-type": "application/json" }),
        ...(this.config.token ? { authorization: `Bearer ${this.config.token}` } : {}),
      },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    const text = await response.text();
    if (!response.ok) {
      let message = text || `HTTP ${response.status}`;
      try {
        const parsed = JSON.parse(text) as { error?: string };
        if (parsed.error) message = parsed.error;
      } catch {
        // keep raw text
      }
      throw new ApiError(response.status, message);
    }
    return (text ? JSON.parse(text) : undefined) as T;
  }
}
