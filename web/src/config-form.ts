import type { ConfigSchema } from "./api.ts";

export const SECRET_PREFIX = "secret://";

export function schemaType(schema: ConfigSchema): string | undefined {
  return Array.isArray(schema.type) ? schema.type.find((type) => type !== "null") : schema.type;
}

function defaultFieldValue(schema: ConfigSchema): string | boolean {
  const fallback = schema.default;
  if (schemaType(schema) === "boolean") return typeof fallback === "boolean" ? fallback : false;
  if (fallback === undefined || fallback === null) return "";
  if (Array.isArray(fallback)) return fallback.join(", ");
  if (typeof fallback === "object") return JSON.stringify(fallback, null, 2);
  return String(fallback);
}

export function defaultFormValues(schema: ConfigSchema): Record<string, unknown> {
  const values: Record<string, unknown> = {};
  for (const [name, property] of Object.entries(schema.properties ?? {})) {
    values[name] = defaultFieldValue(property);
  }
  return values;
}

export function formValuesFromConfig(
  schema: ConfigSchema,
  config: Record<string, unknown>,
): Record<string, unknown> {
  const values = defaultFormValues(schema);
  for (const [name, property] of Object.entries(schema.properties ?? {})) {
    if (config[name] === undefined) continue;
    const value = config[name];
    const type = schemaType(property);
    if (type === "boolean") {
      values[name] = value === true;
    } else if (Array.isArray(value)) {
      values[name] = value.join(", ");
    } else if (value !== null && typeof value === "object") {
      values[name] = JSON.stringify(value, null, 2);
    } else {
      values[name] = value === null ? "" : String(value);
    }
  }
  return values;
}

export function configFromForm(schema: ConfigSchema, values: Record<string, unknown>): Record<string, unknown> {
  const config: Record<string, unknown> = {};
  for (const [name, property] of Object.entries(schema.properties ?? {})) {
    const raw = values[name];
    const type = schemaType(property);
    const label = property.title ?? name;
    if (type === "boolean") {
      config[name] = raw === true;
      continue;
    }
    if (raw === undefined || raw === "") continue;
    if (type === "integer" || type === "number") {
      const number = Number(raw);
      if (!Number.isFinite(number) || (type === "integer" && !Number.isInteger(number))) {
        throw new Error(`${label} must be a${type === "integer" ? "n integer" : " number"}`);
      }
      config[name] = number;
      continue;
    }
    if (type === "array") {
      const items = String(raw)
        .split(",")
        .map((item) => item.trim())
        .filter(Boolean);
      if (items.length > 0) config[name] = items;
      continue;
    }
    if (type === "object") {
      try {
        config[name] = JSON.parse(String(raw));
      } catch {
        throw new Error(`${label} must be valid JSON`);
      }
      continue;
    }
    config[name] = String(raw);
  }
  for (const name of schema.required ?? []) {
    if (config[name] === undefined) throw new Error(`${name} is required`);
  }
  return config;
}

/** Convert a postgres/mysql URL into the connector's individual fields. */
export function splitConnectionUrl(
  schema: ConfigSchema,
  values: Record<string, unknown>,
): Record<string, unknown> {
  const raw = typeof values.url === "string" ? values.url.trim() : "";
  const parsed = new URL(raw);
  const fields = schema.properties ?? {};
  const next = { ...values };
  if (fields.host) next.host = parsed.hostname;
  if (fields.port) {
    const fallback = parsed.protocol.startsWith("postgres")
      ? "5432"
      : parsed.protocol.startsWith("mysql")
        ? "3306"
        : "";
    next.port = parsed.port || fallback;
  }
  if (fields.database) next.database = decodeURIComponent(parsed.pathname.replace(/^\/+/, ""));
  if (fields.user && parsed.username) next.user = decodeURIComponent(parsed.username);
  if (fields.password && parsed.password) next.password = decodeURIComponent(parsed.password);
  if (fields.ssl && ["require", "verify-ca", "verify-full"].includes(parsed.searchParams.get("sslmode") ?? "")) {
    next.ssl = true;
  }
  next.url = "";
  return next;
}

const CONNECTOR_LABELS: Record<string, string> = {
  "source-postgres": "Postgres",
  "destination-postgres": "Postgres",
  "source-mysql": "MySQL",
  "source-mysql-cdc": "MySQL CDC",
  "destination-mysql": "MySQL",
  "source-bigquery": "BigQuery",
  "destination-bigquery": "BigQuery",
  "source-postgres-cdc": "Postgres CDC",
  "source-http": "HTTP",
  "source-singer": "Singer",
  "source-typeform": "Typeform",
};

const CONNECTOR_ACRONYMS: Record<string, string> = {
  api: "API",
  bigquery: "BigQuery",
  cdc: "CDC",
  gcs: "GCS",
  http: "HTTP",
  https: "HTTPS",
  json: "JSON",
  mysql: "MySQL",
  postgres: "Postgres",
  s3: "S3",
  sql: "SQL",
};

/** Human-facing connector label, e.g. source-bigquery → BigQuery. */
export function connectorLabel(name: string): string {
  const known = CONNECTOR_LABELS[name];
  if (known) return known;
  const base = name.replace(/^(source|destination)-/, "");
  return base
    .split("-")
    .filter(Boolean)
    .map((word) => CONNECTOR_ACRONYMS[word.toLowerCase()] ?? `${word.charAt(0).toUpperCase()}${word.slice(1)}`)
    .join(" ");
}
