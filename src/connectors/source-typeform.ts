import { z } from "zod";
import type {
  Catalog,
  CheckResult,
  ConfiguredStream,
  ConnectorContext,
  ConnectorOption,
  ConnectorSpec,
  JsonObject,
  JsonSchema,
  JsonValue,
  ReadBatch,
  RecordMessage,
  SourceConnector,
  StreamSchema,
  StreamState,
} from "../core/types.ts";
import { CancelledError, ConnectorError, errorMessage } from "../core/errors.ts";
import { pickFields, toJsonValue } from "../core/json.ts";
import { streamKey } from "../core/types.ts";
import { assertSafeOutboundUrl, connectorAllowsPrivateNetwork, sameOrigin } from "../core/egress.ts";

const FORMS_PAGE_SIZE = 200;
const DEFAULT_BASE_URL = "https://api.typeform.com";
const MAX_RESPONSE_PAGE_SIZE = 1000;
const TYPEFORM_API_HOSTS: Record<string, true> = {
  "api.typeform.com": true,
  "api.eu.typeform.com": true,
  "api.typeform.eu": true,
};
const FORM_ID_PATTERN = /^[A-Za-z0-9_-]+$/;

const typeformConfigSchema = z.object({
  token: z.string().min(1),
  base_url: z.string().url().default(DEFAULT_BASE_URL),
  namespace: z.string().min(1).default("typeform"),
  workspace_ids: z.array(z.string().min(1)).default([]),
  form_ids: z.array(z.string().min(1)).default([]),
  page_size: z.number().int().min(1).max(MAX_RESPONSE_PAGE_SIZE).default(200),
  // Typeform allows about two requests per second per account.
  request_interval_ms: z.number().int().min(0).max(5_000).default(500),
  max_pages: z.number().int().min(1).max(100_000).default(100_000),
  timeout_ms: z.number().int().min(100).max(120_000).default(30_000),
});

type TypeformConfig = z.infer<typeof typeformConfigSchema>;

const spec: ConnectorSpec = {
  name: "source-typeform",
  actorType: "source",
  version: "0.1.0",
  protocolVersion: "0.1",
  description: "Reads Typeform form responses with a personal access token",
  documentationUrl: "https://www.typeform.com/developers/get-started/personal-access-token/",
  connectionSpecification: {
    type: "object",
    properties: {
      token: {
        type: "string",
        format: "password",
        title: "Personal access token",
        description:
          "Typeform personal access token with forms:read and responses:read scopes, plus workspaces:read to list workspaces/tables. Generate one in Typeform at Account > Personal tokens.",
      },
      base_url: {
        type: "string",
        format: "uri",
        default: DEFAULT_BASE_URL,
        title: "API base URL",
        description:
          "Use https://api.eu.typeform.com or https://api.typeform.eu for EU Responses Data Center accounts.",
      },
      namespace: {
        type: "string",
        default: "typeform",
        description: "Destination namespace for discovered form streams.",
      },
      workspace_ids: {
        type: "array",
        items: { type: "string" },
        default: [],
        description:
          "Typeform workspace IDs (the tables/form groups in Typeform) whose forms should be discovered. Selected workspaces auto-select and sync every form they contain. Leave empty to discover every form in the account or use Form IDs.",
      },
      form_ids: {
        type: "array",
        items: { type: "string" },
        default: [],
        description:
          "Form IDs or form URLs to discover (for example https://form.typeform.com/to/u6nXL7). The source picker shows each form's workspace table. When workspaces are also selected, these forms are added to the workspace forms. Leave both empty to discover every form in the account.",
      },
      page_size: {
        type: "integer",
        default: 200,
        minimum: 1,
        maximum: MAX_RESPONSE_PAGE_SIZE,
        description: "Responses fetched per request. Typeform allows at most 1000.",
      },
      request_interval_ms: {
        type: "integer",
        default: 500,
        minimum: 0,
        maximum: 5_000,
        description: "Minimum delay between Typeform API requests.",
      },
      max_pages: { type: "integer", default: 100_000, minimum: 1 },
      timeout_ms: { type: "integer", default: 30_000, minimum: 100 },
    },
    required: ["token"],
  },
  capabilities: { readModes: ["full_refresh", "incremental"], transport: ["stdio"] },
};

/**
 * Typeform identifies a form by its ID (the `/to/<id>` segment of the form URL), not by
 * the URL itself. Accept either a bare ID, a form URL, or an API path and return the ID.
 */
function normalizeFormId(value: string): string {
  const trimmed = value.trim();
  if (!trimmed) return "";
  if (/^https?:\/\//i.test(trimmed)) {
    try {
      return extractFormId(new URL(trimmed).pathname);
    } catch {
      return "";
    }
  }
  if (trimmed.includes("/")) return extractFormId(trimmed.startsWith("/") ? trimmed : `/${trimmed}`);
  return trimmed;
}

function extractFormId(pathname: string): string {
  const segments = pathname
    .split("/")
    .filter(Boolean)
    .map((segment) => {
      try {
        return decodeURIComponent(segment);
      } catch {
        return segment;
      }
    });
  if (segments.length === 0) return "";
  // Public form URLs use /to/<id>, API paths use /forms/<id>, and the admin panel
  // uses /form/<id>/... (for example /form/<id>/results#responses).
  for (const marker of ["to", "forms", "form"]) {
    const index = segments.findIndex((segment) => segment.toLowerCase() === marker);
    if (index >= 0 && index + 1 < segments.length) return segments[index + 1]!;
  }
  return segments[segments.length - 1]!;
}

function normalizeWorkspaceIds(values: string[]): string[] {
  const ids: string[] = [];
  for (const value of values) {
    const id = value.trim();
    if (!id || !FORM_ID_PATTERN.test(id)) {
      throw new ConnectorError(
        "config",
        `invalid Typeform workspace identifier "${value}". Select workspaces from the source form or pass bare workspace IDs.`,
      );
    }
    if (!ids.includes(id)) ids.push(id);
  }
  return ids;
}

function normalizeFormIds(values: string[]): string[] {
  const ids: string[] = [];
  for (const value of values) {
    const id = normalizeFormId(value);
    if (!id || !FORM_ID_PATTERN.test(id)) {
      throw new ConnectorError(
        "config",
        `invalid Typeform form identifier "${value}". Pass a form ID or form URL such as https://form.typeform.com/to/u6nXL7.`,
      );
    }
    if (!ids.includes(id)) ids.push(id);
  }
  return ids;
}

function normalizeBaseUrl(value: string): string {
  const url = new URL(value);
  if (url.protocol !== "https:" && url.protocol !== "http:") {
    throw new ConnectorError("config", `base_url must use http or https: "${value}"`);
  }
  const hostname = url.hostname.toLowerCase();
  if (TYPEFORM_API_HOSTS[hostname] === true) {
    // The API base URL is the origin; paths such as /forms, /forms/<id>, or
    // /forms/<id>/responses pasted from the docs or a request are not part of it.
    return `https://${url.host}`;
  }
  if (hostname === "typeform.com" || hostname.endsWith(".typeform.com")) {
    throw new ConnectorError(
      "config",
      `base_url "${value}" is a Typeform form or admin URL, not the API base URL. Use ${DEFAULT_BASE_URL} (or the EU API host) and put the form ID or URL in form_ids.`,
    );
  }
  let path = url.pathname.replace(/\/+$/, "");
  // A base URL pasted from the API reference often ends in /forms; appending /forms to
  // that would request /forms/forms and 404.
  if (path.toLowerCase().endsWith("/forms")) path = path.slice(0, -"/forms".length);
  url.pathname = path || "/";
  url.search = "";
  url.hash = "";
  return url.toString().replace(/\/+$/, "");
}

function parseConfig(config: JsonObject): TypeformConfig {
  const parsed = typeformConfigSchema.parse(config);
  return {
    ...parsed,
    base_url: normalizeBaseUrl(parsed.base_url),
    workspace_ids: normalizeWorkspaceIds(parsed.workspace_ids),
    form_ids: normalizeFormIds(parsed.form_ids),
  };
}

interface TypeformField {
  id: string;
  ref?: string;
  title?: string;
  type?: string;
}

interface TypeformForm {
  id: string;
  title?: string;
  fields: TypeformField[];
  responsesUrl?: string;
}

const BASE_PROPERTIES: Record<string, JsonSchema> = {
  response_id: { type: "string", description: "Stable response identifier" },
  token: { type: "string" },
  landing_id: { type: "string" },
  landed_at: { type: "string", format: "date-time" },
  submitted_at: { type: "string", format: "date-time" },
  metadata: { type: "object" },
  hidden: { type: "object" },
  calculated: { type: "object" },
  variables: { type: "array", items: { type: "object" } },
};

const NUMBER_FIELD_TYPES: Record<string, true> = {
  number: true,
  rating: true,
  opinion_scale: true,
};
const BOOLEAN_FIELD_TYPES: Record<string, true> = { yes_no: true, legal: true };
const ARRAY_FIELD_TYPES: Record<string, true> = { ranking: true, picture_choice: true };
const OBJECT_FIELD_TYPES: Record<string, true> = {
  multi_format: true,
  payment: true,
  group: true,
  matrix: true,
};

interface AnswerColumn {
  name: string;
  fieldId: string;
  ref?: string;
  title?: string;
  schema: JsonSchema;
}

interface ColumnIndex {
  byId: Map<string, AnswerColumn>;
  byRef: Map<string, AnswerColumn>;
}

function isObject(value: unknown): value is JsonObject {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function readString(value: JsonObject | undefined, key: string): string | undefined {
  const candidate = value?.[key];
  return typeof candidate === "string" ? candidate : undefined;
}

function parseField(value: JsonValue): TypeformField | null {
  if (!isObject(value)) return null;
  const id = readString(value, "id");
  if (!id) return null;
  const field: TypeformField = { id };
  const ref = readString(value, "ref");
  const title = readString(value, "title");
  const type = readString(value, "type");
  if (ref) field.ref = ref;
  if (title) field.title = title;
  if (type) field.type = type;
  return field;
}

function parseForm(value: JsonValue, fallbackId?: string): TypeformForm | null {
  if (!isObject(value)) return null;
  const id = readString(value, "id") ?? fallbackId;
  if (!id) return null;
  const fields = Array.isArray(value.fields)
    ? value.fields.map(parseField).filter((field): field is TypeformField => field !== null)
    : [];
  const form: TypeformForm = { id, fields };
  const title = readString(value, "title");
  if (title) form.title = title;
  const links = value._links;
  if (isObject(links)) {
    const responses = links.responses;
    if (typeof responses === "string") form.responsesUrl = responses;
    else if (isObject(responses)) {
      const href = readString(responses, "href");
      if (href) form.responsesUrl = href;
    }
  }
  return form;
}

function fieldSchema(type: string | undefined): JsonSchema {
  if (type && NUMBER_FIELD_TYPES[type] === true) return { type: "number" };
  if (type && BOOLEAN_FIELD_TYPES[type] === true) return { type: "boolean" };
  if (type && ARRAY_FIELD_TYPES[type] === true) return { type: "array", items: { type: "string" } };
  if (type && OBJECT_FIELD_TYPES[type] === true) return { type: "object" };
  if (type === "date") return { type: "string", format: "date-time" };
  return { type: "string" };
}

function sanitizeColumnName(value: string): string {
  const cleaned = value
    .trim()
    .replaceAll(/[^A-Za-z0-9_]+/g, "_")
    .replaceAll(/_+/g, "_")
    .replaceAll(/^_+|_+$/g, "");
  const base = (cleaned || "answer").slice(0, 120);
  return /^[0-9]/.test(base) ? `field_${base}` : base;
}

function buildAnswerColumns(fields: TypeformField[]): AnswerColumn[] {
  const used = new Set(Object.keys(BASE_PROPERTIES).map((name) => name.toLowerCase()));
  const columns: AnswerColumn[] = [];
  for (const field of fields) {
    const base = sanitizeColumnName(field.ref?.trim() || field.id);
    let name = base;
    let suffix = 2;
    while (used.has(name.toLowerCase())) {
      name = `${base}_${suffix}`;
      suffix += 1;
    }
    used.add(name.toLowerCase());
    const column: AnswerColumn = {
      name,
      fieldId: field.id,
      schema: fieldSchema(field.type),
    };
    if (field.ref) column.ref = field.ref;
    if (field.title) column.title = field.title;
    columns.push(column);
  }
  return columns;
}

function indexColumns(columns: AnswerColumn[]): ColumnIndex {
  const index: ColumnIndex = { byId: new Map(), byRef: new Map() };
  for (const column of columns) {
    index.byId.set(column.fieldId, column);
    if (column.ref) index.byRef.set(column.ref, column);
  }
  return index;
}

function streamSchema(form: TypeformForm, namespace: string): StreamSchema {
  const properties: Record<string, JsonSchema> = {};
  for (const [name, schema] of Object.entries(BASE_PROPERTIES)) properties[name] = schema;
  for (const column of buildAnswerColumns(form.fields)) {
    properties[column.name] = column.title ? { ...column.schema, title: column.title } : column.schema;
  }
  const jsonSchema: JsonSchema = {
    type: "object",
    properties,
    required: ["response_id"],
  };
  if (form.title) jsonSchema.title = form.title;
  return {
    name: form.id,
    namespace,
    jsonSchema,
    primaryKey: [["response_id"]],
    cursorFields: ["submitted_at"],
    supportedReadModes: ["full_refresh", "incremental"],
    isResumable: false,
  };
}

function apiUrl(config: TypeformConfig, path: string): URL {
  const base = config.base_url.replace(/\/+$/, "");
  return new URL(`${base}${path.startsWith("/") ? path : `/${path}`}`);
}

function responsesUrl(config: TypeformConfig, form: TypeformForm): URL {
  const fallback = apiUrl(config, `/forms/${encodeURIComponent(form.id)}/responses`);
  if (!form.responsesUrl) return fallback;
  try {
    const candidate = new URL(form.responsesUrl, config.base_url);
    const allowed =
      sameOrigin(candidate, new URL(config.base_url)) ||
      (candidate.protocol === "https:" && TYPEFORM_API_HOSTS[candidate.hostname.toLowerCase()] === true);
    // EU Responses Data Center accounts return an _links.responses URL on a different
    // Typeform host; follow it so reads hit the account's data-center region.
    return allowed ? candidate : fallback;
  } catch {
    return fallback;
  }
}

function responseItems(payload: JsonValue): JsonObject[] {
  if (!isObject(payload) || !Array.isArray(payload.items)) return [];
  return payload.items.filter(isObject);
}

function answerValue(answer: JsonObject, column: AnswerColumn): JsonValue {
  const type = readString(answer, "type");
  let value: JsonValue | undefined;
  if (type === "choice") {
    const choice = isObject(answer.choice) ? answer.choice : undefined;
    value = readString(choice, "label") ?? null;
  } else if (type === "choices") {
    const choices = isObject(answer.choices) ? answer.choices : undefined;
    const labels = choices?.labels;
    value = Array.isArray(labels) ? toJsonValue(labels) : [];
  } else if (type && Object.prototype.hasOwnProperty.call(answer, type)) {
    value = toJsonValue(answer[type]);
  }
  if (value === undefined) {
    for (const [key, candidate] of Object.entries(answer)) {
      if (key === "field" || key === "type") continue;
      value = toJsonValue(candidate);
      break;
    }
  }
  if (value === undefined || value === null) return null;
  const schemaType = Array.isArray(column.schema.type) ? column.schema.type[0] : column.schema.type;
  if (schemaType === "array") return Array.isArray(value) ? value : [value];
  if (schemaType === "object") return isObject(value) ? value : { value };
  if (schemaType === "string" && (isObject(value) || Array.isArray(value))) return JSON.stringify(value);
  return value;
}

function flattenResponse(item: JsonObject, columns: ColumnIndex): JsonObject | null {
  const responseId =
    readString(item, "response_id") ?? readString(item, "token") ?? readString(item, "landing_id");
  if (!responseId) return null;
  const record: JsonObject = {
    response_id: responseId,
    token: readString(item, "token") ?? null,
    landing_id: readString(item, "landing_id") ?? null,
    landed_at: readString(item, "landed_at") ?? null,
    submitted_at: readString(item, "submitted_at") ?? null,
    metadata: isObject(item.metadata) ? item.metadata : {},
    hidden: isObject(item.hidden) ? item.hidden : {},
    calculated: isObject(item.calculated) ? item.calculated : {},
    variables: Array.isArray(item.variables) ? toJsonValue(item.variables) : [],
  };
  if (Array.isArray(item.answers)) {
    for (const answer of item.answers) {
      if (!isObject(answer)) continue;
      const field = isObject(answer.field) ? answer.field : undefined;
      const ref = readString(field, "ref");
      const id = readString(field, "id");
      const column = (ref ? columns.byRef.get(ref) : undefined) ?? (id ? columns.byId.get(id) : undefined);
      if (!column) continue;
      record[column.name] = answerValue(answer, column);
    }
  }
  return record;
}

function delay(ms: number, signal: AbortSignal): Promise<void> {
  if (ms <= 0) return Promise.resolve();
  if (signal.aborted) return Promise.reject(new CancelledError());
  const { promise, resolve, reject } = Promise.withResolvers<void>();
  let timer: NodeJS.Timeout | undefined;
  const onAbort = (): void => {
    clearTimeout(timer);
    reject(new CancelledError());
  };
  timer = setTimeout(() => {
    signal.removeEventListener("abort", onAbort);
    resolve();
  }, ms);
  signal.addEventListener("abort", onAbort, { once: true });
  return promise;
}

interface Throttle {
  wait(signal: AbortSignal): Promise<void>;
}

function createThrottle(intervalMs: number): Throttle {
  let lastRequestAt = 0;
  return {
    async wait(signal) {
      if (intervalMs > 0) {
        const remaining = lastRequestAt + intervalMs - Date.now();
        if (remaining > 0) await delay(remaining, signal);
      }
      lastRequestAt = Date.now();
    },
  };
}

class TypeformNotFoundError extends ConnectorError {
  readonly detail: string;

  constructor(url: URL, detail: string) {
    const location = `${url.origin}${url.pathname}`;
    super(
      "config",
      detail
        ? `Typeform resource not found (HTTP 404): ${location} (${detail})`
        : `Typeform resource not found (HTTP 404): ${location}`,
    );
    this.detail = detail;
  }
}

class TypeformFormNotFoundError extends ConnectorError {
  constructor(formId: string, url: URL, detail: string) {
    const location = `${url.origin}${url.pathname}`;
    const diagnostic = detail ? ` Request: ${location} (${detail}).` : ` Request: ${location}.`;
    super(
      "config",
      `Typeform form "${formId}" was not found (HTTP 404). Confirm the form ID or URL (for example https://form.typeform.com/to/u6nXL7) and that the token can access it. The token's Typeform user must also have access to the form's workspace.${diagnostic}`,
    );
  }
}

class TypeformWorkspaceNotFoundError extends ConnectorError {
  constructor(workspaceId: string, url: URL, detail: string) {
    const location = `${url.origin}${url.pathname}`;
    const diagnostic = detail ? ` Request: ${location} (${detail}).` : ` Request: ${location}.`;
    super(
      "config",
      `Typeform workspace "${workspaceId}" was not found (HTTP 404). Confirm the workspace ID and that the token can access it.${diagnostic}`,
    );
  }
}

async function responseText(response: Response): Promise<string> {
  const text = await response.text();
  if (!text) return response.statusText;
  try {
    const payload = JSON.parse(text) as JsonValue;
    if (isObject(payload)) {
      const code = readString(payload, "code");
      const description = readString(payload, "description");
      const detail = [code, description].filter(Boolean).join(": ");
      if (detail) return detail;
    }
  } catch {
    // Fall through to the raw body.
  }
  return text.slice(0, 300);
}

async function requestJson(
  url: URL,
  config: TypeformConfig,
  ctx: ConnectorContext,
  throttle: Throttle,
): Promise<JsonValue> {
  await assertSafeOutboundUrl(url, {
    allowPrivateNetwork: connectorAllowsPrivateNetwork(),
    label: "Typeform API URL",
  });
  let lastError: unknown;
  for (let attempt = 0; attempt < 4; attempt++) {
    if (ctx.signal.aborted) throw new CancelledError();
    await throttle.wait(ctx.signal);
    let response: Response;
    try {
      const signal = AbortSignal.any([ctx.signal, AbortSignal.timeout(config.timeout_ms)]);
      response = await fetch(url, {
        method: "GET",
        headers: { accept: "application/json", authorization: `Bearer ${config.token}` },
        redirect: "manual",
        signal,
      });
    } catch (error) {
      lastError = error;
      if (ctx.signal.aborted) throw new CancelledError();
      if (attempt === 3) break;
      await delay(500 * 2 ** attempt, ctx.signal);
      continue;
    }
    if (response.status >= 300 && response.status < 400) {
      await response.body?.cancel().catch(() => undefined);
      throw new ConnectorError("config", "Typeform redirects are not followed");
    }
    if (response.status === 401) {
      throw new ConnectorError(
        "config",
        `Typeform rejected the access token (HTTP 401): ${await responseText(response)}`,
      );
    }
    if (response.status === 403) {
      throw new ConnectorError(
        "config",
        `Typeform token is missing a required scope (HTTP 403): ${await responseText(response)}`,
      );
    }
    if (response.status === 404) {
      throw new TypeformNotFoundError(url, await responseText(response));
    }
    if (response.status === 429 || response.status >= 500) {
      lastError = new Error(`HTTP ${response.status} for ${url.pathname}`);
      if (attempt === 3) break;
      const retryAfter = Number(response.headers.get("retry-after"));
      const backoff =
        Number.isFinite(retryAfter) && retryAfter >= 0 ? retryAfter * 1000 : 500 * 2 ** attempt;
      await delay(Math.min(backoff, 10_000), ctx.signal);
      continue;
    }
    if (!response.ok) {
      throw new ConnectorError(
        "config",
        `Typeform request failed (HTTP ${response.status}): ${await responseText(response)}`,
      );
    }
    try {
      return (await response.json()) as JsonValue;
    } catch (error) {
      throw new ConnectorError("config", `invalid JSON from Typeform ${url.pathname}: ${errorMessage(error)}`);
    }
  }
  throw new ConnectorError("transient", `Typeform request failed after retries: ${errorMessage(lastError)}`, {
    cause: lastError,
  });
}

interface TypeformFormSummary {
  id: string;
  title: string;
  workspaceId?: string;
  workspaceName?: string;
}

interface TypeformWorkspaceSummary {
  id: string;
  name: string;
  formCount?: number;
}

function formCountOf(item: JsonObject): number | undefined {
  const forms = isObject(item.forms) ? item.forms : undefined;
  return forms && typeof forms.count === "number" ? forms.count : undefined;
}

async function listFormSummaries(
  config: TypeformConfig,
  ctx: ConnectorContext,
  throttle: Throttle,
  workspaceId?: string,
): Promise<TypeformFormSummary[]> {
  const forms: TypeformFormSummary[] = [];
  const seen = new Set<string>();
  for (let page = 1; page <= config.max_pages; page++) {
    const url = apiUrl(config, "/forms");
    url.searchParams.set("page_size", String(FORMS_PAGE_SIZE));
    url.searchParams.set("page", String(page));
    url.searchParams.set("sort_by", "created_at");
    url.searchParams.set("order_by", "asc");
    if (workspaceId) url.searchParams.set("workspace_id", workspaceId);
    const items = responseItems(await requestJson(url, config, ctx, throttle));
    for (const item of items) {
      const id = readString(item, "id");
      if (!id || seen.has(id)) continue;
      seen.add(id);
      forms.push({ id, title: readString(item, "title") ?? id });
    }
    if (items.length < FORMS_PAGE_SIZE) break;
  }
  return forms;
}

async function listWorkspaceSummaries(
  config: TypeformConfig,
  ctx: ConnectorContext,
  throttle: Throttle,
): Promise<TypeformWorkspaceSummary[]> {
  const workspaces: TypeformWorkspaceSummary[] = [];
  const seen = new Set<string>();
  for (let page = 1; page <= config.max_pages; page++) {
    const url = apiUrl(config, "/workspaces");
    url.searchParams.set("page_size", String(FORMS_PAGE_SIZE));
    url.searchParams.set("page", String(page));
    const items = responseItems(await requestJson(url, config, ctx, throttle));
    for (const item of items) {
      const id = readString(item, "id");
      if (!id || seen.has(id)) continue;
      seen.add(id);
      const workspace: TypeformWorkspaceSummary = {
        id,
        name: readString(item, "name") ?? id,
      };
      const formCount = formCountOf(item);
      if (formCount !== undefined) workspace.formCount = formCount;
      workspaces.push(workspace);
    }
    if (items.length < FORMS_PAGE_SIZE) break;
  }
  return workspaces;
}

async function listFormsInWorkspaces(
  config: TypeformConfig,
  ctx: ConnectorContext,
  throttle: Throttle,
): Promise<TypeformFormSummary[]> {
  const forms: TypeformFormSummary[] = [];
  const seen = new Set<string>();
  for (const workspaceId of config.workspace_ids) {
    for (const form of await listFormSummaries(config, ctx, throttle, workspaceId)) {
      if (seen.has(form.id)) continue;
      seen.add(form.id);
      forms.push(form);
    }
  }
  return forms;
}

async function listFormIds(
  config: TypeformConfig,
  ctx: ConnectorContext,
  throttle: Throttle,
): Promise<string[]> {
  if (config.workspace_ids.length === 0 && config.form_ids.length > 0) {
    return [...new Set(config.form_ids)];
  }
  if (config.workspace_ids.length === 0) {
    return (await listFormSummaries(config, ctx, throttle)).map((form) => form.id);
  }
  const ids: string[] = [];
  const seen = new Set<string>();
  for (const id of config.form_ids) {
    if (seen.has(id)) continue;
    seen.add(id);
    ids.push(id);
  }
  for (const form of await listFormsInWorkspaces(config, ctx, throttle)) {
    if (seen.has(form.id)) continue;
    seen.add(form.id);
    ids.push(form.id);
  }
  return ids;
}

function workspaceOption(workspace: TypeformWorkspaceSummary): ConnectorOption {
  const formLabel =
    workspace.formCount === undefined
      ? workspace.id
      : `${workspace.formCount} form${workspace.formCount === 1 ? "" : "s"}`;
  return { value: workspace.id, label: workspace.name, description: formLabel };
}

function formOption(form: TypeformFormSummary): ConnectorOption {
  const description = form.workspaceName
    ? `${form.workspaceName} · ${form.id}`
    : form.id;
  return { value: form.id, label: form.title, description };
}

async function listFormOptions(
  config: TypeformConfig,
  ctx: ConnectorContext,
  throttle: Throttle,
): Promise<ConnectorOption[]> {
  let workspaces: TypeformWorkspaceSummary[] = [];
  try {
    workspaces = await listWorkspaceSummaries(config, ctx, throttle);
  } catch (error) {
    // Form selection should still work for tokens with only forms:read.
    if (config.workspace_ids.length > 0) throw error;
    const forms = await listFormSummaries(config, ctx, throttle);
    return forms.map(formOption);
  }
  if (workspaces.length === 0) {
    const forms = await listFormSummaries(config, ctx, throttle);
    return forms.map(formOption);
  }
  const selectedWorkspaces =
    config.workspace_ids.length > 0
      ? workspaces.filter((workspace) => config.workspace_ids.includes(workspace.id))
      : workspaces;
  const forms: TypeformFormSummary[] = [];
  const seen = new Set<string>();
  for (const workspace of selectedWorkspaces) {
    for (const form of await listFormSummaries(config, ctx, throttle, workspace.id)) {
      if (seen.has(form.id)) continue;
      seen.add(form.id);
      forms.push({ ...form, workspaceId: workspace.id, workspaceName: workspace.name });
    }
  }
  return forms.map(formOption);
}

async function listOptions(config: JsonObject, field: string): Promise<ConnectorOption[]> {
  if (field !== "workspace_ids" && field !== "form_ids") {
    throw new ConnectorError("config", `source-typeform does not support options for field "${field}"`);
  }
  const parsed = parseConfig({
    ...config,
    form_ids: [],
    workspace_ids: field === "workspace_ids" ? [] : (config.workspace_ids ?? []),
  });
  const controller = new AbortController();
  const ctx: ConnectorContext = {
    signal: controller.signal,
    logger: () => {},
    batchSize: FORMS_PAGE_SIZE,
  };
  const throttle = createThrottle(parsed.request_interval_ms);
  if (field === "workspace_ids") {
    return (await listWorkspaceSummaries(parsed, ctx, throttle)).map(workspaceOption);
  }
  return listFormOptions(parsed, ctx, throttle);
}

async function getForm(
  config: TypeformConfig,
  id: string,
  ctx: ConnectorContext,
  throttle: Throttle,
): Promise<TypeformForm> {
  const url = apiUrl(config, `/forms/${encodeURIComponent(id)}`);
  let payload: JsonValue;
  try {
    payload = await requestJson(url, config, ctx, throttle);
  } catch (error) {
    if (error instanceof TypeformNotFoundError) throw new TypeformFormNotFoundError(id, url, error.detail);
    throw error;
  }
  const form = parseForm(payload, id);
  if (!form) throw new ConnectorError("config", `Typeform returned an invalid form for "${id}"`);
  return form;
}

async function getWorkspace(
  config: TypeformConfig,
  id: string,
  ctx: ConnectorContext,
  throttle: Throttle,
): Promise<TypeformWorkspaceSummary> {
  const url = apiUrl(config, `/workspaces/${encodeURIComponent(id)}`);
  let payload: JsonValue;
  try {
    payload = await requestJson(url, config, ctx, throttle);
  } catch (error) {
    if (error instanceof TypeformNotFoundError) {
      throw new TypeformWorkspaceNotFoundError(id, url, error.detail);
    }
    throw error;
  }
  if (!isObject(payload)) {
    throw new ConnectorError("config", `Typeform returned an invalid workspace for "${id}"`);
  }
  const workspace: TypeformWorkspaceSummary = {
    id: readString(payload, "id") ?? id,
    name: readString(payload, "name") ?? id,
  };
  const formCount = formCountOf(payload);
  if (formCount !== undefined) workspace.formCount = formCount;
  return workspace;
}

async function check(config: JsonObject): Promise<CheckResult> {
  try {
    const parsed = parseConfig(config);
    const controller = new AbortController();
    const throttle = createThrottle(parsed.request_interval_ms);
    const ctx: ConnectorContext = { signal: controller.signal, logger: () => {}, batchSize: 1 };
    if (parsed.form_ids.length > 0) {
      // Validate every configured form ID/URL as well as the token so misconfiguration
      // surfaces during source setup instead of during stream discovery.
      for (const id of parsed.form_ids) {
        await getForm(parsed, id, ctx, throttle);
      }
    }
    if (parsed.workspace_ids.length > 0) {
      for (const id of parsed.workspace_ids) {
        await getWorkspace(parsed, id, ctx, throttle);
      }
    }
    if (parsed.form_ids.length > 0 || parsed.workspace_ids.length > 0) {
      return { status: "SUCCEEDED", message: "connection succeeded" };
    }
    const url = apiUrl(parsed, "/forms");
    url.searchParams.set("page_size", "1");
    await requestJson(url, parsed, ctx, throttle);
    return { status: "SUCCEEDED", message: "connection succeeded" };
  } catch (error) {
    return { status: "FAILED", message: errorMessage(error) };
  }
}

async function discover(config: JsonObject): Promise<Catalog> {
  const parsed = parseConfig(config);
  const controller = new AbortController();
  const ctx: ConnectorContext = {
    signal: controller.signal,
    logger: () => {},
    batchSize: parsed.page_size,
  };
  const throttle = createThrottle(parsed.request_interval_ms);
  const explicitIds = new Set(parsed.form_ids);
  const ids = await listFormIds(parsed, ctx, throttle);
  const streams: StreamSchema[] = [];
  let firstSkipped: TypeformFormNotFoundError | null = null;
  for (const id of ids) {
    try {
      const form = await getForm(parsed, id, ctx, throttle);
      streams.push(streamSchema(form, parsed.namespace));
    } catch (error) {
      // The account listed the form but this token cannot retrieve it (for example a
      // form in a workspace the token cannot access): skip it instead of failing the
      // whole catalog. Explicitly configured form IDs still fail loudly.
      if (!explicitIds.has(id) && error instanceof TypeformFormNotFoundError) {
        firstSkipped ??= error;
        ctx.logger("WARN", `skipping unreadable Typeform form ${id}: ${error.message}`);
        continue;
      }
      throw error;
    }
  }
  if (streams.length === 0 && firstSkipped) throw firstSkipped;
  return { streams };
}

async function* readStream(
  config: TypeformConfig,
  form: TypeformForm,
  stream: ConfiguredStream,
  state: StreamState | undefined,
  ctx: ConnectorContext,
  throttle: Throttle,
): AsyncGenerator<ReadBatch> {
  const columns = indexColumns(buildAnswerColumns(form.fields));
  const incremental = stream.syncMode.read === "incremental";
  let cursor: string | null = null;
  let after: string | null = null;
  if (incremental && isObject(state?.data)) {
    cursor = readString(state.data, "cursor") ?? null;
    after = readString(state.data, "token") ?? null;
  }
  const pageSize = Math.min(ctx.batchSize ?? config.page_size, MAX_RESPONSE_PAGE_SIZE);
  const endpoint = responsesUrl(config, form);

  for (let page = 0; page < config.max_pages; page++) {
    if (ctx.signal.aborted) throw new CancelledError();
    const url = new URL(endpoint);
    url.searchParams.set("page_size", String(pageSize));
    url.searchParams.set("sort", "submitted_at,asc");
    if (after) url.searchParams.set("after", after);
    else if (incremental && cursor) url.searchParams.set("since", cursor);

    const items = responseItems(await requestJson(url, config, ctx, throttle));
    if (items.length === 0) return;

    const records: RecordMessage[] = [];
    let lastToken = after;
    let lastCursor = cursor;
    for (const item of items) {
      const token = readString(item, "token") ?? null;
      if (after !== null && token === after) continue;
      const submittedAt = readString(item, "submitted_at") ?? null;
      if (incremental && !after && cursor && submittedAt) {
        const cursorTime = Date.parse(cursor);
        const submittedTime = Date.parse(submittedAt);
        if (Number.isFinite(cursorTime) && Number.isFinite(submittedTime) && submittedTime <= cursorTime) {
          continue;
        }
      }
      const data = flattenResponse(item, columns);
      if (!data) {
        ctx.logger("WARN", `skipping a response without an id in form ${form.id}`);
        continue;
      }
      records.push({
        stream: stream.name,
        namespace: stream.namespace,
        data: pickFields(data, stream.selectedFields),
        emittedAt: new Date().toISOString(),
      });
      if (token) lastToken = token;
      if (submittedAt) {
        const previous = lastCursor ? Date.parse(lastCursor) : Number.NaN;
        const next = Date.parse(submittedAt);
        if (lastCursor === null || (Number.isFinite(next) && (!Number.isFinite(previous) || next >= previous))) {
          lastCursor = submittedAt;
        }
      }
    }

    const nextState: StreamState = { version: 1, data: { cursor: lastCursor, token: lastToken } };
    if (records.length > 0) {
      yield { records, state: nextState };
    } else if (lastToken !== after || lastCursor !== cursor) {
      // Keep the cursor moving when a page contained only already-seen records.
      yield { records: [], state: nextState };
    }

    if (items.length < pageSize) return;
    if (!lastToken || lastToken === after) return;
    after = lastToken;
  }
}

async function* read(
  config: JsonObject,
  streams: ConfiguredStream[],
  states: Map<string, StreamState>,
  ctx: ConnectorContext,
): AsyncIterable<ReadBatch> {
  const parsed = parseConfig(config);
  const throttle = createThrottle(parsed.request_interval_ms);
  const forms = new Map<string, TypeformForm>();
  const selectedIds = new Set(parsed.form_ids);
  for (const stream of streams) {
    if (ctx.signal.aborted) throw new CancelledError();
    if (parsed.workspace_ids.length === 0 && selectedIds.size > 0 && !selectedIds.has(stream.name)) {
      throw new ConnectorError("config", `stream ${stream.name} is not listed in form_ids`);
    }
    let form = forms.get(stream.name);
    if (!form) {
      form = await getForm(parsed, stream.name, ctx, throttle);
      forms.set(stream.name, form);
    }
    const state = states.get(streamKey(stream.namespace, stream.name));
    yield* readStream(parsed, form, stream, state, ctx, throttle);
  }
}

export const sourceTypeform: SourceConnector = {
  spec,
  check,
  discover,
  listOptions,
  read,
};
