import type {
  Catalog,
  CheckResult,
  ConfiguredStream,
  ConnectorContext,
  JsonObject,
  JsonValue,
  ReadBatch,
  SourceConnector,
  StreamSchema,
  StreamState,
} from "../core/types.ts";
import { streamKey } from "../core/types.ts";
import { CancelledError, ConnectorError, errorMessage } from "../core/errors.ts";
import { pickFields, toJsonObject } from "../core/json.ts";
import { compareCursor, extractRecords, inferSchema, valueAt } from "./jsonpath.ts";
import { manifestToSpec, renderTemplate, renderValue, type Manifest, type ManifestStream } from "./manifest.ts";
import { assertSafeOutboundUrl, connectorAllowsPrivateNetwork, sameOrigin } from "../core/egress.ts";

interface ResponsePayload {
  payload: JsonValue;
  headers: Headers;
  records: JsonObject[];
}

interface AuthMaterial {
  headers: Record<string, string>;
  query: Record<string, string>;
}

function abortableSleep(ms: number, signal: AbortSignal): Promise<void> {
  if (ms <= 0) return Promise.resolve();
  if (signal.aborted) return Promise.reject(new CancelledError());
  const { promise, resolve, reject } = Promise.withResolvers<void>();
  const timer = setTimeout(resolve, ms);
  const onAbort = (): void => {
    clearTimeout(timer);
    reject(new CancelledError());
  };
  signal.addEventListener("abort", onAbort, { once: true });
  return promise.finally(() => signal.removeEventListener("abort", onAbort));
}

export function buildDeclarativeSource(manifest: Manifest): SourceConnector {
  let oauthToken: { value: string; expiresAt: number } | null = null;
  let lastRequestAt = 0;

  const spec = manifestToSpec(manifest);

  async function oauthAccessToken(
    config: JsonObject,
    stream: ManifestStream | undefined,
    signal: AbortSignal,
  ): Promise<string> {
    if (manifest.auth.type !== "oauth2") throw new ConnectorError("platform", "not an oauth2 connector");
    if (oauthToken && oauthToken.expiresAt > Date.now()) return oauthToken.value;
    const context = { config, stream };
    const body = new URLSearchParams({
      grant_type: "client_credentials",
      client_id: renderTemplate(manifest.auth.client_id, context),
      client_secret: renderTemplate(manifest.auth.client_secret, context),
    });
    if (manifest.auth.scopes.length > 0) body.set("scope", manifest.auth.scopes.join(" "));
    if (manifest.auth.audience) body.set("audience", renderTemplate(manifest.auth.audience, context));
    const tokenUrl = renderTemplate(manifest.auth.token_url, context);
    await assertSafeOutboundUrl(tokenUrl, {
      allowPrivateNetwork: connectorAllowsPrivateNetwork(),
      label: "OAuth token URL",
    });
    const response = await fetch(tokenUrl, {
      method: "POST",
      headers: { "content-type": "application/x-www-form-urlencoded", accept: "application/json" },
      body,
      redirect: "manual",
      signal: AbortSignal.any([signal, AbortSignal.timeout(manifest.timeout_ms)]),
    });
    if (!response.ok) {
      throw new ConnectorError("config", `oauth2 token request failed: HTTP ${response.status}`);
    }
    const payload = (await response.json()) as { access_token?: string; expires_in?: number };
    if (!payload.access_token) throw new ConnectorError("config", "oauth2 response did not include access_token");
    const ttl = Math.max(30, (payload.expires_in ?? 3600) - 60);
    oauthToken = { value: payload.access_token, expiresAt: Date.now() + ttl * 1000 };
    return payload.access_token;
  }

  async function authMaterial(
    config: JsonObject,
    stream: ManifestStream | undefined,
    signal: AbortSignal,
  ): Promise<AuthMaterial> {
    const context = { config, stream };
    const auth = manifest.auth;
    if (auth.type === "none") return { headers: {}, query: {} };
    if (auth.type === "bearer") {
      return { headers: { authorization: `Bearer ${renderTemplate(auth.token, context)}` }, query: {} };
    }
    if (auth.type === "basic") {
      const encoded = Buffer.from(
        `${renderTemplate(auth.username, context)}:${renderTemplate(auth.password, context)}`,
      ).toString("base64");
      return { headers: { authorization: `Basic ${encoded}` }, query: {} };
    }
    if (auth.type === "api_key") {
      const value = renderTemplate(auth.value, context);
      return auth.in === "query" ? { headers: {}, query: { [auth.name]: value } } : { headers: { [auth.name]: value }, query: {} };
    }
    const token = await oauthAccessToken(config, stream, signal);
    return { headers: { authorization: `Bearer ${token}` }, query: {} };
  }

  async function request(
    config: JsonObject,
    stream: ManifestStream,
    params: Record<string, string | number>,
    ctx: ConnectorContext,
    options: { urlOverride?: string; allowAuthRetry?: boolean } = {},
  ): Promise<ResponsePayload> {
    const context = { config, stream };
    const baseUrl = manifest.base_url
      ? renderTemplate(manifest.base_url, context)
      : typeof config.base_url === "string"
        ? config.base_url
        : undefined;
    if (!baseUrl) {
      throw new ConnectorError("config", "connector config must provide base_url (or the manifest must define it)");
    }
    const rawPath = renderTemplate(stream.path, context);
    const base = new URL(baseUrl.endsWith("/") ? baseUrl : `${baseUrl}/`);
    const url = new URL(options.urlOverride ?? rawPath.replace(/^\//, ""), base);
    if (!sameOrigin(url, base)) {
      throw new ConnectorError("config", "connector requests and pagination links must stay on the configured origin");
    }
    await assertSafeOutboundUrl(url, {
      allowPrivateNetwork: connectorAllowsPrivateNetwork(),
      label: "connector URL",
    });
    for (const [key, value] of Object.entries(stream.query)) {
      url.searchParams.set(key, renderTemplate(String(value), context));
    }
    for (const [key, value] of Object.entries(params)) {
      if (value !== undefined && value !== null && value !== "") url.searchParams.set(key, String(value));
    }
    const auth = await authMaterial(config, stream, ctx.signal);
    for (const [key, value] of Object.entries(auth.query)) url.searchParams.set(key, value);

    const headers: Record<string, string> = { accept: "application/json", ...auth.headers };
    for (const [key, value] of Object.entries(stream.headers)) headers[key] = renderTemplate(value, context);

    let body: string | undefined;
    if (stream.method === "POST" && stream.body !== undefined) {
      const rendered = renderValue(stream.body, context);
      body = typeof rendered === "string" ? rendered : JSON.stringify(rendered);
      headers["content-type"] ??= "application/json";
    }

    const rpm = manifest.rate_limit_per_minute;
    if (rpm) {
      const interval = 60_000 / rpm;
      const wait = interval - (Date.now() - lastRequestAt);
      if (wait > 0) await abortableSleep(wait, ctx.signal);
    }

    let lastError: unknown;
    for (let attempt = 0; attempt < 4; attempt++) {
      if (ctx.signal.aborted) throw new CancelledError();
      lastRequestAt = Date.now();
      let response: Response;
      try {
        response = await fetch(url, {
          method: stream.method,
          headers,
          body,
          redirect: "manual",
          signal: AbortSignal.any([ctx.signal, AbortSignal.timeout(manifest.timeout_ms)]),
        });
      } catch (error) {
        if (ctx.signal.aborted) throw new CancelledError();
        lastError = error;
        await abortableSleep(250 * 2 ** attempt, ctx.signal);
        continue;
      }

      if (response.status >= 300 && response.status < 400) {
        await response.body?.cancel().catch(() => undefined);
        throw new ConnectorError("config", `HTTP redirects are not followed for ${stream.name}`);
      }
      if (response.status === 401 && manifest.auth.type === "oauth2" && options.allowAuthRetry !== false) {
        oauthToken = null;
        return request(config, stream, params, ctx, { urlOverride: options.urlOverride, allowAuthRetry: false });
      }
      if (response.status === 429 || response.status >= 500) {
        lastError = new Error(`HTTP ${response.status} for ${url.pathname}`);
        const retryAfter = Number(response.headers.get("retry-after"));
        const delay = Number.isFinite(retryAfter) ? retryAfter * 1000 : 500 * 2 ** attempt;
        await abortableSleep(Math.min(delay, 10_000), ctx.signal);
        continue;
      }
      if (!response.ok) {
        const detail = (await response.text()).slice(0, 300);
        throw new ConnectorError(
          response.status >= 400 && response.status < 500 ? "config" : "transient",
          `HTTP ${response.status} for ${stream.name} (${url.pathname}): ${detail}`,
        );
      }
      let payload: JsonValue;
      try {
        payload = (await response.json()) as JsonValue;
      } catch (error) {
        throw new ConnectorError("config", `invalid JSON from ${url.pathname}: ${errorMessage(error)}`);
      }
      return { payload, headers: response.headers, records: extractRecords(payload, stream.records) };
    }
    throw new ConnectorError("transient", `request failed after retries: ${errorMessage(lastError)}`, {
      cause: lastError,
    });
  }

  function streamSchema(stream: ManifestStream, sample: JsonObject[]): JsonSchemaLike {
    if (stream.schema) return stream.schema as JsonSchemaLike;
    return inferSchema(sample.slice(0, 100));
  }

  return {
    spec,
    async check(config: JsonObject): Promise<CheckResult> {
      const stream = manifest.streams[0]!;
      const controller = new AbortController();
      try {
        await request(config, stream, {}, { signal: controller.signal, logger: () => {}, batchSize: 100 });
        return { status: "SUCCEEDED", message: "connection succeeded" };
      } catch (error) {
        return { status: "FAILED", message: errorMessage(error) };
      }
    },
    async discover(config: JsonObject): Promise<Catalog> {
      const controller = new AbortController();
      const streams: StreamSchema[] = [];
      for (const stream of manifest.streams) {
        const response = await request(config, stream, {}, {
          signal: controller.signal,
          logger: () => {},
          batchSize: 100,
        });
        streams.push({
          name: stream.name,
          namespace: stream.namespace,
          jsonSchema: streamSchema(stream, response.records),
          primaryKey: stream.primary_key.length > 0 ? [stream.primary_key] : [],
          cursorFields: stream.cursor ? [stream.cursor.field] : [],
          supportedReadModes: stream.cursor ? ["full_refresh", "incremental"] : ["full_refresh"],
          isResumable: false,
        });
      }
      return { streams };
    },
    async *read(
      config: JsonObject,
      streams: ConfiguredStream[],
      states: Map<string, StreamState>,
      ctx: ConnectorContext,
    ): AsyncIterable<ReadBatch> {
      for (const configured of streams) {
        if (ctx.signal.aborted) throw new CancelledError();
        const definition = manifest.streams.find(
          (candidate) => candidate.name === configured.name && candidate.namespace === configured.namespace,
        );
        if (!definition) throw new ConnectorError("config", `stream ${configured.name} is not in the manifest`);

        const stored = states.get(streamKey(configured.namespace, configured.name));
        const storedObject =
          stored?.data && typeof stored.data === "object" && !Array.isArray(stored.data)
            ? (stored.data as {
                cursor?: JsonValue;
                full_refresh?: { page?: number; offset?: number; next?: JsonValue; url?: string; done?: boolean };
              })
            : undefined;
        const incremental = configured.syncMode.read === "incremental" && definition.cursor !== undefined;
        let cursorValue: JsonValue | undefined = incremental ? storedObject?.cursor : undefined;
        const cursorParamValue = cursorValue;

        const pagination = definition.pagination;
        let page = pagination.type === "page" ? pagination.start : 1;
        let offset = 0;
        let nextCursor: JsonValue | undefined;
        let urlOverride: string | undefined;

        const resumable = storedObject?.full_refresh;
        if (!incremental && resumable && !resumable.done) {
          if (pagination.type === "page" && typeof resumable.page === "number") page = resumable.page;
          if (pagination.type === "offset" && typeof resumable.offset === "number") offset = resumable.offset;
          if (pagination.type === "cursor" && resumable.next !== undefined) nextCursor = resumable.next;
          if (pagination.type === "link_header" && typeof resumable.url === "string") urlOverride = resumable.url;
        }
        const doneState =
          !incremental && pagination.type !== "none"
            ? { version: 1, data: { full_refresh: { done: true } } }
            : null;

        for (let iteration = 0; iteration < manifest.max_pages; iteration++) {
          if (ctx.signal.aborted) throw new CancelledError();
          const params: Record<string, string | number> = {};
          if (incremental && definition.cursor && cursorParamValue !== undefined) {
            params[definition.cursor.param] = String(cursorParamValue);
          }
          if (pagination.type === "page") {
            params[pagination.param] = page;
            if (pagination.size_param) params[pagination.size_param] = pagination.size;
          } else if (pagination.type === "offset") {
            params[pagination.param] = offset;
            if (pagination.size_param) params[pagination.size_param] = pagination.size;
          } else if (pagination.type === "cursor" && nextCursor !== undefined) {
            params[pagination.param] = String(nextCursor);
            if (pagination.size_param) params[pagination.size_param] = pagination.size;
          }

          const response = await request(config, definition, params, ctx, { urlOverride });
          let records = response.records;

          if (incremental && definition.cursor && cursorParamValue !== undefined) {
            records = records.filter((record) => {
              const value = valueAt(record, definition.cursor!.field);
              if (value === undefined || value === null) return false;
              return compareCursor(value, cursorValue!, definition.cursor!.type) > 0;
            });
          }
          if (records.length === 0) {
            if (doneState) yield { records: [], state: doneState };
            return;
          }

          if (incremental && definition.cursor) {
            for (const record of records) {
              const value = valueAt(record, definition.cursor.field);
              if (value === undefined || value === null) continue;
              if (cursorValue === undefined || compareCursor(value, cursorValue, definition.cursor.type) > 0) {
                cursorValue = value;
              }
            }
          }

          const batchRecords = records.map((record) => ({
            stream: configured.name,
            namespace: configured.namespace,
            data: pickFields(toJsonObject(record), configured.selectedFields),
            emittedAt: new Date().toISOString(),
          }));

          let stop = false;
          let fullState: Record<string, JsonValue> | null = null;
          if (pagination.type === "none") {
            stop = true;
          } else if (pagination.type === "page") {
            stop = records.length < pagination.size;
            fullState = { page: page + 1 };
          } else if (pagination.type === "offset") {
            stop = records.length < pagination.size;
            fullState = { offset: offset + records.length };
          } else if (pagination.type === "cursor") {
            const next = valueAt(response.payload, pagination.next);
            stop = next === undefined || next === null || next === "";
            fullState = { next: (next ?? null) as JsonValue };
            if (!stop) nextCursor = next;
          } else {
            const link = response.headers.get("link");
            const nextUrl = link?.match(/<([^>]+)>\s*;\s*rel="?next"?/i)?.[1] ?? null;
            stop = !nextUrl;
            fullState = { url: nextUrl };
            if (nextUrl) urlOverride = nextUrl;
          }

          yield {
            records: batchRecords,
            state:
              incremental && definition.cursor
                ? { version: 1, data: { cursor: (cursorValue ?? null) as JsonValue } }
                : fullState
                  ? { version: 1, data: { full_refresh: fullState } }
                  : null,
          };

          if (stop) {
            if (doneState) yield { records: [], state: doneState };
            return;
          }
          if (pagination.type === "page") page += 1;
          else if (pagination.type === "offset") offset += records.length;
        }
        throw new ConnectorError("platform", `stream ${configured.name}: exceeded max_pages (${manifest.max_pages})`);
      }
    },
  };
}

type JsonSchemaLike = StreamSchema["jsonSchema"];
