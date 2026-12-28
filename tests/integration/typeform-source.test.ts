import { afterAll, beforeAll, beforeEach, describe, expect, it } from "bun:test";
import { sourceTypeform } from "../../src/connectors/source-typeform.ts";
import { buildConfiguredStream } from "../../src/core/catalog.ts";
import type { ConfiguredStream, JsonObject, StreamSchema, StreamState } from "../../src/core/types.ts";
import { streamKey } from "../../src/core/types.ts";

interface FakeForm {
  id: string;
  title: string;
  fields: Array<{ id: string; ref?: string; title?: string; type?: string }>;
}

const forms: FakeForm[] = [
  {
    id: "form-a",
    title: "Customer survey",
    fields: [
      { id: "fld_name", ref: "name", title: "Name", type: "short_text" },
      { id: "fld_age", ref: "age", title: "Age", type: "number" },
      { id: "fld_happy", title: "Happy", type: "yes_no" },
      { id: "fld_plan", ref: "plan", title: "Plan", type: "multiple_choice" },
    ],
  },
  {
    id: "form-b",
    title: "Partner form",
    fields: [{ id: "fld_role", ref: "role", title: "Role", type: "dropdown" }],
  },
];

const workspaces = [
  { id: "ws-marketing", name: "Marketing", formIds: ["form-a", "ghost-form"] },
  { id: "ws-partners", name: "Partners", formIds: ["form-b"] },
];
const formWorkspace: Record<string, string> = {
  "form-a": "ws-marketing",
  "ghost-form": "ws-marketing",
  "form-b": "ws-partners",
};

const responses: Record<string, JsonObject[]> = {
  "form-a": [
    {
      response_id: "r1",
      token: "t1",
      landing_id: "l1",
      landed_at: "2026-01-01T09:59:00Z",
      submitted_at: "2026-01-01T10:00:00Z",
      answers: [
        { type: "text", field: { id: "fld_name", ref: "name" }, text: "Alice" },
        { type: "number", field: { id: "fld_age", ref: "age" }, number: 30 },
        { type: "boolean", field: { id: "fld_happy" }, boolean: true },
        { type: "choice", field: { id: "fld_plan", ref: "plan" }, choice: { label: "Pro" } },
      ],
    },
    {
      response_id: "r2",
      token: "t2",
      landed_at: "2026-01-01T10:00:30Z",
      submitted_at: "2026-01-01T10:01:00Z",
      answers: [
        { type: "text", field: { id: "fld_name", ref: "name" }, text: "Bob" },
        { type: "number", field: { id: "fld_age", ref: "age" }, number: 41 },
        { type: "boolean", field: { id: "fld_happy" }, boolean: false },
        { type: "choice", field: { id: "fld_plan", ref: "plan" }, choice: { label: "Free" } },
      ],
    },
    {
      token: "t3",
      landed_at: "2026-01-01T10:01:30Z",
      submitted_at: "2026-01-01T10:02:00Z",
      answers: [
        { type: "text", field: { id: "fld_name", ref: "name" }, text: "Cara" },
        { type: "number", field: { id: "fld_age", ref: "age" }, number: 25 },
        { type: "boolean", field: { id: "fld_happy" }, boolean: true },
      ],
    },
  ],
  "form-b": [
    {
      response_id: "r4",
      token: "t4",
      submitted_at: "2026-01-02T10:00:00Z",
      answers: [{ type: "text", field: { id: "fld_role", ref: "role" }, text: "Partner" }],
    },
  ],
};

let server: Bun.Server<undefined>;
let baseUrl: string;
let requests: string[] = [];
const previousPrivateNetwork = process.env.GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK;

function config(extra: Record<string, unknown> = {}): JsonObject {
  return {
    token: "test-token",
    base_url: baseUrl,
    page_size: 2,
    request_interval_ms: 0,
    ...extra,
  };
}

function makeStream(
  catalogStreams: StreamSchema[],
  read: "full_refresh" | "incremental",
  name = "form-a",
): ConfiguredStream {
  const discovered = catalogStreams.find((stream) => stream.name === name);
  if (!discovered) throw new Error(`${name} was not discovered`);
  return buildConfiguredStream({
    discovered,
    syncMode: { read, write: "append" },
    cursor: read === "incremental" ? "submitted_at" : null,
  });
}

async function readBatches(
  stream: ConfiguredStream,
  state?: StreamState,
  extra: Record<string, unknown> = {},
) {
  const states = new Map<string, StreamState>();
  if (state) states.set(streamKey(stream.namespace, stream.name), state);
  const batches: Array<{ records: JsonObject[]; state: JsonObject | null }> = [];
  for await (const batch of sourceTypeform.read(config(extra), [stream], states, {
    signal: new AbortController().signal,
    logger: () => {},
    batchSize: 2,
  })) {
    batches.push({
      records: batch.records.map((record) => record.data),
      state: batch.state && typeof batch.state.data === "object" && !Array.isArray(batch.state.data)
        ? (batch.state.data as JsonObject)
        : null,
    });
  }
  return batches;
}

describe("Typeform source", () => {
  beforeAll(() => {
    process.env.GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK = "true";
    server = Bun.serve({
      port: 0,
      fetch(request) {
        const url = new URL(request.url);
        requests.push(`${request.method} ${url.pathname}${url.search}`);
        if (request.headers.get("authorization") !== "Bearer test-token") {
          return Response.json({ code: "unauthorized", description: "Invalid access token" }, { status: 401 });
        }

        if (url.pathname === "/forms") {
          const page = Number(url.searchParams.get("page") ?? "1");
          const size = Number(url.searchParams.get("page_size") ?? "200");
          const start = (page - 1) * size;
          const workspaceId = url.searchParams.get("workspace_id");
          // Include a form the account lists but the token cannot retrieve: discovery
          // should skip it instead of failing the whole catalog.
          const listed = [...forms, { id: "ghost-form", title: "Unreadable form" }].filter(
            (form) => !workspaceId || formWorkspace[form.id] === workspaceId,
          );
          return Response.json({
            total_items: listed.length,
            page_count: 1,
            items: listed.slice(start, start + size).map((form) => ({
              id: form.id,
              title: form.title,
            })),
          });
        }

        if (url.pathname === "/workspaces") {
          const page = Number(url.searchParams.get("page") ?? "1");
          const size = Number(url.searchParams.get("page_size") ?? "200");
          const start = (page - 1) * size;
          return Response.json({
            total_items: workspaces.length,
            page_count: 1,
            items: workspaces.slice(start, start + size).map((workspace) => ({
              id: workspace.id,
              name: workspace.name,
              forms: { count: workspace.formIds.length },
            })),
          });
        }

        const workspaceMatch = /^\/workspaces\/([^/]+)$/.exec(url.pathname);
        if (workspaceMatch) {
          const workspace = workspaces.find((candidate) => candidate.id === workspaceMatch[1]);
          if (!workspace) {
            return Response.json({ code: "NOT_FOUND", description: "Workspace not found" }, { status: 404 });
          }
          return Response.json({
            id: workspace.id,
            name: workspace.name,
            forms: { count: workspace.formIds.length },
          });
        }

        const formMatch = /^\/forms\/([^/]+)$/.exec(url.pathname);
        if (formMatch) {
          const form = forms.find((candidate) => candidate.id === formMatch[1]);
          if (!form) {
            return Response.json({ code: "NOT_EXISTING_ID", description: "None" }, { status: 404 });
          }
          return Response.json(form);
        }

        const responseMatch = /^\/forms\/([^/]+)\/responses$/.exec(url.pathname);
        if (responseMatch) {
          const after = url.searchParams.get("after");
          const before = url.searchParams.get("before");
          if ((after || before) && url.searchParams.get("sort")) {
            return Response.json(
              { code: "BAD_REQUEST", description: "can't use before/after param together with sort" },
              { status: 400 },
            );
          }
          let items = [...(responses[responseMatch[1]!] ?? [])];
          if (after) {
            const index = items.findIndex((item) => item.token === after);
            items = index >= 0 ? items.slice(index + 1) : items;
          }
          const since = url.searchParams.get("since");
          if (since) {
            items = items.filter((item) => Date.parse(String(item.submitted_at)) >= Date.parse(since));
          }
          const size = Number(url.searchParams.get("page_size") ?? "200");
          return Response.json({ total_items: items.length, page_count: 1, items: items.slice(0, size) });
        }

        return new Response("not found", { status: 404 });
      },
    });
    baseUrl = `http://127.0.0.1:${server.port}`;
  });

  beforeEach(() => {
    requests = [];
  });

  afterAll(() => {
    server?.stop(true);
    if (previousPrivateNetwork === undefined) delete process.env.GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK;
    else process.env.GASBYTE_CONNECTOR_ALLOW_PRIVATE_NETWORK = previousPrivateNetwork;
  });

  it("checks the personal access token", async () => {
    const ok = await sourceTypeform.check(config());
    expect(ok.status).toBe("SUCCEEDED");

    const failed = await sourceTypeform.check(config({ token: "bad-token" }));
    expect(failed.status).toBe("FAILED");
    expect(failed.message).toContain("401");
  });

  it("discovers every form with a response schema", async () => {
    const catalog = await sourceTypeform.discover(config());
    expect(catalog.streams.map((stream) => stream.name)).toEqual(["form-a", "form-b"]);

    const formA = catalog.streams.find((stream) => stream.name === "form-a")!;
    expect(formA.namespace).toBe("typeform");
    expect(formA.primaryKey).toEqual([["response_id"]]);
    expect(formA.cursorFields).toEqual(["submitted_at"]);
    expect(formA.supportedReadModes).toEqual(["full_refresh", "incremental"]);
    expect(formA.jsonSchema.properties?.response_id).toEqual({ type: "string", description: "Stable response identifier" });
    expect(formA.jsonSchema.properties?.name).toEqual({ type: "string", title: "Name" });
    expect(formA.jsonSchema.properties?.age).toEqual({ type: "number", title: "Age" });
    expect(formA.jsonSchema.properties?.fld_happy).toEqual({ type: "boolean", title: "Happy" });
    expect(formA.jsonSchema.properties?.plan).toEqual({ type: "string", title: "Plan" });
    expect(formA.jsonSchema.title).toBe("Customer survey");
  });

  it("discovers only configured form ids without listing the account", async () => {
    const catalog = await sourceTypeform.discover(config({ form_ids: ["form-b"] }));
    expect(catalog.streams.map((stream) => stream.name)).toEqual(["form-b"]);
    expect(requests.some((request) => request.startsWith("GET /forms?") || request === "GET /forms")).toBe(false);
  });

  it("lists selectable forms with their workspace table for source setup", async () => {
    const options = await sourceTypeform.listOptions!(config({ form_ids: ["form-a"] }), "form_ids");
    expect(options).toEqual([
      {
        value: "form-a",
        label: "Customer survey",
        description: "Marketing · form-a",
        workspaceId: "ws-marketing",
      },
      {
        value: "ghost-form",
        label: "Unreadable form",
        description: "Marketing · ghost-form",
        workspaceId: "ws-marketing",
      },
      {
        value: "form-b",
        label: "Partner form",
        description: "Partners · form-b",
        workspaceId: "ws-partners",
      },
    ]);
    expect(requests.some((request) => request.startsWith("GET /workspaces?"))).toBe(true);
    expect(
      requests.some(
        (request) => request.startsWith("GET /forms?") && request.includes("workspace_id=ws-marketing"),
      ),
    ).toBe(true);
    await expect(sourceTypeform.listOptions!(config(), "token")).rejects.toThrow(
      /does not support options/,
    );
  });

  it("lists selectable workspaces with form counts for source setup", async () => {
    const options = await sourceTypeform.listOptions!(config(), "workspace_ids");
    expect(options).toEqual([
      { value: "ws-marketing", label: "Marketing", description: "2 forms" },
      { value: "ws-partners", label: "Partners", description: "1 form" },
    ]);
    expect(requests.every((request) => request.startsWith("GET /workspaces?"))).toBe(true);
  });

  it("lists all form options even when workspaces are selected", async () => {
    const options = await sourceTypeform.listOptions!(
      config({ workspace_ids: ["ws-partners"] }),
      "form_ids",
    );
    expect(options).toEqual([
      {
        value: "form-a",
        label: "Customer survey",
        description: "Marketing · form-a",
        workspaceId: "ws-marketing",
      },
      {
        value: "ghost-form",
        label: "Unreadable form",
        description: "Marketing · ghost-form",
        workspaceId: "ws-marketing",
      },
      {
        value: "form-b",
        label: "Partner form",
        description: "Partners · form-b",
        workspaceId: "ws-partners",
      },
    ]);
    expect(requests.some((request) => request.includes("workspace_id=ws-marketing"))).toBe(true);
    expect(requests.some((request) => request.includes("workspace_id=ws-partners"))).toBe(true);
  });

  it("discovers every form in the selected workspaces", async () => {
    const catalog = await sourceTypeform.discover(config({ workspace_ids: ["ws-marketing"] }));
    expect(catalog.streams.map((stream) => stream.name)).toEqual(["form-a"]);
    expect(
      requests.some(
        (request) => request.startsWith("GET /forms?") && request.includes("workspace_id=ws-marketing"),
      ),
    ).toBe(true);
  });

  it("combines explicit forms with forms from selected workspaces", async () => {
    const catalog = await sourceTypeform.discover(
      config({ workspace_ids: ["ws-partners"], form_ids: ["form-a"] }),
    );
    expect(catalog.streams.map((stream) => stream.name)).toEqual(["form-a", "form-b"]);
    expect(requests).toContain("GET /forms/form-a");
    expect(
      requests.some(
        (request) => request.startsWith("GET /forms?") && request.includes("workspace_id=ws-partners"),
      ),
    ).toBe(true);
  });

  it("validates configured workspaces during check", async () => {
    const ok = await sourceTypeform.check(config({ workspace_ids: ["ws-partners"] }));
    expect(ok.status).toBe("SUCCEEDED");
    expect(requests).toEqual(["GET /workspaces/ws-partners"]);

    requests = [];
    const failed = await sourceTypeform.check(config({ workspace_ids: ["missing-ws"] }));
    expect(failed.status).toBe("FAILED");
    expect(failed.message).toContain("missing-ws");
    expect(failed.message).toContain("404");
    expect(failed.message).toContain(`${baseUrl}/workspaces/missing-ws`);
    expect(requests).toEqual(["GET /workspaces/missing-ws"]);
  });

  it("accepts form URLs and trims form identifiers", async () => {
    const catalog = await sourceTypeform.discover(
      config({
        form_ids: [
          "https://form.typeform.com/to/form-a",
          "https://mysite.typeform.com/to/form-b/",
          " form-a ",
        ],
      }),
    );
    expect(catalog.streams.map((stream) => stream.name)).toEqual(["form-a", "form-b"]);
    expect(requests.every((request) => /^GET \/forms\/form-[ab](\?|$)/.test(request))).toBe(true);
  });

  it("extracts form ids from admin panel URLs", async () => {
    const catalog = await sourceTypeform.discover(
      config({
        form_ids: [
          "https://admin.typeform.com/form/form-a/results#responses",
          "https://admin.typeform.com/form/form-b/create",
        ],
      }),
    );
    expect(catalog.streams.map((stream) => stream.name)).toEqual(["form-a", "form-b"]);
    expect(requests.every((request) => /^GET \/forms\/form-[ab](\?|$)/.test(request))).toBe(true);
  });

  it("normalizes a base URL that points at the forms endpoint", async () => {
    const catalog = await sourceTypeform.discover(config({ base_url: `${baseUrl}/forms` }));
    expect(catalog.streams.map((stream) => stream.name)).toEqual(["form-a", "form-b"]);
  });

  it("rejects an invalid form identifier", async () => {
    await expect(
      sourceTypeform.discover(config({ form_ids: ["https://example.com/"] })),
    ).rejects.toThrow(/invalid Typeform form identifier/);
  });

  it("rejects an invalid workspace identifier", async () => {
    await expect(
      sourceTypeform.discover(config({ workspace_ids: ["bad workspace!"] })),
    ).rejects.toThrow(/invalid Typeform workspace identifier/);
  });

  it("rejects a Typeform form URL used as the API base URL", async () => {
    const failed = await sourceTypeform.check(
      config({ base_url: "https://admin.typeform.com/form/form-a/results" }),
    );
    expect(failed.status).toBe("FAILED");
    expect(failed.message).toMatch(/API base URL/);
  });

  it("fails the check when a configured form is missing", async () => {
    const failed = await sourceTypeform.check(config({ form_ids: ["missing-form"] }));
    expect(failed.status).toBe("FAILED");
    expect(failed.message).toContain("missing-form");
    expect(failed.message).toContain("404");
    expect(failed.message).toContain("NOT_EXISTING_ID");
    expect(failed.message).toContain(`${baseUrl}/forms/missing-form`);
  });

  it("validates every configured form during check", async () => {
    const failed = await sourceTypeform.check(config({ form_ids: ["form-a", "missing-form"] }));
    expect(failed.status).toBe("FAILED");
    expect(failed.message).toContain("missing-form");
    expect(requests).toEqual(["GET /forms/form-a", "GET /forms/missing-form"]);
  });

  it("reads a form from a selected workspace when explicit forms are also configured", async () => {
    const extra = { workspace_ids: ["ws-partners"], form_ids: ["form-a"] };
    const catalog = await sourceTypeform.discover(config(extra));
    const stream = makeStream(catalog.streams, "full_refresh", "form-b");
    const batches = await readBatches(stream, undefined, extra);
    expect(batches[0]!.records.map((record) => record.response_id)).toEqual(["r4"]);
  });

  it("pages a full refresh and flattens answers", async () => {
    const catalog = await sourceTypeform.discover(config());
    const stream = makeStream(catalog.streams, "full_refresh");
    const batches = await readBatches(stream);

    expect(batches.map((batch) => batch.records.length)).toEqual([2, 1]);
    expect(batches[0]!.records.map((record) => record.response_id)).toEqual(["r1", "r2"]);
    expect(batches[0]!.records[0]).toMatchObject({
      response_id: "r1",
      token: "t1",
      landed_at: "2026-01-01T09:59:00Z",
      submitted_at: "2026-01-01T10:00:00Z",
      name: "Alice",
      age: 30,
      fld_happy: true,
      plan: "Pro",
    });
    expect(batches[1]!.records[0]).toMatchObject({
      response_id: "t3",
      name: "Cara",
      age: 25,
      fld_happy: true,
    });
    expect(batches.at(-1)!.state).toEqual({ cursor: "2026-01-01T10:02:00Z", token: "t3" });
    const firstResponseRequest = requests.find((request) =>
      request.startsWith("GET /forms/form-a/responses"),
    );
    expect(firstResponseRequest).toContain("sort=submitted_at%2Casc");
    expect(firstResponseRequest).not.toContain("after=");
    const afterRequest = requests.find((request) => request.includes("after=t2"));
    expect(afterRequest).toBeDefined();
    expect(afterRequest).not.toContain("sort=");
  });

  it("resumes an incremental read after the last response token", async () => {
    const catalog = await sourceTypeform.discover(config());
    const stream = makeStream(catalog.streams, "incremental");
    const batches = await readBatches(stream, {
      version: 1,
      data: { cursor: "2026-01-01T10:01:00Z", token: "t2" },
    });

    expect(batches).toHaveLength(1);
    expect(batches[0]!.records.map((record) => record.response_id)).toEqual(["t3"]);
    expect(batches[0]!.state).toEqual({ cursor: "2026-01-01T10:02:00Z", token: "t3" });
    expect(requests.some((request) => request.includes("after=t2"))).toBe(true);
    expect(requests.some((request) => request.includes("since="))).toBe(false);
    expect(requests.every((request) => !request.includes("sort="))).toBe(true);
  });

  it("uses since and skips already-seen responses when only a cursor is stored", async () => {
    const catalog = await sourceTypeform.discover(config());
    const stream = makeStream(catalog.streams, "incremental");
    const batches = await readBatches(stream, {
      version: 1,
      data: { cursor: "2026-01-01T10:01:00Z" },
    });

    expect(batches[0]!.records.map((record) => record.response_id)).toEqual(["t3"]);
    expect(requests.some((request) => request.includes("since=2026-01-01T10%3A01%3A00Z"))).toBe(true);
  });
});
