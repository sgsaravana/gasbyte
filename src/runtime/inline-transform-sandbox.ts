import { builtinModules } from "node:module";
import { getQuickJS } from "quickjs-emscripten";
import ts from "typescript";
import { ConnectorError, CancelledError } from "../core/errors.ts";
import type { JsonValue } from "../core/types.ts";

export const MAX_INLINE_SCRIPT_SOURCE_BYTES = 100_000;
const MAX_INLINE_BUNDLE_BYTES = 5_000_000;
const INLINE_BUNDLE_CACHE_LIMIT = 16;
const INLINE_SCRIPT_MEMORY_LIMIT = 64 * 1024 * 1024;
const INLINE_SCRIPT_STACK_LIMIT = 512 * 1024;
const INLINE_SCRIPT_VALIDATION_TIMEOUT_MS = 2000;
const PACKAGE_IMPORT_RE = /^(?:@[a-z0-9][a-z0-9._-]*\/)?[a-z0-9][a-z0-9._-]*(?:\/[a-z0-9][a-z0-9._-]*)*$/i;
const SANDBOX_GLOBAL_SHADOWS = ["require", "module", "exports", "process"] as const;
const NODE_BUILTINS = new Set([
  ...builtinModules,
  ...builtinModules.map((name) => `node:${name}`),
]);

let quickJsPromise: ReturnType<typeof getQuickJS> | undefined;
const compiledScriptCache = new Map<string, Promise<string>>();

export class InlineScriptExecutionError extends Error {
  readonly failureKind: "script" | "timeout";
  readonly causeMessage: string;

  constructor(failureKind: "script" | "timeout", message: string, causeMessage: string) {
    super(message);
    this.name = "InlineScriptExecutionError";
    this.failureKind = failureKind;
    this.causeMessage = causeMessage;
  }
}

function errorMessage(error: unknown): string {
  if (error instanceof Error) return `${error.name}: ${error.message}`;
  return String(error);
}

function validateImportSpecifier(specifier: string): void {
  const packageName = specifier.startsWith("@")
    ? specifier.split("/").slice(0, 2).join("/")
    : specifier.split("/")[0]!;
  if (
    specifier.length === 0 ||
    specifier.includes(":") ||
    specifier.startsWith(".") ||
    specifier.startsWith("/") ||
    specifier.includes("\\") ||
    NODE_BUILTINS.has(specifier) ||
    NODE_BUILTINS.has(packageName) ||
    packageName.startsWith("node:") ||
    packageName.startsWith("bun:") ||
    !PACKAGE_IMPORT_RE.test(specifier)
  ) {
    throw new ConnectorError(
      "config",
      `inline script imports must use installed npm package names; "${specifier}" is not allowed`,
    );
  }
  try {
    Bun.resolveSync(specifier, import.meta.dir);
  } catch {
    throw new ConnectorError(
      "config",
      `inline script import "${specifier}" is not installed on the server`,
    );
  }
}

function collectBindingNames(name: ts.BindingName, names: Set<string>): void {
  if (ts.isIdentifier(name)) {
    names.add(name.text);
    return;
  }
  for (const element of name.elements) {
    if (ts.isBindingElement(element)) collectBindingNames(element.name, names);
  }
}

function collectTopLevelValueBindings(sourceFile: ts.SourceFile): Set<string> {
  const names = new Set<string>();
  for (const statement of sourceFile.statements) {
    if (ts.isVariableStatement(statement)) {
      for (const declaration of statement.declarationList.declarations) {
        collectBindingNames(declaration.name, names);
      }
    } else if (
      (ts.isFunctionDeclaration(statement) ||
        ts.isClassDeclaration(statement) ||
        ts.isEnumDeclaration(statement)) &&
      statement.name
    ) {
      names.add(statement.name.text);
    } else if (ts.isImportDeclaration(statement) && statement.importClause) {
      if (statement.importClause.name) names.add(statement.importClause.name.text);
      const bindings = statement.importClause.namedBindings;
      if (bindings) {
        if (ts.isNamespaceImport(bindings)) names.add(bindings.name.text);
        else {
          for (const element of bindings.elements) names.add(element.name.text);
        }
      }
    }
  }
  return names;
}

function assertNoDynamicLoads(node: ts.Node): void {
  if (
    ts.isCallExpression(node) &&
    (node.expression.kind === ts.SyntaxKind.ImportKeyword ||
      (ts.isIdentifier(node.expression) && node.expression.text === "require"))
  ) {
    throw new ConnectorError(
      "config",
      "inline script must use top-level static imports; dynamic import() and require() are not allowed",
    );
  }
  ts.forEachChild(node, assertNoDynamicLoads);
}

function validateInlineSource(source: string): string {
  const trimmed = source.trim();
  if (trimmed.length === 0) {
    throw new ConnectorError("config", "inline script source is required");
  }
  if (new TextEncoder().encode(trimmed).byteLength > MAX_INLINE_SCRIPT_SOURCE_BYTES) {
    throw new ConnectorError(
      "config",
      `inline script source exceeds ${MAX_INLINE_SCRIPT_SOURCE_BYTES} bytes`,
    );
  }
  const sourceFile = ts.createSourceFile(
    "transform.ts",
    source,
    ts.ScriptTarget.ES2020,
    true,
    ts.ScriptKind.TS,
  );
  let defaultExports = 0;
  for (const statement of sourceFile.statements) {
    if (ts.isImportDeclaration(statement)) {
      if (!ts.isStringLiteral(statement.moduleSpecifier)) {
        throw new ConnectorError("config", "inline script imports must use string package names");
      }
      validateImportSpecifier(statement.moduleSpecifier.text);
      continue;
    }
    if (ts.isImportEqualsDeclaration(statement)) {
      throw new ConnectorError(
        "config",
        "inline script cannot use import = require(); use static ES imports or export default",
      );
    }
    if (ts.isExportDeclaration(statement)) {
      throw new ConnectorError("config", "inline script cannot use re-exports");
    }
    if (ts.isExportAssignment(statement)) {
      if (statement.isExportEquals) {
        throw new ConnectorError("config", "inline script must use export default, not export =");
      }
      defaultExports += 1;
      continue;
    }
    const modifiers = ts.canHaveModifiers(statement) ? ts.getModifiers(statement) : undefined;
    const exported = modifiers?.some((modifier) => modifier.kind === ts.SyntaxKind.ExportKeyword) ?? false;
    const isDefault = modifiers?.some((modifier) => modifier.kind === ts.SyntaxKind.DefaultKeyword) ?? false;
    if (exported && !isDefault) {
      throw new ConnectorError(
        "config",
        "inline script may only use a single export default function",
      );
    }
    if (exported && isDefault) defaultExports += 1;
  }
  if (defaultExports === 0) {
    throw new ConnectorError(
      "config",
      "inline script must default-export a function, for example: export default function transform(input) { return input; }",
    );
  }
  if (defaultExports > 1) {
    throw new ConnectorError("config", "inline script may only have one default export");
  }
  assertNoDynamicLoads(sourceFile);
  const declared = collectTopLevelValueBindings(sourceFile);
  const shadowPrelude = SANDBOX_GLOBAL_SHADOWS.filter((name) => !declared.has(name))
    .map((name) => `var ${name} = void 0;`)
    .join("\n");
  return shadowPrelude.length > 0 ? `${shadowPrelude}\n${source}` : source;
}

function bundleErrorMessage(error: unknown): string {
  if (error !== null && typeof error === "object") {
    const record = error as { errors?: Array<{ message?: unknown }>; message?: unknown };
    if (Array.isArray(record.errors) && record.errors.length > 0) {
      return record.errors
        .map((item) => (typeof item.message === "string" ? item.message : String(item.message)))
        .join("; ");
    }
    if (typeof record.message === "string") return record.message;
  }
  return errorMessage(error);
}

async function bundleInlineScript(source: string): Promise<string> {
  try {
    const result = await Bun.build({
      entrypoints: ["virtual:gasbyte-inline-transform"],
      target: "browser",
      format: "esm",
      minify: false,
      sourcemap: "none",
      plugins: [
        {
          name: "gasbyte-inline-transform",
          setup(build) {
            build.onResolve({ filter: /^virtual:gasbyte-inline-transform$/ }, () => ({
              path: "transform.ts",
              namespace: "gasbyte-inline-transform",
            }));
            build.onLoad(
              { filter: /.*/, namespace: "gasbyte-inline-transform" },
              () => ({ contents: source, loader: "ts" }),
            );
          },
        },
      ],
    });
    if (!result.success || result.outputs.length === 0) {
      throw new Error(
        result.logs.map((log) => log.message).join("; ") || "Bun.build returned no outputs",
      );
    }
    const bundled = await result.outputs[0]!.text();
    if (new TextEncoder().encode(bundled).byteLength > MAX_INLINE_BUNDLE_BYTES) {
      throw new ConnectorError(
        "config",
        `bundled inline script exceeds ${MAX_INLINE_BUNDLE_BYTES} bytes`,
      );
    }
    const exportMatch = /export\s*\{\s*([A-Za-z_$][\w$]*)\s+as\s+default\s*\}\s*;?\s*$/.exec(bundled);
    if (!exportMatch) {
      throw new ConnectorError("config", "inline script compile failed: default export was not preserved");
    }
    const body = bundled.slice(0, exportMatch.index);
    return ["(function(){", body, `return ${exportMatch[1]};`, "})()"].join("\n");
  } catch (error) {
    if (error instanceof ConnectorError) throw error;
    throw new ConnectorError(
      "config",
      `inline script compile failed: ${bundleErrorMessage(error)}`,
    );
  }
}

async function compileInlineScript(source: string): Promise<string> {
  const preparedSource = validateInlineSource(source);
  const cached = compiledScriptCache.get(source);
  if (cached) {
    compiledScriptCache.delete(source);
    compiledScriptCache.set(source, cached);
    return cached;
  }
  const promise = bundleInlineScript(preparedSource);
  compiledScriptCache.set(source, promise);
  while (compiledScriptCache.size > INLINE_BUNDLE_CACHE_LIMIT) {
    const oldest = compiledScriptCache.keys().next().value as string | undefined;
    if (oldest === undefined) break;
    compiledScriptCache.delete(oldest);
  }
  try {
    return await promise;
  } catch (error) {
    compiledScriptCache.delete(source);
    throw error;
  }
}

function quickJsErrorDetails(value: unknown): { message: string; stack: string | null } {
  if (value !== null && typeof value === "object") {
    const record = value as Record<string, unknown>;
    const name = typeof record.name === "string" ? record.name : null;
    const message = typeof record.message === "string" ? record.message : null;
    const stack = typeof record.stack === "string" ? record.stack : null;
    if (message !== null) {
      return { message: name ? `${name}: ${message}` : message, stack };
    }
  }
  return { message: typeof value === "string" ? value : JSON.stringify(value), stack: null };
}

async function evaluateInlineScript(
  source: string,
  input: JsonValue | undefined,
  timeoutMs: number,
  signal?: AbortSignal,
): Promise<JsonValue | undefined> {
  if (signal?.aborted) throw new CancelledError();
  const factory = await compileInlineScript(source);
  if (signal?.aborted) throw new CancelledError();
  const QuickJS = await (quickJsPromise ??= getQuickJS());
  const runtime = QuickJS.newRuntime();
  runtime.setMemoryLimit(INLINE_SCRIPT_MEMORY_LIMIT);
  runtime.setMaxStackSize(INLINE_SCRIPT_STACK_LIMIT);
  const started = Date.now();
  let interruptReason: "timeout" | "cancelled" | null = null;
  runtime.setInterruptHandler(() => {
    if (signal?.aborted) {
      interruptReason = "cancelled";
      return true;
    }
    if (Date.now() - started >= timeoutMs) {
      interruptReason = "timeout";
      return true;
    }
    return false;
  });
  const context = runtime.newContext();
  try {
    let code: string;
    if (input === undefined) {
      code = `if (typeof (${factory}) !== "function") throw new Error("inline script must default-export a function");`;
    } else {
      const serializedInput = JSON.stringify(input);
      // Embed the JSON document as a string literal so the sandbox parser, not JSON syntax in user
      // code, constructs the input object.
      const inputLiteral = JSON.stringify(serializedInput);
      code =
        "(function(){\n" +
        `var __gasbyteTransform = ${factory};\n` +
        'if (typeof __gasbyteTransform !== "function") throw new Error("inline script must default-export a function");\n' +
        `var __gasbyteInput = JSON.parse(${inputLiteral});\n` +
        "var __gasbyteResult = __gasbyteTransform(__gasbyteInput);\n" +
        'if (__gasbyteResult !== null && (typeof __gasbyteResult === "object" || typeof __gasbyteResult === "function") && typeof __gasbyteResult.then === "function") {\n' +
        '  throw new Error("inline script must return synchronously; async/Promise results are not supported");\n' +
        "}\n" +
        "var __gasbyteJson = JSON.stringify(__gasbyteResult);\n" +
        'if (__gasbyteJson === undefined) throw new Error("inline script must return a JSON-serializable value");\n' +
        "return __gasbyteJson;\n" +
        "})()";
    }
    const evaluation = context.evalCode(code);
    if (evaluation.error) {
      const dumped = context.dump(evaluation.error);
      evaluation.error.dispose();
      if (interruptReason === "cancelled") throw new CancelledError();
      if (interruptReason === "timeout") {
        throw new InlineScriptExecutionError(
          "timeout",
          `inline script exceeded its ${timeoutMs} ms timeout`,
          `inline script exceeded its ${timeoutMs} ms timeout`,
        );
      }
      const details = quickJsErrorDetails(dumped);
      throw new InlineScriptExecutionError(
        "script",
        details.message,
        details.stack ? `${details.message}\n${details.stack}` : details.message,
      );
    }
    const dumped = context.dump(evaluation.value);
    evaluation.value.dispose();
    if (input === undefined) return undefined;
    if (typeof dumped !== "string") {
      throw new InlineScriptExecutionError(
        "script",
        "inline script did not produce a JSON result",
        "inline script did not produce a JSON result",
      );
    }
    try {
      return JSON.parse(dumped) as JsonValue;
    } catch (error) {
      throw new InlineScriptExecutionError(
        "script",
        `inline script returned invalid JSON: ${errorMessage(error)}`,
        errorMessage(error),
      );
    }
  } finally {
    context.dispose();
    runtime.dispose();
  }
}

export async function validateInlineTransformScript(source: string): Promise<void> {
  try {
    await evaluateInlineScript(source, undefined, INLINE_SCRIPT_VALIDATION_TIMEOUT_MS);
  } catch (error) {
    if (error instanceof ConnectorError) throw error;
    if (error instanceof InlineScriptExecutionError) {
      throw new ConnectorError("config", `inline script validation failed: ${error.message}`);
    }
    throw new ConnectorError("config", `inline script validation failed: ${errorMessage(error)}`);
  }
}

export async function executeInlineTransformScript(
  source: string,
  input: JsonValue,
  timeoutMs: number,
  signal?: AbortSignal,
): Promise<JsonValue> {
  const result = await evaluateInlineScript(source, input, timeoutMs, signal);
  return result === undefined ? null : result;
}
