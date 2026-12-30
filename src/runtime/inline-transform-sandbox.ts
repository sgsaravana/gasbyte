import { getQuickJS } from "quickjs-emscripten";
import ts from "typescript";
import { ConnectorError, CancelledError } from "../core/errors.ts";
import type { JsonValue } from "../core/types.ts";

export const MAX_INLINE_SCRIPT_SOURCE_BYTES = 100_000;
const INLINE_SCRIPT_MEMORY_LIMIT = 64 * 1024 * 1024;
const INLINE_SCRIPT_STACK_LIMIT = 512 * 1024;
const INLINE_SCRIPT_VALIDATION_TIMEOUT_MS = 2000;

let quickJsPromise: ReturnType<typeof getQuickJS> | undefined;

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

function transpileInlineScript(source: string): string {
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
    if (
      ts.isImportDeclaration(statement) ||
      ts.isImportEqualsDeclaration(statement) ||
      ts.isExportDeclaration(statement)
    ) {
      throw new ConnectorError(
        "config",
        "inline script cannot use imports or re-exports; it must be self-contained",
      );
    }
    if (ts.isExportAssignment(statement)) {
      if (statement.isExportEquals) {
        throw new ConnectorError(
          "config",
          "inline script must use export default, not export =",
        );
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
  let transpiled: string;
  try {
    const output = ts.transpileModule(source, {
      compilerOptions: {
        target: ts.ScriptTarget.ES2020,
        module: ts.ModuleKind.CommonJS,
        isolatedModules: true,
        strict: false,
      },
      reportDiagnostics: true,
    });
    if (output.diagnostics && output.diagnostics.length > 0) {
      const messages = output.diagnostics.map((diagnostic) =>
        ts.flattenDiagnosticMessageText(diagnostic.messageText, "\n"),
      );
      throw new Error(messages.join("; "));
    }
    transpiled = output.outputText;
  } catch (error) {
    throw new ConnectorError("config", `inline script TypeScript compile failed: ${errorMessage(error)}`);
  }
  return [
    "(function(){",
    "var module = { exports: {} };",
    "var exports = module.exports;",
    "(function(exports, module){",
    transpiled,
    "})(exports, module);",
    "return module.exports.default;",
    "})()",
  ].join("\n");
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
    const factory = transpileInlineScript(source);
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
