import type { JsonObject } from "../core/types.ts";
import { streamKey } from "../core/types.ts";
import { destinationTableName as postgresDestinationTableName } from "../connectors/destination-postgres.ts";
import { destinationTableName as bigQueryDestinationTableName } from "../connectors/bigquery/common.ts";

export interface TransformStreamRef {
  namespace: string;
  stream: string;
}

export interface TransformSqlTableReference {
  parts: string[];
  raw: string;
}

export interface ParsedTransformSql {
  inputs: TransformSqlTableReference[];
  outputs: TransformSqlTableReference[];
  uncertain: string | null;
}

export interface TransformModelDependencyInput {
  name: string;
  sql: string;
  depends_on: string[];
}

export interface TransformModelStreamCheck {
  streamDependencies: string[];
  skipReason: string | null;
}

interface SqlToken {
  kind: "word" | "quoted" | "backtick" | "string" | "number" | "symbol";
  value: string;
  upper?: string;
}

const FROM_CLAUSE_BOUNDARIES = new Set([
  "AS",
  "CROSS",
  "EXCEPT",
  "EXCLUDE",
  "FETCH",
  "FOR",
  "FROM",
  "FULL",
  "GROUP",
  "HAVING",
  "INNER",
  "INTERSECT",
  "JOIN",
  "LATERAL",
  "LEFT",
  "LIMIT",
  "NATURAL",
  "OFFSET",
  "ON",
  "ORDER",
  "OUTER",
  "QUALIFY",
  "RETURNING",
  "RIGHT",
  "SELECT",
  "SET",
  "TABLESAMPLE",
  "THEN",
  "UNION",
  "USING",
  "VALUES",
  "WHEN",
  "WHERE",
  "WINDOW",
  "WITH",
]);

const UNTABLE_UPDATE_PREVIOUS = new Set(["AFTER", "BEFORE", "DO", "FOR", "INSTEAD", "ON", "THEN"]);
const ALLOWED_COMMANDS = new Set([
  "SELECT",
  "WITH",
  "CREATE",
  "INSERT",
  "UPDATE",
  "DELETE",
  "MERGE",
  "TRUNCATE",
]);

function isWord(token: SqlToken | undefined, word: string): boolean {
  return token?.kind === "word" && token.upper === word;
}

function isSymbol(token: SqlToken | undefined, symbol: string): boolean {
  return token?.kind === "symbol" && token.value === symbol;
}

function isIdentifierToken(token: SqlToken | undefined): token is SqlToken {
  return token?.kind === "word" || token?.kind === "quoted" || token?.kind === "backtick";
}

function isIdentifierStart(char: string): boolean {
  return /[A-Za-z_]/.test(char);
}

function isIdentifierPart(char: string): boolean {
  return /[A-Za-z0-9_$]/.test(char);
}

function tokenizeSql(sql: string): SqlToken[] {
  const tokens: SqlToken[] = [];
  let index = 0;
  const length = sql.length;

  const readQuoted = (delimiter: "'" | '"' | "`"): SqlToken => {
    index += 1;
    let value = "";
    while (index < length) {
      const char = sql[index]!;
      if (delimiter !== "'" && char === "\\" && index + 1 < length) {
        value += sql[index + 1];
        index += 2;
        continue;
      }
      if (char === delimiter) {
        if (sql[index + 1] === delimiter) {
          value += delimiter;
          index += 2;
          continue;
        }
        index += 1;
        break;
      }
      value += char;
      index += 1;
    }
    if (delimiter === "'") return { kind: "string", value };
    return { kind: delimiter === '"' ? "quoted" : "backtick", value };
  };

  while (index < length) {
    const char = sql[index]!;
    const next = sql[index + 1];
    if (/\s/.test(char)) {
      index += 1;
      continue;
    }
    if (char === "-" && next === "-") {
      index += 2;
      while (index < length && sql[index] !== "\n") index += 1;
      continue;
    }
    if (char === "/" && next === "*") {
      index += 2;
      let depth = 1;
      while (index < length && depth > 0) {
        if (sql[index] === "/" && sql[index + 1] === "*") {
          depth += 1;
          index += 2;
        } else if (sql[index] === "*" && sql[index + 1] === "/") {
          depth -= 1;
          index += 2;
        } else {
          index += 1;
        }
      }
      continue;
    }
    if (char === "'" || char === '"' || char === "`") {
      tokens.push(readQuoted(char));
      continue;
    }
    if (char === "$") {
      const match = /^\$[A-Za-z_][A-Za-z0-9_]*\$|^\$\$/.exec(sql.slice(index));
      if (match) {
        const tag = match[0];
        const end = sql.indexOf(tag, index + tag.length);
        const nextIndex = end === -1 ? length : end + tag.length;
        tokens.push({ kind: "string", value: sql.slice(index, nextIndex) });
        index = nextIndex;
        continue;
      }
      tokens.push({ kind: "symbol", value: "$" });
      index += 1;
      continue;
    }
    if (isIdentifierStart(char)) {
      const start = index;
      index += 1;
      while (index < length && isIdentifierPart(sql[index]!)) index += 1;
      const value = sql.slice(start, index);
      tokens.push({ kind: "word", value, upper: value.toUpperCase() });
      continue;
    }
    if (/[0-9]/.test(char)) {
      const start = index;
      index += 1;
      while (index < length && /[0-9A-Fa-fxX._]/.test(sql[index]!)) index += 1;
      tokens.push({ kind: "number", value: sql.slice(start, index) });
      continue;
    }
    tokens.push({ kind: "symbol", value: char });
    index += 1;
  }
  return tokens;
}

function matchingParen(tokens: SqlToken[], openIndex: number): number {
  let depth = 0;
  for (let index = openIndex; index < tokens.length; index += 1) {
    if (isSymbol(tokens[index], "(")) depth += 1;
    else if (isSymbol(tokens[index], ")")) {
      depth -= 1;
      if (depth === 0) return index;
    }
  }
  return tokens.length - 1;
}

function parseDottedName(
  tokens: SqlToken[],
  start: number,
): { parts: string[]; next: number } | null {
  const first = tokens[start];
  if (!isIdentifierToken(first)) return null;
  const parts: string[] = [];
  if (first.kind === "backtick" && first.value.includes(".")) {
    parts.push(...first.value.split("."));
  } else {
    parts.push(first.value);
  }
  let index = start + 1;
  while (
    isSymbol(tokens[index], ".") &&
    tokens[index + 1] &&
    isIdentifierToken(tokens[index + 1])
  ) {
    const next = tokens[index + 1]!;
    if (next.kind === "backtick" && next.value.includes(".")) {
      parts.push(...next.value.split("."));
    } else {
      parts.push(next.value);
    }
    index += 2;
  }
  return { parts, next: index };
}

function referenceFromParts(parts: string[]): TransformSqlTableReference {
  return { parts, raw: parts.join(".") };
}

function collectCteNames(tokens: SqlToken[]): Set<string> {
  const names = new Set<string>();
  for (let index = 0; index < tokens.length; index += 1) {
    if (!isWord(tokens[index], "WITH")) continue;
    let cursor = index + 1;
    if (isWord(tokens[cursor], "RECURSIVE")) cursor += 1;
    while (cursor < tokens.length) {
      const nameToken = tokens[cursor];
      if (!isIdentifierToken(nameToken) || nameToken.kind === "backtick") break;
      const name = nameToken.value.toLowerCase();
      let next = cursor + 1;
      if (isSymbol(tokens[next], "(")) next = matchingParen(tokens, next) + 1;
      if (!isWord(tokens[next], "AS")) break;
      next += 1;
      if (isWord(tokens[next], "NOT")) next += 1;
      if (isWord(tokens[next], "MATERIALIZED")) next += 1;
      if (!isSymbol(tokens[next], "(")) break;
      const close = matchingParen(tokens, next);
      names.add(name);
      next = close + 1;
      if (isSymbol(tokens[next], ",")) {
        cursor = next + 1;
        continue;
      }
      break;
    }
  }
  return names;
}

function skipColumnList(tokens: SqlToken[], start: number): number {
  if (!isSymbol(tokens[start], "(")) return start;
  return matchingParen(tokens, start) + 1;
}

function skipTableAlias(tokens: SqlToken[], start: number): number {
  let cursor = start;
  if (isWord(tokens[cursor], "AS")) {
    cursor += 1;
    if (isIdentifierToken(tokens[cursor])) cursor += 1;
    return skipColumnList(tokens, cursor);
  }
  const token = tokens[cursor];
  if (
    isIdentifierToken(token) &&
    !(token.kind === "word" && FROM_CLAUSE_BOUNDARIES.has(token.upper ?? "")) &&
    token.kind !== "string"
  ) {
    cursor += 1;
    return skipColumnList(tokens, cursor);
  }
  return cursor;
}

function parseTableItem(
  tokens: SqlToken[],
  start: number,
  ctes: Set<string>,
  inputs: TransformSqlTableReference[],
): number | null {
  let cursor = start;
  while (isWord(tokens[cursor], "LATERAL") || isWord(tokens[cursor], "ONLY")) cursor += 1;
  if (isSymbol(tokens[cursor], "(")) {
    return matchingParen(tokens, cursor) + 1;
  }
  const parsed = parseDottedName(tokens, cursor);
  if (!parsed) return null;
  let next = parsed.next;
  if (isSymbol(tokens[next], "(")) {
    next = matchingParen(tokens, next) + 1;
    return next;
  }
  if (!(parsed.parts.length === 1 && ctes.has(parsed.parts[0]!.toLowerCase()))) {
    inputs.push(referenceFromParts(parsed.parts));
  }
  return next;
}

function parseFromList(
  tokens: SqlToken[],
  start: number,
  ctes: Set<string>,
  inputs: TransformSqlTableReference[],
): void {
  let cursor = start;
  while (cursor < tokens.length) {
    const next = parseTableItem(tokens, cursor, ctes, inputs);
    if (next === null) return;
    cursor = skipTableAlias(tokens, next);
    if (!isSymbol(tokens[cursor], ",")) return;
    cursor += 1;
  }
}

function parseOutputReference(
  tokens: SqlToken[],
  start: number,
): { reference: TransformSqlTableReference | null; next: number } {
  let cursor = start;
  if (isWord(tokens[cursor], "IF")) {
    if (isWord(tokens[cursor + 1], "NOT") && isWord(tokens[cursor + 2], "EXISTS")) cursor += 3;
  }
  if (isWord(tokens[cursor], "TABLE")) cursor += 1;
  const parsed = parseDottedName(tokens, cursor);
  if (!parsed) return { reference: null, next: cursor };
  return { reference: referenceFromParts(parsed.parts), next: parsed.next };
}

function parseCreateOutput(
  tokens: SqlToken[],
  start: number,
): { reference: TransformSqlTableReference | null; next: number; supported: boolean } {
  let cursor = start + 1;
  if (isWord(tokens[cursor], "OR") && isWord(tokens[cursor + 1], "REPLACE")) cursor += 2;
  while (
    isWord(tokens[cursor], "TEMP") ||
    isWord(tokens[cursor], "TEMPORARY") ||
    isWord(tokens[cursor], "UNLOGGED")
  ) {
    cursor += 1;
  }
  if (isWord(tokens[cursor], "MATERIALIZED")) {
    if (!isWord(tokens[cursor + 1], "VIEW")) return { reference: null, next: cursor, supported: false };
    cursor += 1;
  }
  if (!isWord(tokens[cursor], "TABLE") && !isWord(tokens[cursor], "VIEW")) {
    return { reference: null, next: cursor, supported: false };
  }
  cursor += 1;
  const parsed = parseOutputReference(tokens, cursor);
  if (!parsed.reference) return { reference: null, next: parsed.next, supported: false };
  return { ...parsed, supported: true };
}

function parseInsertOutput(
  tokens: SqlToken[],
  start: number,
): { reference: TransformSqlTableReference | null; next: number } {
  let cursor = start + 1;
  if (isWord(tokens[cursor], "OVERWRITE")) cursor += 1;
  if (isWord(tokens[cursor], "INTO")) cursor += 1;
  if (isWord(tokens[cursor], "TABLE")) cursor += 1;
  return parseOutputReference(tokens, cursor);
}

function parseMergeOutput(
  tokens: SqlToken[],
  start: number,
): { reference: TransformSqlTableReference | null; next: number } {
  let cursor = start + 1;
  if (isWord(tokens[cursor], "INTO")) cursor += 1;
  if (isWord(tokens[cursor], "TABLE")) cursor += 1;
  return parseOutputReference(tokens, cursor);
}

function isForUpdateKeyword(tokens: SqlToken[], index: number): boolean {
  const previous = tokens[index - 1];
  if (previous?.kind === "word" && UNTABLE_UPDATE_PREVIOUS.has(previous.upper ?? "")) return true;
  if (isWord(tokens[index + 1], "SET")) return true;
  if (
    isWord(previous, "KEY") &&
    isWord(tokens[index - 2], "NO") &&
    isWord(tokens[index - 3], "FOR")
  ) {
    return true;
  }
  return false;
}

export function parseTransformSql(sql: string): ParsedTransformSql {
  const tokens = tokenizeSql(sql);
  const inputs: TransformSqlTableReference[] = [];
  const outputs: TransformSqlTableReference[] = [];
  const firstWord = tokens.find((token) => token.kind === "word");
  if (!firstWord || !ALLOWED_COMMANDS.has(firstWord.upper ?? "")) {
    return {
      inputs,
      outputs,
      uncertain: firstWord
        ? `statement command "${firstWord.upper}" cannot be analyzed for stream dependencies`
        : "statement command cannot be determined",
    };
  }

  const ctes = collectCteNames(tokens);
  const scopeStack = [{ hasTableClause: false }];
  let uncertain: string | null = null;
  let depth = 0;

  for (let index = 0; index < tokens.length; index += 1) {
    const token = tokens[index]!;
    const scope = scopeStack[scopeStack.length - 1]!;
    if (isSymbol(token, "(")) {
      depth += 1;
      scopeStack.push({ hasTableClause: false });
      continue;
    }
    if (isSymbol(token, ")")) {
      if (scopeStack.length > 1) scopeStack.pop();
      depth = Math.max(0, depth - 1);
      continue;
    }
    if (token.kind !== "word") continue;
    const word = token.upper ?? "";

    if (depth === 0 && word === "CREATE") {
      const create = parseCreateOutput(tokens, index);
      if (!create.supported) {
        uncertain ??= "CREATE statement is not a TABLE or VIEW and cannot be analyzed for stream dependencies";
      } else if (create.reference) {
        outputs.push(create.reference);
      } else {
        uncertain ??= "CREATE target table could not be parsed";
      }
      continue;
    }
    if (depth === 0 && word === "INSERT") {
      if (isWord(tokens[index - 1], "THEN")) continue;
      const insert = parseInsertOutput(tokens, index);
      if (insert.reference) outputs.push(insert.reference);
      else uncertain ??= "INSERT target table could not be parsed";
      continue;
    }
    if (depth === 0 && word === "MERGE") {
      const merge = parseMergeOutput(tokens, index);
      if (merge.reference) {
        outputs.push(merge.reference);
        inputs.push(merge.reference);
      } else {
        uncertain ??= "MERGE target table could not be parsed";
      }
      continue;
    }

    if (word === "SELECT" || word === "DELETE" || word === "MERGE") {
      scope.hasTableClause = true;
      continue;
    }
    if (word === "UPDATE") {
      if (isForUpdateKeyword(tokens, index)) continue;
      scope.hasTableClause = true;
      parseTableItem(tokens, index + 1, ctes, inputs);
      continue;
    }
    if (word === "FROM") {
      if (scope.hasTableClause) parseFromList(tokens, index + 1, ctes, inputs);
      continue;
    }
    if (word === "JOIN") {
      parseTableItem(tokens, index + 1, ctes, inputs);
      continue;
    }
    if (word === "USING") {
      if (!isSymbol(tokens[index + 1], "(")) {
        parseTableItem(tokens, index + 1, ctes, inputs);
      }
      continue;
    }
    if (word === "TRUNCATE") {
      let cursor = index + 1;
      if (isWord(tokens[cursor], "TABLE")) cursor += 1;
      if (isWord(tokens[cursor], "ONLY")) cursor += 1;
      parseTableItem(tokens, cursor, ctes, inputs);
    }
  }

  return { inputs, outputs, uncertain };
}

function canonicalTableKey(
  destinationConnector: string,
  destinationConfig: JsonObject,
  parts: string[],
): string | null {
  if (parts.length === 0 || parts.some((part) => part.length === 0)) return null;
  const normalized = parts.map((part) => part.toLowerCase());
  if (destinationConnector === "destination-postgres") {
    const schema =
      typeof destinationConfig.schema === "string" && destinationConfig.schema.length > 0
        ? destinationConfig.schema.toLowerCase()
        : "public";
    if (normalized.length === 1) return `${schema}.${normalized[0]}`;
    if (normalized.length === 2) return `${normalized[0]}.${normalized[1]}`;
    return null;
  }
  if (destinationConnector === "destination-bigquery") {
    const project =
      typeof destinationConfig.project_id === "string" ? destinationConfig.project_id.toLowerCase() : "";
    const dataset =
      typeof destinationConfig.dataset === "string" ? destinationConfig.dataset.toLowerCase() : "";
    if (normalized.length === 1) return `${project}.${dataset}.${normalized[0]}`;
    if (normalized.length === 2) return `${project}.${normalized[0]}.${normalized[1]}`;
    if (normalized.length === 3) return `${normalized[0]}.${normalized[1]}.${normalized[2]}`;
    return null;
  }
  return null;
}

function streamTargetKey(
  destinationConnector: string,
  destinationConfig: JsonObject,
  stream: TransformStreamRef,
): string | null {
  if (destinationConnector === "destination-postgres") {
    const table = postgresDestinationTableName(destinationConfig, { stream: stream.stream });
    return `${table.schema.toLowerCase()}.${table.table.toLowerCase()}`;
  }
  if (destinationConnector === "destination-bigquery") {
    const table = bigQueryDestinationTableName(destinationConfig, { stream: stream.stream });
    const project =
      typeof destinationConfig.project_id === "string" ? destinationConfig.project_id.toLowerCase() : "";
    return `${project}.${table.schema.toLowerCase()}.${table.table.toLowerCase()}`;
  }
  return null;
}

function quoteList(values: Iterable<string>): string {
  return [...values].map((value) => `"${value}"`).join(", ");
}

export function checkTransformModelStreamDependencies(
  models: TransformModelDependencyInput[],
  input: {
    destinationConnector: string;
    destinationConfig: JsonObject;
    allStreams: TransformStreamRef[];
    freshStreams: TransformStreamRef[];
  },
): Map<string, TransformModelStreamCheck> {
  const parsedByModel = new Map<string, ParsedTransformSql>();
  const streamTargets = new Map<string, string[]>();
  const freshLabels = new Set<string>();
  const freshStreams = new Set(input.freshStreams.map((stream) => streamKey(stream.namespace, stream.stream)));
  for (const stream of input.allStreams) {
    const label = streamKey(stream.namespace, stream.stream);
    if (freshStreams.has(label)) freshLabels.add(label);
    const key = streamTargetKey(input.destinationConnector, input.destinationConfig, stream);
    if (!key) continue;
    const labels = streamTargets.get(key) ?? [];
    if (!labels.includes(label)) labels.push(label);
    streamTargets.set(key, labels);
  }

  const modelOutputs = new Map<string, string[]>();
  for (const model of models) {
    const parsed = parseTransformSql(model.sql);
    parsedByModel.set(model.name, parsed);
    for (const output of parsed.outputs) {
      const key = canonicalTableKey(input.destinationConnector, input.destinationConfig, output.parts);
      if (!key) continue;
      const owners = modelOutputs.get(key) ?? [];
      if (!owners.includes(model.name)) owners.push(model.name);
      modelOutputs.set(key, owners);
    }
  }

  const checks = new Map<string, TransformModelStreamCheck>();
  for (const model of models) {
    const parsed = parsedByModel.get(model.name)!;
    const streamDependencies = new Set<string>();
    const unselectedStreams = new Set<string>();
    const unresolvedTables = new Set<string>();
    const undeclaredModelOutputs = new Set<string>();
    const ambiguousTables = new Set<string>();

    for (const reference of parsed.inputs) {
      const key = canonicalTableKey(input.destinationConnector, input.destinationConfig, reference.parts);
      if (!key) {
        unresolvedTables.add(reference.raw);
        continue;
      }
      const streamLabels = streamTargets.get(key);
      if (streamLabels && streamLabels.length > 0) {
        if (streamLabels.length > 1) {
          ambiguousTables.add(`${reference.raw} (${quoteList(streamLabels)})`);
          continue;
        }
        const label = streamLabels[0]!;
        streamDependencies.add(label);
        if (!freshLabels.has(label)) unselectedStreams.add(label);
        continue;
      }
      const owners = modelOutputs.get(key);
      if (owners && owners.length > 0) {
        if (owners.length > 1) {
          ambiguousTables.add(`${reference.raw} (outputs of ${quoteList(owners)})`);
          continue;
        }
        const owner = owners[0]!;
        if (owner === model.name) continue;
        if (!model.depends_on.includes(owner)) undeclaredModelOutputs.add(owner);
        continue;
      }
      unresolvedTables.add(reference.raw);
    }

    const reasons: string[] = [];
    if (parsed.uncertain) reasons.push(`cannot determine stream dependencies: ${parsed.uncertain}`);
    if (unselectedStreams.size > 0) {
      reasons.push(`requires unselected stream${unselectedStreams.size === 1 ? "" : "s"} ${quoteList(unselectedStreams)}`);
    }
    if (unresolvedTables.size > 0) {
      reasons.push(
        `references table${unresolvedTables.size === 1 ? "" : "s"} ${quoteList(unresolvedTables)} that do not map to a synced stream`,
      );
    }
    if (undeclaredModelOutputs.size > 0) {
      reasons.push(
        `references output of model${undeclaredModelOutputs.size === 1 ? "" : "s"} ${quoteList(undeclaredModelOutputs)} without declaring depends_on`,
      );
    }
    if (ambiguousTables.size > 0) {
      reasons.push(`has ambiguous table dependency ${quoteList(ambiguousTables)}`);
    }
    checks.set(model.name, {
      streamDependencies: [...streamDependencies],
      skipReason: reasons.length > 0 ? reasons.join("; ") : null,
    });
  }
  return checks;
}
