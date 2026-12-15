const SENSITIVE_KEY = /(password|passwd|token|secret|authorization|cookie|api[_-]?key|private|credential|access[_-]?key|session)/i;
const URL_CREDENTIALS = /([a-z][a-z0-9+.-]*:\/\/)([^/\s:@]+):([^@\s/]+)@/gi;

/**
 * Clone a config or manifest for read-only viewers: sensitive keys become `[REDACTED]`,
 * while `secret://` references and URL credentials keep only the non-secret parts.
 */
export function redactSensitiveValue(value: unknown, depth = 0): unknown {
  if (depth > 12) return "[truncated]";
  if (typeof value === "string") return value.replace(URL_CREDENTIALS, "$1$2:[REDACTED]@");
  if (value === null || typeof value !== "object") return value;
  if (Array.isArray(value)) return value.map((item) => redactSensitiveValue(item, depth + 1));
  const result: Record<string, unknown> = {};
  for (const [key, item] of Object.entries(value as Record<string, unknown>)) {
    if (key === "connection_specification") {
      result[key] = item;
      continue;
    }
    if (SENSITIVE_KEY.test(key)) {
      if (typeof item === "string" && item.startsWith("secret://")) {
        result[key] = item;
      } else {
        result[key] = item === null || item === undefined ? item : "[REDACTED]";
      }
    } else {
      result[key] = redactSensitiveValue(item, depth + 1);
    }
  }
  return result;
}
