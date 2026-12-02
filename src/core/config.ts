import type { ConnectorSpec, JsonObject } from "./types.ts";
import { ConnectorError } from "./errors.ts";

/** Required connection fields that are absent or empty. */
export function missingRequiredConfig(spec: ConnectorSpec, config: JsonObject): string[] {
  return (spec.connectionSpecification.required ?? []).filter((name) => {
    const value = config[name];
    return value === undefined || value === null || value === "";
  });
}

export function assertRequiredConfig(spec: ConnectorSpec, config: JsonObject): void {
  const missing = missingRequiredConfig(spec, config);
  if (missing.length === 0) return;
  throw new ConnectorError(
    "config",
    `${spec.name} is missing required configuration: ${missing.join(", ")}`,
  );
}
