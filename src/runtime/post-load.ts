export const POST_LOAD_DESTINATIONS = ["destination-postgres", "destination-bigquery"] as const;

export function supportsPostLoad(connector: string): boolean {
  return (POST_LOAD_DESTINATIONS as readonly string[]).includes(connector);
}

export function unsupportedPostLoadMessage(feature: string, connector: string): string {
  return `${feature} skipped: destination "${connector}" is not supported (requires ${POST_LOAD_DESTINATIONS.join(" or ")})`;
}
