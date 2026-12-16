export interface ConnectorTlsConfig {
  ssl?: boolean;
  ssl_ca?: string;
}

/**
 * TLS options shared by Postgres and MySQL connectors. Verification stays on;
 * installations using a private CA supply its PEM certificate in `ssl_ca`.
 */
export function connectorTlsOptions(
  config: ConnectorTlsConfig,
): { rejectUnauthorized: true; ca?: string } | undefined {
  const ca = config.ssl_ca?.trim();
  if (!config.ssl && !ca) return undefined;
  return ca ? { rejectUnauthorized: true, ca } : { rejectUnauthorized: true };
}
