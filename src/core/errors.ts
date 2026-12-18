export type ErrorClass = "transient" | "config" | "schema" | "destination" | "platform" | "cancelled";

const TRANSIENT_CODES: Record<string, true> = {
  ECONNRESET: true,
  ECONNREFUSED: true,
  ETIMEDOUT: true,
  EPIPE: true,
  EAI_AGAIN: true,
  ENOTFOUND: true,
  EHOSTUNREACH: true,
  "57P01": true, // admin shutdown
  "57P02": true, // crash shutdown
  "57P03": true, // cannot connect now
  "53300": true, // too many connections
  "40001": true, // serialization failure
  "40P01": true, // deadlock detected
  "08000": true, // connection exception
  "08003": true, // connection does not exist
  "08006": true, // connection failure
};

const CONFIG_CODES: Record<string, true> = {
  "28P01": true, // invalid password
  "28000": true, // invalid authorization
  "3D000": true, // database does not exist
  "42501": true, // insufficient privilege
};

export class ConnectorError extends Error {
  readonly errorClass: ErrorClass;
  readonly retryable: boolean;
  readonly details?: Record<string, unknown>;

  constructor(
    errorClass: ErrorClass,
    message: string,
    options?: { cause?: unknown; retryable?: boolean; details?: Record<string, unknown> },
  ) {
    super(message, options?.cause === undefined ? undefined : { cause: options.cause });
    this.name = "ConnectorError";
    this.errorClass = errorClass;
    this.retryable = options?.retryable ?? (errorClass === "transient" || errorClass === "platform");
    this.details = options?.details;
  }
}

export class CancelledError extends ConnectorError {
  constructor(message = "sync cancelled") {
    super("cancelled", message, { retryable: false });
    this.name = "CancelledError";
  }
}

export function isCancelled(err: unknown): boolean {
  if (err instanceof CancelledError) return true;
  if (err instanceof ConnectorError) return err.errorClass === "cancelled";
  if (err instanceof Error && err.name === "AbortError") return true;
  return false;
}

export function classifyError(err: unknown): { errorClass: ErrorClass; retryable: boolean; message: string } {
  if (err instanceof ConnectorError) {
    return { errorClass: err.errorClass, retryable: err.retryable, message: err.message };
  }
  if (err instanceof Error && err.name === "AbortError") {
    return { errorClass: "cancelled", retryable: false, message: err.message };
  }
  const code = errorCodeOf(err);
  if (code && TRANSIENT_CODES[code] === true) {
    return { errorClass: "transient", retryable: true, message: errorMessage(err) };
  }
  if (code && CONFIG_CODES[code] === true) {
    return { errorClass: "config", retryable: false, message: errorMessage(err) };
  }
  if (code === "23505" || code === "23503" || code === "22P02" || code === "22001") {
    return { errorClass: "destination", retryable: false, message: errorMessage(err) };
  }
  // Node network errors and pg client connection errors are sometimes code-less.
  const msg = errorMessage(err).toLowerCase();
  if (
    msg.includes("timeout") ||
    msg.includes("socket hang up") ||
    msg.includes("connection terminated") ||
    msg.includes("connection error") ||
    msg.includes("connection closed") ||
    msg.includes("connection lost") ||
    msg.includes("connection reset") ||
    msg.includes("not queryable") ||
    msg.includes("terminating connection") ||
    msg.includes("server closed the connection")
  ) {
    return { errorClass: "transient", retryable: true, message: errorMessage(err) };
  }
  return { errorClass: "platform", retryable: false, message: errorMessage(err) };
}

function errorCodeOf(err: unknown): string | undefined {
  if (err === null || typeof err !== "object" || !("code" in err)) return undefined;
  return typeof err.code === "string" ? err.code : undefined;
}

export function errorMessage(err: unknown): string {
  if (err instanceof Error) return err.message;
  return String(err);
}

/** Secret-safe error text: never include config values. */
export function publicError(err: unknown): string {
  const msg = errorMessage(err);
  return msg.length > 2000 ? `${msg.slice(0, 2000)}…` : msg;
}
