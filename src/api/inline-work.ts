export class HttpError extends Error {
  readonly statusCode: number;
  readonly retryAfterSeconds?: number;

  constructor(message: string, statusCode: number, retryAfterSeconds?: number) {
    super(message);
    this.name = "HttpError";
    this.statusCode = statusCode;
    this.retryAfterSeconds = retryAfterSeconds;
  }
}

export interface InlineWorkGateOptions {
  maxConcurrency?: number;
  timeoutMs?: number;
}

const DEFAULT_MAX_CONCURRENCY = 8;
const DEFAULT_TIMEOUT_MS = 120_000;

function envMaxConcurrency(env: NodeJS.ProcessEnv): number {
  const raw = env.GASBYTE_API_INLINE_MAX_CONCURRENCY;
  if (raw === undefined || raw.trim() === "") return DEFAULT_MAX_CONCURRENCY;
  const parsed = Number(raw);
  if (!Number.isFinite(parsed)) return DEFAULT_MAX_CONCURRENCY;
  return Math.max(1, Math.floor(parsed));
}

function envTimeoutMs(env: NodeJS.ProcessEnv): number {
  const raw = env.GASBYTE_API_INLINE_TIMEOUT_MS;
  if (raw === undefined || raw.trim() === "") return DEFAULT_TIMEOUT_MS;
  const parsed = Number(raw);
  if (!Number.isFinite(parsed) || parsed <= 0) return DEFAULT_TIMEOUT_MS;
  return parsed;
}

function resolveMaxConcurrency(override: number | undefined, env: NodeJS.ProcessEnv): number {
  if (override !== undefined && Number.isFinite(override)) {
    return Math.max(1, Math.floor(override));
  }
  return envMaxConcurrency(env);
}

function resolveTimeoutMs(override: number | undefined, env: NodeJS.ProcessEnv): number {
  if (override !== undefined && Number.isFinite(override) && override > 0) return override;
  return envTimeoutMs(env);
}

/**
 * Bounds inline connector work in the API process by concurrency and wall time.
 * Timed-out work is aborted through its signal; its slot stays occupied until the
 * underlying promise settles so runaway checks cannot pile up unboundedly.
 */
export class InlineWorkGate {
  private readonly maxConcurrency: number;
  private readonly timeoutMs: number;
  private active = 0;

  constructor(options: InlineWorkGateOptions = {}, env: NodeJS.ProcessEnv = process.env) {
    this.maxConcurrency = resolveMaxConcurrency(options.maxConcurrency, env);
    this.timeoutMs = resolveTimeoutMs(options.timeoutMs, env);
  }

  get activeCount(): number {
    return this.active;
  }

  get capacity(): number {
    return this.maxConcurrency;
  }

  async run<T>(label: string, work: (signal: AbortSignal) => Promise<T>): Promise<T> {
    if (this.active >= this.maxConcurrency) {
      throw new HttpError(`inline operation "${label}" is at capacity`, 503, 1);
    }
    this.active += 1;
    let released = false;
    const release = (): void => {
      if (released) return;
      released = true;
      this.active -= 1;
    };

    const controller = new AbortController();
    const workPromise = Promise.resolve().then(() => work(controller.signal));
    workPromise.then(release, release);

    const { promise: timeoutPromise, reject: rejectTimeout } = Promise.withResolvers<never>();
    const timer = setTimeout(() => {
      const error = new HttpError(`inline operation "${label}" timed out`, 504);
      controller.abort(error);
      rejectTimeout(error);
    }, this.timeoutMs);
    timer.unref();

    try {
      return await Promise.race([workPromise, timeoutPromise]);
    } finally {
      clearTimeout(timer);
    }
  }
}
