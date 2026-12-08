import type { ConnectionBudget } from "../core/types.ts";
import { ConnectorError } from "../core/errors.ts";

export interface AccountConnectionBudget {
  account: string;
  maxConnections?: number;
  fixedConnections: number;
  perStream: number;
  transientConnections: number;
}

/** Combine source and destination requirements for accounts used by both. */
export function mergeConnectionBudgets(
  budgets: Array<ConnectionBudget | undefined>,
): AccountConnectionBudget[] {
  const byAccount = new Map<string, AccountConnectionBudget>();
  for (const budget of budgets) {
    if (!budget) continue;
    const current = byAccount.get(budget.account) ?? {
      account: budget.account,
      fixedConnections: 0,
      perStream: 0,
      transientConnections: 0,
    };
    if (budget.maxConnections !== undefined) {
      current.maxConnections =
        current.maxConnections === undefined
          ? budget.maxConnections
          : Math.min(current.maxConnections, budget.maxConnections);
    }
    current.fixedConnections += budget.fixedConnections ?? 0;
    current.perStream += budget.perStream;
    // Source and destination do not run DDL at the same time in one sync, so
    // reserving the larger transient requirement is enough.
    current.transientConnections = Math.max(
      current.transientConnections,
      budget.transientConnections ?? 0,
    );
    byAccount.set(budget.account, current);
  }
  return [...byAccount.values()];
}

/** Streams one account can support, or undefined when the account has no cap. */
export function maxStreamsForBudget(budget: AccountConnectionBudget): number | undefined {
  if (budget.maxConnections === undefined) return undefined;

  const available =
    budget.maxConnections - budget.fixedConnections - budget.transientConnections;
  if (budget.perStream <= 0) {
    if (available < 0) {
      throw new ConnectorError(
        "config",
        `max_connections=${budget.maxConnections} cannot cover this connector's fixed and transient MySQL connections; increase it`,
      );
    }
    return Number.POSITIVE_INFINITY;
  }
  const streams = Math.floor(available / budget.perStream);
  if (streams < 1) {
    throw new ConnectorError(
      "config",
      `max_connections=${budget.maxConnections} is too low for this sync: ` +
        `${budget.fixedConnections} fixed and ${budget.transientConnections} transient connection(s) leave ` +
        `${Math.max(0, available)} for stream connections that need ${budget.perStream} each. Increase it.`,
    );
  }
  return streams;
}

/**
 * CDC reads every selected stream through one source connection, but the
 * destination keeps one connection per stream. Reject a selection that the
 * configured account budget cannot hold instead of exceeding it at runtime.
 */
export function assertCdcStreamCount(
  streamCount: number,
  budgets: Array<ConnectionBudget | undefined>,
): void {
  for (const budget of mergeConnectionBudgets(budgets)) {
    if (budget.maxConnections === undefined || budget.perStream <= 0) continue;
    const allowed = maxStreamsForBudget(budget);
    if (allowed !== undefined && streamCount > allowed) {
      throw new ConnectorError(
        "config",
        `max_connections=${budget.maxConnections} supports ${allowed} concurrent stream connection(s), ` +
          `but this CDC sync selects ${streamCount}. Increase max_connections or split the streams across connections.`,
      );
    }
  }
}

/**
 * Resolve the job's stream concurrency. A configured max_connections budget
 * overrides the app default; with no configured budget the default applies.
 */
export function resolveStreamConcurrency(
  requested: number,
  budgets: Array<ConnectionBudget | undefined>,
): number {
  const fallback = Number.isFinite(requested) ? requested : 4;
  let configured: number | undefined;
  for (const budget of mergeConnectionBudgets(budgets)) {
    if (budget.maxConnections === undefined) continue;
    const allowed = maxStreamsForBudget(budget);
    if (allowed === undefined || budget.perStream <= 0) continue;
    configured = configured === undefined ? allowed : Math.min(configured, allowed);
  }
  return Math.max(1, Math.min(configured ?? fallback, 32));
}
