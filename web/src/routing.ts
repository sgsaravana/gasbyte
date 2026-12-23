export type Tab =
  | "dashboard"
  | "connections"
  | "sources"
  | "destinations"
  | "connectors"
  | "transformations"
  | "triggers"
  | "secrets"
  | "audit";

const TABS: Tab[] = [
  "connections",
  "sources",
  "destinations",
  "connectors",
  "transformations",
  "triggers",
  "secrets",
  "audit",
];

export interface Route {
  tab: Tab;
  connection: string | null;
  newConnection: boolean;
}

const DEFAULT_ROUTE: Route = { tab: "dashboard", connection: null, newConnection: false };

export function routeFromHash(hash: string): Route {
  const path = hash.replace(/^#\/?/, "").replace(/\/+$/, "");
  if (!path) return DEFAULT_ROUTE;
  const [head, ...rest] = path.split("/");
  if (!TABS.includes(head as Tab)) return DEFAULT_ROUTE;
  const tab = head as Tab;
  if (tab === "connections" && rest.length > 0) {
    if (rest.length === 1 && rest[0] === "new") {
      return { tab, connection: null, newConnection: true };
    }
    try {
      return { tab, connection: decodeURIComponent(rest.join("/")), newConnection: false };
    } catch {
      return DEFAULT_ROUTE;
    }
  }
  return { tab, connection: null, newConnection: false };
}

export function hashFromRoute(route: Route): string {
  if (route.tab === "dashboard") return "";
  if (route.tab !== "connections") return `#/${route.tab}`;
  if (route.newConnection) return "#/connections/new";
  if (route.connection) return `#/connections/${encodeURIComponent(route.connection)}`;
  return "#/connections";
}
