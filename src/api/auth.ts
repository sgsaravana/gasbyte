import { createHash, timingSafeEqual } from "node:crypto";
import type { Db } from "../db/client.ts";
import { findTokenByHash, touchApiToken } from "../db/repo.ts";

export type Role = "viewer" | "editor" | "admin";

export interface AuthContext {
  role: Role;
  actor: string;
  tokenId?: string;
}

declare module "fastify" {
  interface FastifyRequest {
    auth: AuthContext | null;
  }
}

const RANK: Record<Role, number> = { viewer: 1, editor: 2, admin: 3 };

export function hashToken(token: string): string {
  return createHash("sha256").update(token).digest("hex");
}

export function can(role: Role, required: Role): boolean {
  return RANK[role] >= RANK[required];
}

function constantTimeEqual(expected: string, provided: string): boolean {
  const a = Buffer.from(expected);
  const b = Buffer.from(provided);
  if (a.length !== b.length) return false;
  return timingSafeEqual(a, b);
}

export async function authenticate(
  db: Db,
  envToken: string | undefined,
  token: string | undefined,
): Promise<AuthContext | null> {
  if (!token) return null;
  if (envToken && constantTimeEqual(envToken, token)) {
    return { role: "admin", actor: "env-token" };
  }
  const row = await findTokenByHash(db, hashToken(token));
  if (!row) return null;
  void touchApiToken(db, row.id).catch(() => undefined);
  return { role: row.role, actor: `token:${row.name}`, tokenId: row.id };
}

/**
 * Central route policy: admin-only operational endpoints, read-only for viewers,
 * everything else mutating requires editor.
 */
export function requiredRole(method: string, url: string): Role {
  const path = url.split("?")[0] ?? url;
  if (path.startsWith("/api/tokens") || path.startsWith("/api/audit") || path.startsWith("/api/backup")) {
    return "admin";
  }
  if (method === "GET" || method === "HEAD") return "viewer";
  return "editor";
}
