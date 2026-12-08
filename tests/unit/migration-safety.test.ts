import { describe, expect, it } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const MIGRATIONS_DIR = fileURLToPath(new URL("../../src/db/migrations/", import.meta.url));

/**
 * Rollback policy: an older image runs on the newer schema, so shipped migrations
 * must be additive or constraint-relaxing. Dropping tables/columns, deleting rows,
 * truncating, or renaming makes an image rollback unsafe; update documentation/ROLLBACK.md and the
 * release plan before shipping one.
 */
const DESTRUCTIVE_STATEMENTS: { label: string; pattern: RegExp }[] = [
  { label: "drop table", pattern: /\bdrop\s+table\b/i },
  { label: "drop column", pattern: /\bdrop\s+column\b/i },
  { label: "drop schema", pattern: /\bdrop\s+schema\b/i },
  { label: "truncate", pattern: /\btruncate\b/i },
  { label: "delete from", pattern: /\bdelete\s+from\b/i },
  { label: "rename table or column", pattern: /\brename\s+(?:table|column)\b/i },
];

describe("migration rollback safety", () => {
  const files = readdirSync(MIGRATIONS_DIR).filter((file) => file.endsWith(".sql"));

  it("keeps every migration additive so an older image can run the newer schema", () => {
    expect(files.length).toBeGreaterThan(0);

    const violations = files.flatMap((file) => {
      const sql = readFileSync(join(MIGRATIONS_DIR, file), "utf8");
      return DESTRUCTIVE_STATEMENTS.filter(({ pattern }) => pattern.test(sql)).map(
        ({ label }) => `${file}: ${label}`,
      );
    });

    expect(violations).toEqual([]);
  });
});
