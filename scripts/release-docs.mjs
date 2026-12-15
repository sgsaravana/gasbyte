#!/usr/bin/env node
import { execFileSync } from "node:child_process";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";

const [version, tagArg, releaseJsonPath] = process.argv.slice(2);
if (!version || !tagArg) {
  console.error("usage: node scripts/release-docs.mjs <version> <tag> [release-json]");
  process.exit(2);
}
if (!/^[0-9A-Za-z][0-9A-Za-z0-9._+-]*$/.test(version)) {
  throw new Error(`invalid release version: ${version}`);
}
if (tagArg.startsWith("-")) {
  throw new Error(`invalid release tag: ${tagArg}`);
}

function git(args, { allowFailure = false } = {}) {
  try {
    return execFileSync("git", args, {
      encoding: "utf8",
      stdio: ["ignore", "pipe", "pipe"],
    }).trim();
  } catch (error) {
    if (allowFailure) return null;
    const detail = error.stderr?.toString().trim() || error.message;
    throw new Error(`git ${args.join(" ")} failed: ${detail}`);
  }
}

function resolveTag(tag) {
  for (const candidate of [tag, `v${version}`]) {
    if (!candidate || candidate.startsWith("-")) continue;
    if (git(["rev-parse", "--verify", "--quiet", `${candidate}^{commit}`], { allowFailure: true })) {
      return candidate;
    }
  }
  throw new Error(`release tag not found: ${tag} (version ${version})`);
}

function findPreviousTag(tag) {
  const previous = git(
    ["describe", "--tags", "--abbrev=0", "--match", "v*", `${tag}^`],
    { allowFailure: true },
  );
  return previous && previous !== tag ? previous : null;
}

function readReleaseMetadata() {
  if (!releaseJsonPath || !existsSync(releaseJsonPath)) return {};
  const raw = readFileSync(releaseJsonPath, "utf8").trim();
  if (!raw) return {};
  try {
    const parsed = JSON.parse(raw);
    return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : {};
  } catch (error) {
    throw new Error(`invalid release metadata JSON ${releaseJsonPath}: ${error.message}`);
  }
}

function textField(release, name) {
  return typeof release[name] === "string" ? release[name].trim() : "";
}

function releaseTitleSuffix(releaseName) {
  return releaseName
    .replace(/^gasbyte\s+/i, "")
    .replace(/^v?\d+\.\d+\.\d+(?:[-+][0-9A-Za-z.-]+)?\s*[—–-]?\s*/, "")
    .trim();
}

const tag = resolveTag(tagArg);
const previousTag = findPreviousTag(tag);
const commit = git(["rev-parse", `${tag}^{commit}`]);
const shortCommit = commit.slice(0, 7);
const release = readReleaseMetadata();

const migrationFiles = previousTag
  ? (git(
      ["diff", "--name-only", "--diff-filter=AM", `${previousTag}..${tag}`, "--", "src/db/migrations"],
      { allowFailure: true },
    ) ?? "")
      .split("\n")
      .map((line) => line.trim())
      .filter((line) => line.endsWith(".sql"))
      .sort()
  : [];

const commitSubjects = previousTag
  ? (git(["log", "--no-merges", "--format=%s", `${previousTag}..${tag}`], { allowFailure: true }) ?? "")
      .split("\n")
      .map((line) => line.trim())
      .filter(Boolean)
  : [];
const uniqueSubjects = [...new Set(commitSubjects)];
const generatedBody = uniqueSubjects.length > 0
  ? uniqueSubjects.map((subject) => `- ${subject}`).join("\n")
  : "- Release notes were not supplied with the GitHub release and no commit summary was available.";

const releaseBody = textField(release, "body") || generatedBody;
const rawUrl = textField(release, "url");
const releaseUrl = /^https?:\/\//.test(rawUrl) ? rawUrl : "";
const publishedAt = textField(release, "publishedAt") || textField(release, "published_at");
const releaseDate = /^\d{4}-\d{2}-\d{2}/.test(publishedAt)
  ? publishedAt.slice(0, 10)
  : new Date().toISOString().slice(0, 10);
const titleSuffix = releaseTitleSuffix(textField(release, "name"));
const notesHeading = titleSuffix
  ? `# Gasbyte ${version} — ${titleSuffix}`
  : `# Gasbyte ${version} — release notes`;
const compare = previousTag ? `${previousTag}...${tag}` : tag;

function migrationBullets() {
  if (migrationFiles.length === 0) {
    return ["- No new database migrations were added in this release."];
  }
  return [
    "- Migrations added in this release:",
    ...migrationFiles.map((file) => `  - \`${file}\``),
  ];
}

const notesMetadata = [
  `- **Release date:** ${releaseDate}`,
  `- **Compare:** \`${compare}\``,
  "- **Checklist:** [`../RELEASE_CHECKLIST.md`](../RELEASE_CHECKLIST.md)",
  ...(releaseUrl ? [`- **GitHub release:** <${releaseUrl}>`] : []),
].join("\n");

const notesUpgrade = [
  ...migrationBullets(),
  "- Migrations are forward-only and additive; take a metadata database backup before upgrading.",
  "- Review the published release notes above and [`../ROLLBACK.md`](../ROLLBACK.md) before upgrading or rolling back.",
].join("\n");

const rollbackNotes = `Follow [\`../ROLLBACK.md\`](../ROLLBACK.md). The previous image${
  previousTag ? ` (\`${previousTag}\`)` : ""
} can run on additive schema changes and ignores tables and columns it does not know about; features introduced in this release stop until re-upgrade. Restoring a pre-upgrade schema requires restoring the metadata database from a snapshot.`;

const notesDocument = `${notesHeading}

${notesMetadata}

## Highlights and changes

${releaseBody}

## Upgrade notes

${notesUpgrade}

## Rollback

${rollbackNotes}
`;

const checklistMetadata = [
  "- **Status:** Release workflow completed verification and image publication; documentation updated",
  `- **Release:** \`${version}\``,
  `- **Tag:** \`${tag}\``,
  `- **Base:** \`main\` at \`${shortCommit}\` (tag \`${tag}\`)`,
  `- **Last reviewed:** ${releaseDate}`,
  `- **Previous release:** ${previousTag ? `\`${previousTag}\`` : "None"}`,
  `- **Release notes:** [\`releases/${version}.md\`](releases/${version}.md)`,
  ...(releaseUrl ? [`- **GitHub release:** <${releaseUrl}>`] : []),
].join("\n");

const checklistUpgrade = [
  ...migrationBullets(),
  "- Migrations are forward-only and additive; take a metadata database backup before upgrading.",
  "- Upgrade instructions and behavior changes are described in the published release notes above and in the GitHub release.",
  "- Review [`ROLLBACK.md`](ROLLBACK.md) before changing image tags or restoring a database.",
].join("\n");

const checklistRollback = `Follow [\`ROLLBACK.md\`](ROLLBACK.md). The previous image${
  previousTag ? ` (\`${previousTag}\`)` : ""
} can run on additive schema changes and ignores tables and columns it does not know about; features introduced in this release stop until re-upgrade. Restoring a pre-upgrade schema requires restoring the metadata database from a snapshot.`;

const checklistDocument = `# Gasbyte ${version} release checklist

${checklistMetadata}

## 1. Release scope

${releaseBody}

## 2. Pre-tag gates

The reusable CI workflow passed on \`${tag}\` before this release image was published.

| Gate | Command | Result |
|---|---|---|
| Type check | \`bun run typecheck\` | Pass |
| Version references and documentation links | \`bun run verify\` | Pass |
| Automated suite | \`bun test\` | Pass |
| End-to-end smoke | \`bun run scripts/e2e.ts\` | Pass |
| Production build | \`bun run build\` | Pass |
| Helm lint/render and manifest parse | Helm matrix + \`bun scripts/verify-manifests.ts\` | Pass |
| Process-level HA failover | \`bun run verify:ha-process\` | Pass |

Browser UI, cluster, SSO, and published-image smoke checks are not automated by this workflow; run them when the release changes those surfaces.

## 3. Upgrade and migration notes

${checklistUpgrade}

## 4. Rollback notes

${checklistRollback}

## 5. Release steps

- [x] Merge the release scope to \`main\`
- [x] Tag \`${tag}\` and pass CI verification
- [x] Build and publish the container image
- [x] Publish the GitHub release
- [x] Generate release notes and refresh this checklist
- [x] Apply version and documentation updates to \`main\` (or open the release update PR)
- [ ] Run manual post-release smoke checks when applicable
- [ ] Announce the release

## 6. Release notes outline

See [\`releases/${version}.md\`](releases/${version}.md).
`;

const releasesDir = "documentation/releases";
mkdirSync(releasesDir, { recursive: true });
const notesPath = join(releasesDir, `${version}.md`);
writeFileSync("documentation/RELEASE_CHECKLIST.md", checklistDocument);
writeFileSync(notesPath, notesDocument);
console.log(`updated documentation/RELEASE_CHECKLIST.md and ${notesPath} for ${tag}`);
