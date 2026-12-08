#!/usr/bin/env node
import { readFileSync, writeFileSync } from "node:fs";

const [version, image] = process.argv.slice(2);
if (!version || !image) {
  console.error("usage: node scripts/set-version.mjs <version> <image>");
  process.exit(2);
}

const changed = [];

function update(path, pattern, replacement) {
  const before = readFileSync(path, "utf8");
  if (!before.match(pattern)) throw new Error(`${path}: version marker did not match`);
  const after = before.replace(pattern, replacement);
  if (after === before) return;
  writeFileSync(path, after);
  changed.push(path);
}

function updateAll(path, pattern, replacement, minimum) {
  const before = readFileSync(path, "utf8");
  const matches = before.match(pattern) ?? [];
  if (matches.length < minimum) {
    throw new Error(`${path}: expected at least ${minimum} version markers, found ${matches.length}`);
  }
  const after = before.replace(pattern, replacement);
  if (after === before) return;
  writeFileSync(path, after);
  changed.push(path);
}

function updatePackageVersion() {
  const path = "package.json";
  const pkg = JSON.parse(readFileSync(path, "utf8"));
  pkg.version = version;
  writeFileSync(path, `${JSON.stringify(pkg, null, 2)}\n`);
  changed.push(path);
}

updatePackageVersion();
update("Dockerfile", /^ARG GASBYTE_VERSION=.*$/m, `ARG GASBYTE_VERSION=${version}`);
updateAll("docker-compose.yml", /^    image: ghcr\.io\/.*$/gm, `    image: ${image}:${version}`, 3);
update("deploy/helm/gasbyte/Chart.yaml", /^version:.*$/m, `version: ${version}`);
update("deploy/helm/gasbyte/Chart.yaml", /^appVersion:.*$/m, `appVersion: "${version}"`);
update("deploy/helm/gasbyte/values.yaml", /^  repository:.*$/m, `  repository: ${image}`);
update("deploy/helm/gasbyte/values.yaml", /^  tag:.*$/m, `  tag: "${version}"`);

update("README.md", /^\*\*Status:\*\* `[^`]+`/m, `**Status:** \`${version}\``);
update("documentation/PLAN.md", /^\*\*Current version:\*\* .*$/m, `**Current version:** ${version}`);
update("documentation/PLAN.md", /^## 3\. Current release — .*$/m, `## 3. Current release — ${version}`);
update("documentation/PRD.md", /^\*\*Version:\*\* .*$/m, `**Version:** ${version}`);
update("documentation/PRD.md", /The current `[^`]+` build/m, `The current \`${version}\` build`);
update("documentation/IMPLEMENTATION.md", /^\*\*Status:\*\* `[^`]+`/m, `**Status:** \`${version}\``);

console.log(`set ${version} (${image}) in ${changed.length} files`);
