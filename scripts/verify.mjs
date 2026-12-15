#!/usr/bin/env node
import { existsSync, readdirSync, readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { parse } from "yaml";

const failures = [];
const check = (condition, message) => {
  if (!condition) failures.push(message);
};

const pkg = JSON.parse(readFileSync("package.json", "utf8"));
const version = pkg.version;
const dockerfile = readFileSync("Dockerfile", "utf8");
const compose = parse(readFileSync("docker-compose.yml", "utf8"));
const chart = parse(readFileSync("deploy/helm/gasbyte/Chart.yaml", "utf8"));
const values = parse(readFileSync("deploy/helm/gasbyte/values.yaml", "utf8"));

check(/^ARG GASBYTE_VERSION=.*$/m.test(dockerfile), "Dockerfile is missing ARG GASBYTE_VERSION");
check(
  dockerfile.includes(`ARG GASBYTE_VERSION=${version}`),
  `Dockerfile version does not match package.json (${version})`,
);

const images = Object.values(compose.services ?? {})
  .map((service) => service?.image)
  .filter((image) => typeof image === "string" && image.startsWith("ghcr.io/"));
check(images.length >= 3, "docker-compose.yml must reference the release image for api, worker and scheduler");
for (const image of images) {
  check(image === `${values.image.repository}:${version}`, `compose image ${image} does not match ${version}`);
}

check(chart.version === version, `Chart.yaml version ${chart.version} does not match package.json ${version}`);
check(chart.appVersion === version, `Chart.yaml appVersion ${chart.appVersion} does not match package.json ${version}`);
check(values.image.repository === "ghcr.io/sgsaravana/gasbyte", "Helm image repository is not the release registry");
check(values.image.tag === version, `Helm image tag ${values.image.tag} does not match package.json ${version}`);

const includePath = resolve("deploy/compose", "../../docker-compose.yml");
check(existsSync(includePath), "deploy/compose include path does not resolve");

const versionedDocs = [
  ["README.md", /^\*\*Status:\*\* `([^`]+)`/m],
  ["documentation/PLAN.md", /^\*\*Current version:\*\* (.+)$/m],
  ["documentation/PRD.md", /^\*\*Version:\*\* (.+)$/m],
  ["documentation/IMPLEMENTATION.md", /^\*\*Status:\*\* `([^`]+)`/m],
];
for (const [file, pattern] of versionedDocs) {
  const match = readFileSync(file, "utf8").match(pattern);
  check(match?.[1]?.trim() === version, `${file} version does not match package.json ${version}`);
}

const releaseNoteDocs = readdirSync("documentation/releases")
  .filter((name) => name.endsWith(".md"))
  .sort()
  .map((name) => `documentation/releases/${name}`);

const linkPattern = /\[[^\]]*\]\(([^)\s]+)\)/g;
for (const file of [
  "README.md",
  "DISCLAIMER.md",
  "documentation/PLAN.md",
  "documentation/PRD.md",
  "documentation/IMPLEMENTATION.md",
  "documentation/TEST_PLAN.md",
  "documentation/V1_SCOPE_DECISIONS.md",
  "documentation/ROLLBACK.md",
  "documentation/DESIGN_SYSTEM.md",
  "documentation/EVENT_TRIGGERS.md",
  "documentation/RELEASE_CHECKLIST.md",
  ...releaseNoteDocs,
  "documentation/archive/STABLE_RELEASE_CHECKLIST.md",
]) {
  const text = readFileSync(file, "utf8");
  for (const match of text.matchAll(linkPattern)) {
    const target = match[1];
    if (/^(https?:|mailto:|#)/.test(target)) continue;
    const path = target.split("#")[0];
    check(existsSync(resolve(dirname(file), path)), `${file}: broken local link ${target}`);
  }
}

if (failures.length > 0) {
  for (const failure of failures) console.error(`verify: ${failure}`);
  process.exit(1);
}
console.log(`verify: ${version} references and local documentation links are consistent`);
