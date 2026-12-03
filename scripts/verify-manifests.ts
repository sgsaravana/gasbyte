/**
 * Parse every YAML document in the given files and require it to be a mapping.
 * Catches broken Helm render output and Compose/example manifests.
 *
 * Usage: bun scripts/verify-manifests.ts <file...>
 */
const files = process.argv.slice(2);
if (files.length === 0) {
  console.error("usage: bun scripts/verify-manifests.ts <file...>");
  process.exit(1);
}

let documents = 0;
for (const file of files) {
  const text = await Bun.file(file).text();
  const parts = text.split(/^---\s*$/m);
  for (const [index, part] of parts.entries()) {
    if (!part.trim()) continue;
    let parsed: unknown;
    try {
      parsed = Bun.YAML.parse(part);
    } catch (error) {
      throw new Error(`${file} document ${index + 1}: ${error instanceof Error ? error.message : String(error)}`);
    }
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
      throw new Error(`${file} document ${index + 1}: not a YAML mapping`);
    }
    documents++;
  }
}

console.log(`verified ${documents} manifest document(s) in ${files.length} file(s)`);

export {};
