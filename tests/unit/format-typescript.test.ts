import { describe, expect, it } from "bun:test";
import { formatTypeScript } from "../../web/src/lib/format-typescript.ts";

describe("formatTypeScript", () => {
  it("formats TypeScript with Prettier", async () => {
    const formatted = await formatTypeScript(
      "export default function transform(input:{name:string}){return {name:input.name}}",
    );
    expect(formatted).toBe(
      "export default function transform(input: { name: string }) {\n  return { name: input.name };\n}\n",
    );
  });
});
