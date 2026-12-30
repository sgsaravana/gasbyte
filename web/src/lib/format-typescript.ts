export async function formatTypeScript(source: string): Promise<string> {
  const [prettierModule, typescriptPlugin, estreePlugin] = await Promise.all([
    import("prettier/standalone"),
    import("prettier/plugins/typescript"),
    import("prettier/plugins/estree"),
  ]);
  return prettierModule.default.format(source, {
    parser: "typescript",
    plugins: [typescriptPlugin.default, estreePlugin.default],
    printWidth: 100,
    tabWidth: 2,
    semi: true,
    singleQuote: false,
    trailingComma: "all",
  });
}
