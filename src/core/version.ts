import packageJson from "../../package.json";

/** Single source of truth for the product version: package.json. */
export const VERSION: string = packageJson.version;
