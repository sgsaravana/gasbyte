import packageJson from "../../package.json";

/** Runtime build version, falling back to package.json for local development. */
export const VERSION: string = process.env.GASBYTE_VERSION || packageJson.version;
