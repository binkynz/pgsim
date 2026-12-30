import { createRequire } from "node:module";

import { ParseError } from "./errors.ts";

const PLATFORM_PACKAGES: Readonly<Record<string, string>> = {
  "linux-x64": "@pgsim/cli-linux-x64",
  "linux-arm64": "@pgsim/cli-linux-arm64",
  "darwin-x64": "@pgsim/cli-darwin-x64",
  "darwin-arm64": "@pgsim/cli-darwin-arm64",
  "win32-x64": "@pgsim/cli-win32-x64",
  "win32-arm64": "@pgsim/cli-win32-arm64",
};

/**
 * Return the optional npm package name providing the prebuilt `pgsim` binary
 * for the given OS/arch pair, or `null` if no prebuilt package is mapped.
 */
export function platformPackageName(
  platform: string = process.platform,
  arch: string = process.arch,
): string | null {
  return PLATFORM_PACKAGES[`${platform}-${arch}`] ?? null;
}

/**
 * Resolve the `pgsim` CLI binary path without requiring Cargo.
 *
 * Precedence:
 * 1. Explicit non-empty `explicit` argument (empty/whitespace throws `ParseError`).
 * 2. `PGSIM_BIN` environment variable (empty/whitespace throws `ParseError`).
 * 3. Optional `@pgsim/cli-<os>-<arch>/bin/pgsim(.exe)` package via `createRequire`.
 * 4. Fallback `"pgsim"`.
 */
export function resolveBinary(explicit?: string): string {
  if (explicit !== undefined) {
    if (typeof explicit !== "string" || explicit.trim().length === 0) {
      throw new ParseError("sidecar binary path must not be empty", "binary");
    }

    return explicit;
  }

  const envBin = process.env.PGSIM_BIN;
  if (envBin !== undefined) {
    if (envBin.trim().length === 0) {
      throw new ParseError("PGSIM_BIN environment variable must not be empty", "PGSIM_BIN");
    }

    return envBin;
  }

  const pkg = platformPackageName();
  if (pkg !== null) {
    const binName = process.platform === "win32" ? "pgsim.exe" : "pgsim";
    try {
      const req = createRequire(import.meta.url);

      return req.resolve(`${pkg}/bin/${binName}`);
    } catch {
      // Optional platform package not installed; fall back to PATH lookup.
    }
  }

  return "pgsim";
}
