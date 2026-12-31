import { verify } from "./runner.ts";
import type {
  NonEmptyCommand,
  VerifyFailedResult,
  VerifyOptions,
  VerifyPassedResult,
  VerifyResult,
} from "./runner.ts";

export type {
  NonEmptyCommand,
  VerifyEntryResult,
  VerifyFailedEntryResult,
  VerifyFailedResult,
  VerifyOptions,
  VerifyOutcome,
  VerifyPassedEntryResult,
  VerifyPassedResult,
  VerifyResult,
  VerifyTraceStatus,
} from "./runner.ts";

/**
 * Format a human-readable summary of all failing, diverged, or errored entries in a
 * {@link VerifyFailedResult} for test failure messages and custom runners.
 */
export function formatVerifyFailure(traceDir: string, result: VerifyFailedResult): string {
  const lines = [
    `pgsim verify failed for '${traceDir}' (${result.failedCount}/${result.tracesReplayed} failed, exitCode=${result.exitCode})`,
  ];

  for (const entry of result.results) {
    if (entry.status === "passed") {
      continue;
    }
    const reason = entry.reason.length > 0 ? `: ${entry.reason}` : "";
    lines.push(`  - ${entry.name} [${entry.status}]${reason}`);
    if (entry.harnessExitCode !== undefined) {
      lines.push(`    harness_exit_code: ${entry.harnessExitCode}`);
    }
    if (entry.harnessStdoutTail !== undefined && entry.harnessStdoutTail.length > 0) {
      lines.push(`    stdout: ${entry.harnessStdoutTail.trim()}`);
    }
    if (entry.harnessStderrTail !== undefined && entry.harnessStderrTail.length > 0) {
      lines.push(`    stderr: ${entry.harnessStderrTail.trim()}`);
    }
  }

  return lines.join("\n");
}

/**
 * Replay every `.trace` v1 file in `traceDir` against `command` via `pgsim verify`.
 *
 * Thin alias for {@link verify} exported from `@pgsim/sdk/test` for cross-SDK naming parity
 * with Python's `replay_traces` and Go's `ReplayTraces`. Framework-agnostic (zero test-runner
 * imports): usable with `node:test`, Vitest, or Jest. Rejects on invalid options, spawn errors,
 * timeouts, CLI error envelopes, or malformed output.
 */
export async function replayTraces(
  traceDir: string,
  command: NonEmptyCommand | readonly string[],
  options: VerifyOptions = {},
): Promise<VerifyResult> {
  return verify(traceDir, command, options);
}

/**
 * Replay every `.trace` v1 file in `traceDir` against `command` and throw if any trace fails,
 * diverges, or errors.
 *
 * Framework-agnostic (zero test-runner imports): usable with `node:test`, Vitest, or Jest.
 * Returns the narrowed {@link VerifyPassedResult} when all traces succeed.
 */
export async function assertTracesPass(
  traceDir: string,
  command: NonEmptyCommand | readonly string[],
  options: VerifyOptions = {},
): Promise<VerifyPassedResult> {
  const result = await replayTraces(traceDir, command, options);
  if (!result.ok) {
    throw new Error(formatVerifyFailure(traceDir, result));
  }

  return result;
}
