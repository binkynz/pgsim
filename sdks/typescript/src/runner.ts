import { spawn } from "node:child_process";

import { resolveBinary } from "./binary.ts";
import { SidecarError } from "./errors.ts";
import {
  DEFAULT_TERMINATE_GRACE_MS,
  joinStdio,
  reapProcessGroup,
  registerProcessGroup,
} from "./process.ts";
import {
  buildExploreArgs,
  buildFuzzArgs,
  buildReplayArgs,
  buildShrinkArgs,
  buildSweepArgs,
  buildVerifyArgs,
} from "./runner-args.ts";
import {
  parseExploreResult,
  parseFuzzResult,
  parseReplayResult,
  parseShrinkResult,
  parseSweepResult,
  parseVerifyResult,
} from "./runner-decode.ts";
import type { ExecResult } from "./runner-decode.ts";
import type {
  CommonRunnerOptions,
  ExploreOptions,
  ExploreResult,
  FuzzOptions,
  FuzzResult,
  ReplayOptions,
  ReplayResult,
  ShrinkOptions,
  ShrinkResult,
  SweepOptions,
  SweepResult,
  VerifyOptions,
  VerifyResult,
} from "./runner-types.ts";
import type { NonEmptyCommand } from "./types.ts";

export type {
  AttributionMode,
  ChoiceDecision,
  EvolutionInput,
  ExploreDivergence,
  ExploreOptions,
  ExploreOutcome,
  ExploreResult,
  FaultKind,
  FaultPolicy,
  FuzzOptions,
  FuzzOutcome,
  FuzzResult,
  IsolationLevel,
  NextCommands,
  NonEmptyCommand,
  PreemptionPoint,
  ReplayDivergence,
  ReplayFailedResult,
  ReplayOptions,
  ReplayOutcome,
  ReplayPassedResult,
  ReplayResult,
  SamplingStrategy,
  ScheduledFault,
  ShrinkOptions,
  ShrinkOutcome,
  ShrinkResult,
  ShrunkSummary,
  SiteKind,
  SqlFingerprint,
  SweepOptions,
  SweepOutcome,
  SweepResult,
  TriggeredFault,
  UpstreamTlsMode,
  VerifyEntryResult,
  VerifyFailedEntryResult,
  VerifyFailedResult,
  VerifyOptions,
  VerifyOutcome,
  VerifyPassedEntryResult,
  VerifyPassedResult,
  VerifyResult,
  VerifyTraceStatus,
} from "./runner-types.ts";

/**
 * Default timeout applied to CLI runner invocations (`explore`, `sweep`, `fuzz`, `shrink`,
 * `replay`, `verify`) when `options.timeoutMs` is omitted, matching the Python SDK default (120s).
 */
export const DEFAULT_CLI_TIMEOUT_MS = 120_000;
const MAX_CLI_STDERR_TAIL_BYTES = 8 * 1024;

function runCli(
  binary: string,
  args: readonly string[],
  options: Pick<CommonRunnerOptions, "cwd" | "env" | "timeoutMs">,
): Promise<ExecResult> {
  return new Promise<ExecResult>((resolve, reject) => {
    const isPosix = process.platform !== "win32";
    const proc = spawn(binary, args, {
      cwd: options.cwd,
      env: options.env !== undefined ? { ...process.env, ...options.env } : process.env,
      stdio: ["ignore", "pipe", "pipe"],
      detached: isPosix,
    });
    registerProcessGroup(proc.pid);

    const exitPromise = new Promise<number | null>((res) => {
      proc.once("exit", (code) => res(code));
      proc.once("error", () => res(null));
    });
    const stdioClosePromise = new Promise<void>((res) => {
      proc.once("close", () => res());
      proc.once("error", () => res());
    });

    const stdoutChunks: Buffer[] = [];
    let stderrTail: Buffer = Buffer.alloc(0);
    let settled = false;
    let timedOut = false;
    const timeoutMs = options.timeoutMs ?? DEFAULT_CLI_TIMEOUT_MS;
    let timer: ReturnType<typeof setTimeout> | undefined;

    const appendStderr = (chunk: Buffer): void => {
      if (chunk.length >= MAX_CLI_STDERR_TAIL_BYTES) {
        stderrTail = Buffer.from(chunk.subarray(chunk.length - MAX_CLI_STDERR_TAIL_BYTES));
        return;
      }
      const combined = Buffer.concat([stderrTail, chunk]);
      stderrTail =
        combined.length > MAX_CLI_STDERR_TAIL_BYTES
          ? combined.subarray(combined.length - MAX_CLI_STDERR_TAIL_BYTES)
          : combined;
    };

    const clearTimers = (): void => {
      if (timer !== undefined) {
        clearTimeout(timer);
        timer = undefined;
      }
    };

    const getStderr = (): string => stderrTail.toString("utf8").trim();

    const handleTimeout = async (): Promise<void> => {
      if (settled) {
        return;
      }
      timedOut = true;
      await reapProcessGroup(proc, exitPromise, DEFAULT_TERMINATE_GRACE_MS);
      await joinStdio(proc, stdioClosePromise);
      if (!settled) {
        settled = true;
        clearTimers();
        reject(
          new SidecarError(
            `pgsim ${args[0]} timed out after ${timeoutMs}ms`,
            "PROCESS_EXITED",
            { stderr: getStderr(), exitCode: proc.exitCode },
          ),
        );
      }
    };

    timer = setTimeout(() => {
      void handleTimeout();
    }, timeoutMs);

    proc.stdout?.on("data", (chunk: Buffer) => {
      stdoutChunks.push(chunk);
    });
    proc.stderr?.on("data", (chunk: Buffer) => {
      appendStderr(chunk);
    });

    proc.once("error", (err) => {
      if (settled) {
        return;
      }
      settled = true;
      clearTimers();
      void reapProcessGroup(proc, exitPromise, DEFAULT_TERMINATE_GRACE_MS).finally(() => {
        reject(
          new SidecarError(
            `failed to spawn pgsim CLI '${binary}': ${err.message}`,
            "STARTUP_FAILED",
            { stderr: getStderr() },
          ),
        );
      });
    });

    proc.once("close", (code, signal) => {
      if (settled) {
        return;
      }
      settled = true;
      clearTimers();
      void reapProcessGroup(proc, exitPromise, DEFAULT_TERMINATE_GRACE_MS).finally(() => {
        if (timedOut) {
          reject(
            new SidecarError(
              `pgsim ${args[0]} timed out after ${timeoutMs}ms`,
              "PROCESS_EXITED",
              { stderr: getStderr(), exitCode: code },
            ),
          );
          return;
        }
        if (code === null) {
          reject(
            new SidecarError(
              `pgsim ${args[0]} terminated by signal ${String(signal)}`,
              "PROCESS_EXITED",
              { stderr: getStderr(), exitCode: null },
            ),
          );
          return;
        }
        resolve({
          exitCode: code,
          stdout: Buffer.concat(stdoutChunks).toString("utf8"),
          stderr: getStderr(),
        });
      });
    });
  });
}

/**
 * Run `pgsim explore` against an external harness command.
 *
 * Resolves with `ok: false` when the CLI exits non-zero with a valid JSON
 * domain-failure envelope (`outcome: "failure_found"`). Rejects on invalid
 * options, spawn errors, timeouts, CLI error envelopes, or invalid JSON output.
 */
export async function explore(
  command: NonEmptyCommand | readonly string[],
  options: ExploreOptions,
): Promise<ExploreResult> {
  const args = buildExploreArgs(command, options);
  const binary = resolveBinary(options.binary);
  const exec = await runCli(binary, args, options);

  return parseExploreResult(exec);
}

/**
 * Run `pgsim sweep` against an external harness command.
 *
 * Resolves with `ok: false` when the CLI exits non-zero with a valid JSON
 * domain-failure envelope (`outcome: "baseline_failed" | "failure_found"`).
 * Rejects on invalid options, spawn errors, timeouts, CLI error envelopes, or
 * invalid JSON output.
 */
export async function sweep(
  command: NonEmptyCommand | readonly string[],
  options: SweepOptions,
): Promise<SweepResult> {
  const args = buildSweepArgs(command, options);
  const binary = resolveBinary(options.binary);
  const exec = await runCli(binary, args, options);

  return parseSweepResult(exec);
}

/**
 * Run `pgsim fuzz` against an external harness command.
 *
 * Resolves with `ok: false` when the CLI exits non-zero with a valid JSON
 * domain-failure envelope (`outcome: "failure_found"`). Rejects on invalid
 * options, spawn errors, timeouts, CLI error envelopes, or invalid JSON output.
 */
export async function fuzz(
  command: NonEmptyCommand | readonly string[],
  options: FuzzOptions,
): Promise<FuzzResult> {
  const args = buildFuzzArgs(command, options);
  const binary = resolveBinary(options.binary);
  const exec = await runCli(binary, args, options);

  return parseFuzzResult(exec);
}

/**
 * Run `pgsim shrink` against a failing `.trace` v1 file and external harness command.
 *
 * Resolves with `ok: false` when the CLI exits non-zero with a valid JSON
 * non-reproduction envelope (`outcome: "not_reproduced"`). Rejects on invalid options,
 * spawn errors, timeouts, CLI error envelopes, or invalid JSON output.
 */
export async function shrink(
  tracePath: string,
  command: NonEmptyCommand | readonly string[],
  options: ShrinkOptions,
): Promise<ShrinkResult> {
  const args = buildShrinkArgs(tracePath, command, options);
  const binary = resolveBinary(options.binary);
  const exec = await runCli(binary, args, options);

  return parseShrinkResult(exec);
}

/**
 * Run one-shot `pgsim replay <trace> -- <cmd>` against a recorded `.trace` v1 file.
 *
 * Resolves with `ok: false` (`outcome: "failed"`) when the CLI exits non-zero with a valid
 * JSON replay failure envelope. Rejects on invalid options, spawn errors, timeouts,
 * divergence/CLI error envelopes, or invalid JSON output.
 */
export async function replay(
  tracePath: string,
  command: NonEmptyCommand | readonly string[],
  options: ReplayOptions,
): Promise<ReplayResult> {
  const args = buildReplayArgs(tracePath, command, options);
  const binary = resolveBinary(options.binary);
  const exec = await runCli(binary, args, options);

  return parseReplayResult(exec);
}

/**
 * Run `pgsim verify <trace_dir> -- <cmd>` against a directory of `.trace` v1 files.
 *
 * Resolves with `ok: false` (`outcome: "failed"`) when the CLI exits non-zero with a valid
 * JSON verify failure envelope (exit code `1` for invariant failures, or `3` when one or
 * more traces hit strict divergence or runtime errors). Rejects on invalid options, spawn
 * errors, timeouts, CLI error envelopes, or invalid JSON output.
 */
export async function verify(
  traceDir: string,
  command: NonEmptyCommand | readonly string[],
  options: VerifyOptions = {},
): Promise<VerifyResult> {
  const args = buildVerifyArgs(traceDir, command, options);
  const binary = resolveBinary(options.binary);
  const exec = await runCli(binary, args, options);

  return parseVerifyResult(exec);
}
