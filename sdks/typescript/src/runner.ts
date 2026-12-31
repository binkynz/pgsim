import { spawn } from "node:child_process";
import type { ChildProcess } from "node:child_process";

import { resolveBinary } from "./binary.ts";
import { SidecarError } from "./errors.ts";
import {
  DEFAULT_TERMINATE_GRACE_MS,
  joinStdio,
  waitWithTimeout,
} from "./process.ts";
import {
  buildExploreArgs,
  buildFuzzArgs,
  buildReplayArgs,
  buildShrinkArgs,
  buildSweepArgs,
} from "./runner-args.ts";
import {
  parseExploreResult,
  parseFuzzResult,
  parseReplayResult,
  parseShrinkResult,
  parseSweepResult,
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
} from "./runner-types.ts";
import type { NonEmptyCommand } from "./types.ts";

export type {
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
} from "./runner-types.ts";

/**
 * Default timeout applied to CLI runner invocations (`explore`, `sweep`, `fuzz`, `shrink`,
 * `replay`) when `options.timeoutMs` is omitted, matching the Python SDK default (120s).
 */
export const DEFAULT_CLI_TIMEOUT_MS = 120_000;
const MAX_CLI_STDERR_TAIL_BYTES = 8 * 1024;

function killProcessGroup(proc: ChildProcess, signal: NodeJS.Signals): void {
  if (process.platform !== "win32" && proc.pid !== undefined) {
    try {
      process.kill(-proc.pid, signal);
      return;
    } catch {
      // Process group may have already exited.
    }
  }
  try {
    proc.kill(signal);
  } catch {
    // Process may have already exited.
  }
}

function runCli(
  binary: string,
  args: readonly string[],
  options: CommonRunnerOptions,
): Promise<ExecResult> {
  return new Promise<ExecResult>((resolve, reject) => {
    const isPosix = process.platform !== "win32";
    const proc = spawn(binary, args, {
      cwd: options.cwd,
      env: options.env !== undefined ? { ...process.env, ...options.env } : process.env,
      stdio: ["ignore", "pipe", "pipe"],
      detached: isPosix,
    });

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
      killProcessGroup(proc, "SIGTERM");
      const exitedOnTerm = await waitWithTimeout(exitPromise, DEFAULT_TERMINATE_GRACE_MS);
      if (!exitedOnTerm) {
        killProcessGroup(proc, "SIGKILL");
        await exitPromise;
      }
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
      reject(
        new SidecarError(
          `failed to spawn pgsim CLI '${binary}': ${err.message}`,
          "STARTUP_FAILED",
          { stderr: getStderr() },
        ),
      );
    });

    proc.once("close", (code, signal) => {
      if (settled) {
        return;
      }
      settled = true;
      clearTimers();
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
