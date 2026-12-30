import { spawn } from "node:child_process";

import { resolveBinary } from "./binary.ts";
import { SidecarError } from "./errors.ts";
import { DEFAULT_TERMINATE_GRACE_MS } from "./process.ts";
import {
  buildExploreArgs,
  buildFuzzArgs,
  buildShrinkArgs,
  buildSweepArgs,
} from "./runner-args.ts";
import {
  parseExploreResult,
  parseFuzzResult,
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
  ExploreResult,
  ExploreStatus,
  FaultKind,
  FaultPolicy,
  FuzzOptions,
  FuzzResult,
  FuzzStatus,
  IsolationLevel,
  NextCommands,
  NonEmptyCommand,
  PreemptionPoint,
  SamplingStrategy,
  ScheduledFault,
  ShrinkOptions,
  ShrinkOutcome,
  ShrinkResult,
  SiteKind,
  SqlFingerprint,
  SweepOptions,
  SweepResult,
  SweepSamplingStrategy,
  SweepStatus,
  TriggeredFault,
} from "./runner-types.ts";

function runCli(
  binary: string,
  args: readonly string[],
  options: CommonRunnerOptions,
): Promise<ExecResult> {
  return new Promise<ExecResult>((resolve, reject) => {
    const proc = spawn(binary, args, {
      cwd: options.cwd,
      env: options.env !== undefined ? { ...process.env, ...options.env } : process.env,
      stdio: ["ignore", "pipe", "pipe"],
    });

    const stdoutChunks: Buffer[] = [];
    const stderrChunks: Buffer[] = [];
    let settled = false;
    let timedOut = false;
    let timeoutMs = 0;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let killTimer: ReturnType<typeof setTimeout> | undefined;

    const clearTimers = (): void => {
      if (timer !== undefined) {
        clearTimeout(timer);
        timer = undefined;
      }
      if (killTimer !== undefined) {
        clearTimeout(killTimer);
        killTimer = undefined;
      }
    };

    const getStderr = (): string => Buffer.concat(stderrChunks).toString("utf8").trim();

    if (options.timeoutMs !== undefined) {
      timeoutMs = options.timeoutMs;
      timer = setTimeout(() => {
        if (settled) {
          return;
        }
        timedOut = true;
        try {
          proc.kill("SIGTERM");
        } catch {
          // Process may have already exited.
        }
        killTimer = setTimeout(() => {
          try {
            if (proc.exitCode === null && proc.signalCode === null) {
              proc.kill("SIGKILL");
            }
          } catch {
            // Process may have already exited.
          }
        }, DEFAULT_TERMINATE_GRACE_MS);
        killTimer.unref?.();
      }, timeoutMs);
    }

    proc.stdout?.on("data", (chunk: Buffer) => {
      stdoutChunks.push(chunk);
    });
    proc.stderr?.on("data", (chunk: Buffer) => {
      stderrChunks.push(chunk);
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
 * Run `pgsim explore --json` against an external harness command.
 *
 * Resolves with `ok: false` when the CLI exits non-zero with a valid JSON
 * domain-failure envelope (`status: "failure_found"`). Rejects on invalid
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
 * Run `pgsim sweep --json` against an external harness command.
 *
 * Resolves with `ok: false` when the CLI exits non-zero with a valid JSON
 * domain-failure envelope (`status: "baseline_failed" | "failure_found"`).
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
 * Run `pgsim fuzz --json` against an external harness command.
 *
 * Resolves with `ok: false` when the CLI exits non-zero with a valid JSON
 * domain-failure envelope (`status: "failure_found"`). Rejects on invalid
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
 * Run `pgsim shrink --json` against a failing `.trace` v1 file and external harness command.
 *
 * Resolves with `ok: false` when the CLI exits non-zero with a valid JSON
 * non-reproduction envelope (`reproduced: false`). Rejects on invalid options,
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
