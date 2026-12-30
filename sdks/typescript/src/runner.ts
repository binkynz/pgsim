import { spawn } from "node:child_process";

import { resolveBinary } from "./binary.ts";
import { ParseError, SidecarError } from "./errors.ts";
import { CLI_SCHEMA_VERSION } from "./protocol.ts";
import type { JsonObject } from "./protocol.ts";
import type { FaultPolicy } from "./sidecar.ts";
import { MAX_WORKER_ID, parsePostgresEndpoint, parseWorkerId } from "./types.ts";
import type { WorkerId } from "./types.ts";

const DEFAULT_TERMINATE_GRACE_MS = 2_000;

export type SweepSamplingStrategy = "uniform" | "prefix";

export type ExploreStatus = "all_passed" | "failure_found";
export type SweepStatus = "all_passed" | "baseline_failed" | "failure_found";

interface CommonRunnerOptions {
  readonly upstream: string;
  readonly binary?: string;
  readonly resetSql?: string;
  readonly traceOut?: string;
  readonly extraArgs?: readonly string[];
  readonly env?: Readonly<Record<string, string | undefined>>;
  readonly cwd?: string;
  readonly timeoutMs?: number;
}

/**
 * Options for invoking `pgsim explore --json`.
 */
export interface ExploreOptions extends CommonRunnerOptions {
  readonly maxChoiceDepth?: number;
  readonly maxChoiceRuns?: number;
  readonly maxPreemptions?: number;
  readonly maxDporRuns?: number;
  readonly maxSteps?: number;
}

/**
 * Structured result parsed from `pgsim explore --json`.
 */
export interface ExploreResult {
  readonly ok: boolean;
  readonly exitCode: number;
  readonly outcome: string;
  readonly status: ExploreStatus;
  readonly durationMs: number;
  readonly runsExecuted: number;
  readonly prunedBranches?: number;
  readonly divergedBranches?: number;
  readonly runIndex?: number;
  readonly reason?: string;
  readonly choices: readonly JsonObject[];
  readonly traceOut?: string;
  readonly observedSiteCount: number;
  readonly deadlocks: readonly (readonly WorkerId[])[];
  readonly coverageFeatures: number;
  readonly stderr: string;
  readonly raw: JsonObject;
}

/**
 * Options for invoking `pgsim sweep --json`.
 */
export interface SweepOptions extends CommonRunnerOptions {
  readonly seed?: number;
  readonly maxPreemptions?: number;
  readonly yieldBudget?: number;
  readonly faultKinds?: readonly string[];
  readonly faultPolicy?: FaultPolicy;
  readonly maxFaults?: number;
  readonly workers?: readonly (WorkerId | number | string)[];
  readonly siteKinds?: readonly string[];
  readonly fingerprints?: readonly string[];
  readonly sampling?: SweepSamplingStrategy;
  readonly includeTxControl?: boolean;
}

/**
 * Structured result parsed from `pgsim sweep --json`.
 */
export interface SweepResult {
  readonly ok: boolean;
  readonly exitCode: number;
  readonly outcome: string;
  readonly status: SweepStatus;
  readonly durationMs: number;
  readonly faultsTested: number;
  readonly reason?: string;
  readonly fault?: JsonObject;
  readonly triggeredFault?: JsonObject;
  readonly traceOut?: string;
  readonly observedSiteCount: number;
  readonly faultsFired: readonly JsonObject[];
  readonly deadlocks: readonly (readonly WorkerId[])[];
  readonly coverageFeatures: number;
  readonly stderr: string;
  readonly raw: JsonObject;
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isNonNegativeSafeInteger(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}

function isPositiveSafeInteger(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 1;
}

function isU32Integer(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0 && value <= MAX_WORKER_ID;
}

function validateCommand(command: readonly string[]): void {
  if (!Array.isArray(command) || command.length === 0) {
    throw new ParseError("command must be a non-empty array of strings", "command");
  }
  for (const part of command) {
    if (typeof part !== "string" || part.length === 0) {
      throw new ParseError("command entries must be non-empty strings", "command");
    }
  }
}

function validateCommonOptions(options: CommonRunnerOptions): void {
  parsePostgresEndpoint(options.upstream);
  if (options.resetSql !== undefined && typeof options.resetSql !== "string") {
    throw new ParseError("resetSql must be a string", "resetSql");
  }
  if (options.traceOut !== undefined && typeof options.traceOut !== "string") {
    throw new ParseError("traceOut must be a string", "traceOut");
  }
  if (
    options.extraArgs !== undefined &&
    (!Array.isArray(options.extraArgs) || !options.extraArgs.every((a) => typeof a === "string"))
  ) {
    throw new ParseError("extraArgs must be an array of strings", "extraArgs");
  }
  if (options.extraArgs?.some((a) => a === "--")) {
    throw new ParseError("extraArgs must not contain '--'", "extraArgs");
  }
  if (
    options.timeoutMs !== undefined &&
    (typeof options.timeoutMs !== "number" ||
      !Number.isFinite(options.timeoutMs) ||
      options.timeoutMs <= 0)
  ) {
    throw new ParseError(
      `timeoutMs must be a finite number > 0, got ${String(options.timeoutMs)}`,
      "timeoutMs",
    );
  }
}

function appendCommonArgs(args: string[], options: CommonRunnerOptions): void {
  args.push("--upstream", options.upstream);
  if (options.resetSql !== undefined) {
    args.push("--reset-sql", options.resetSql);
  }
  if (options.traceOut !== undefined) {
    args.push("--trace-out", options.traceOut);
  }
  for (const extra of options.extraArgs ?? []) {
    args.push(extra);
  }
  args.push("--json");
}

function buildExploreArgs(command: readonly string[], options: ExploreOptions): string[] {
  validateCommand(command);
  validateCommonOptions(options);

  const args: string[] = ["explore"];

  if (options.maxChoiceDepth !== undefined) {
    if (!isNonNegativeSafeInteger(options.maxChoiceDepth)) {
      throw new ParseError(
        `maxChoiceDepth must be a non-negative safe integer, got ${String(options.maxChoiceDepth)}`,
        "maxChoiceDepth",
      );
    }
    args.push("--max-choice-depth", String(options.maxChoiceDepth));
  }
  if (options.maxChoiceRuns !== undefined) {
    if (!isPositiveSafeInteger(options.maxChoiceRuns)) {
      throw new ParseError(
        `maxChoiceRuns must be a safe integer >= 1, got ${String(options.maxChoiceRuns)}`,
        "maxChoiceRuns",
      );
    }
    args.push("--max-choice-runs", String(options.maxChoiceRuns));
  }
  if (options.maxPreemptions !== undefined) {
    if (!isU32Integer(options.maxPreemptions)) {
      throw new ParseError(
        `maxPreemptions must be an integer in 0..=${MAX_WORKER_ID}, got ${String(options.maxPreemptions)}`,
        "maxPreemptions",
      );
    }
    args.push("--max-preemptions", String(options.maxPreemptions));
  }
  if (options.maxDporRuns !== undefined) {
    if (!isPositiveSafeInteger(options.maxDporRuns)) {
      throw new ParseError(
        `maxDporRuns must be a safe integer >= 1, got ${String(options.maxDporRuns)}`,
        "maxDporRuns",
      );
    }
    args.push("--max-dpor-runs", String(options.maxDporRuns));
  }
  if (options.maxSteps !== undefined) {
    if (!isPositiveSafeInteger(options.maxSteps)) {
      throw new ParseError(
        `maxSteps must be a safe integer >= 1, got ${String(options.maxSteps)}`,
        "maxSteps",
      );
    }
    args.push("--max-steps", String(options.maxSteps));
  }

  appendCommonArgs(args, options);
  args.push("--", ...command);

  return args;
}

function buildSweepArgs(command: readonly string[], options: SweepOptions): string[] {
  validateCommand(command);
  validateCommonOptions(options);

  const args: string[] = ["sweep"];

  if (options.seed !== undefined) {
    if (!isNonNegativeSafeInteger(options.seed)) {
      throw new ParseError(
        `seed must be a non-negative safe integer, got ${String(options.seed)}`,
        "seed",
      );
    }
    args.push("--seed", String(options.seed));
  }
  if (options.maxPreemptions !== undefined) {
    if (!isU32Integer(options.maxPreemptions)) {
      throw new ParseError(
        `maxPreemptions must be an integer in 0..=${MAX_WORKER_ID}, got ${String(options.maxPreemptions)}`,
        "maxPreemptions",
      );
    }
    args.push("--max-preemptions", String(options.maxPreemptions));
  }
  if (options.yieldBudget !== undefined) {
    if (!isPositiveSafeInteger(options.yieldBudget)) {
      throw new ParseError(
        `yieldBudget must be a safe integer >= 1, got ${String(options.yieldBudget)}`,
        "yieldBudget",
      );
    }
    args.push("--yield-budget", String(options.yieldBudget));
  }
  for (const faultKind of options.faultKinds ?? []) {
    if (typeof faultKind !== "string" || faultKind.length === 0) {
      throw new ParseError("faultKinds entries must be non-empty strings", "faultKinds");
    }
    args.push("--fault-kind", faultKind);
  }
  if (options.faultPolicy !== undefined) {
    if (options.faultPolicy !== "strict" && options.faultPolicy !== "permissive") {
      throw new ParseError(
        `invalid faultPolicy '${String(options.faultPolicy)}': expected 'strict' or 'permissive'`,
        "faultPolicy",
      );
    }
    args.push("--fault-policy", options.faultPolicy);
  }
  if (options.maxFaults !== undefined) {
    if (!isNonNegativeSafeInteger(options.maxFaults)) {
      throw new ParseError(
        `maxFaults must be a non-negative safe integer, got ${String(options.maxFaults)}`,
        "maxFaults",
      );
    }
    args.push("--max-faults", String(options.maxFaults));
  }
  for (const worker of options.workers ?? []) {
    if (
      typeof worker === "number"
        ? !isU32Integer(worker)
        : typeof worker !== "string" || worker.trim().length === 0
    ) {
      throw new ParseError(
        `workers entries must be non-empty strings or u32 integers, got ${String(worker)}`,
        "workers",
      );
    }
    args.push("--worker", String(worker));
  }
  for (const siteKind of options.siteKinds ?? []) {
    if (typeof siteKind !== "string" || siteKind.length === 0) {
      throw new ParseError("siteKinds entries must be non-empty strings", "siteKinds");
    }
    args.push("--site-kind", siteKind);
  }
  for (const fp of options.fingerprints ?? []) {
    if (typeof fp !== "string" || fp.length === 0) {
      throw new ParseError("fingerprints entries must be non-empty strings", "fingerprints");
    }
    args.push("--fingerprint", fp);
  }
  if (options.sampling !== undefined) {
    if (options.sampling !== "uniform" && options.sampling !== "prefix") {
      throw new ParseError(
        `invalid sampling '${String(options.sampling)}': expected 'uniform' or 'prefix'`,
        "sampling",
      );
    }
    args.push("--sampling", options.sampling);
  }
  if (options.includeTxControl) {
    args.push("--include-tx-control");
  }

  appendCommonArgs(args, options);
  args.push("--", ...command);

  return args;
}

interface ExecResult {
  readonly exitCode: number;
  readonly stdout: string;
  readonly stderr: string;
}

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

function parseEnvelope(
  exec: ExecResult,
  expectedCommand: "explore" | "sweep",
): Record<string, unknown> {
  let decoded: unknown;
  try {
    decoded = JSON.parse(exec.stdout);
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    throw new SidecarError(
      `invalid JSON output from pgsim ${expectedCommand}: ${msg}`,
      "PROTOCOL_ERROR",
      { stderr: exec.stderr, exitCode: exec.exitCode },
    );
  }

  if (!isPlainObject(decoded)) {
    throw new SidecarError(
      `malformed JSON output from pgsim ${expectedCommand} (expected object)`,
      "PROTOCOL_ERROR",
      { stderr: exec.stderr, exitCode: exec.exitCode },
    );
  }

  if (!isNonNegativeSafeInteger(decoded.schema_version)) {
    throw new SidecarError(
      `malformed JSON output from pgsim ${expectedCommand} (missing integer 'schema_version')`,
      "PROTOCOL_ERROR",
      { stderr: exec.stderr, exitCode: exec.exitCode },
    );
  }
  if (decoded.schema_version !== CLI_SCHEMA_VERSION) {
    throw new SidecarError(
      `pgsim ${expectedCommand} schema_version mismatch: server=${decoded.schema_version}, expected=${CLI_SCHEMA_VERSION}`,
      "PROTOCOL_MISMATCH",
      {
        serverVersion: decoded.schema_version,
        expectedVersion: CLI_SCHEMA_VERSION,
        stderr: exec.stderr,
        exitCode: exec.exitCode,
      },
    );
  }

  if (decoded.outcome === "error") {
    const errorObj = isPlainObject(decoded.error) ? decoded.error : undefined;
    const errorCode =
      errorObj !== undefined && typeof errorObj.code === "string" && errorObj.code.length > 0
        ? errorObj.code
        : undefined;
    const errorMessage =
      errorObj !== undefined && typeof errorObj.message === "string"
        ? errorObj.message
        : `pgsim ${expectedCommand} returned an error envelope`;
    throw new SidecarError(
      `pgsim ${expectedCommand} error${errorCode ? ` [${errorCode}]` : ""}: ${errorMessage}`,
      "PROCESS_EXITED",
      {
        stderr: exec.stderr,
        exitCode: exec.exitCode,
        ...(errorCode !== undefined ? { errorCode } : {}),
      },
    );
  }

  if (decoded.command !== expectedCommand) {
    throw new SidecarError(
      `unexpected command '${String(decoded.command)}' in pgsim ${expectedCommand} JSON output`,
      "PROTOCOL_ERROR",
      { stderr: exec.stderr, exitCode: exec.exitCode },
    );
  }
  if (typeof decoded.outcome !== "string" || decoded.outcome.length === 0) {
    throw new SidecarError(
      `malformed JSON output from pgsim ${expectedCommand} (missing string 'outcome')`,
      "PROTOCOL_ERROR",
      { stderr: exec.stderr, exitCode: exec.exitCode },
    );
  }
  if (!isNonNegativeSafeInteger(decoded.duration_ms)) {
    throw new SidecarError(
      `malformed JSON output from pgsim ${expectedCommand} (missing integer 'duration_ms')`,
      "PROTOCOL_ERROR",
      { stderr: exec.stderr, exitCode: exec.exitCode },
    );
  }

  return decoded;
}

function parseObjectArray(
  value: unknown,
  field: string,
  command: string,
  exec: ExecResult,
): readonly JsonObject[] {
  if (!Array.isArray(value) || !value.every((entry) => isPlainObject(entry))) {
    throw new SidecarError(
      `malformed JSON output from pgsim ${command} (${field} must be an array of objects)`,
      "PROTOCOL_ERROR",
      { stderr: exec.stderr, exitCode: exec.exitCode },
    );
  }

  return value as JsonObject[];
}

function parseDeadlocks(
  value: unknown,
  command: string,
  exec: ExecResult,
): readonly (readonly WorkerId[])[] {
  if (!Array.isArray(value)) {
    throw new SidecarError(
      `malformed JSON output from pgsim ${command} (deadlocks must be an array)`,
      "PROTOCOL_ERROR",
      { stderr: exec.stderr, exitCode: exec.exitCode },
    );
  }

  const cycles: WorkerId[][] = [];
  for (let i = 0; i < value.length; i += 1) {
    const cycle = value[i];
    if (!Array.isArray(cycle) || cycle.length === 0) {
      throw new SidecarError(
        `malformed JSON output from pgsim ${command} (deadlocks[${i}] must be a non-empty array)`,
        "PROTOCOL_ERROR",
        { stderr: exec.stderr, exitCode: exec.exitCode },
      );
    }
    const parsedCycle: WorkerId[] = [];
    for (let j = 0; j < cycle.length; j += 1) {
      const entry = cycle[j];
      if (typeof entry !== "number") {
        throw new SidecarError(
          `malformed JSON output from pgsim ${command} (deadlocks[${i}][${j}] must be an integer)`,
          "PROTOCOL_ERROR",
          { stderr: exec.stderr, exitCode: exec.exitCode },
        );
      }
      try {
        parsedCycle.push(parseWorkerId(entry));
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        throw new SidecarError(
          `malformed JSON output from pgsim ${command} (deadlocks[${i}][${j}]): ${msg}`,
          "PROTOCOL_ERROR",
          { stderr: exec.stderr, exitCode: exec.exitCode },
        );
      }
    }
    cycles.push(parsedCycle);
  }

  return cycles;
}

function requireNonNegativeInt(
  obj: Record<string, unknown>,
  field: string,
  command: string,
  exec: ExecResult,
): number {
  const val = obj[field];
  if (!isNonNegativeSafeInteger(val)) {
    throw new SidecarError(
      `malformed JSON output from pgsim ${command} (${field} must be a non-negative safe integer)`,
      "PROTOCOL_ERROR",
      { stderr: exec.stderr, exitCode: exec.exitCode },
    );
  }

  return val === 0 ? 0 : val;
}

function optionalNonNegativeInt(
  obj: Record<string, unknown>,
  field: string,
  command: string,
  exec: ExecResult,
): number | undefined {
  const val = obj[field];
  if (val === undefined) {
    return undefined;
  }
  if (!isNonNegativeSafeInteger(val)) {
    throw new SidecarError(
      `malformed JSON output from pgsim ${command} (${field} must be a non-negative safe integer)`,
      "PROTOCOL_ERROR",
      { stderr: exec.stderr, exitCode: exec.exitCode },
    );
  }

  return val === 0 ? 0 : val;
}

function optionalString(
  obj: Record<string, unknown>,
  field: string,
  command: string,
  exec: ExecResult,
): string | undefined {
  const val = obj[field];
  if (val === undefined) {
    return undefined;
  }
  if (typeof val !== "string") {
    throw new SidecarError(
      `malformed JSON output from pgsim ${command} (${field} must be a string)`,
      "PROTOCOL_ERROR",
      { stderr: exec.stderr, exitCode: exec.exitCode },
    );
  }

  return val;
}

function optionalObject(
  obj: Record<string, unknown>,
  field: string,
  command: string,
  exec: ExecResult,
): JsonObject | undefined {
  const val = obj[field];
  if (val === undefined) {
    return undefined;
  }
  if (!isPlainObject(val)) {
    throw new SidecarError(
      `malformed JSON output from pgsim ${command} (${field} must be an object)`,
      "PROTOCOL_ERROR",
      { stderr: exec.stderr, exitCode: exec.exitCode },
    );
  }

  return val as JsonObject;
}

function parseExploreResult(exec: ExecResult): ExploreResult {
  const obj = parseEnvelope(exec, "explore");
  const status = obj.status;
  if (status !== "all_passed" && status !== "failure_found") {
    throw new SidecarError(
      `malformed JSON output from pgsim explore (unexpected status '${String(status)}')`,
      "PROTOCOL_ERROR",
      { stderr: exec.stderr, exitCode: exec.exitCode },
    );
  }

  const prunedBranches = optionalNonNegativeInt(obj, "pruned_branches", "explore", exec);
  const divergedBranches = optionalNonNegativeInt(obj, "diverged_branches", "explore", exec);
  const runIndex = optionalNonNegativeInt(obj, "run_index", "explore", exec);
  const reason = optionalString(obj, "reason", "explore", exec);
  const traceOut = optionalString(obj, "trace_out", "explore", exec);

  return {
    ok: exec.exitCode === 0 && status === "all_passed",
    exitCode: exec.exitCode,
    outcome: obj.outcome as string,
    status,
    durationMs: obj.duration_ms as number,
    runsExecuted: requireNonNegativeInt(obj, "runs_executed", "explore", exec),
    ...(prunedBranches !== undefined ? { prunedBranches } : {}),
    ...(divergedBranches !== undefined ? { divergedBranches } : {}),
    ...(runIndex !== undefined ? { runIndex } : {}),
    ...(reason !== undefined ? { reason } : {}),
    choices: parseObjectArray(obj.choices, "choices", "explore", exec),
    ...(traceOut !== undefined ? { traceOut } : {}),
    observedSiteCount: requireNonNegativeInt(obj, "observed_site_count", "explore", exec),
    deadlocks: parseDeadlocks(obj.deadlocks, "explore", exec),
    coverageFeatures: requireNonNegativeInt(obj, "coverage_features", "explore", exec),
    stderr: exec.stderr,
    raw: obj as JsonObject,
  };
}

function parseSweepResult(exec: ExecResult): SweepResult {
  const obj = parseEnvelope(exec, "sweep");
  const status = obj.status;
  if (status !== "all_passed" && status !== "baseline_failed" && status !== "failure_found") {
    throw new SidecarError(
      `malformed JSON output from pgsim sweep (unexpected status '${String(status)}')`,
      "PROTOCOL_ERROR",
      { stderr: exec.stderr, exitCode: exec.exitCode },
    );
  }

  const reason = optionalString(obj, "reason", "sweep", exec);
  const fault = optionalObject(obj, "fault", "sweep", exec);
  const triggeredFault = optionalObject(obj, "triggered_fault", "sweep", exec);
  const traceOut = optionalString(obj, "trace_out", "sweep", exec);

  return {
    ok: exec.exitCode === 0 && status === "all_passed",
    exitCode: exec.exitCode,
    outcome: obj.outcome as string,
    status,
    durationMs: obj.duration_ms as number,
    faultsTested: requireNonNegativeInt(obj, "faults_tested", "sweep", exec),
    ...(reason !== undefined ? { reason } : {}),
    ...(fault !== undefined ? { fault } : {}),
    ...(triggeredFault !== undefined ? { triggeredFault } : {}),
    ...(traceOut !== undefined ? { traceOut } : {}),
    observedSiteCount: requireNonNegativeInt(obj, "observed_site_count", "sweep", exec),
    faultsFired: parseObjectArray(obj.faults_fired, "faults_fired", "sweep", exec),
    deadlocks: parseDeadlocks(obj.deadlocks, "sweep", exec),
    coverageFeatures: requireNonNegativeInt(obj, "coverage_features", "sweep", exec),
    stderr: exec.stderr,
    raw: obj as JsonObject,
  };
}

/**
 * Run `pgsim explore --json` against an external harness command.
 *
 * Resolves with `ok: false` when the CLI exits non-zero with a valid JSON
 * domain-failure envelope (`status: "failure_found"`). Rejects on invalid
 * options, spawn errors, timeouts, CLI error envelopes, or invalid JSON output.
 */
export async function explore(
  command: readonly string[],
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
  command: readonly string[],
  options: SweepOptions,
): Promise<SweepResult> {
  const args = buildSweepArgs(command, options);
  const binary = resolveBinary(options.binary);
  const exec = await runCli(binary, args, options);

  return parseSweepResult(exec);
}
