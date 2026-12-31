import { SidecarError } from "./errors.ts";
import {
  CANONICAL_DECIMAL_KEY,
  freezeJsonObject,
  hasOnlyKeys,
  isNonNegativeSafeInteger,
  isPlainObject,
  isPositiveSafeInteger,
  isU32Integer,
} from "./json.ts";
import type { JsonObject } from "./json.ts";
import { CLI_SCHEMA_VERSION } from "./protocol.ts";
import type {
  ChoiceDecision,
  EvolutionInput,
  ExploreOutcome,
  ExploreResult,
  FuzzOutcome,
  FuzzResult,
  NextCommands,
  PreemptionPoint,
  ReplayResult,
  RunnerCommand,
  ScheduledFault,
  ShrinkResult,
  ShrunkSummary,
  SweepOutcome,
  SweepResult,
  TriggeredFault,
} from "./runner-types.ts";
import {
  parseChoiceDomain,
  parseFaultKind,
  parseIsolationLevel,
  parseSiteKind,
  parseSqlFingerprint,
  parseStepIndex,
  parseWorkerId,
} from "./types.ts";
import type { ChoiceDomain, StepIndex, WorkerId } from "./types.ts";

export interface ExecResult {
  readonly exitCode: number;
  readonly stdout: string;
  readonly stderr: string;
}

const SCHEDULED_FAULT_KEYS = new Set(["worker", "site_index", "kind"]);
const TRIGGERED_FAULT_KEYS = new Set([
  "worker",
  "site_index",
  "kind",
  "site_kind",
  "sql_fingerprint",
  "isolation",
]);
const CHOICE_DECISION_KEYS = new Set(["index", "worker", "domain_len", "value"]);
const PREEMPTION_POINT_KEYS = new Set(["step", "next_worker"]);
const NEXT_COMMANDS_KEYS = new Set(["inspect", "replay", "shrink"]);
const SHRUNK_REPRODUCED_KEYS = new Set([
  "outcome",
  "initial_size",
  "final_size",
  "evaluations",
  "workers",
  "faults",
  "preemptions",
  "choices",
]);
const SHRUNK_NOT_REPRODUCED_KEYS = new Set(["outcome", "initial_size", "evaluations"]);
const EVOLUTION_INPUT_KEYS = new Set([
  "seed",
  "max_preemptions",
  "yield_budget",
  "faults",
  "choice_prefix",
  "preemption_overrides",
]);

function protocolError(command: string, message: string, exec: ExecResult): SidecarError {
  return new SidecarError(
    `malformed JSON output from pgsim ${command} (${message})`,
    "PROTOCOL_ERROR",
    { stderr: exec.stderr, exitCode: exec.exitCode },
  );
}

function assertNoUnknownKey(
  obj: Record<string, unknown>,
  allowed: ReadonlySet<string>,
  field: string,
  command: string,
  exec: ExecResult,
): void {
  const extra = hasOnlyKeys(obj, allowed);
  if (extra !== null) {
    throw protocolError(command, `unexpected field '${extra}' in ${field}`, exec);
  }
}

function freezeRawEnvelope(
  obj: Record<string, unknown>,
  command: RunnerCommand,
  exec: ExecResult,
): JsonObject {
  return freezeJsonObject(obj, "envelope", (msg) => protocolError(command, msg, exec));
}

interface ParsedEnvelope {
  readonly outcome: string;
  readonly durationMs: number;
  readonly data: Record<string, unknown>;
  readonly envelope: Record<string, unknown>;
}

export function parseEnvelope(
  exec: ExecResult,
  expectedCommand: RunnerCommand | "inspect",
): ParsedEnvelope {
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
    throw protocolError(expectedCommand, "expected object", exec);
  }

  if (!isNonNegativeSafeInteger(decoded.schema_version)) {
    throw protocolError(expectedCommand, "missing integer 'schema_version'", exec);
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

  if (decoded.command !== expectedCommand) {
    throw new SidecarError(
      `unexpected command '${String(decoded.command)}' in pgsim ${expectedCommand} JSON output`,
      "PROTOCOL_ERROR",
      { stderr: exec.stderr, exitCode: exec.exitCode },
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
  if (typeof decoded.outcome !== "string" || decoded.outcome.length === 0) {
    throw protocolError(expectedCommand, "missing string 'outcome'", exec);
  }
  if (!isNonNegativeSafeInteger(decoded.duration_ms)) {
    throw protocolError(expectedCommand, "missing integer 'duration_ms'", exec);
  }
  if (!isPlainObject(decoded.data)) {
    throw protocolError(expectedCommand, "missing object 'data'", exec);
  }

  return {
    outcome: decoded.outcome,
    durationMs: decoded.duration_ms === 0 ? 0 : decoded.duration_ms,
    data: decoded.data,
    envelope: decoded,
  };
}

function wrapParseField<T>(
  parse: () => T,
  command: RunnerCommand,
  exec: ExecResult,
  field: string,
): T {
  try {
    return parse();
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    throw protocolError(command, `${field}: ${msg}`, exec);
  }
}

function parseWorkerIdField(
  value: unknown,
  field: string,
  command: RunnerCommand,
  exec: ExecResult,
): WorkerId {
  if (typeof value !== "number") {
    throw protocolError(command, `${field} must be a u32 integer`, exec);
  }

  return wrapParseField(() => parseWorkerId(value), command, exec, field);
}

function parseWorkerIdArray(
  value: unknown,
  field: string,
  command: RunnerCommand,
  exec: ExecResult,
): readonly WorkerId[] {
  if (!Array.isArray(value)) {
    throw protocolError(command, `${field} must be an array`, exec);
  }

  return value.map((item, idx) => parseWorkerIdField(item, `${field}[${idx}]`, command, exec));
}

function parseDeadlocks(
  value: unknown,
  command: RunnerCommand,
  exec: ExecResult,
): readonly (readonly WorkerId[])[] {
  if (!Array.isArray(value)) {
    throw protocolError(command, "deadlocks must be an array", exec);
  }

  const cycles: WorkerId[][] = [];
  for (let i = 0; i < value.length; i += 1) {
    const cycle = value[i];
    if (!Array.isArray(cycle) || cycle.length === 0) {
      throw protocolError(command, `deadlocks[${i}] must be a non-empty array`, exec);
    }
    cycles.push(
      cycle.map((entry, j) =>
        parseWorkerIdField(entry, `deadlocks[${i}][${j}]`, command, exec),
      ),
    );
  }

  return cycles;
}

function parseScheduledFault(
  value: unknown,
  field: string,
  command: RunnerCommand,
  exec: ExecResult,
): ScheduledFault {
  if (!isPlainObject(value)) {
    throw protocolError(command, `${field} must be an object`, exec);
  }
  assertNoUnknownKey(value, SCHEDULED_FAULT_KEYS, field, command, exec);

  const worker = parseWorkerIdField(value.worker, `${field}.worker`, command, exec);
  if (!isNonNegativeSafeInteger(value.site_index)) {
    throw protocolError(command, `${field}.site_index must be a non-negative safe integer`, exec);
  }
  const kind = wrapParseField(
    () => parseFaultKind(value.kind, `${field}.kind`),
    command,
    exec,
    `${field}.kind`,
  );

  return {
    worker,
    site_index: value.site_index === 0 ? 0 : value.site_index,
    kind,
  };
}

function parseScheduledFaultArray(
  value: unknown,
  field: string,
  command: RunnerCommand,
  exec: ExecResult,
): readonly ScheduledFault[] {
  if (!Array.isArray(value)) {
    throw protocolError(command, `${field} must be an array`, exec);
  }

  return value.map((item, idx) => parseScheduledFault(item, `${field}[${idx}]`, command, exec));
}

function parseTriggeredFault(
  value: unknown,
  field: string,
  command: RunnerCommand,
  exec: ExecResult,
): TriggeredFault {
  if (!isPlainObject(value)) {
    throw protocolError(command, `${field} must be an object`, exec);
  }
  assertNoUnknownKey(value, TRIGGERED_FAULT_KEYS, field, command, exec);

  const worker = parseWorkerIdField(value.worker, `${field}.worker`, command, exec);
  if (!isNonNegativeSafeInteger(value.site_index)) {
    throw protocolError(command, `${field}.site_index must be a non-negative safe integer`, exec);
  }
  const kind = wrapParseField(
    () => parseFaultKind(value.kind, `${field}.kind`),
    command,
    exec,
    `${field}.kind`,
  );
  const site_kind =
    value.site_kind !== undefined
      ? wrapParseField(
          () => parseSiteKind(value.site_kind, `${field}.site_kind`),
          command,
          exec,
          `${field}.site_kind`,
        )
      : undefined;
  const sql_fingerprint =
    value.sql_fingerprint !== undefined
      ? wrapParseField(
          () => parseSqlFingerprint(value.sql_fingerprint, `${field}.sql_fingerprint`),
          command,
          exec,
          `${field}.sql_fingerprint`,
        )
      : undefined;
  const isolation =
    value.isolation !== undefined
      ? wrapParseField(
          () => parseIsolationLevel(value.isolation, `${field}.isolation`),
          command,
          exec,
          `${field}.isolation`,
        )
      : undefined;

  return {
    worker,
    site_index: value.site_index === 0 ? 0 : value.site_index,
    kind,
    ...(site_kind !== undefined ? { site_kind } : {}),
    ...(sql_fingerprint !== undefined ? { sql_fingerprint } : {}),
    ...(isolation !== undefined ? { isolation } : {}),
  };
}

function parseChoiceDecision(
  value: unknown,
  field: string,
  command: RunnerCommand,
  exec: ExecResult,
): ChoiceDecision {
  if (!isPlainObject(value)) {
    throw protocolError(command, `${field} must be an object`, exec);
  }
  assertNoUnknownKey(value, CHOICE_DECISION_KEYS, field, command, exec);

  if (!isNonNegativeSafeInteger(value.index)) {
    throw protocolError(command, `${field}.index must be a non-negative safe integer`, exec);
  }
  const worker = parseWorkerIdField(value.worker, `${field}.worker`, command, exec);
  const domain_len: ChoiceDomain = wrapParseField(
    () => parseChoiceDomain(value.domain_len as number),
    command,
    exec,
    `${field}.domain_len`,
  );
  if (!isNonNegativeSafeInteger(value.value)) {
    throw protocolError(command, `${field}.value must be a non-negative safe integer`, exec);
  }
  if (value.value >= domain_len) {
    throw protocolError(
      command,
      `${field}.value (${value.value}) must be < ${field}.domain_len (${domain_len})`,
      exec,
    );
  }

  return {
    index: value.index === 0 ? 0 : value.index,
    worker,
    domain_len,
    value: value.value === 0 ? 0 : value.value,
  };
}

function parseChoiceDecisionArray(
  value: unknown,
  field: string,
  command: RunnerCommand,
  exec: ExecResult,
): readonly ChoiceDecision[] {
  if (!Array.isArray(value)) {
    throw protocolError(command, `${field} must be an array`, exec);
  }

  return value.map((item, idx) => parseChoiceDecision(item, `${field}[${idx}]`, command, exec));
}

function parsePreemptionPoint(
  value: unknown,
  field: string,
  command: RunnerCommand,
  exec: ExecResult,
): PreemptionPoint {
  if (!isPlainObject(value)) {
    throw protocolError(command, `${field} must be an object`, exec);
  }
  assertNoUnknownKey(value, PREEMPTION_POINT_KEYS, field, command, exec);

  const step: StepIndex = wrapParseField(
    () => parseStepIndex(value.step),
    command,
    exec,
    `${field}.step`,
  );
  const next_worker = parseWorkerIdField(value.next_worker, `${field}.next_worker`, command, exec);

  return { step, next_worker };
}

function parsePreemptionPointArray(
  value: unknown,
  field: string,
  command: RunnerCommand,
  exec: ExecResult,
): readonly PreemptionPoint[] {
  if (!Array.isArray(value)) {
    throw protocolError(command, `${field} must be an array`, exec);
  }

  return value.map((item, idx) => parsePreemptionPoint(item, `${field}[${idx}]`, command, exec));
}

function parseNextCommands(
  value: unknown,
  field: string,
  command: RunnerCommand,
  exec: ExecResult,
): NextCommands {
  if (!isPlainObject(value)) {
    throw protocolError(command, `${field} must be an object`, exec);
  }
  assertNoUnknownKey(value, NEXT_COMMANDS_KEYS, field, command, exec);

  if (typeof value.inspect !== "string") {
    throw protocolError(command, `${field}.inspect must be a string`, exec);
  }
  if (typeof value.replay !== "string") {
    throw protocolError(command, `${field}.replay must be a string`, exec);
  }
  if (typeof value.shrink !== "string") {
    throw protocolError(command, `${field}.shrink must be a string`, exec);
  }

  return {
    inspect: value.inspect,
    replay: value.replay,
    shrink: value.shrink,
  };
}

function parseShrunkSummary(
  value: unknown,
  command: RunnerCommand,
  exec: ExecResult,
): ShrunkSummary {
  if (!isPlainObject(value)) {
    throw protocolError(command, "shrunk must be an object", exec);
  }
  const outcome = value.outcome;
  if (outcome === "not_reproduced") {
    assertNoUnknownKey(value, SHRUNK_NOT_REPRODUCED_KEYS, "shrunk", command, exec);
    return {
      outcome,
      initialSize: requireNonNegativeInt(value, "initial_size", command, exec),
      evaluations: requireNonNegativeInt(value, "evaluations", command, exec),
    };
  }
  if (outcome === "reproduced") {
    assertNoUnknownKey(value, SHRUNK_REPRODUCED_KEYS, "shrunk", command, exec);
    return {
      outcome,
      initialSize: requireNonNegativeInt(value, "initial_size", command, exec),
      finalSize: requireNonNegativeInt(value, "final_size", command, exec),
      evaluations: requireNonNegativeInt(value, "evaluations", command, exec),
      workers: parseWorkerIdArray(value.workers, "shrunk.workers", command, exec),
      faults: parseScheduledFaultArray(value.faults, "shrunk.faults", command, exec),
      preemptions: parsePreemptionPointArray(value.preemptions, "shrunk.preemptions", command, exec),
      choices: parseChoiceDecisionArray(value.choices, "shrunk.choices", command, exec),
    };
  }
  throw protocolError(command, `unexpected shrunk.outcome '${String(outcome)}'`, exec);
}

function parseEvolutionInput(
  value: unknown,
  field: string,
  command: RunnerCommand,
  exec: ExecResult,
): EvolutionInput {
  if (!isPlainObject(value)) {
    throw protocolError(command, `${field} must be an object`, exec);
  }
  assertNoUnknownKey(value, EVOLUTION_INPUT_KEYS, field, command, exec);

  if (!isNonNegativeSafeInteger(value.seed)) {
    throw protocolError(command, `${field}.seed must be a non-negative safe integer`, exec);
  }
  if (!isU32Integer(value.max_preemptions)) {
    throw protocolError(command, `${field}.max_preemptions must be a u32 integer`, exec);
  }
  if (!isPositiveSafeInteger(value.yield_budget)) {
    throw protocolError(command, `${field}.yield_budget must be a safe integer >= 1`, exec);
  }
  const faults = parseScheduledFaultArray(value.faults, `${field}.faults`, command, exec);

  if (!Array.isArray(value.choice_prefix)) {
    throw protocolError(command, `${field}.choice_prefix must be an array`, exec);
  }
  const choice_prefix: number[] = [];
  for (let i = 0; i < value.choice_prefix.length; i += 1) {
    const entry = value.choice_prefix[i];
    if (!isNonNegativeSafeInteger(entry)) {
      throw protocolError(
        command,
        `${field}.choice_prefix[${i}] must be a non-negative safe integer`,
        exec,
      );
    }
    choice_prefix.push(entry === 0 ? 0 : entry);
  }

  if (!isPlainObject(value.preemption_overrides)) {
    throw protocolError(command, `${field}.preemption_overrides must be an object`, exec);
  }
  const preemption_overrides: Record<string, WorkerId> = {};
  for (const key of Object.keys(value.preemption_overrides)) {
    if (!CANONICAL_DECIMAL_KEY.test(key)) {
      throw protocolError(
        command,
        `${field}.preemption_overrides key '${key}' must be a canonical non-negative integer`,
        exec,
      );
    }
    preemption_overrides[key] = parseWorkerIdField(
      value.preemption_overrides[key],
      `${field}.preemption_overrides[${key}]`,
      command,
      exec,
    );
  }

  return Object.freeze({
    seed: value.seed === 0 ? 0 : value.seed,
    max_preemptions: value.max_preemptions === 0 ? 0 : value.max_preemptions,
    yield_budget: value.yield_budget,
    faults: Object.freeze(faults),
    choice_prefix: Object.freeze(choice_prefix),
    preemption_overrides: Object.freeze(preemption_overrides),
  });
}

function requireNonNegativeInt(
  obj: Record<string, unknown>,
  field: string,
  command: RunnerCommand,
  exec: ExecResult,
): number {
  const val = obj[field];
  if (!isNonNegativeSafeInteger(val)) {
    throw protocolError(command, `${field} must be a non-negative safe integer`, exec);
  }

  return val === 0 ? 0 : val;
}

function optionalNonNegativeInt(
  obj: Record<string, unknown>,
  field: string,
  command: RunnerCommand,
  exec: ExecResult,
): number | undefined {
  const val = obj[field];
  if (val === undefined) {
    return undefined;
  }
  if (!isNonNegativeSafeInteger(val)) {
    throw protocolError(command, `${field} must be a non-negative safe integer`, exec);
  }

  return val === 0 ? 0 : val;
}

function optionalSafeInt(
  obj: Record<string, unknown>,
  field: string,
  command: RunnerCommand,
  exec: ExecResult,
): number | undefined {
  const val = obj[field];
  if (val === undefined) {
    return undefined;
  }
  if (typeof val !== "number" || !Number.isSafeInteger(val)) {
    throw protocolError(command, `${field} must be a safe integer`, exec);
  }

  return val === 0 ? 0 : val;
}

function optionalString(
  obj: Record<string, unknown>,
  field: string,
  command: RunnerCommand,
  exec: ExecResult,
): string | undefined {
  const val = obj[field];
  if (val === undefined) {
    return undefined;
  }
  if (typeof val !== "string") {
    throw protocolError(command, `${field} must be a string`, exec);
  }

  return val;
}

interface DataExtras {
  readonly harnessStdoutTail?: string;
  readonly harnessStderrTail?: string;
  readonly harnessExitCode?: number;
  readonly nextCommands?: NextCommands;
  readonly shrunk?: ShrunkSummary;
}

function parseDataExtras(
  data: Record<string, unknown>,
  command: RunnerCommand,
  exec: ExecResult,
): DataExtras {
  const harnessStdoutTail = optionalString(data, "harness_stdout_tail", command, exec);
  const harnessStderrTail = optionalString(data, "harness_stderr_tail", command, exec);
  const harnessExitCode = optionalSafeInt(data, "harness_exit_code", command, exec);
  const nextCommands =
    data.next_commands !== undefined
      ? parseNextCommands(data.next_commands, "next_commands", command, exec)
      : undefined;
  const shrunk =
    data.shrunk !== undefined ? parseShrunkSummary(data.shrunk, command, exec) : undefined;

  return {
    ...(harnessStdoutTail !== undefined ? { harnessStdoutTail } : {}),
    ...(harnessStderrTail !== undefined ? { harnessStderrTail } : {}),
    ...(harnessExitCode !== undefined ? { harnessExitCode } : {}),
    ...(nextCommands !== undefined ? { nextCommands } : {}),
    ...(shrunk !== undefined ? { shrunk } : {}),
  };
}

function assertOutcomeExitCode(
  command: RunnerCommand,
  outcome: string,
  passOutcome: string,
  exec: ExecResult,
): void {
  if (outcome === passOutcome) {
    if (exec.exitCode !== 0) {
      throw protocolError(
        command,
        `outcome '${outcome}' expects exit code 0, got ${exec.exitCode}`,
        exec,
      );
    }
    return;
  }
  if (exec.exitCode === 0) {
    throw protocolError(
      command,
      `outcome '${outcome}' expects non-zero exit code, got 0`,
      exec,
    );
  }
}

export function parseExploreResult(exec: ExecResult): ExploreResult {
  const { outcome, durationMs, data, envelope } = parseEnvelope(exec, "explore");
  if (outcome !== "all_passed" && outcome !== "failure_found") {
    throw protocolError("explore", `unexpected outcome '${outcome}'`, exec);
  }
  const typedOutcome: ExploreOutcome = outcome;
  assertOutcomeExitCode("explore", typedOutcome, "all_passed", exec);

  const prunedBranches = optionalNonNegativeInt(data, "pruned_branches", "explore", exec);
  const divergedBranches = optionalNonNegativeInt(data, "diverged_branches", "explore", exec);
  const runIndex = optionalNonNegativeInt(data, "run_index", "explore", exec);
  const reason = optionalString(data, "reason", "explore", exec);
  const traceOut = optionalString(data, "trace_out", "explore", exec);
  const extras = parseDataExtras(data, "explore", exec);

  return {
    ok: exec.exitCode === 0 && typedOutcome === "all_passed",
    exitCode: exec.exitCode,
    outcome: typedOutcome,
    durationMs,
    runsExecuted: requireNonNegativeInt(data, "runs_executed", "explore", exec),
    ...(prunedBranches !== undefined ? { prunedBranches } : {}),
    ...(divergedBranches !== undefined ? { divergedBranches } : {}),
    ...(runIndex !== undefined ? { runIndex } : {}),
    ...(reason !== undefined ? { reason } : {}),
    choices: parseChoiceDecisionArray(data.choices, "choices", "explore", exec),
    ...(traceOut !== undefined ? { traceOut } : {}),
    observedSiteCount: requireNonNegativeInt(data, "observed_site_count", "explore", exec),
    deadlocks: parseDeadlocks(data.deadlocks, "explore", exec),
    coverageFeatures: requireNonNegativeInt(data, "coverage_features", "explore", exec),
    ...extras,
    stderr: exec.stderr,
    raw: freezeRawEnvelope(envelope, "explore", exec),
  };
}

export function parseSweepResult(exec: ExecResult): SweepResult {
  const { outcome, durationMs, data, envelope } = parseEnvelope(exec, "sweep");
  if (outcome !== "all_passed" && outcome !== "baseline_failed" && outcome !== "failure_found") {
    throw protocolError("sweep", `unexpected outcome '${outcome}'`, exec);
  }
  const typedOutcome: SweepOutcome = outcome;
  assertOutcomeExitCode("sweep", typedOutcome, "all_passed", exec);

  const reason = optionalString(data, "reason", "sweep", exec);
  const fault =
    data.fault !== undefined ? parseScheduledFault(data.fault, "fault", "sweep", exec) : undefined;
  const triggeredFault =
    data.triggered_fault !== undefined
      ? parseTriggeredFault(data.triggered_fault, "triggered_fault", "sweep", exec)
      : undefined;
  const traceOut = optionalString(data, "trace_out", "sweep", exec);
  const extras = parseDataExtras(data, "sweep", exec);

  return {
    ok: exec.exitCode === 0 && typedOutcome === "all_passed",
    exitCode: exec.exitCode,
    outcome: typedOutcome,
    durationMs,
    faultsTested: requireNonNegativeInt(data, "faults_tested", "sweep", exec),
    ...(reason !== undefined ? { reason } : {}),
    ...(fault !== undefined ? { fault } : {}),
    ...(triggeredFault !== undefined ? { triggeredFault } : {}),
    ...(traceOut !== undefined ? { traceOut } : {}),
    observedSiteCount: requireNonNegativeInt(data, "observed_site_count", "sweep", exec),
    faultsFired: parseScheduledFaultArray(data.faults_fired, "faults_fired", "sweep", exec),
    deadlocks: parseDeadlocks(data.deadlocks, "sweep", exec),
    coverageFeatures: requireNonNegativeInt(data, "coverage_features", "sweep", exec),
    ...extras,
    stderr: exec.stderr,
    raw: freezeRawEnvelope(envelope, "sweep", exec),
  };
}

export function parseFuzzResult(exec: ExecResult): FuzzResult {
  const { outcome, durationMs, data, envelope } = parseEnvelope(exec, "fuzz");
  if (outcome !== "all_passed" && outcome !== "failure_found") {
    throw protocolError("fuzz", `unexpected outcome '${outcome}'`, exec);
  }
  const typedOutcome: FuzzOutcome = outcome;
  assertOutcomeExitCode("fuzz", typedOutcome, "all_passed", exec);

  const corpusSize = optionalNonNegativeInt(data, "corpus_size", "fuzz", exec);
  const runIndex = optionalNonNegativeInt(data, "run_index", "fuzz", exec);
  const reason = optionalString(data, "reason", "fuzz", exec);
  const input =
    data.input !== undefined ? parseEvolutionInput(data.input, "input", "fuzz", exec) : undefined;
  const traceOut = optionalString(data, "trace_out", "fuzz", exec);
  const extras = parseDataExtras(data, "fuzz", exec);

  return {
    ok: exec.exitCode === 0 && typedOutcome === "all_passed",
    exitCode: exec.exitCode,
    outcome: typedOutcome,
    durationMs,
    runsExecuted: requireNonNegativeInt(data, "runs_executed", "fuzz", exec),
    runsAttempted: requireNonNegativeInt(data, "runs_attempted", "fuzz", exec),
    ...(corpusSize !== undefined ? { corpusSize } : {}),
    coverageFeatures: requireNonNegativeInt(data, "coverage_features", "fuzz", exec),
    ...(runIndex !== undefined ? { runIndex } : {}),
    ...(reason !== undefined ? { reason } : {}),
    ...(input !== undefined ? { input } : {}),
    ...(traceOut !== undefined ? { traceOut } : {}),
    observedSiteCount: requireNonNegativeInt(data, "observed_site_count", "fuzz", exec),
    faultsFired: parseScheduledFaultArray(data.faults_fired, "faults_fired", "fuzz", exec),
    deadlocks: parseDeadlocks(data.deadlocks, "fuzz", exec),
    choices: parseChoiceDecisionArray(data.choices, "choices", "fuzz", exec),
    ...extras,
    stderr: exec.stderr,
    raw: freezeRawEnvelope(envelope, "fuzz", exec),
  };
}

export function parseShrinkResult(exec: ExecResult): ShrinkResult {
  const { outcome, durationMs, data, envelope } = parseEnvelope(exec, "shrink");
  if (outcome !== "reproduced" && outcome !== "not_reproduced") {
    throw protocolError("shrink", `unexpected outcome '${outcome}'`, exec);
  }
  assertOutcomeExitCode("shrink", outcome, "reproduced", exec);

  const initialSize = requireNonNegativeInt(data, "initial_size", "shrink", exec);
  const evaluations = requireNonNegativeInt(data, "evaluations", "shrink", exec);

  if (outcome === "not_reproduced") {
    return {
      ok: false,
      exitCode: exec.exitCode,
      outcome,
      durationMs,
      initialSize,
      evaluations,
      workers: [],
      faults: [],
      preemptions: [],
      choices: [],
      stderr: exec.stderr,
      raw: freezeRawEnvelope(envelope, "shrink", exec),
    };
  }

  const traceOut = optionalString(data, "trace_out", "shrink", exec);
  const nextCommands =
    data.next_commands !== undefined
      ? parseNextCommands(data.next_commands, "next_commands", "shrink", exec)
      : undefined;

  return {
    ok: exec.exitCode === 0,
    exitCode: exec.exitCode,
    outcome,
    durationMs,
    initialSize,
    finalSize: requireNonNegativeInt(data, "final_size", "shrink", exec),
    evaluations,
    workers: parseWorkerIdArray(data.workers, "workers", "shrink", exec),
    faults: parseScheduledFaultArray(data.faults, "faults", "shrink", exec),
    preemptions: parsePreemptionPointArray(data.preemptions, "preemptions", "shrink", exec),
    choices: parseChoiceDecisionArray(data.choices, "choices", "shrink", exec),
    ...(traceOut !== undefined ? { traceOut } : {}),
    ...(nextCommands !== undefined ? { nextCommands } : {}),
    stderr: exec.stderr,
    raw: freezeRawEnvelope(envelope, "shrink", exec),
  };
}

export function parseReplayResult(exec: ExecResult): ReplayResult {
  const { outcome, durationMs, data, envelope } = parseEnvelope(exec, "replay");
  if (outcome !== "passed" && outcome !== "failed") {
    throw protocolError("replay", `unexpected outcome '${outcome}'`, exec);
  }
  assertOutcomeExitCode("replay", outcome, "passed", exec);

  const observedSiteCount = requireNonNegativeInt(data, "observed_site_count", "replay", exec);
  const faultsFired = parseScheduledFaultArray(data.faults_fired, "faults_fired", "replay", exec);
  const deadlocks = parseDeadlocks(data.deadlocks, "replay", exec);
  const choices = parseChoiceDecisionArray(data.choices, "choices", "replay", exec);
  const coverageFeatures = requireNonNegativeInt(data, "coverage_features", "replay", exec);
  const raw = freezeRawEnvelope(envelope, "replay", exec);

  if (outcome === "passed") {
    return {
      ok: true,
      exitCode: exec.exitCode,
      outcome: "passed",
      durationMs,
      observedSiteCount,
      faultsFired,
      deadlocks,
      choices,
      coverageFeatures,
      stderr: exec.stderr,
      raw,
    };
  }

  const reason = data.reason;
  if (typeof reason !== "string") {
    throw protocolError("replay", "reason must be a string", exec);
  }
  const traceOut = optionalString(data, "trace_out", "replay", exec);
  const harnessStdoutTail = optionalString(data, "harness_stdout_tail", "replay", exec);
  const harnessStderrTail = optionalString(data, "harness_stderr_tail", "replay", exec);
  const harnessExitCode = optionalSafeInt(data, "harness_exit_code", "replay", exec);
  const nextCommands =
    data.next_commands !== undefined
      ? parseNextCommands(data.next_commands, "next_commands", "replay", exec)
      : undefined;

  return {
    ok: false,
    exitCode: exec.exitCode,
    outcome: "failed",
    durationMs,
    reason,
    observedSiteCount,
    faultsFired,
    deadlocks,
    choices,
    coverageFeatures,
    ...(traceOut !== undefined ? { traceOut } : {}),
    ...(harnessStdoutTail !== undefined ? { harnessStdoutTail } : {}),
    ...(harnessStderrTail !== undefined ? { harnessStderrTail } : {}),
    ...(harnessExitCode !== undefined ? { harnessExitCode } : {}),
    ...(nextCommands !== undefined ? { nextCommands } : {}),
    stderr: exec.stderr,
    raw,
  };
}
