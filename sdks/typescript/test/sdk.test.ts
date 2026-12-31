import assert from "node:assert/strict";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import test from "node:test";

import {
  ControlRpcClient,
  ControlRpcError,
  DEFAULT_CLI_TIMEOUT_MS,
  Harness,
  MAX_EFFECT_LABEL_BYTES,
  MAX_SIM_TIMESTAMP_MICROS,
  MIN_SIM_TIMESTAMP_MICROS,
  ParseError,
  ProxySidecar,
  SidecarError,
  VIRTUAL_CLOCK_SEARCH_PATH_SQL,
  Worker,
  explore,
  fuzz,
  parseAttributionMode,
  parseEffectLabel,
  parseExternalFault,
  parseUpstreamTlsMode,
  replay,
  resolveBinary,
  shrink,
  sweep,
  verify,
} from "../src/index.ts";
import type {
  AttributionMode,
  EffectLabel,
  ExploreOutcome,
  ExternalFault,
  FuzzOutcome,
  NonEmptyCommand,
  ShrinkOutcome,
  SqlFingerprint,
  SweepOutcome,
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
} from "../src/index.ts";
import {
  buildExploreArgs,
  buildFuzzArgs,
  buildReplayArgs,
  buildShrinkArgs,
  buildSweepArgs,
  buildVerifyArgs,
} from "../src/runner-args.ts";
import {
  parseEnvelope,
  parseExploreResult,
  parseFuzzResult,
  parseReplayResult,
  parseShrinkResult,
  parseSweepResult,
  parseVerifyResult,
} from "../src/runner-decode.ts";
import { assertTracesPass, formatVerifyFailure, replayTraces } from "../src/test-helpers.ts";
import { parseExternalFaultSpec } from "../src/types.ts";
import { redactUrlCredentials } from "../src/url.ts";
import {
  CLI_SCHEMA_VERSION,
  DEFAULT_MAX_LINE_BYTES,
  DEFAULT_RPC_TIMEOUT_MS,
  DEFAULT_SHUTDOWN_TIMEOUT_MS,
  DEFAULT_STARTUP_TIMEOUT_MS,
  LineFrameDecoder,
  MAX_CHECKPOINT_LABEL_BYTES,
  MAX_EFFECT_LABEL_BYTES as MAX_EFFECT_LABEL_BYTES_PROTOCOL,
  MAX_SIM_TIMESTAMP_MICROS as MAX_SIM_TIMESTAMP_MICROS_PROTOCOL,
  MIN_SIM_TIMESTAMP_MICROS as MIN_SIM_TIMESTAMP_MICROS_PROTOCOL,
  PROTOCOL_VERSION,
  VIRTUAL_CLOCK_SEARCH_PATH_SQL as VIRTUAL_CLOCK_SEARCH_PATH_SQL_PROTOCOL,
  buildSidecarArgs,
  choiceRange,
  encodeRpcRequestLine,
  formatHostPort,
  formatListenAddress,
  formatPostgresEndpoint,
  isWorkerActive,
  parseActiveWorkers,
  parseAttributionMode as parseAttributionModeProtocol,
  parseCheckpointLabel,
  parseChoiceDomain,
  parseClockDelta,
  parseEffectLabel as parseEffectLabelProtocol,
  parseExploreDivergence,
  parseExternalFault as parseExternalFaultProtocol,
  parseExternalFaultSpecs,
  parseFaultKind,
  parseFaultPolicy,
  parseHarnessEnv,
  parseHostPort,
  parseIsolationLevel,
  parseListenAddress,
  parseNonEmptyCommand,
  parsePostgresEndpoint,
  parseReplayDivergence,
  parseRpcRequest,
  parseRpcResponse,
  parseSamplingStrategy,
  parseSidecarEvent,
  parseSimTimestamp,
  parseSiteKind,
  parseSqlFingerprint,
  parseStepIndex,
  parseUpstreamTlsMode as parseUpstreamTlsModeProtocol,
  parseVerifyTraceStatus,
  parseWorkerId,
  platformPackageName,
  rewriteEndpointWithAppName,
  rewritePostgresEndpoint,
  workerApplicationName,
} from "../src/protocol-exports.ts";
import type {
  ChoiceDecision,
  EvolutionInput,
  PreemptionPoint,
  ScheduledFault,
  TriggeredFault,
} from "../src/index.ts";
import type {
  AttributionMode as ProtocolAttributionMode,
  ClockResponse,
  EffectLabel as ProtocolEffectLabel,
  ExternalFault as ProtocolExternalFault,
  ExternalStepResponse,
  RpcRequest,
  UpstreamTlsMode as ProtocolUpstreamTlsMode,
} from "../src/protocol-exports.ts";

const VECTORS_DIR = path.resolve(import.meta.dirname, "..", "..", "..", "spec", "vectors");

type WireResponse =
  | { readonly status: "ok" }
  | {
      readonly status: "hello";
      readonly protocol_version: number;
      readonly pgsim_version: string;
      readonly capabilities: readonly string[];
    }
  | { readonly status: "choice"; readonly value: number }
  | {
      readonly status: "status";
      readonly workers: Readonly<Record<string, string>>;
      readonly step: number;
    }
  | { readonly status: "clock"; readonly now_us: number | bigint }
  | { readonly status: "external_step"; readonly fault?: ExternalFault | null }
  | { readonly status: "error"; readonly message: string }
  | Record<string, unknown>;

interface MockServer {
  readonly addr: string;
  readonly requests: RpcRequest[];
  readonly rawRequests: Array<Record<string, unknown>>;
  close: () => Promise<void>;
}

async function startMockRpcServer(
  handler: (req: RpcRequest, socket: net.Socket) => WireResponse | null,
): Promise<MockServer> {
  const requests: RpcRequest[] = [];
  const rawRequests: Array<Record<string, unknown>> = [];
  const sockets = new Set<net.Socket>();
  const server = net.createServer((socket) => {
    sockets.add(socket);
    socket.once("close", () => sockets.delete(socket));
    const decoder = new LineFrameDecoder(1024 * 1024);
    socket.on("data", (chunk: Buffer) => {
      const lines = decoder.push(chunk);
      for (const line of lines) {
        if (line.trim().length === 0) {
          continue;
        }
        const raw = JSON.parse(line) as Record<string, unknown>;
        rawRequests.push(raw);
        const req = parseRpcRequest(raw);
        requests.push(req);
        const resp = handler(req, socket);
        if (resp !== null) {
          socket.write(`${JSON.stringify(resp)}\n`);
        }
        if (req.op === "shutdown") {
          socket.end();
        }
      }
    });
  });

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert(address !== null && typeof address === "object");

  return {
    addr: `127.0.0.1:${address.port}`,
    requests,
    rawRequests,
    close: () =>
      new Promise<void>((resolve) => {
        for (const s of sockets) {
          s.destroy();
        }
        server.close(() => resolve());
      }),
  };
}

test("value parsers enforce strict invariants (WorkerId, ChoiceDomain, CheckpointLabel, StepIndex, HostPort)", () => {
  const w0 = parseWorkerId(0);
  const wMax = parseWorkerId("4294967295");
  assert.equal(w0, 0);
  assert.equal(wMax, 4_294_967_295);
  assert.equal(workerApplicationName(parseWorkerId(7)), "pgsim:7");

  for (const bad of [
    -1,
    1.5,
    Number.NaN,
    Number.POSITIVE_INFINITY,
    4_294_967_296,
    "",
    "1abc",
    " 1",
    "1 ",
    "+1",
    "-5",
    "01",
    "00",
    "4294967296",
    true as unknown as number,
    false as unknown as number,
    null as unknown as number,
  ]) {
    assert.throws(() => parseWorkerId(bad), ParseError);
  }

  assert.equal(parseChoiceDomain(1), 1);
  assert.equal(parseChoiceDomain(10), 10);
  for (const bad of [0, -1, 1.2, Number.NaN, Number.POSITIVE_INFINITY]) {
    assert.throws(() => parseChoiceDomain(bad), ParseError);
  }

  assert.deepEqual(choiceRange(10, 15), { offset: 10, domain: 5 });
  assert.throws(() => choiceRange(5, 5), ParseError);
  assert.throws(() => choiceRange(7, 2), ParseError);
  assert.throws(() => choiceRange(1.5, 4), ParseError);
  assert.throws(() => choiceRange(Number.MIN_SAFE_INTEGER, Number.MAX_SAFE_INTEGER), ParseError);

  assert.equal(parseCheckpointLabel("after_begin"), "after_begin");
  // Multi-byte UTF-8: 43 * 3 bytes = 129 bytes > 128 byte limit even though length is 43 chars.
  assert.throws(() => parseCheckpointLabel("€".repeat(43)), ParseError);
  for (const bad of ["", "a\nb", "a\r\nb", "a\x00b", "a\x7fb", "x".repeat(MAX_CHECKPOINT_LABEL_BYTES + 1)]) {
    assert.throws(() => parseCheckpointLabel(bad), ParseError);
  }

  assert.equal(parseStepIndex(0), 0);
  assert.equal(parseStepIndex(42), 42);
  for (const bad of [-1, 1.5, "0", null, undefined, Number.NaN, Number.MAX_SAFE_INTEGER + 1]) {
    assert.throws(() => parseStepIndex(bad), ParseError);
  }

  const ipv6 = parseHostPort("[::1]:6433");
  assert.deepEqual(ipv6, { host: "::1", port: 6433 });
  assert.equal(formatHostPort(ipv6), "[::1]:6433");
  assert.equal(formatHostPort({ host: "[::1]", port: 6433 }), "[::1]:6433");
  assert.equal(formatHostPort({ host: "127.0.0.1", port: 5432 }), "127.0.0.1:5432");
  assert.throws(() => formatHostPort({ host: "", port: 5432 }), ParseError);
  assert.throws(() => formatHostPort({ host: "127.0.0.1", port: 0 }), ParseError);
  assert.throws(() => formatHostPort({ host: "127.0.0.1", port: 65_536 }), ParseError);

  const listenZero = parseListenAddress("127.0.0.1:0");
  assert.deepEqual(listenZero, { host: "127.0.0.1", port: 0 });
  assert.equal(formatListenAddress(listenZero), "127.0.0.1:0");
  const listenIpv6 = parseListenAddress("[::1]:0");
  assert.deepEqual(listenIpv6, { host: "::1", port: 0 });
  assert.equal(formatListenAddress(listenIpv6), "[::1]:0");
  assert.throws(() => parseListenAddress(""), ParseError);
  assert.throws(() => parseListenAddress("127.0.0.1"), ParseError);
  assert.throws(() => parseListenAddress("127.0.0.1:65536"), ParseError);

  assert.equal(parseSqlFingerprint("0123456789abcdef"), "0123456789abcdef");
  for (const badFp of [
    "",
    "0123456789ABCDEF",
    "0x0123456789abcdef",
    "abc",
    "0123456789abcdef0",
    "0123456789abcdeg",
    " 0123456789abcdef",
    123 as unknown as string,
  ]) {
    assert.throws(() => parseSqlFingerprint(badFp), ParseError);
  }

  assert.equal(parseFaultKind("ambiguous_commit"), "ambiguous_commit");
  assert.throws(() => parseFaultKind("AmbiguousCommit"), ParseError);
  assert.equal(parseSiteKind("commit_boundary"), "commit_boundary");
  assert.throws(() => parseSiteKind("CommitBoundary"), ParseError);
  assert.equal(parseIsolationLevel("repeatable_read"), "repeatable_read");
  assert.throws(() => parseIsolationLevel("read_committed_extra"), ParseError);
  assert.equal(parseSamplingStrategy("uniform"), "uniform");
  assert.equal(parseSamplingStrategy("prefix"), "prefix");
  assert.throws(() => parseSamplingStrategy("random"), ParseError);
  assert.equal(parseExploreDivergence("fail_fast"), "fail_fast");
  assert.equal(parseExploreDivergence("skip_and_continue"), "skip_and_continue");
  assert.throws(() => parseExploreDivergence("ignore"), ParseError);
  assert.equal(parseFaultPolicy("strict"), "strict");
  assert.equal(parseFaultPolicy("permissive"), "permissive");
  assert.throws(() => parseFaultPolicy("lax"), ParseError);
  assert.equal(parseReplayDivergence("strict"), "strict");
  assert.equal(parseReplayDivergence("fallback"), "fallback");
  assert.throws(() => parseReplayDivergence("skip"), ParseError);

  const cmdInput = ["node", "app.js"];
  const parsedCmd = parseNonEmptyCommand(cmdInput);
  assert.deepEqual(parsedCmd, ["node", "app.js"]);
  assert(Object.isFrozen(parsedCmd));
  cmdInput.push("mutated");
  assert.deepEqual(parsedCmd, ["node", "app.js"]);
  assert.throws(() => parseNonEmptyCommand([]), ParseError);
  assert.throws(() => parseNonEmptyCommand([""]), ParseError);
  assert.throws(() => parseNonEmptyCommand(["node", 42 as unknown as string]), ParseError);
});

test("LineFrameDecoder handles LF, CRLF, split chunks, flush, invalid UTF-8, and maxLineBytes", () => {
  const decoder = new LineFrameDecoder(16);
  assert.deepEqual(decoder.push("{\"a\":1}\r\n{\"b\":"), ["{\"a\":1}"]);
  assert.deepEqual(decoder.push("2}\n"), ["{\"b\":2}"]);
  assert.equal(decoder.flush(), null);

  assert.deepEqual(decoder.push("tail"), []);
  assert.equal(decoder.flush(), "tail");
  assert.equal(decoder.flush(), null);

  assert.throws(() => decoder.push("x".repeat(17)), ParseError);
  assert.throws(() => decoder.push("x".repeat(17) + "\n"), ParseError);
  // CRLF line of exact maxLineBytes (16 + \r\n) succeeds.
  assert.deepEqual(decoder.push(`${"a".repeat(16)}\r\n`), ["a".repeat(16)]);
  // CRLF line of exact maxLineBytes split between \r and \n succeeds.
  assert.deepEqual(decoder.push(`${"b".repeat(16)}\r`), []);
  assert.deepEqual(decoder.push("\n"), ["b".repeat(16)]);
  // 1 byte over maxLineBytes ending in \r still rejects immediately.
  assert.throws(() => decoder.push(`${"c".repeat(17)}\r`), ParseError);
  // Split \r followed by non-newline overflows immediately.
  assert.deepEqual(decoder.push(`${"d".repeat(16)}\r`), []);
  assert.throws(() => decoder.push("x\n"), ParseError);
  // Split \r followed by \r\n overflows immediately.
  assert.deepEqual(decoder.push(`${"e".repeat(16)}\r`), []);
  assert.throws(() => decoder.push("\r\n"), ParseError);
  // Trailing \r that pushed bufferedBytes to maxLineBytes + 1 rejects on flush() without LF.
  assert.deepEqual(decoder.push(`${"f".repeat(16)}\r`), []);
  assert.throws(() => decoder.flush(), ParseError);
  // Invalid UTF-8 rejected.
  assert.throws(() => decoder.push(new Uint8Array([0xff, 0xfe, 0x0a])), ParseError);
  assert.throws(() => new LineFrameDecoder(0), ParseError);
});

test("spec vectors: url-rewrite, env-parse, and rpc-framing", async () => {
  const urlDoc = JSON.parse(fs.readFileSync(path.join(VECTORS_DIR, "url-rewrite.json"), "utf8")) as {
    parse_host_port: Array<{ name: string; addr: string; ok: boolean; host?: string; port?: number }>;
    rewrite_endpoint: Array<{
      name: string;
      url: string;
      host: string;
      port: number;
      app_name: string;
      ok: boolean;
      expected?: string;
    }>;
  };
  for (const c of urlDoc.parse_host_port) {
    if (c.ok) {
      assert.deepEqual(parseHostPort(c.addr), { host: c.host, port: c.port }, c.name);
    } else {
      assert.throws(() => parseHostPort(c.addr), ParseError, c.name);
    }
  }
  for (const c of urlDoc.rewrite_endpoint) {
    if (c.ok) {
      const ep = parsePostgresEndpoint(c.url);
      const rewritten = rewritePostgresEndpoint(ep, { host: c.host, port: c.port }, c.app_name);
      assert.equal(formatPostgresEndpoint(rewritten), c.expected, c.name);
      assert.equal(rewriteEndpointWithAppName(c.url, c.host, c.port, c.app_name), c.expected, c.name);
    } else {
      assert.throws(() => rewriteEndpointWithAppName(c.url, c.host, c.port, c.app_name), ParseError, c.name);
    }
  }

  const envDoc = JSON.parse(fs.readFileSync(path.join(VECTORS_DIR, "env-parse.json"), "utf8")) as {
    pgsim_workers: Array<{ name: string; raw: string | null; ok: boolean; workers?: number[] | null }>;
  };
  for (const c of envDoc.pgsim_workers) {
    const input = c.raw === null ? undefined : c.raw;
    if (c.ok) {
      const got = parseActiveWorkers(input);
      if (c.workers === null || c.workers === undefined) {
        assert.deepEqual(got, { kind: "all" }, c.name);
        assert.equal(isWorkerActive(got, parseWorkerId(99)), true, c.name);
      } else {
        assert.equal(got.kind, "subset", c.name);
        assert.deepEqual([...got.ids].sort((a, b) => a - b), c.workers, c.name);
        assert.equal(isWorkerActive(got, parseWorkerId(c.workers[0]!)), true, c.name);
      }
    } else {
      assert.throws(() => parseActiveWorkers(input), ParseError, c.name);
    }
  }

  const rpcDoc = JSON.parse(fs.readFileSync(path.join(VECTORS_DIR, "rpc-framing.json"), "utf8")) as {
    protocol_version: number;
    requests: Array<{ name: string; payload: unknown }>;
    responses: Array<{ name: string; payload: WireResponse }>;
  };
  assert.equal(rpcDoc.protocol_version, PROTOCOL_VERSION);
  const respByName = new Map(rpcDoc.responses.map((r) => [r.name, r.payload]));

  for (const r of rpcDoc.responses) {
    const parsed = parseRpcResponse(JSON.stringify(r.payload));
    assert.equal(parsed.status, r.name === "ok" ? "ok" : r.name);
    if (parsed.status === "status") {
      assert.equal(parsed.step, 14);
      assert.equal(parsed.workers.get(parseWorkerId(1)), "runnable");
      assert.equal(parsed.workers.get(parseWorkerId(2)), "done");
    }
  }

  const mock = await startMockRpcServer((req) => {
    if (req.op === "hello") {
      if (req.sdk === null) return respByName.get("error")!;
      return respByName.get("hello")!;
    }
    if (req.op === "choose") return respByName.get("choice")!;
    if (req.op === "status") return respByName.get("status")!;
    return respByName.get("ok")!;
  });
  try {
    const rpc = await ControlRpcClient.fromAddr(mock.addr);
    try {
      for (const entry of rpcDoc.requests) {
        const typedReq = parseRpcRequest(entry.payload);
        assert.equal(encodeRpcRequestLine(typedReq), `${JSON.stringify(entry.payload)}\n`);
        if (entry.name === "hello_minimal") {
          await assert.rejects(
            () => rpc.send(typedReq),
            (err: unknown) => {
              assert(err instanceof ControlRpcError);
              assert.equal(err.code, "RPC_ERROR");
              const expectedErr = respByName.get("error") as { status: "error"; message: string };
              assert.equal(err.message, expectedErr.message);
              return true;
            },
          );
        } else {
          await rpc.send(typedReq);
        }
      }
    } finally {
      rpc.close();
    }
    assert.deepEqual(mock.rawRequests, rpcDoc.requests.map((r) => r.payload));
  } finally {
    await mock.close();
  }

  assert(DEFAULT_MAX_LINE_BYTES > 0);
  assert(DEFAULT_RPC_TIMEOUT_MS > 0);
  assert(DEFAULT_STARTUP_TIMEOUT_MS > 0);
  assert(DEFAULT_SHUTDOWN_TIMEOUT_MS > 0);
  assert.equal(CLI_SCHEMA_VERSION, 1);
});

test("parseRpcResponse and parseSidecarEvent reject malformed shapes strictly", () => {
  for (const bad of [
    "not json",
    "123",
    "[]",
    "null",
    "{}",
    JSON.stringify({ status: "ok", extra: true }),
    JSON.stringify({ status: "hello", protocol_version: "1", pgsim_version: "0.1.0-dev", capabilities: [] }),
    JSON.stringify({ status: "hello", protocol_version: 1, pgsim_version: 123, capabilities: [] }),
    JSON.stringify({ status: "hello", protocol_version: 1, pgsim_version: "0.1.0-dev", capabilities: [1] }),
    JSON.stringify({ status: "choice", value: -1 }),
    JSON.stringify({ status: "choice", value: 1.5 }),
    JSON.stringify({ status: "status", workers: { "01": "runnable" }, step: 0 }),
    JSON.stringify({ status: "status", workers: { "4294967296": "runnable" }, step: 0 }),
    JSON.stringify({ status: "status", workers: { "1": "bogus_state" }, step: 0 }),
    JSON.stringify({ status: "status", workers: {}, step: -1 }),
    JSON.stringify({ status: "error", message: 42 }),
    JSON.stringify({ status: "unknown" }),
  ]) {
    assert.throws(
      () => parseRpcResponse(bad),
      (err: unknown) => err instanceof ControlRpcError && err.code === "INVALID_RESPONSE",
      bad,
    );
  }

  assert.equal(parseSidecarEvent("   "), null);
  assert.equal(
    parseSidecarEvent(JSON.stringify({ schema_version: 1, event: "future_notice" })),
    null,
  );

  // Valid error event.
  assert.deepEqual(
    parseSidecarEvent(
      JSON.stringify({
        schema_version: 1,
        event: "error",
        error: { code: "runtime_error", message: "boom" },
      }),
    ),
    { event: "error", error: { code: "runtime_error", message: "boom" } },
  );

  // Malformed CompletedEvent and ErrorEvent rejected (no silent coercion to 0/[]).
  for (const bad of [
    "123",
    "[]",
    "null",
    "{}",
    JSON.stringify({ event: 42 }),
    JSON.stringify({ event: "ready", protocol_version: 1, pgsim_version: "0.1.0-dev", proxy_listen: "127.0.0.1:1", rpc_listen: "127.0.0.1:2" }),
    JSON.stringify({
      schema_version: 1,
      event: "completed",
      trace: null,
      observed_sites: [],
      faults_fired: [],
      deadlocks: [],
      choices: [],
      coverage_features: 0,
      duration_ms: 0,
    }),
    JSON.stringify({
      schema_version: 1,
      event: "completed",
      trace: {},
      observed_sites: [123],
      faults_fired: [],
      deadlocks: [],
      choices: [],
      coverage_features: 0,
      duration_ms: 0,
    }),
    JSON.stringify({
      schema_version: 1,
      event: "completed",
      trace: {},
      observed_sites: [],
      faults_fired: [],
      deadlocks: [[]],
      choices: [],
      coverage_features: 0,
      duration_ms: 0,
    }),
    JSON.stringify({
      schema_version: 1,
      event: "completed",
      trace: {},
      observed_sites: [],
      faults_fired: [],
      deadlocks: [[4_294_967_296]],
      choices: [],
      coverage_features: 0,
      duration_ms: 0,
    }),
    JSON.stringify({
      schema_version: 1,
      event: "completed",
      trace: {},
      observed_sites: [],
      faults_fired: [],
      deadlocks: [],
      choices: [],
      coverage_features: -1,
      duration_ms: 0,
    }),
    JSON.stringify({
      schema_version: 1,
      event: "completed",
      trace: {},
      observed_sites: [],
      faults_fired: [],
      deadlocks: [],
      choices: [],
      coverage_features: 0,
      duration_ms: "5",
    }),
    JSON.stringify({
      schema_version: 1,
      event: "error",
      error: { code: "", message: "bad" },
    }),
    JSON.stringify({
      schema_version: 1,
      event: "error",
      error: { code: "x", message: "bad", extra: true },
    }),
  ]) {
    assert.throws(() => parseSidecarEvent(bad), SidecarError, bad);
  }

  // Unknown extra keys rejected on top-level ready/completed/error envelopes.
  for (const bad of [
    JSON.stringify({
      schema_version: 1,
      event: "ready",
      protocol_version: 1,
      pgsim_version: "0.1.0-dev",
      proxy_listen: "127.0.0.1:1",
      rpc_listen: "127.0.0.1:2",
      extra: true,
    }),
    JSON.stringify({
      schema_version: 1,
      event: "ready",
      protocol_version: 4_294_967_296,
      pgsim_version: "0.1.0-dev",
      proxy_listen: "127.0.0.1:1",
      rpc_listen: "127.0.0.1:2",
    }),
    JSON.stringify({
      schema_version: 1,
      event: "completed",
      trace: {},
      observed_sites: [],
      faults_fired: [],
      deadlocks: [],
      choices: [],
      coverage_features: 0,
      duration_ms: 0,
      extra: true,
    }),
    JSON.stringify({
      schema_version: 1,
      event: "error",
      error: { code: "x", message: "bad" },
      extra: true,
    }),
  ]) {
    assert.throws(() => parseSidecarEvent(bad), SidecarError, bad);
  }

  // CompletedEvent is deeply frozen at runtime.
  const completed = parseSidecarEvent(
    JSON.stringify({
      schema_version: 1,
      event: "completed",
      trace: { nested: { arr: [{ k: 1 }] } },
      observed_sites: [{ worker: 1 }],
      faults_fired: [],
      deadlocks: [[1, 2]],
      choices: [],
      coverage_features: 1,
      duration_ms: 2,
    }),
  );
  assert(completed !== null && completed.event === "completed");
  assert(Object.isFrozen(completed));
  assert(Object.isFrozen(completed.trace));
  assert(Object.isFrozen(completed.trace.nested));
  assert(Object.isFrozen(completed.observedSites));
  assert(Object.isFrozen(completed.observedSites[0]));
  assert(Object.isFrozen(completed.deadlocks));
  assert(Object.isFrozen(completed.deadlocks[0]));

  // encodeRpcRequestLine strips extra runtime properties and rejects unknown op.
  const encodedClean = encodeRpcRequestLine({
    op: "status",
    extra: "should-drop",
  } as unknown as RpcRequest);
  assert.equal(encodedClean, '{"op":"status"}\n');
  assert.throws(
    () => encodeRpcRequestLine({ op: "bogus" } as unknown as RpcRequest),
    ParseError,
  );

  // Leading-zero worker IDs rejected by parseActiveWorkers too.
  assert.throws(() => parseActiveWorkers("01"), ParseError);
});

test("ControlRpcClient roundtrips ops, validates options eagerly, handles errors and timeouts", async () => {
  await assert.rejects(() => ControlRpcClient.connect("127.0.0.1", 1, { timeoutMs: 0 }), ParseError);
  await assert.rejects(() => ControlRpcClient.connect("127.0.0.1", 1, { maxLineBytes: 0 }), ParseError);
  await assert.rejects(() => ControlRpcClient.connect("127.0.0.1", 0), ParseError);

  const mock = await startMockRpcServer((req) => {
    if (req.op === "hello") {
      return { status: "hello", protocol_version: 999, pgsim_version: "9.9.9", capabilities: [] };
    }
    if (req.op === "choose") {
      if (req.domain_len === 99) {
        return { status: "error", message: "simulated failure" };
      }
      return { status: "choice", value: req.domain_len - 1 };
    }
    if (req.op === "status") {
      return { status: "status", workers: { "1": "runnable", "2": "done" }, step: 14 };
    }
    return { status: "ok" };
  });

  try {
    const rpc = await ControlRpcClient.fromAddr(mock.addr);
    try {
      await assert.rejects(() => rpc.hello(), (err: unknown) => {
        assert(err instanceof ControlRpcError);
        assert.equal(err.code, "PROTOCOL_MISMATCH");
        assert.equal(err.serverVersion, 999);
        assert.equal(err.expectedVersion, PROTOCOL_VERSION);
        return true;
      });
      await rpc.register(1);
      await rpc.parked(1);
      await rpc.unparked(1);
      assert.equal(await rpc.choose(1, 3), 2);
      const status = await rpc.status();
      assert.equal(status.step, 14);
      assert.deepEqual(
        [...status.workers.entries()],
        [
          [parseWorkerId(1), "runnable"],
          [parseWorkerId(2), "done"],
        ],
      );
      await assert.rejects(() => rpc.choose(1, 99), (err: unknown) => {
        assert(err instanceof ControlRpcError);
        assert.equal(err.code, "RPC_ERROR");
        assert.match(err.message, /simulated failure/);
        return true;
      });
      await rpc.done(1);
      await rpc.shutdown();
    } finally {
      rpc.close();
    }
  } finally {
    await mock.close();
  }

  let calls = 0;
  let delayedTimer: ReturnType<typeof setTimeout> | undefined;
  const slowMock = await startMockRpcServer((_req, socket) => {
    calls += 1;
    if (calls === 1) {
      delayedTimer = setTimeout(() => {
        if (!socket.destroyed) {
          socket.write(`${JSON.stringify({ status: "choice", value: 0 })}\n`);
        }
      }, 120);
      return null;
    }
    return { status: "choice", value: 0 };
  });

  try {
    const rpc = await ControlRpcClient.fromAddr(slowMock.addr, { timeoutMs: 40 });
    try {
      await assert.rejects(() => rpc.choose(1, 2), (err: unknown) => {
        return err instanceof ControlRpcError && err.code === "TIMEOUT";
      });
      await new Promise((resolve) => setTimeout(resolve, 160));
      await assert.rejects(() => rpc.choose(1, 5), (err: unknown) => {
        return err instanceof ControlRpcError && err.code === "CLIENT_CLOSED";
      });
    } finally {
      rpc.close();
    }
  } finally {
    if (delayedTimer !== undefined) {
      clearTimeout(delayedTimer);
    }
    await slowMock.close();
  }

  // hello({ protocolVersion: 2 }) checks response against requested version 2.
  const v2Mock = await startMockRpcServer((req) => {
    if (req.op === "hello") {
      return {
        status: "hello",
        protocol_version: req.protocol_version,
        pgsim_version: "0.1.0-dev",
        capabilities: [],
      };
    }
    return { status: "ok" };
  });
  try {
    const rpc = await ControlRpcClient.fromAddr(v2Mock.addr);
    try {
      const helloV2 = await rpc.hello({ protocolVersion: 2 });
      assert.equal(helloV2.protocolVersion, 2);
    } finally {
      rpc.close();
    }
  } finally {
    await v2Mock.close();
  }

  // Abrupt server EOF without a response must fail in-flight RPC promptly.
  const eofMock = await startMockRpcServer((_req, socket) => {
    socket.end();
    return null;
  });
  try {
    const rpc = await ControlRpcClient.fromAddr(eofMock.addr, { timeoutMs: 30_000 });
    try {
      const start = Date.now();
      await assert.rejects(
        () => rpc.choose(1, 2),
        (err: unknown) => err instanceof ControlRpcError && err.code === "CLIENT_CLOSED",
      );
      assert(Date.now() - start < 1_000, "EOF should reject pending RPC immediately");
    } finally {
      rpc.close();
    }
  } finally {
    await eofMock.close();
  }
});

test("Worker validates eagerly and infers literal tuple types on anyChoice", async () => {
  const mock = await startMockRpcServer((req) => {
    if (req.op === "choose") {
      return { status: "choice", value: req.domain_len > 1 ? 1 : 0 };
    }
    return { status: "ok" };
  });

  try {
    const rpc = await ControlRpcClient.fromAddr(mock.addr);
    try {
      assert.throws(() => new Worker(-1, rpc), ParseError);
      assert.throws(() => new Worker(1, rpc, { proxyEndpoint: "bad" }), ParseError);
      assert.throws(
        () =>
          new Worker(1, rpc, {
            proxyAddr: "127.0.0.1:1",
            proxyHost: "127.0.0.1",
            proxyPort: 2,
          } as never),
        ParseError,
      );

      const worker = new Worker(5, rpc, { proxyEndpoint: { host: "127.0.0.1", port: 6432 } });
      assert.equal(worker.id, 5);
      assert.equal(worker.applicationName, "pgsim:5");
      assert.equal(
        worker.bindTxSql(),
        "SELECT set_config('application_name', 'pgsim:5', true)",
      );
      assert.equal(
        worker.bindSessionSql(),
        "SELECT set_config('application_name', 'pgsim:5', false)",
      );
      const workerZero = new Worker(0, rpc);
      assert.equal(
        workerZero.bindTxSql(),
        "SELECT set_config('application_name', 'pgsim:0', true)",
      );
      assert.equal(
        workerZero.bindSessionSql(),
        "SELECT set_config('application_name', 'pgsim:0', false)",
      );
      assert.throws(() => worker.url, ParseError);
      assert.equal(
        worker.connectionUrl("postgres://postgres@127.0.0.1:5432/app?sslmode=disable"),
        "postgres://postgres@127.0.0.1:6432/app?sslmode=disable&application_name=pgsim:5",
      );
      assert.equal(
        worker.connectionUrl(
          parsePostgresEndpoint("postgres://postgres@127.0.0.1:5432/app?sslmode=disable"),
        ),
        "postgres://postgres@127.0.0.1:6432/app?sslmode=disable&application_name=pgsim:5",
      );

      const urlWorkerStr = new Worker(6, rpc, {
        proxyEndpoint: "127.0.0.1:6432",
        proxyUrl: "postgres://postgres@127.0.0.1:5432/app?sslmode=disable",
      });
      assert.equal(
        urlWorkerStr.url,
        "postgres://postgres@127.0.0.1:6432/app?sslmode=disable&application_name=pgsim:6",
      );

      const urlWorkerEp = new Worker(7, rpc, {
        proxyEndpoint: "127.0.0.1:6432",
        proxyUrl: parsePostgresEndpoint("postgres://postgres@127.0.0.1:5432/app?options=-csearch_path=s1"),
      });
      assert.equal(
        urlWorkerEp.url,
        "postgres://postgres@127.0.0.1:6432/app?options=-csearch_path=s1&application_name=pgsim:7",
      );

      assert.throws(
        () =>
          new Worker(8, rpc, {
            proxyUrl: "postgres://postgres@127.0.0.1:5432/app",
          }),
        ParseError,
      );
      await worker.register();
      await worker.parked();
      await worker.unparked();
      assert.equal(await worker.anyRange(10, 13), 11);
      const picked: "alpha" | "beta" | "gamma" = await worker.anyChoice(["alpha", "beta", "gamma"]);
      assert.equal(picked, "beta");
      await assert.rejects(() => worker.anyRange(5, 5), ParseError);
      await assert.rejects(() => worker.anyRange(7, 2), ParseError);
      await assert.rejects(() => worker.anyChoice([]), ParseError);
      await assert.rejects(() => worker.checkpoint(""), ParseError);
      await worker.done();
    } finally {
      rpc.close();
    }
  } finally {
    await mock.close();
  }
});

test("Harness.fromEnv validates eagerly and runWorkers rejects invalid worker keys", async () => {
  assert.throws(() => parseHarnessEnv({}), ParseError);
  await assert.rejects(() => Harness.fromEnv({}), ParseError);
  await assert.rejects(
    () =>
      Harness.fromEnv({
        PGSIM_RPC_ADDR: "bad-addr",
        PGSIM_PROXY_ADDR: "127.0.0.1:6432",
        PGSIM_UPSTREAM_URL: "postgres://postgres@127.0.0.1:5432/db",
      }),
    ParseError,
  );
  await assert.rejects(
    () =>
      Harness.fromEnv({
        PGSIM_RPC_ADDR: "127.0.0.1:6431",
        PGSIM_PROXY_ADDR: "127.0.0.1:6432",
        PGSIM_UPSTREAM_URL: "http://not-postgres/db",
      }),
    ParseError,
  );

  const doneWorkers: number[] = [];
  const mock = await startMockRpcServer((req) => {
    if (req.op === "done") {
      doneWorkers.push(req.worker);
    }
    return { status: "ok" };
  });

  try {
    const harness = await Harness.fromEnv({
      PGSIM_RPC_ADDR: mock.addr,
      PGSIM_PROXY_ADDR: "127.0.0.1:6432",
      PGSIM_UPSTREAM_URL: "postgres://postgres@127.0.0.1:5432/db",
      PGSIM_RUN_INDEX: "4",
      PGSIM_PHASE: "shrink",
      PGSIM_WORKERS: "1, 3",
    });
    try {
      assert.equal(harness.runIndex, 4);
      assert.equal(harness.phase, "shrink");
      assert.equal(harness.isWorkerActive(1), true);
      assert.equal(harness.isWorkerActive(2), false);
      assert.equal(harness.proxyUrlString, "postgres://postgres@127.0.0.1:5432/db");
      assert.equal(harness.upstreamUrlString, "postgres://postgres@127.0.0.1:5432/db");
      assert.equal(
        harness.worker(1).url,
        "postgres://postgres@127.0.0.1:6432/db?application_name=pgsim:1",
      );

      for (const badKey of ["1abc", "-5", " 1", "1 ", "01", "00", "4294967296", ""]) {
        await assert.rejects(
          () => harness.runWorkers({ [badKey]: async () => "bad" }),
          ParseError,
          `expected rejection for key '${badKey}'`,
        );
      }

      const seen: number[] = [];
      const results = await harness.runWorkers({
        1: async (w) => {
          seen.push(w.id);
          await w.checkpoint("w1_cp");
          return "one";
        },
        2: async (w) => {
          seen.push(w.id);
          return "two";
        },
        3: async (w) => {
          seen.push(w.id);
          return "three";
        },
      });
      assert.deepEqual(seen.sort((a, b) => a - b), [1, 3]);
      assert.equal(results.get(parseWorkerId(1)), "one");
      assert.equal(results.get(parseWorkerId(3)), "three");
      assert.equal(results.has(parseWorkerId(2)), false);
    } finally {
      harness.close();
    }

    const siblingHarness = await Harness.fromEnv({
      PGSIM_RPC_ADDR: mock.addr,
      PGSIM_PROXY_ADDR: "127.0.0.1:6432",
      PGSIM_UPSTREAM_URL: "postgres://postgres@127.0.0.1:5432/db",
    });
    doneWorkers.length = 0;
    try {
      await assert.rejects(
        () =>
          siblingHarness.runWorkers({
            1: async () => {
              await new Promise((resolve) => setTimeout(resolve, 10));
              throw new Error("sibling boom");
            },
            2: async () => {
              await new Promise((resolve) => setTimeout(resolve, 80));
              return "ok";
            },
          }),
        /sibling boom/,
      );
      assert.deepEqual(doneWorkers.sort((a, b) => a - b), [1, 2]);
    } finally {
      siblingHarness.close();
    }
  } finally {
    await mock.close();
  }
});

test("Harness pre-registers all active workers, cleans up on registration failure, and supports run()", async () => {
  const events: string[] = [];
  let failRegisterWorker: number | null = null;
  const mock = await startMockRpcServer((req) => {
    if (req.op === "register") {
      events.push(`register:${req.worker}`);
      if (failRegisterWorker === req.worker) {
        return { status: "error", message: `register failed for ${req.worker}` };
      }
      return { status: "ok" };
    }
    if (req.op === "checkpoint") {
      events.push(`checkpoint:${req.worker}:${req.label}`);
      return { status: "ok" };
    }
    if (req.op === "done") {
      events.push(`done:${req.worker}`);
      return { status: "ok" };
    }
    return { status: "ok" };
  });

  try {
    const harness = await Harness.fromEnv({
      PGSIM_RPC_ADDR: mock.addr,
      PGSIM_PROXY_ADDR: "127.0.0.1:6432",
      PGSIM_PROXY_URL: "postgres://postgres@127.0.0.1:6432/db?options=-csearch_path=s1",
      PGSIM_UPSTREAM_URL: "postgres://postgres@127.0.0.1:5432/db?options=-csearch_path=s1",
    });
    try {
      assert.equal(
        harness.proxyUrlString,
        "postgres://postgres@127.0.0.1:6432/db?options=-csearch_path=s1",
      );
      assert.equal(
        harness.upstreamUrlString,
        "postgres://postgres@127.0.0.1:5432/db?options=-csearch_path=s1",
      );

      // All active workers register sequentially before any callback starts.
      const res = await harness.run(
        async (w) => {
          assert.equal(
            w.url,
            "postgres://postgres@127.0.0.1:6432/db?options=-csearch_path=s1&application_name=pgsim:1",
          );
          await w.checkpoint("start");
          return "a";
        },
        async (w) => {
          assert.equal(
            w.url,
            "postgres://postgres@127.0.0.1:6432/db?options=-csearch_path=s1&application_name=pgsim:2",
          );
          await w.checkpoint("start");
          return "b";
        },
        async (w) => {
          await w.checkpoint("start");
          return "c";
        },
      );
      assert.equal(res.get(parseWorkerId(1)), "a");
      assert.equal(res.get(parseWorkerId(2)), "b");
      assert.equal(res.get(parseWorkerId(3)), "c");
      assert.deepEqual(events.slice(0, 3), ["register:1", "register:2", "register:3"]);
      assert.deepEqual(
        events.filter((e) => e.startsWith("done:")).sort(),
        ["done:1", "done:2", "done:3"],
      );

      // If registration of worker 2 fails, worker 1 is still cleaned up via done() and no callbacks run.
      events.length = 0;
      failRegisterWorker = 2;
      await assert.rejects(
        () =>
          harness.run(
            async (w) => {
              events.push(`callback:${w.id}`);
              return "one";
            },
            async (w) => {
              events.push(`callback:${w.id}`);
              return "two";
            },
          ),
        /register failed for 2/,
      );
      assert.deepEqual(events, ["register:1", "register:2", "done:1"]);
    } finally {
      harness.close();
    }
  } finally {
    await mock.close();
  }
});

test("explore, sweep, fuzz, and shrink runners handle args, v1 DTOs, divergence, endpoints, and errors", async () => {
  const upstreamStr = "postgres://postgres@127.0.0.1:5432/db";
  const upstreamEp = parsePostgresEndpoint(upstreamStr);

  // explore validation
  await assert.rejects(() => explore([], { upstream: upstreamStr }), ParseError);
  await assert.rejects(() => explore(["true"], { upstream: "http://not-postgres/db" }), ParseError);
  await assert.rejects(
    () => explore(["true"], { upstream: { scheme: "http", userinfo: null, hostPort: { host: "127.0.0.1", port: 5432 }, path: "/db", queryParams: [], fragment: null } as never }),
    ParseError,
  );
  await assert.rejects(
    () => explore(["true"], { upstream: upstreamStr, maxChoiceRuns: 0 }),
    ParseError,
  );
  await assert.rejects(
    () => explore(["true"], { upstream: upstreamStr, divergence: "ignore" as never }),
    ParseError,
  );

  // sweep validation
  await assert.rejects(
    () => sweep(["true"], { upstream: upstreamStr, sampling: "bad" as never }),
    ParseError,
  );
  await assert.rejects(
    () => sweep(["true"], { upstream: upstreamStr, faultKinds: ["AmbiguousCommit" as never] }),
    ParseError,
  );
  await assert.rejects(
    () => sweep(["true"], { upstream: upstreamStr, siteKinds: ["CommitBoundary" as never] }),
    ParseError,
  );

  // fuzz validation
  await assert.rejects(() => fuzz([], { upstream: upstreamStr }), ParseError);
  await assert.rejects(
    () => fuzz(["true"], { upstream: upstreamStr, seed: -1 }),
    ParseError,
  );
  await assert.rejects(
    () => fuzz(["true"], { upstream: upstreamStr, maxIterations: 0 }),
    ParseError,
  );
  await assert.rejects(
    () => fuzz(["true"], { upstream: upstreamStr, initialSeeds: -1 }),
    ParseError,
  );
  await assert.rejects(
    () => fuzz(["true"], { upstream: upstreamStr, maxFaults: -1 }),
    ParseError,
  );
  await assert.rejects(
    () => fuzz(["true"], { upstream: upstreamStr, maxPreemptions: -1 }),
    ParseError,
  );
  await assert.rejects(
    () => fuzz(["true"], { upstream: upstreamStr, yieldBudget: 0 }),
    ParseError,
  );
  await assert.rejects(
    () => fuzz(["true"], { upstream: upstreamStr, faultKinds: ["bad_fault" as never] }),
    ParseError,
  );
  await assert.rejects(
    () => fuzz(["true"], { upstream: upstreamStr, faultPolicy: "lax" as never }),
    ParseError,
  );

  // shrink validation
  await assert.rejects(() => shrink("", ["true"], { upstream: upstreamStr }), ParseError);
  await assert.rejects(() => shrink("   ", ["true"], { upstream: upstreamStr }), ParseError);
  await assert.rejects(() => shrink("/tmp/a.trace", [], { upstream: upstreamStr }), ParseError);
  await assert.rejects(
    () => shrink("/tmp/a.trace", ["true"], { upstream: upstreamStr, yieldBudget: 0 }),
    ParseError,
  );
  await assert.rejects(
    () => shrink("/tmp/a.trace", ["true"], { upstream: upstreamStr, faultPolicy: "lax" as never }),
    ParseError,
  );

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "pgsim-ts-runner-"));
  try {
    const argsFile = path.join(tmpDir, "args.json");
    const makeScript = (name: string, body: string): string => {
      const p = path.join(tmpDir, name);
      fs.writeFileSync(p, `#!/usr/bin/env node\n${body}\n`, { mode: 0o755 });
      return p;
    };

    const explorePassScript = makeScript(
      "explore-pass.mjs",
      `import fs from "node:fs";
fs.writeFileSync(${JSON.stringify(argsFile)}, JSON.stringify(process.argv.slice(2)));
process.stdout.write(JSON.stringify({
  schema_version: 1,
  command: "explore",
  outcome: "all_passed",
  duration_ms: 12,
  data: {
    runs_executed: 4,
    pruned_branches: 1,
    diverged_branches: 2,
    choices: [],
    observed_site_count: 6,
    deadlocks: [],
    coverage_features: 3
  }
}));`,
    );
    const expPass = await explore(["node", "app.js"], {
      binary: explorePassScript,
      upstream: upstreamEp,
      resetSql: "TRUNCATE t;",
      maxChoiceRuns: 1,
      maxDporRuns: 16,
      divergence: "skip_and_continue",
      autoShrink: true,
    });
    assert.equal(expPass.ok, true);
    assert.equal(expPass.exitCode, 0);
    assert.equal(expPass.outcome, "all_passed");
    assert.equal(expPass.runsExecuted, 4);
    assert.equal(expPass.prunedBranches, 1);
    assert.equal(expPass.divergedBranches, 2);
    assert.equal(expPass.observedSiteCount, 6);
    assert.equal(expPass.shrunk, undefined);
    const recordedExploreArgs = JSON.parse(fs.readFileSync(argsFile, "utf8")) as string[];
    assert.deepEqual(recordedExploreArgs, [
      "explore",
      "--max-choice-runs",
      "1",
      "--max-dpor-runs",
      "16",
      "--divergence",
      "skip_and_continue",
      "--auto-shrink",
      "--upstream",
      upstreamStr,
      "--reset-sql",
      "TRUNCATE t;",
      "--",
      "node",
      "app.js",
    ]);

    const exploreFailScript = makeScript(
      "explore-fail.mjs",
      `process.stdout.write(JSON.stringify({
  schema_version: 1,
  command: "explore",
  outcome: "failure_found",
  duration_ms: 20,
  data: {
    runs_executed: 2,
    run_index: 1,
    reason: "lost update",
    choices: [{ index: 0, worker: 1, domain_len: 2, value: 1 }],
    trace_out: "/tmp/explore.trace",
    observed_site_count: 5,
    deadlocks: [[1, 2]],
    coverage_features: 4,
    harness_stdout_tail: "out-tail",
    harness_stderr_tail: "err-tail",
    harness_exit_code: 1,
    next_commands: {
      inspect: "pgsim inspect /tmp/explore.trace",
      replay: "pgsim replay /tmp/explore.trace --upstream postgres://postgres@127.0.0.1:5432/db",
      shrink: "pgsim shrink /tmp/explore.trace --upstream postgres://postgres@127.0.0.1:5432/db -- <cmd>"
    },
    shrunk: {
      outcome: "not_reproduced",
      initial_size: 2,
      evaluations: 1
    }
  }
}));
process.exitCode = 1;`,
    );
    const expFail = await explore(["node", "app.js"], {
      binary: exploreFailScript,
      upstream: upstreamStr,
      divergence: "fail_fast",
    });
    assert.equal(expFail.ok, false);
    assert.equal(expFail.exitCode, 1);
    assert.equal(expFail.outcome, "failure_found");
    assert.equal(expFail.reason, "lost update");
    assert.equal(expFail.runIndex, 1);
    const expectedChoice: ChoiceDecision = {
      index: 0,
      worker: parseWorkerId(1),
      domain_len: parseChoiceDomain(2),
      value: 1,
    };
    assert.deepEqual(expFail.choices, [expectedChoice]);
    assert.deepEqual(expFail.deadlocks, [[1, 2]]);
    assert.equal(expFail.harnessStdoutTail, "out-tail");
    assert.equal(expFail.harnessStderrTail, "err-tail");
    assert.equal(expFail.harnessExitCode, 1);
    assert.equal(expFail.nextCommands?.inspect, "pgsim inspect /tmp/explore.trace");
    assert.deepEqual(expFail.shrunk, {
      outcome: "not_reproduced",
      initialSize: 2,
      evaluations: 1,
    });

    // Sweep with snake_case enums and valid 16-char lowercase hex sql_fingerprint.
    const validFp = "0123456789abcdef";
    const sweepFailScript = makeScript(
      "sweep-fail.mjs",
      `import fs from "node:fs";
fs.writeFileSync(${JSON.stringify(argsFile)}, JSON.stringify(process.argv.slice(2)));
process.stdout.write(JSON.stringify({
  schema_version: 1,
  command: "sweep",
  outcome: "failure_found",
  duration_ms: 15,
  data: {
    faults_tested: 1,
    reason: "duplicate ledger entry",
    fault: { worker: 1, site_index: 2, kind: "ambiguous_commit" },
    triggered_fault: {
      worker: 1,
      site_index: 2,
      kind: "ambiguous_commit",
      site_kind: "commit_boundary",
      sql_fingerprint: ${JSON.stringify(validFp)},
      isolation: "repeatable_read"
    },
    trace_out: "/tmp/sweep.trace",
    observed_site_count: 3,
    faults_fired: [{ worker: 1, site_index: 2, kind: "ambiguous_commit" }],
    deadlocks: [],
    coverage_features: 2,
    harness_stderr_tail: "duplicate row",
    harness_exit_code: 1,
    next_commands: {
      inspect: "pgsim inspect /tmp/sweep.trace",
      replay: "pgsim replay /tmp/sweep.trace --upstream postgres://postgres@127.0.0.1:5432/db",
      shrink: "pgsim shrink /tmp/sweep.trace --upstream postgres://postgres@127.0.0.1:5432/db -- <cmd>"
    },
    shrunk: {
      outcome: "reproduced",
      initial_size: 4,
      final_size: 2,
      evaluations: 5,
      workers: [1],
      faults: [{ worker: 1, site_index: 2, kind: "ambiguous_commit" }],
      preemptions: [],
      choices: []
    }
  }
}));
process.exitCode = 1;`,
    );
    const swFail = await sweep(["node", "app.js"], {
      binary: sweepFailScript,
      upstream: upstreamEp,
      faultKinds: ["ambiguous_commit"],
      siteKinds: ["commit_boundary"],
      includeTxControl: true,
      autoShrink: true,
      resetSql: "TRUNCATE t;",
    });
    assert.equal(swFail.ok, false);
    assert.equal(swFail.exitCode, 1);
    assert.equal(swFail.outcome, "failure_found");
    assert.equal(swFail.faultsTested, 1);
    assert.equal(swFail.reason, "duplicate ledger entry");
    const expectedFault: ScheduledFault = {
      worker: parseWorkerId(1),
      site_index: 2,
      kind: "ambiguous_commit",
    };
    const expectedTriggered: TriggeredFault = {
      worker: parseWorkerId(1),
      site_index: 2,
      kind: "ambiguous_commit",
      site_kind: "commit_boundary",
      sql_fingerprint: parseSqlFingerprint(validFp),
      isolation: "repeatable_read",
    };
    assert.deepEqual(swFail.fault, expectedFault);
    assert.deepEqual(swFail.triggeredFault, expectedTriggered);
    assert.deepEqual(swFail.faultsFired, [expectedFault]);
    assert(Object.isFrozen(swFail.raw));
    assert(Object.isFrozen((swFail.raw.data as Record<string, unknown>).triggered_fault));
    assert.equal(swFail.harnessStderrTail, "duplicate row");
    assert.equal(swFail.harnessExitCode, 1);
    assert.equal(swFail.nextCommands?.shrink.startsWith("pgsim shrink /tmp/sweep.trace"), true);
    assert.equal(swFail.shrunk?.outcome, "reproduced");
    if (swFail.shrunk?.outcome === "reproduced") {
      assert.equal(swFail.shrunk.finalSize, 2);
    }
    const recordedSweepArgs = JSON.parse(fs.readFileSync(argsFile, "utf8")) as string[];
    assert(recordedSweepArgs.includes("--include-tx-control"));
    assert.equal(recordedSweepArgs.filter((a) => a === "--auto-shrink").length, 1);
    assert.throws(
      () =>
        buildSweepArgs(["true"], {
          upstream: upstreamStr,
          includeTxControl: "yes" as unknown as boolean,
        }),
      (err: unknown) => err instanceof ParseError && err.field === "includeTxControl",
    );
    assert(recordedSweepArgs.includes("--fault-kind"));
    assert(recordedSweepArgs.includes("ambiguous_commit"));
    assert(recordedSweepArgs.includes("--site-kind"));
    assert(recordedSweepArgs.includes("commit_boundary"));
    assert(!recordedSweepArgs.includes("--json"));

    // PascalCase fault kind from legacy output is rejected strictly.
    const pascalFaultScript = makeScript(
      "pascal-fault.mjs",
      `process.stdout.write(JSON.stringify({
  schema_version: 1,
  command: "sweep",
  outcome: "failure_found",
  duration_ms: 5,
  data: {
    faults_tested: 1,
    fault: { worker: 1, site_index: 0, kind: "AmbiguousCommit" },
    observed_site_count: 1,
    faults_fired: [],
    deadlocks: [],
    coverage_features: 1
  }
}));`,
    );
    await assert.rejects(
      () => sweep(["true"], { binary: pascalFaultScript, upstream: upstreamStr }),
      (err: unknown) => err instanceof SidecarError && err.code === "PROTOCOL_ERROR",
    );

    // Invalid sql_fingerprint values rejected strictly.
    for (const badFp of ["0123456789ABCDEF", "0x0123456789abcdef", "abc", "0123456789abcdef0", "0123456789abcdeg", 123]) {
      const badFpScript = makeScript(
        "bad-fp.mjs",
        `process.stdout.write(JSON.stringify({
  schema_version: 1,
  command: "sweep",
  outcome: "failure_found",
  duration_ms: 5,
  data: {
    faults_tested: 1,
    fault: { worker: 1, site_index: 0, kind: "statement_timeout" },
    triggered_fault: {
      worker: 1,
      site_index: 0,
      kind: "statement_timeout",
      sql_fingerprint: ${JSON.stringify(badFp)}
    },
    observed_site_count: 1,
    faults_fired: [],
    deadlocks: [],
    coverage_features: 1
  }
}));`,
      );
      await assert.rejects(
        () => sweep(["true"], { binary: badFpScript, upstream: upstreamStr }),
        (err: unknown) => err instanceof SidecarError && err.code === "PROTOCOL_ERROR",
        `expected PROTOCOL_ERROR for sql_fingerprint=${String(badFp)}`,
      );
    }

    // Extra unexpected field in triggered_fault rejected.
    const extraFieldScript = makeScript(
      "extra-field.mjs",
      `process.stdout.write(JSON.stringify({
  schema_version: 1,
  command: "sweep",
  outcome: "failure_found",
  duration_ms: 5,
  data: {
    faults_tested: 1,
    triggered_fault: { worker: 1, site_index: 0, kind: "disconnect", extra: true },
    observed_site_count: 1,
    faults_fired: [],
    deadlocks: [],
    coverage_features: 1
  }
}));`,
    );
    await assert.rejects(
      () => sweep(["true"], { binary: extraFieldScript, upstream: upstreamStr }),
      (err: unknown) => err instanceof SidecarError && err.code === "PROTOCOL_ERROR",
    );

    const sweepNoTxScript = makeScript(
      "sweep-notx.mjs",
      `import fs from "node:fs";
fs.writeFileSync(${JSON.stringify(argsFile)}, JSON.stringify(process.argv.slice(2)));
process.stdout.write(JSON.stringify({
  schema_version: 1,
  command: "sweep",
  outcome: "all_passed",
  duration_ms: 5,
  data: {
    faults_tested: 2,
    observed_site_count: 2,
    faults_fired: [],
    deadlocks: [],
    coverage_features: 1
  }
}));`,
    );
    const swPass = await sweep(["node", "app.js"], {
      binary: sweepNoTxScript,
      upstream: upstreamStr,
    });
    assert.equal(swPass.ok, true);
    const recordedNoTxArgs = JSON.parse(fs.readFileSync(argsFile, "utf8")) as string[];
    assert(!recordedNoTxArgs.includes("--include-tx-control"));

    // fuzz: all_passed + failure_found with EvolutionInput
    const fuzzPassScript = makeScript(
      "fuzz-pass.mjs",
      `import fs from "node:fs";
fs.writeFileSync(${JSON.stringify(argsFile)}, JSON.stringify(process.argv.slice(2)));
process.stdout.write(JSON.stringify({
  schema_version: 1,
  command: "fuzz",
  outcome: "all_passed",
  duration_ms: 33,
  data: {
    runs_executed: 8,
    runs_attempted: 10,
    corpus_size: 4,
    coverage_features: 19,
    observed_site_count: 0,
    faults_fired: [],
    deadlocks: [],
    choices: []
  }
}));`,
    );
    const fzPass = await fuzz(["node", "app.js"], {
      binary: fuzzPassScript,
      upstream: upstreamEp,
      seed: 9,
      maxIterations: 10,
      initialSeeds: 2,
      maxFaults: 3,
      faultKinds: ["statement_timeout", "read_only_transaction"],
      faultPolicy: "permissive",
      maxPreemptions: 5,
      yieldBudget: 4,
      autoShrink: true,
      resetSql: "TRUNCATE t;",
      traceOut: "/tmp/fz.trace",
    });
    assert.equal(fzPass.ok, true);
    assert.equal(fzPass.exitCode, 0);
    assert.equal(fzPass.outcome, "all_passed");
    assert.equal(fzPass.runsExecuted, 8);
    assert.equal(fzPass.runsAttempted, 10);
    assert.equal(fzPass.corpusSize, 4);
    assert.equal(fzPass.coverageFeatures, 19);
    const recordedFuzzArgs = JSON.parse(fs.readFileSync(argsFile, "utf8")) as string[];
    assert.deepEqual(recordedFuzzArgs, [
      "fuzz",
      "--seed",
      "9",
      "--max-iterations",
      "10",
      "--initial-seeds",
      "2",
      "--max-faults",
      "3",
      "--fault-kind",
      "statement_timeout",
      "--fault-kind",
      "read_only_transaction",
      "--fault-policy",
      "permissive",
      "--max-preemptions",
      "5",
      "--yield-budget",
      "4",
      "--auto-shrink",
      "--upstream",
      upstreamStr,
      "--reset-sql",
      "TRUNCATE t;",
      "--trace-out",
      "/tmp/fz.trace",
      "--",
      "node",
      "app.js",
    ]);

    const expectedEvolutionInput: EvolutionInput = {
      seed: 9,
      max_preemptions: 2,
      yield_budget: 4,
      faults: [{ worker: parseWorkerId(1), site_index: 1, kind: "statement_timeout" }],
      choice_prefix: [0, 1],
      preemption_overrides: { "3": parseWorkerId(2) },
    };
    const fuzzFailScript = makeScript(
      "fuzz-fail.mjs",
      `process.stdout.write(JSON.stringify({
  schema_version: 1,
  command: "fuzz",
  outcome: "failure_found",
  duration_ms: 42,
  data: {
    runs_executed: 5,
    runs_attempted: 6,
    coverage_features: 11,
    run_index: 4,
    reason: "invariant broken",
    input: ${JSON.stringify(expectedEvolutionInput)},
    trace_out: "/tmp/fz-fail.trace",
    observed_site_count: 7,
    faults_fired: [{ worker: 1, site_index: 1, kind: "statement_timeout" }],
    deadlocks: [],
    choices: [{ index: 0, worker: 1, domain_len: 2, value: 0 }],
    harness_stdout_tail: "fz-out",
    harness_stderr_tail: "fz-err",
    harness_exit_code: 1,
    next_commands: {
      inspect: "pgsim inspect /tmp/fz-fail.trace",
      replay: "pgsim replay /tmp/fz-fail.trace --upstream postgres://postgres@127.0.0.1:5432/db",
      shrink: "pgsim shrink /tmp/fz-fail.trace --upstream postgres://postgres@127.0.0.1:5432/db -- <cmd>"
    }
  }
}));
process.exitCode = 1;`,
    );
    const fzFail = await fuzz(["node", "app.js"], {
      binary: fuzzFailScript,
      upstream: upstreamStr,
    });
    assert.equal(fzFail.ok, false);
    assert.equal(fzFail.exitCode, 1);
    assert.equal(fzFail.outcome, "failure_found");
    assert.equal(fzFail.coverageFeatures, 11);
    assert.equal(fzFail.runIndex, 4);
    assert.equal(fzFail.reason, "invariant broken");
    assert.deepEqual(fzFail.input, expectedEvolutionInput);
    assert(Object.isFrozen(fzFail.input));
    assert(Object.isFrozen(fzFail.input?.preemption_overrides));
    assert(Object.isFrozen(fzFail.raw));
    assert.deepEqual(fzFail.faultsFired, expectedEvolutionInput.faults);
    assert.equal(fzFail.harnessStdoutTail, "fz-out");
    assert.equal(fzFail.harnessStderrTail, "fz-err");
    assert.equal(fzFail.harnessExitCode, 1);
    assert.equal(fzFail.nextCommands?.inspect, "pgsim inspect /tmp/fz-fail.trace");

    // Bad preemption_overrides key rejected.
    const badFuzzKeyScript = makeScript(
      "bad-fuzz-key.mjs",
      `process.stdout.write(JSON.stringify({
  schema_version: 1,
  command: "fuzz",
  outcome: "failure_found",
  duration_ms: 5,
  data: {
    runs_executed: 1,
    runs_attempted: 1,
    coverage_features: 1,
    input: {
      seed: 1,
      max_preemptions: 1,
      yield_budget: 1,
      faults: [],
      choice_prefix: [],
      preemption_overrides: { "01": 2 }
    },
    observed_site_count: 0,
    faults_fired: [],
    deadlocks: [],
    choices: []
  }
}));`,
    );
    await assert.rejects(
      () => fuzz(["true"], { binary: badFuzzKeyScript, upstream: upstreamStr }),
      (err: unknown) => err instanceof SidecarError && err.code === "PROTOCOL_ERROR",
    );

    // shrink: reproduced + not_reproduced
    const expectedPreemption: PreemptionPoint = {
      step: parseStepIndex(3),
      next_worker: parseWorkerId(2),
    };
    const shrinkOkScript = makeScript(
      "shrink-ok.mjs",
      `import fs from "node:fs";
fs.writeFileSync(${JSON.stringify(argsFile)}, JSON.stringify(process.argv.slice(2)));
process.stdout.write(JSON.stringify({
  schema_version: 1,
  command: "shrink",
  outcome: "reproduced",
  duration_ms: 55,
  data: {
    initial_size: 8,
    final_size: 2,
    evaluations: 14,
    workers: [1, 2],
    faults: [{ worker: 1, site_index: 0, kind: "disconnect" }],
    preemptions: [{ step: 3, next_worker: 2 }],
    choices: [{ index: 0, worker: 1, domain_len: 2, value: 1 }],
    trace_out: "/tmp/min.trace",
    next_commands: {
      inspect: "pgsim inspect /tmp/min.trace",
      replay: "pgsim replay /tmp/min.trace --upstream postgres://postgres@127.0.0.1:5432/db",
      shrink: "pgsim shrink /tmp/min.trace --upstream postgres://postgres@127.0.0.1:5432/db -- <cmd>"
    }
  }
}));`,
    );
    const shOk = await shrink("/tmp/fail.trace", ["node", "app.js"], {
      binary: shrinkOkScript,
      upstream: upstreamEp,
      yieldBudget: 4,
      faultPolicy: "permissive",
      resetSql: "TRUNCATE t;",
      traceOut: "/tmp/min.trace",
    });
    assert.equal(shOk.ok, true);
    assert.equal(shOk.exitCode, 0);
    assert.equal(shOk.outcome, "reproduced");
    assert.equal(shOk.initialSize, 8);
    assert.equal(shOk.finalSize, 2);
    assert.equal(shOk.evaluations, 14);
    assert.deepEqual(shOk.workers, [1, 2]);
    assert.deepEqual(shOk.faults, [{ worker: 1, site_index: 0, kind: "disconnect" }]);
    assert.deepEqual(shOk.preemptions, [expectedPreemption]);
    assert.deepEqual(shOk.choices, [{ index: 0, worker: 1, domain_len: 2, value: 1 }]);
    assert.equal(shOk.traceOut, "/tmp/min.trace");
    assert.equal(shOk.nextCommands?.inspect, "pgsim inspect /tmp/min.trace");
    const recordedShrinkArgs = JSON.parse(fs.readFileSync(argsFile, "utf8")) as string[];
    assert.deepEqual(recordedShrinkArgs, [
      "shrink",
      "/tmp/fail.trace",
      "--yield-budget",
      "4",
      "--fault-policy",
      "permissive",
      "--upstream",
      upstreamStr,
      "--reset-sql",
      "TRUNCATE t;",
      "--trace-out",
      "/tmp/min.trace",
      "--",
      "node",
      "app.js",
    ]);

    const shrinkNotReproScript = makeScript(
      "shrink-not-repro.mjs",
      `process.stdout.write(JSON.stringify({
  schema_version: 1,
  command: "shrink",
  outcome: "not_reproduced",
  duration_ms: 10,
  data: {
    initial_size: 5,
    evaluations: 1
  }
}));
process.exitCode = 1;`,
    );
    const shNo = await shrink("/tmp/fail.trace", ["node", "app.js"], {
      binary: shrinkNotReproScript,
      upstream: upstreamStr,
    });
    assert.equal(shNo.ok, false);
    assert.equal(shNo.exitCode, 1);
    assert.equal(shNo.outcome, "not_reproduced");
    assert.equal(shNo.initialSize, 5);
    assert.equal(shNo.finalSize, undefined);
    assert.equal(shNo.evaluations, 1);

    const badJsonScript = makeScript("bad-json.mjs", `process.stdout.write("not-json");`);
    await assert.rejects(
      () => explore(["true"], { binary: badJsonScript, upstream: upstreamStr }),
      (err: unknown) => err instanceof SidecarError && err.code === "PROTOCOL_ERROR",
    );

    const errEnvScript = makeScript(
      "err-env.mjs",
      `process.stdout.write(JSON.stringify({
  schema_version: 1,
  command: "sweep",
  outcome: "error",
  error: { code: "invalid_arg", message: "bad flag" }
}));
process.exitCode = 2;`,
    );
    await assert.rejects(
      () => sweep(["true"], { binary: errEnvScript, upstream: upstreamStr }),
      (err: unknown) =>
        err instanceof SidecarError && err.code === "PROCESS_EXITED" && err.errorCode === "invalid_arg",
    );

    await assert.rejects(
      () => explore(["true"], { binary: path.join(tmpDir, "does-not-exist"), upstream: upstreamStr }),
      (err: unknown) => err instanceof SidecarError && err.code === "STARTUP_FAILED",
    );

    const hangScript = makeScript("hang.mjs", `setTimeout(() => {}, 30000);`);
    await assert.rejects(
      () => sweep(["true"], { binary: hangScript, upstream: upstreamStr, timeoutMs: 80 }),
      (err: unknown) => err instanceof SidecarError && err.code === "PROCESS_EXITED",
    );

    // Stage 3 regressions: empty traceOut, whitespace fingerprint, shrink outcome mismatch, explore/sweep/fuzz outcome!=status.
    await assert.rejects(
      () => explore(["true"], { binary: badJsonScript, upstream: upstreamStr, traceOut: "" }),
      ParseError,
    );
    await assert.rejects(
      () => sweep(["true"], { binary: badJsonScript, upstream: upstreamStr, traceOut: "   " }),
      ParseError,
    );
    await assert.rejects(
      () => sweep(["true"], { binary: badJsonScript, upstream: upstreamStr, fingerprints: ["   "] }),
      ParseError,
    );
    const sweepCliOkScript = makeScript(
      "sweep-cli-ok.mjs",
      `process.stdout.write(JSON.stringify({
  schema_version: 1, command: "sweep", outcome: "all_passed", duration_ms: 1,
  data: {
    faults_tested: 0, observed_site_count: 0,
    faults_fired: [], deadlocks: [], coverage_features: 0
  }
}));`,
    );
    const cliSweepRes = await sweep(["true"], {
      binary: sweepCliOkScript,
      upstream: upstreamStr,
      workers: ["w1", "2", 3],
      fingerprints: ["0123456789ABCDEF", "0xdeadbeef", "00000000000000001"],
    });
    assert.equal(cliSweepRes.ok, true);
    await assert.rejects(
      () =>
        sweep(["true"], {
          binary: badJsonScript,
          upstream: upstreamStr,
          fingerprints: ["not-hex"],
        }),
      ParseError,
    );
    await assert.rejects(
      () =>
        sweep(["true"], {
          binary: badJsonScript,
          upstream: upstreamStr,
          fingerprints: ["10000000000000000"],
        }),
      ParseError,
    );
    for (const badWorker of ["01", "w01", " 1", "1 ", "abc", "-1", "4294967296"]) {
      await assert.rejects(
        () =>
          sweep(["true"], {
            binary: badJsonScript,
            upstream: upstreamStr,
            workers: [badWorker],
          }),
        ParseError,
        `expected ParseError for workers=[${badWorker}]`,
      );
    }
    const oobChoiceScript = makeScript(
      "oob-choice.mjs",
      `process.stdout.write(JSON.stringify({
  schema_version: 1, command: "explore", outcome: "failure_found",
  duration_ms: 1,
  data: {
    runs_executed: 1, run_index: 0, reason: "boom",
    choices: [{ index: 0, worker: 1, domain_len: 2, value: 2 }],
    observed_site_count: 0, deadlocks: [], coverage_features: 0
  }
}));`,
    );
    await assert.rejects(
      () => explore(["true"], { binary: oobChoiceScript, upstream: upstreamStr }),
      (err: unknown) => err instanceof SidecarError && err.code === "PROTOCOL_ERROR",
    );
    const shrinkBadOutcomeScript = makeScript(
      "shrink-bad-outcome.mjs",
      `process.stdout.write(JSON.stringify({
  schema_version: 1, command: "shrink", outcome: "banana", duration_ms: 1,
  data: { initial_size: 1, evaluations: 1 }
}));`,
    );
    await assert.rejects(
      () => shrink("/tmp/fail.trace", ["true"], { binary: shrinkBadOutcomeScript, upstream: upstreamStr }),
      (err: unknown) => err instanceof SidecarError && err.code === "PROTOCOL_ERROR",
    );
    const shrinkMissingFinalScript = makeScript(
      "shrink-missing-final.mjs",
      `process.stdout.write(JSON.stringify({
  schema_version: 1, command: "shrink", outcome: "reproduced", duration_ms: 1,
  data: { initial_size: 1, evaluations: 1, workers: [], faults: [], preemptions: [], choices: [] }
}));`,
    );
    await assert.rejects(
      () => shrink("/tmp/fail.trace", ["true"], { binary: shrinkMissingFinalScript, upstream: upstreamStr }),
      (err: unknown) => err instanceof SidecarError && err.code === "PROTOCOL_ERROR",
    );
    for (const [cmdName, dataFields] of [
      ["explore", `runs_executed: 0, choices: [], observed_site_count: 0, deadlocks: [], coverage_features: 0`],
      ["sweep", `faults_tested: 0, observed_site_count: 0, faults_fired: [], deadlocks: [], coverage_features: 0`],
      ["fuzz", `runs_executed: 0, runs_attempted: 0, coverage_features: 0, observed_site_count: 0, faults_fired: [], deadlocks: [], choices: []`],
    ] as const) {
      const missingDataScript = makeScript(
        `${cmdName}-missing-data.mjs`,
        `process.stdout.write(JSON.stringify({
  schema_version: 1, command: "${cmdName}", outcome: "all_passed", duration_ms: 1, ${dataFields}
}));`,
      );
      const runFn = cmdName === "explore" ? explore : cmdName === "sweep" ? sweep : fuzz;
      await assert.rejects(
        () => runFn(["true"], { binary: missingDataScript, upstream: upstreamStr }),
        (err: unknown) => err instanceof SidecarError && err.code === "PROTOCOL_ERROR",
      );
    }

    // Validate all spec/vectors/cli-envelopes.json server events and runner envelopes.
    const cliVecDoc = JSON.parse(
      fs.readFileSync(path.join(VECTORS_DIR, "cli-envelopes.json"), "utf8"),
    ) as {
      envelopes: Array<{ name: string; payload: Record<string, unknown> }>;
      server_events: Array<{ name: string; payload: Record<string, unknown> }>;
    };
    for (const ev of cliVecDoc.server_events) {
      assert.notEqual(parseSidecarEvent(JSON.stringify(ev.payload)), null, ev.name);
    }
    const envByName = new Map(cliVecDoc.envelopes.map((e) => [e.name, e.payload]));
    const runVector = async <T>(
      name: string,
      exitCode: number,
      fn: (bin: string) => Promise<T>,
    ): Promise<T> => {
      const script = makeScript(
        `vec-${name}.mjs`,
        `process.stdout.write(${JSON.stringify(JSON.stringify(envByName.get(name)))});\nprocess.exitCode = ${exitCode};`,
      );
      return fn(script);
    };
    assert.equal((await runVector("sweep_all_passed", 0, (b) => sweep(["true"], { binary: b, upstream: upstreamStr }))).ok, true);
    assert.equal((await runVector("sweep_baseline_failed", 1, (b) => sweep(["true"], { binary: b, upstream: upstreamStr }))).outcome, "baseline_failed");
    const vecSwFail = await runVector("sweep_failure_found_with_shrunk", 1, (b) => sweep(["true"], { binary: b, upstream: upstreamStr }));
    assert.equal(vecSwFail.shrunk?.outcome, "reproduced");
    assert.equal((await runVector("shrink_reproduced", 0, (b) => shrink("/tmp/a.trace", ["true"], { binary: b, upstream: upstreamStr }))).choices[0]?.domain_len, 4);
    assert.equal((await runVector("shrink_not_reproduced", 1, (b) => shrink("/tmp/a.trace", ["true"], { binary: b, upstream: upstreamStr }))).finalSize, undefined);
    assert.equal((await runVector("explore_all_passed", 0, (b) => explore(["true"], { binary: b, upstream: upstreamStr }))).ok, true);
    const vecExpFail = await runVector("explore_failure_found", 1, (b) => explore(["true"], { binary: b, upstream: upstreamStr }));
    assert.equal(vecExpFail.choices[0]?.domain_len, 2);
    assert.equal(vecExpFail.shrunk?.outcome, "not_reproduced");
    assert.equal((await runVector("fuzz_all_passed", 0, (b) => fuzz(["true"], { binary: b, upstream: upstreamStr }))).coverageFeatures, 42);
    assert.equal((await runVector("fuzz_failure_found", 1, (b) => fuzz(["true"], { binary: b, upstream: upstreamStr }))).coverageFeatures, 19);
    const vecReplayPassed = await runVector("replay_passed", 0, (b) =>
      replay("/tmp/a.trace", ["true"], { binary: b, upstream: upstreamStr }),
    );
    assert.equal(vecReplayPassed.ok, true);
    assert.equal(vecReplayPassed.outcome, "passed");
    if (vecReplayPassed.ok) {
      assert.equal(vecReplayPassed.observedSiteCount, 3);
      assert.equal(vecReplayPassed.choices[0]?.domain_len, 2);
      assert.equal(vecReplayPassed.coverageFeatures, 5);
    }
    const vecReplayFailed = await runVector("replay_failed", 1, (b) =>
      replay("/tmp/a.trace", ["true"], { binary: b, upstream: upstreamStr }),
    );
    assert.equal(vecReplayFailed.ok, false);
    assert.equal(vecReplayFailed.outcome, "failed");
    if (!vecReplayFailed.ok) {
      assert.equal(vecReplayFailed.reason, "exit status exit status: 1: invariant violated");
      assert.equal(vecReplayFailed.observedSiteCount, 4);
      assert.equal(vecReplayFailed.faultsFired[0]?.site_index, 3);
      assert.equal(vecReplayFailed.coverageFeatures, 7);
      assert.equal(vecReplayFailed.harnessStdoutTail, "out\n");
      assert.equal(vecReplayFailed.harnessStderrTail, "invariant violated\n");
      assert.equal(vecReplayFailed.harnessExitCode, 1);
      assert.equal(vecReplayFailed.traceOut, "replayed.trace");
      assert.equal(vecReplayFailed.nextCommands?.inspect, "pgsim inspect replayed.trace");
    }

    assert.throws(() =>
      parseReplayResult({
        exitCode: 0,
        stdout: JSON.stringify(envByName.get("replay_failed")),
        stderr: "",
      }),
    );
    assert.throws(() =>
      parseReplayResult({
        exitCode: 1,
        stdout: JSON.stringify(envByName.get("replay_passed")),
        stderr: "",
      }),
    );
    assert.throws(() =>
      parseReplayResult({
        exitCode: 1,
        stdout: JSON.stringify({
          schema_version: 1,
          command: "replay",
          outcome: "failed",
          duration_ms: 5,
          data: {
            observed_site_count: 0,
            faults_fired: [],
            deadlocks: [],
            choices: [],
            coverage_features: 0,
          },
        }),
        stderr: "",
      }),
    );

    assert.throws(
      () =>
        parseEnvelope(
          {
            exitCode: 2,
            stdout: JSON.stringify(envByName.get("error_invalid_trace")),
            stderr: "",
          },
          "inspect",
        ),
      (err: unknown) =>
        err instanceof SidecarError &&
        err.code === "PROCESS_EXITED" &&
        err.errorCode === "invalid_trace" &&
        err.message.includes("expected value at line 1 column 1"),
    );
    assert.throws(
      () =>
        parseEnvelope(
          {
            exitCode: 2,
            stdout: JSON.stringify(envByName.get("error_invalid_trace")),
            stderr: "",
          },
          "sweep",
        ),
      (err: unknown) => err instanceof SidecarError && err.code === "PROTOCOL_ERROR",
    );
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});

test("ProxySidecar handles error events immediately, concurrent close(), and builds mode args", async () => {
  const upstream = parsePostgresEndpoint("postgres://postgres@127.0.0.1:5432/db");
  const proxyArgs = buildSidecarArgs({
    kind: "proxy",
    upstream,
    listen: parseListenAddress("127.0.0.1:0"),
    seed: 7,
    faultPolicy: "strict",
    setupSql: "CREATE TABLE t(id int);",
    resetSql: "TRUNCATE t;",
  });
  assert.equal(proxyArgs[0], "proxy");
  assert(proxyArgs.includes("--seed"));
  assert(proxyArgs.includes("--fault-policy"));
  assert(proxyArgs.includes("strict"));
  assert(proxyArgs.indexOf("--setup-sql") !== -1);
  assert(proxyArgs.indexOf("--setup-sql") < proxyArgs.indexOf("--reset-sql"));

  const replayArgs = buildSidecarArgs({
    kind: "replay",
    tracePath: "/tmp/sample.trace",
    upstream,
    divergence: "fallback",
    setupSql: "CREATE TABLE t(id int);",
    resetSql: "TRUNCATE t;",
  });
  assert.equal(replayArgs[0], "replay");
  assert.equal(replayArgs[1], "/tmp/sample.trace");
  assert(replayArgs.includes("--divergence"));
  assert(replayArgs.includes("fallback"));
  assert(replayArgs.indexOf("--setup-sql") !== -1);
  assert(replayArgs.indexOf("--setup-sql") < replayArgs.indexOf("--reset-sql"));

  const oneShotReplayArgs = buildReplayArgs("/tmp/min.trace", ["node", "app.js"], {
    upstream,
    divergence: "fallback",
    faultPolicy: "permissive",
    setupSql: "CREATE TABLE t(id int);",
    resetSql: "TRUNCATE t;",
    traceOut: "/tmp/out.trace",
    extraArgs: ["--compact"],
  });
  assert.deepEqual(oneShotReplayArgs, [
    "replay",
    "/tmp/min.trace",
    "--divergence",
    "fallback",
    "--fault-policy",
    "permissive",
    "--upstream",
    "postgres://postgres@127.0.0.1:5432/db",
    "--setup-sql",
    "CREATE TABLE t(id int);",
    "--reset-sql",
    "TRUNCATE t;",
    "--trace-out",
    "/tmp/out.trace",
    "--compact",
    "--",
    "node",
    "app.js",
  ]);
  for (const runnerArgs of [
    buildExploreArgs(["true"], { upstream, setupSql: "CREATE TABLE t(id int);", resetSql: "TRUNCATE t;" }),
    buildSweepArgs(["true"], { upstream, setupSql: "CREATE TABLE t(id int);", resetSql: "TRUNCATE t;" }),
    buildFuzzArgs(["true"], { upstream, setupSql: "CREATE TABLE t(id int);", resetSql: "TRUNCATE t;" }),
    buildShrinkArgs("/tmp/in.trace", ["true"], { upstream, setupSql: "CREATE TABLE t(id int);", resetSql: "TRUNCATE t;" }),
  ]) {
    assert(runnerArgs.includes("--setup-sql"));
    assert(runnerArgs.indexOf("--setup-sql") < runnerArgs.indexOf("--reset-sql"));
  }
  assert.throws(
    () => buildReplayArgs("", ["true"], { upstream }),
    ParseError,
  );
  assert.throws(
    () => buildReplayArgs("/tmp/a.trace", ["true"], { upstream, divergence: "bogus" as never }),
    ParseError,
  );
  assert.throws(
    () => buildReplayArgs("/tmp/a.trace", ["true"], { upstream, extraArgs: ["--"] }),
    ParseError,
  );

  assert.throws(() => parseHostPort("127.0.0.1:05432"), ParseError);
  assert.throws(
    () =>
      buildSidecarArgs({
        kind: "proxy",
        upstream,
        traceOut: "   ",
      }),
    ParseError,
  );
  assert.throws(
    () =>
      buildSidecarArgs({
        kind: "proxy",
        upstream,
        extraArgs: ["--"],
      }),
    ParseError,
  );
  assert.throws(
    () =>
      buildSidecarArgs({
        kind: "proxy",
        upstream,
        faults: ["not-a-fault"],
      }),
    ParseError,
  );
  assert.throws(
    () =>
      buildSidecarArgs({
        kind: "proxy",
        upstream,
        faults: [""],
      }),
    ParseError,
  );
  await assert.rejects(() => ProxySidecar.start("http://bad-url"), ParseError);
  await assert.rejects(
    () =>
      ProxySidecar.start({
        scheme: "http",
        userinfo: null,
        hostPort: { host: "127.0.0.1", port: 5432 },
        path: "/db",
        queryParams: [],
        fragment: null,
      } as never),
    ParseError,
  );
  await assert.rejects(
    () => ProxySidecar.replay("/tmp/a.trace", { upstream: "http://bad-url" }),
    ParseError,
  );
  await assert.rejects(
    () => ProxySidecar.start("postgres://postgres@127.0.0.1:5432/db", { binary: "  " }),
    ParseError,
  );
  await assert.rejects(
    () => ProxySidecar.start("postgres://postgres@127.0.0.1:5432/db", { listen: "bad" }),
    ParseError,
  );
  await assert.rejects(
    () => ProxySidecar.start("postgres://postgres@127.0.0.1:5432/db", { seed: -1 }),
    ParseError,
  );
  await assert.rejects(
    () => ProxySidecar.start("postgres://postgres@127.0.0.1:5432/db", { yieldBudget: 0 }),
    ParseError,
  );
  await assert.rejects(
    () =>
      ProxySidecar.start("postgres://postgres@127.0.0.1:5432/db", {
        faultPolicy: "bogus" as never,
      }),
    ParseError,
  );
  await assert.rejects(
    () =>
      ProxySidecar.replay("/tmp/a.trace", {
        upstream: "postgres://postgres@127.0.0.1:5432/db",
        divergence: "bogus" as never,
      }),
    ParseError,
  );
  await assert.rejects(
    () => ProxySidecar.replay("", { upstream: "postgres://postgres@127.0.0.1:5432/db" }),
    ParseError,
  );
  await assert.rejects(
    () => ProxySidecar.replay("   ", { upstream: "postgres://postgres@127.0.0.1:5432/db" }),
    ParseError,
  );

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "pgsim-ts-sidecar-"));
  const mock = await startMockRpcServer((req) => {
    if (req.op === "shutdown") {
      return null;
    }
    return { status: "ok" };
  });

  try {
    // 1. event: "error" before ready fails immediately without hanging.
    const startupErrScript = path.join(tmpDir, "startup-error.sh");
    fs.writeFileSync(
      startupErrScript,
      `#!/bin/sh\n` +
        `printf '{"schema_version":1,"event":"error","error":{"code":"runtime_error","message":"pg unreachable"}}\\n'\n` +
        `exec sleep 30\n`,
      { mode: 0o755 },
    );
    const t0 = Date.now();
    await assert.rejects(
      () =>
        ProxySidecar.start("postgres://postgres@127.0.0.1:5432/db", {
          binary: startupErrScript,
          startupTimeoutMs: 5_000,
          shutdownTimeoutMs: 1_000,
        }),
      (err: unknown) => {
        assert(err instanceof SidecarError);
        assert.equal(err.code, "STARTUP_FAILED");
        assert.equal(err.errorCode, "runtime_error");
        assert.match(err.message, /pg unreachable/);
        return true;
      },
    );
    assert(Date.now() - t0 < 2_000);

    // 2. event: "error" after ready aborts an in-flight RPC immediately and rejects close().
    const hangingMock = await startMockRpcServer(() => null);
    try {
      const runtimeErrScript = path.join(tmpDir, "runtime-error.sh");
      fs.writeFileSync(
        runtimeErrScript,
        `#!/bin/sh\n` +
          `printf '{"schema_version":1,"event":"ready","protocol_version":1,"pgsim_version":"0.1.0-dev","proxy_listen":"127.0.0.1:1","rpc_listen":"${hangingMock.addr}"}\\n'\n` +
          `sleep 0.05\n` +
          `printf '{"schema_version":1,"event":"error","error":{"code":"io_error","message":"proxy boom"}}\\n'\n` +
          `exec sleep 30\n`,
        { mode: 0o755 },
      );
      const rtSidecar = await ProxySidecar.start("postgres://postgres@127.0.0.1:5432/db", {
        binary: runtimeErrScript,
        startupTimeoutMs: 2_000,
        shutdownTimeoutMs: 1_000,
      });
      try {
        const rtStart = Date.now();
        await assert.rejects(
          () => rtSidecar.worker(1),
          (err: unknown) => err instanceof ControlRpcError && err.code === "CLIENT_CLOSED",
        );
        assert(Date.now() - rtStart < 1_000);
      } finally {
        await assert.rejects(
          () => rtSidecar.close(),
          (err: unknown) => {
            assert(err instanceof SidecarError);
            assert.equal(err.errorCode, "io_error");
            assert.match(err.message, /proxy boom/);
            return true;
          },
        );
      }
    } finally {
      await hangingMock.close();
    }

    // 3. Concurrent close() awaits the single in-flight close and returns identical CompletedEvent.
    const slowCloseScript = path.join(tmpDir, "slow-close.sh");
    fs.writeFileSync(
      slowCloseScript,
      `#!/bin/sh\n` +
        `printf '{"schema_version":1,"event":"ready","protocol_version":1,"pgsim_version":"0.1.0-dev","proxy_listen":"127.0.0.1:1","rpc_listen":"${mock.addr}"}\\n'\n` +
        `printf '{"schema_version":1,"event":"completed","trace":{"format_version":1},"observed_sites":[{"worker":1}],"faults_fired":[],"deadlocks":[[1,2]],"choices":[],"coverage_features":5,"duration_ms":9}\\n'\n` +
        `exec sleep 30\n`,
      { mode: 0o755 },
    );
    const sidecar = await ProxySidecar.start(upstream, {
      binary: slowCloseScript,
      startupTimeoutMs: 2_000,
      shutdownTimeoutMs: 200,
    });
    const sidecarWorker = await sidecar.worker(1);
    assert.equal(
      sidecarWorker.url,
      "postgres://postgres@127.0.0.1:1/db?application_name=pgsim:1",
    );
    const [c1, c2] = await Promise.all([sidecar.close(), sidecar.close()]);
    assert(c1 !== null && c2 !== null);
    assert.equal(c1, c2);
    assert.equal(c1.coverageFeatures, 5);
    assert.equal(c1.durationMs, 9);
    assert.deepEqual(c1.deadlocks, [[1, 2]]);
    assert.throws(
      () => sidecar.connectionUrl("postgres://postgres@127.0.0.1:5432/db", "pgsim:1"),
      (err: unknown) => err instanceof SidecarError && err.code === "INVALID_STATE",
    );
    await assert.rejects(
      () => sidecar.worker(1),
      (err: unknown) => err instanceof SidecarError && err.code === "INVALID_STATE",
    );

    // 3b. ProxySidecar.replay accepts PostgresEndpoint upstream directly.
    const replaySidecar = await ProxySidecar.replay("/tmp/sample.trace", {
      upstream,
      binary: slowCloseScript,
      startupTimeoutMs: 2_000,
      shutdownTimeoutMs: 200,
    });
    const replayCompleted = await replaySidecar.close();
    assert(replayCompleted !== null);
    assert.equal(replayCompleted.coverageFeatures, 5);

    // 4. protocol_version mismatch fails fast with SidecarError.PROTOCOL_MISMATCH.
    const badProto = path.join(tmpDir, "badproto.sh");
    fs.writeFileSync(
      badProto,
      `#!/bin/sh\nprintf '{"schema_version":1,"event":"ready","protocol_version":42,"pgsim_version":"9.9.9","proxy_listen":"127.0.0.1:1","rpc_listen":"127.0.0.1:2"}\\n'\nexec sleep 5\n`,
      { mode: 0o755 },
    );
    await assert.rejects(
      () => ProxySidecar.start("postgres://postgres@127.0.0.1:5432/db", { binary: badProto }),
      (err: unknown) => {
        assert(err instanceof SidecarError);
        assert.equal(err.code, "PROTOCOL_MISMATCH");
        assert.equal(err.serverVersion, 42);
        assert.equal(err.expectedVersion, PROTOCOL_VERSION);
        return true;
      },
    );

    // 5. Oversized stdout line fails immediately.
    const bigScript = path.join(tmpDir, "oversized.sh");
    fs.writeFileSync(
      bigScript,
      `#!/bin/sh\nhead -c 16777217 /dev/zero | tr '\\0' 'a'\nprintf '\\n'\nexec sleep 10\n`,
      { mode: 0o755 },
    );
    await assert.rejects(
      () =>
        ProxySidecar.start("postgres://postgres@127.0.0.1:5432/db", {
          binary: bigScript,
          startupTimeoutMs: 2_000,
          shutdownTimeoutMs: 1_000,
        }),
      (err: unknown) => err instanceof SidecarError && err.code === "PROTOCOL_ERROR",
    );

    // 6. Cleanup completes even when a grandchild inherits stdout/stderr.
    const grandchildScript = path.join(tmpDir, "grandchild.sh");
    fs.writeFileSync(
      grandchildScript,
      `#!/bin/sh\n(sleep 30) &\necho "$!" > "${path.join(tmpDir, "gc.pid")}"\nexit 1\n`,
      { mode: 0o755 },
    );
    const gcStart = Date.now();
    try {
      await assert.rejects(() =>
        ProxySidecar.start("postgres://postgres@127.0.0.1:5432/db", {
          binary: grandchildScript,
          startupTimeoutMs: 5_000,
          shutdownTimeoutMs: 1_000,
        }),
      );
      assert(Date.now() - gcStart < 4_500);
    } finally {
      const pidFile = path.join(tmpDir, "gc.pid");
      if (fs.existsSync(pidFile)) {
        const pid = Number.parseInt(fs.readFileSync(pidFile, "utf8").trim(), 10);
        if (Number.isInteger(pid) && pid > 0) {
          try {
            process.kill(pid, "SIGKILL");
          } catch {
            // Already exited.
          }
        }
      }
    }
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
    await mock.close();
  }
});

test("live ProxySidecar with real PostgreSQL and optional pg driver", async (t) => {
  const binary = process.env.PGSIM_BIN;
  const dbUrl = process.env.PGSIM_TEST_DATABASE_URL;
  if (!binary || !dbUrl) {
    t.skip("PGSIM_BIN and PGSIM_TEST_DATABASE_URL are required for live test");
    return;
  }

  const sidecar = await ProxySidecar.start(dbUrl, { binary, seed: 77, resetSql: "SELECT 1;" });
  try {
    const hello = await sidecar.rpc.hello();
    assert.equal(hello.protocolVersion, PROTOCOL_VERSION);
    assert(hello.capabilities.includes("checkpoint"));
    const worker = await sidecar.worker(1);
    await worker.checkpoint("after_register");
    assert.equal(worker.applicationName, "pgsim:1");
    const picked = await worker.anyRange(10, 15);
    assert(picked >= 10 && picked < 15);
    const chosen = await worker.anyChoice(["a", "b", "c"]);
    assert(["a", "b", "c"].includes(chosen));
    const status = await sidecar.rpc.status();
    assert(status.workers.has(parseWorkerId(1)));

    let pgModule: {
      default?: {
        Client: new (cfg: { connectionString: string }) => {
          connect(): Promise<void>;
          query(sql: string, params: unknown[]): Promise<{ rows: Array<Record<string, unknown>> }>;
          end(): Promise<void>;
        };
      };
    } | null = null;
    try {
      pgModule = await import("pg" as string);
    } catch {
      pgModule = null;
    }

    if (pgModule?.default?.Client) {
      const client = new pgModule.default.Client({
        connectionString: worker.connectionUrl(dbUrl),
      });
      await client.connect();
      try {
        const res = await client.query(
          "SELECT $1::int AS picked, current_setting('application_name') AS app",
          [picked],
        );
        assert.equal(res.rows[0].picked, picked);
        assert.equal(res.rows[0].app, "pgsim:1");
      } finally {
        await client.end();
      }
    }

    await worker.done();
  } finally {
    const completed = await sidecar.close();
    assert(completed !== null, "expected completed event from pgsim proxy");
  }
});

test("platformPackageName maps supported targets and rejects unsupported ones", () => {
  assert.equal(platformPackageName("linux", "x64"), "@pgsim/cli-linux-x64");
  assert.equal(platformPackageName("linux", "arm64"), "@pgsim/cli-linux-arm64");
  assert.equal(platformPackageName("darwin", "x64"), "@pgsim/cli-darwin-x64");
  assert.equal(platformPackageName("darwin", "arm64"), "@pgsim/cli-darwin-arm64");
  assert.equal(platformPackageName("win32", "x64"), "@pgsim/cli-win32-x64");
  assert.equal(platformPackageName("win32", "arm64"), "@pgsim/cli-win32-arm64");
  assert.equal(platformPackageName("freebsd", "x64"), null);
  assert.equal(platformPackageName("linux", "ia32"), null);
});

test("resolveBinary precedence and empty validation", () => {
  const saved = process.env.PGSIM_BIN;
  try {
    process.env.PGSIM_BIN = "/env/pgsim";
    assert.equal(resolveBinary("/explicit/pgsim"), "/explicit/pgsim");
    assert.equal(resolveBinary(), "/env/pgsim");
    assert.throws(() => resolveBinary(""), (err: unknown) => err instanceof ParseError);
    assert.throws(() => resolveBinary("   "), (err: unknown) => err instanceof ParseError);

    process.env.PGSIM_BIN = "";
    assert.throws(() => resolveBinary(), (err: unknown) => err instanceof ParseError);
    assert.equal(resolveBinary("/explicit/pgsim"), "/explicit/pgsim");

    process.env.PGSIM_BIN = "   ";
    assert.throws(() => resolveBinary(), (err: unknown) => err instanceof ParseError);

    delete process.env.PGSIM_BIN;
    assert.equal(resolveBinary(), "pgsim");
  } finally {
    if (saved === undefined) {
      delete process.env.PGSIM_BIN;
    } else {
      process.env.PGSIM_BIN = saved;
    }
  }
});

test("redactUrlCredentials and parsePostgresEndpoint hide secrets in errors", () => {
  const cases: Array<[string, string]> = [
    ["postgres://alice:topsecret@127.0.0.1:99999/db", "topsecret"],
    ["postgres://alice:pw1@127.0.0.1:bad/db?sslmode=disable&password=qpass&sslpassword=spass", "pw1"],
    ["postgres://alice:pw1@127.0.0.1:bad/db?sslmode=disable&password=qpass&sslpassword=spass", "qpass"],
    ["postgres://alice:pw1@127.0.0.1:bad/db?sslmode=disable&password=qpass&sslpassword=spass", "spass"],
    ["postgres://alice:pa/ss?w=1@127.0.0.1:99999/db", "pa/ss?w=1"],
    ["postgres://alice:pa/ss@127.0.0.1:bad/db?Password=CapSecret", "pa/ss"],
    ["postgres://alice:pa/ss@127.0.0.1:bad/db?Password=CapSecret", "CapSecret"],
    ["postgres:/alice:noscheme_pw@127.0.0.1:5432/db", "noscheme_pw"],
    ["alice:bare_pw@127.0.0.1:5432/db", "bare_pw"],
    ["host=127.0.0.1 user=alice password=kv_secret sslpassword='ssl secret'", "kv_secret"],
    ["host=127.0.0.1 user=alice password=kv_secret sslpassword='ssl secret'", "ssl secret"],
  ];

  for (const [raw, secret] of cases) {
    assert(!redactUrlCredentials(raw).includes(secret), `redacted leaked ${secret}`);
    assert.throws(
      () => parsePostgresEndpoint(raw),
      (err: unknown) => err instanceof ParseError && !err.message.includes(secret),
    );
  }

  assert.equal(
    redactUrlCredentials("postgres://127.0.0.1:5432/db?sslmode=disable"),
    "postgres://127.0.0.1:5432/db?sslmode=disable",
  );
});

test("ProxySidecar discards oversized post-ready stdout lines and aborts RPC", async () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "pgsim-ts-oversized-"));
  const mock = await startMockRpcServer((req) => {
    if (req.op === "shutdown") {
      return { status: "ok" };
    }
    return { status: "ok" };
  });

  try {
    const script = path.join(tmpDir, "oversized_post_ready.mjs");
    fs.writeFileSync(
      script,
      `#!/usr/bin/env node
const ready = {
  schema_version: 1,
  event: "ready",
  protocol_version: 1,
  pgsim_version: "0.1.0-dev",
  proxy_listen: "127.0.0.1:54321",
  rpc_listen: ${JSON.stringify(mock.addr)},
};
process.stdout.write(JSON.stringify(ready) + "\\n");
setTimeout(() => {
  const fakeCompleted = JSON.stringify({
    schema_version: 1,
    event: "completed",
    trace: {},
    observed_sites: [],
    faults_fired: [],
    deadlocks: [],
    choices: [],
    coverage_features: 999,
    duration_ms: 1,
  });
  // Emit an oversized line split across two chunks with a fake completed event inside the tail.
  process.stdout.write("x".repeat(16 * 1024 * 1024 + 32));
  setTimeout(() => {
    process.stdout.write(fakeCompleted + "\\n");
    process.stdout.write(JSON.stringify({
      schema_version: 1,
      event: "completed",
      trace: {},
      observed_sites: [],
      faults_fired: [],
      deadlocks: [],
      choices: [],
      coverage_features: 7,
      duration_ms: 2,
    }) + "\\n");
  }, 50);
}, 50);
setTimeout(() => process.exit(0), 500);
`,
      { mode: 0o755 },
    );

    const sidecar = await ProxySidecar.start("postgres://postgres@127.0.0.1:5432/db", {
      binary: script,
      startupTimeoutMs: 5_000,
      shutdownTimeoutMs: 2_000,
    });

    // Wait for the oversized line to arrive, discard until '\n', and abort RPC.
    await new Promise((resolve) => setTimeout(resolve, 250));
    await assert.rejects(() => sidecar.rpc.status());
    const completed = await sidecar.close();
    assert(completed !== null);
    assert.equal(completed.coverageFeatures, 7);
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
    await mock.close();
  }
});

test("runCli default timeout, process-group reaping, and stderr cap", async () => {
  assert.equal(DEFAULT_CLI_TIMEOUT_MS, 120_000);
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "pgsim-ts-cli-"));
  const pidFile = path.join(tmpDir, "gc.pid");

  try {
    const script = path.join(tmpDir, "hang_gc.sh");
    fs.writeFileSync(
      script,
      `#!/bin/sh\n(sleep 30) &\necho "$!" > "${pidFile}"\nsleep 30\n`,
      { mode: 0o755 },
    );
    const start = Date.now();
    await assert.rejects(
      () =>
        explore(["app"], {
          upstream: "postgres://alice:secret@127.0.0.1:5432/db",
          binary: script,
          timeoutMs: 250,
        }),
      (err: unknown) =>
        err instanceof SidecarError &&
        err.code === "PROCESS_EXITED" &&
        !err.message.includes("secret"),
    );
    assert(Date.now() - start < 4_500);
    const gcPid = Number.parseInt(fs.readFileSync(pidFile, "utf8").trim(), 10);
    let alive = true;
    for (let i = 0; i < 20; i += 1) {
      try {
        process.kill(gcPid, 0);
      } catch {
        alive = false;
        break;
      }
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    assert.equal(alive, false, "grandchild should be reaped on timeout");

    const noisyScript = path.join(tmpDir, "noisy.mjs");
    fs.writeFileSync(
      noisyScript,
      `#!/usr/bin/env node
process.stderr.write("a".repeat(32 * 1024));
process.stderr.write("TAIL_MARKER");
process.stdout.write(JSON.stringify({
  schema_version: 1,
  command: "explore",
  outcome: "all_passed",
  duration_ms: 1,
  data: {
    runs_executed: 1,
    observed_site_count: 0,
    choices: [],
    deadlocks: [],
    coverage_features: 0,
  },
}) + "\\n");
`,
      { mode: 0o755 },
    );
    const res = await explore(["app"], {
      upstream: "postgres://postgres@127.0.0.1:5432/db",
      binary: noisyScript,
    });
    assert(res.stderr.endsWith("TAIL_MARKER"));
    assert(res.stderr.length <= 8 * 1024);
  } finally {
    if (fs.existsSync(pidFile)) {
      const gcPid = Number.parseInt(fs.readFileSync(pidFile, "utf8").trim(), 10);
      if (Number.isInteger(gcPid) && gcPid > 0) {
        try {
          process.kill(gcPid, "SIGKILL");
        } catch {
          // Already exited.
        }
      }
    }
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});

test("slice 3: leading-dash tracePath guard, exitCode/outcome checks, Worker endpoint validation, and re-exports", () => {
  // Compile-time check for newly re-exported types from src/index.ts.
  const _eo: ExploreOutcome = "all_passed";
  const _so: SweepOutcome = "baseline_failed";
  const _fo: FuzzOutcome = "failure_found";
  const _sho: ShrinkOutcome = "not_reproduced";
  let _fp: SqlFingerprint | undefined;
  let _cmd: NonEmptyCommand | undefined;
  assert.equal(_eo, "all_passed");
  assert.equal(_so, "baseline_failed");
  assert.equal(_fo, "failure_found");
  assert.equal(_sho, "not_reproduced");
  assert.equal(_fp, undefined);
  assert.equal(_cmd, undefined);

  // Leading-dash tracePath guarded to './<path>' in shrink and replay arg builders.
  const upstream = "postgres://postgres@127.0.0.1:5432/db";
  const shrinkArgs = buildShrinkArgs("-odd.trace", ["app"], { upstream });
  assert.equal(shrinkArgs[1], "./-odd.trace");
  const replayArgs = buildReplayArgs("-odd.trace", ["app"], { upstream });
  assert.equal(replayArgs[1], "./-odd.trace");
  const normalArgs = buildReplayArgs("dir/ok.trace", ["app"], { upstream });
  assert.equal(normalArgs[1], "dir/ok.trace");

  // Contradictory (exitCode, outcome) rejected across all 5 verbs.
  const mkExec = (exitCode: number, payload: unknown) => ({
    exitCode,
    stdout: JSON.stringify(payload),
    stderr: "",
  });
  assert.throws(
    () =>
      parseExploreResult(
        mkExec(1, {
          schema_version: 1,
          command: "explore",
          outcome: "all_passed",
          duration_ms: 1,
          data: { runs_executed: 1, choices: [], observed_site_count: 0, deadlocks: [], coverage_features: 0 },
        }),
      ),
    SidecarError,
  );
  assert.throws(
    () =>
      parseExploreResult(
        mkExec(0, {
          schema_version: 1,
          command: "explore",
          outcome: "failure_found",
          duration_ms: 1,
          data: { runs_executed: 1, choices: [], observed_site_count: 0, deadlocks: [], coverage_features: 0 },
        }),
      ),
    SidecarError,
  );
  assert.throws(
    () =>
      parseSweepResult(
        mkExec(1, {
          schema_version: 1,
          command: "sweep",
          outcome: "all_passed",
          duration_ms: 1,
          data: { faults_tested: 0, observed_site_count: 0, faults_fired: [], deadlocks: [], coverage_features: 0 },
        }),
      ),
    SidecarError,
  );
  assert.throws(
    () =>
      parseSweepResult(
        mkExec(0, {
          schema_version: 1,
          command: "sweep",
          outcome: "baseline_failed",
          duration_ms: 1,
          data: { faults_tested: 0, observed_site_count: 0, faults_fired: [], deadlocks: [], coverage_features: 0 },
        }),
      ),
    SidecarError,
  );
  assert.throws(
    () =>
      parseSweepResult(
        mkExec(0, {
          schema_version: 1,
          command: "sweep",
          outcome: "failure_found",
          duration_ms: 1,
          data: { faults_tested: 1, observed_site_count: 0, faults_fired: [], deadlocks: [], coverage_features: 0 },
        }),
      ),
    SidecarError,
  );
  assert.throws(
    () =>
      parseFuzzResult(
        mkExec(1, {
          schema_version: 1,
          command: "fuzz",
          outcome: "all_passed",
          duration_ms: 1,
          data: { runs_executed: 1, runs_attempted: 1, coverage_features: 0, observed_site_count: 0, faults_fired: [], deadlocks: [], choices: [] },
        }),
      ),
    SidecarError,
  );
  assert.throws(
    () =>
      parseFuzzResult(
        mkExec(0, {
          schema_version: 1,
          command: "fuzz",
          outcome: "failure_found",
          duration_ms: 1,
          data: { runs_executed: 1, runs_attempted: 1, coverage_features: 0, observed_site_count: 0, faults_fired: [], deadlocks: [], choices: [] },
        }),
      ),
    SidecarError,
  );
  assert.throws(
    () =>
      parseShrinkResult(
        mkExec(1, {
          schema_version: 1,
          command: "shrink",
          outcome: "reproduced",
          duration_ms: 1,
          data: { initial_size: 1, final_size: 1, evaluations: 1, workers: [], faults: [], preemptions: [], choices: [] },
        }),
      ),
    SidecarError,
  );
  assert.throws(
    () =>
      parseShrinkResult(
        mkExec(0, {
          schema_version: 1,
          command: "shrink",
          outcome: "not_reproduced",
          duration_ms: 1,
          data: { initial_size: 1, evaluations: 1 },
        }),
      ),
    SidecarError,
  );
  assert.throws(
    () =>
      parseReplayResult(
        mkExec(1, {
          schema_version: 1,
          command: "replay",
          outcome: "passed",
          duration_ms: 1,
          data: { observed_site_count: 0, faults_fired: [], deadlocks: [], choices: [], coverage_features: 0 },
        }),
      ),
    SidecarError,
  );
  assert.throws(
    () =>
      parseReplayResult(
        mkExec(0, {
          schema_version: 1,
          command: "replay",
          outcome: "failed",
          duration_ms: 1,
          data: { reason: "boom", observed_site_count: 0, faults_fired: [], deadlocks: [], choices: [], coverage_features: 0 },
        }),
      ),
    SidecarError,
  );

  // Worker.connectionUrl validates PostgresEndpoint objects instead of skipping validation.
  const worker = new Worker(1, {} as ControlRpcClient, { proxyAddr: "127.0.0.1:6432" });
  const validEp = parsePostgresEndpoint("postgres://postgres@127.0.0.1:5432/app");
  assert.equal(
    worker.connectionUrl(validEp),
    "postgres://postgres@127.0.0.1:6432/app?application_name=pgsim:1",
  );
  assert.throws(
    () =>
      worker.connectionUrl({
        ...validEp,
        scheme: "http" as unknown as "postgres",
      }),
    ParseError,
  );
  assert.throws(
    () =>
      worker.connectionUrl({
        ...validEp,
        hostPort: { host: "", port: 5432 } as unknown as typeof validEp.hostPort,
      }),
    ParseError,
  );
  assert.throws(
    () =>
      worker.connectionUrl({
        ...validEp,
        hostPort: { host: "127.0.0.1", port: 70000 } as unknown as typeof validEp.hostPort,
      }),
    ParseError,
  );
});

test("sidecar forced shutdown isolates POSIX process group and escalates SIGTERM to SIGKILL", async () => {
  if (process.platform === "win32") {
    return;
  }
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "pgsim-sidecar-pg-"));
  const pidFile = path.join(tmpDir, "gc.pid");
  const script = path.join(tmpDir, "stubborn_sidecar.sh");

  const rpcServer = net.createServer((socket) => {
    let buf = "";
    socket.on("data", (chunk) => {
      buf += chunk.toString("utf8");
      while (buf.includes("\n")) {
        const nl = buf.indexOf("\n");
        const line = buf.slice(0, nl);
        buf = buf.slice(nl + 1);
        const req = JSON.parse(line) as { op?: string };
        if (req.op === "hello") {
          socket.write(
            JSON.stringify({
              status: "hello",
              protocol_version: 1,
              pgsim_version: "0.1.0-dev",
              capabilities: [],
            }) + "\n",
          );
        } else {
          socket.write(JSON.stringify({ status: "ok" }) + "\n");
        }
      }
    });
  });

  await new Promise<void>((resolve) => rpcServer.listen(0, "127.0.0.1", resolve));
  const rpcAddrObj = rpcServer.address();
  assert(rpcAddrObj !== null && typeof rpcAddrObj === "object");
  const rpcAddr = `127.0.0.1:${rpcAddrObj.port}`;

  fs.writeFileSync(
    script,
    `#!/bin/sh
trap '' TERM
(trap '' TERM; sleep 30) &
echo "$!" > "${pidFile}"
printf '{"schema_version":1,"event":"ready","protocol_version":1,"pgsim_version":"0.1.0-dev","proxy_listen":"127.0.0.1:54321","rpc_listen":"${rpcAddr}"}\\n'
while true; do sleep 1; done
`,
    { mode: 0o755 },
  );

  let gcPid: number | undefined;
  try {
    const sidecar = await ProxySidecar.start("postgres://postgres@127.0.0.1:5432/db", {
      binary: script,
      startupTimeoutMs: 5_000,
      shutdownTimeoutMs: 100,
    });
    gcPid = Number.parseInt(fs.readFileSync(pidFile, "utf8").trim(), 10);
    assert(Number.isInteger(gcPid) && gcPid > 0);
    await sidecar.close();

    const deadline = Date.now() + 2_000;
    let alive = true;
    while (Date.now() < deadline) {
      try {
        process.kill(gcPid, 0);
      } catch {
        alive = false;
        break;
      }
      await new Promise((r) => setTimeout(r, 20));
    }
    assert.equal(alive, false, `grandchild pid ${gcPid} survived sidecar process-group shutdown`);
  } finally {
    if (gcPid !== undefined && gcPid > 0) {
      try {
        process.kill(gcPid, "SIGKILL");
      } catch {
        // Already exited.
      }
    }
    rpcServer.close();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});

test("redactUrlCredentials handles #, @, query @, and parens/commas without leaks", async () => {
  const { redactUrlCredentials } = await import("../src/url.ts");
  assert.equal(
    redactUrlCredentials("postgres://alice:pa#ss@127.0.0.1:5432/db"),
    "postgres://alice:***@127.0.0.1:5432/db",
  );
  assert.equal(
    redactUrlCredentials("postgres://alice:p@ss#word@127.0.0.1:5432/db"),
    "postgres://alice:***@127.0.0.1:5432/db",
  );
  assert.equal(
    redactUrlCredentials("postgres://alice:pa#ss@127.0.0.1:5432/db?email=a@b"),
    "postgres://alice:***@127.0.0.1:5432/db?email=a@b",
  );
  assert.equal(
    redactUrlCredentials("alice:p#ss@127.0.0.1:5432/db"),
    "alice:***@127.0.0.1:5432/db",
  );
  assert.equal(
    redactUrlCredentials("(password=s3cr3t)"),
    "(password=***)",
  );
  assert.equal(
    redactUrlCredentials("password=s3cr3t,host=127.0.0.1"),
    "password=***,host=127.0.0.1",
  );
});

test("sidecar kills surviving grandchild when leader exits before close", { skip: process.platform === "win32" }, async () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "pgsim-ts-pgid-exit-"));
  const pidFile = path.join(tmpDir, "gc.pid");
  const script = path.join(tmpDir, "exiting_sidecar.sh");

  const rpcServer = net.createServer((socket) => {
    let buf = "";
    socket.on("data", (chunk) => {
      buf += chunk.toString("utf8");
      const lines = buf.split("\n");
      buf = lines.pop() ?? "";
      for (const line of lines) {
        if (!line.trim()) continue;
        const req = JSON.parse(line) as { op?: string };
        if (req.op === "hello") {
          socket.write(
            JSON.stringify({
              status: "hello",
              protocol_version: 1,
              pgsim_version: "0.1.0-dev",
              capabilities: [],
            }) + "\n",
          );
        } else {
          socket.write(JSON.stringify({ status: "ok" }) + "\n");
        }
      }
    });
  });

  await new Promise<void>((resolve) => rpcServer.listen(0, "127.0.0.1", resolve));
  const rpcAddrObj = rpcServer.address();
  assert(rpcAddrObj !== null && typeof rpcAddrObj === "object");
  const rpcAddr = `127.0.0.1:${rpcAddrObj.port}`;

  fs.writeFileSync(
    script,
    `#!/bin/sh
(trap '' TERM; exec sleep 30) </dev/null >/dev/null 2>&1 &
echo "$!" > "${pidFile}"
printf '{"schema_version":1,"event":"ready","protocol_version":1,"pgsim_version":"0.1.0-dev","proxy_listen":"127.0.0.1:54321","rpc_listen":"${rpcAddr}"}\\n'
sleep 0.1
exit 0
`,
    { mode: 0o755 },
  );

  let gcPid: number | undefined;
  try {
    const sidecar = await ProxySidecar.start("postgres://postgres@127.0.0.1:5432/db", {
      binary: script,
      startupTimeoutMs: 5_000,
      shutdownTimeoutMs: 1_000,
    });
    gcPid = Number.parseInt(fs.readFileSync(pidFile, "utf8").trim(), 10);
    assert(Number.isInteger(gcPid) && gcPid > 0);
    await new Promise((r) => setTimeout(r, 200));
    await sidecar.close();

    const deadline = Date.now() + 3_000;
    let alive = true;
    while (Date.now() < deadline) {
      try {
        process.kill(gcPid, 0);
      } catch {
        alive = false;
        break;
      }
      await new Promise((r) => setTimeout(r, 20));
    }
    assert.equal(alive, false, `grandchild pid ${gcPid} survived leader exit before close`);
  } finally {
    if (gcPid !== undefined && gcPid > 0) {
      try {
        process.kill(gcPid, "SIGKILL");
      } catch {
        // Already exited.
      }
    }
    rpcServer.close();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});

test("buildVerifyArgs builds exact verify CLI flags and rejects invalid inputs", () => {
  const upstream = "postgres://postgres@127.0.0.1:5432/db";

  assert.deepEqual(buildVerifyArgs("./traces", ["node", "harness.js"], { upstream }), [
    "verify",
    "./traces",
    "--upstream",
    upstream,
    "--",
    "node",
    "harness.js",
  ]);

  // Omitting upstream (or options altogether) omits --upstream so CLI falls back to DATABASE_URL.
  assert.deepEqual(buildVerifyArgs("./traces", ["node", "harness.js"]), [
    "verify",
    "./traces",
    "--",
    "node",
    "harness.js",
  ]);
  assert.deepEqual(buildVerifyArgs("./traces", ["node", "harness.js"], { failFast: true }), [
    "verify",
    "./traces",
    "--fail-fast",
    "--",
    "node",
    "harness.js",
  ]);

  const fullOptions: VerifyOptions = {
    upstream: parsePostgresEndpoint(upstream),
    setupSql: "CREATE TABLE t(id int);",
    resetSql: "TRUNCATE t;",
    faultPolicy: "permissive",
    divergence: "fallback",
    failFast: true,
    extraArgs: ["--compact"],
    timeoutMs: 5_000,
  };
  assert.deepEqual(buildVerifyArgs("traces/suite", ["node", "h.js", "--flag"], fullOptions), [
    "verify",
    "traces/suite",
    "--divergence",
    "fallback",
    "--fault-policy",
    "permissive",
    "--fail-fast",
    "--upstream",
    upstream,
    "--setup-sql",
    "CREATE TABLE t(id int);",
    "--reset-sql",
    "TRUNCATE t;",
    "--compact",
    "--",
    "node",
    "h.js",
    "--flag",
  ]);

  // failFast: false omits --fail-fast; leading-dash traceDir guarded to './<dir>';
  // traceOut is ignored even if passed via an unchecked cast.
  assert.deepEqual(
    buildVerifyArgs("-odd-traces", ["true"], {
      upstream,
      failFast: false,
      traceOut: "/tmp/ignored.trace",
    } as VerifyOptions),
    ["verify", "./-odd-traces", "--upstream", upstream, "--", "true"],
  );

  // Compile-time check for re-exported verify types and parseVerifyTraceStatus.
  const _vo: VerifyOutcome = "passed";
  const _vs: VerifyTraceStatus = parseVerifyTraceStatus("diverged");
  assert.equal(_vo, "passed");
  assert.equal(_vs, "diverged");
  assert.throws(() => parseVerifyTraceStatus("bogus", "results[0].status"), ParseError);

  assert.throws(() => buildVerifyArgs("", ["true"], { upstream }), ParseError);
  assert.throws(() => buildVerifyArgs("   ", ["true"], { upstream }), ParseError);
  assert.throws(() => buildVerifyArgs("./traces", [], { upstream }), ParseError);
  assert.throws(
    () => buildVerifyArgs("./traces", ["true"], { upstream, divergence: "skip" as "strict" }),
    ParseError,
  );
  assert.throws(
    () => buildVerifyArgs("./traces", ["true"], { upstream, faultPolicy: "lax" as "strict" }),
    ParseError,
  );
  assert.throws(
    () =>
      buildVerifyArgs("./traces", ["true"], {
        upstream,
        failFast: "yes" as unknown as boolean,
      }),
    ParseError,
  );
  assert.throws(
    () => buildVerifyArgs("./traces", ["true"], { upstream, extraArgs: ["--"] }),
    ParseError,
  );
});

test("parseVerifyResult decodes passed, failed, diverged/error envelopes and rejects malformed inputs", () => {
  const mkExec = (exitCode: number, payload: unknown) => ({
    exitCode,
    stdout: JSON.stringify(payload),
    stderr: "",
  });

  // Passing envelope with exit code 0.
  const passedEntry = {
    name: "01_ok.trace",
    path: "traces/01_ok.trace",
    status: "passed",
    duration_ms: 12,
    observed_site_count: 3,
    faults_fired: [{ worker: 1, site_index: 0, kind: "ambiguous_commit" }],
    deadlocks: [],
    choices: [{ index: 0, worker: 1, domain_len: 2, value: 1 }],
    coverage_features: 4,
  };
  const passed: VerifyResult = parseVerifyResult(
    mkExec(0, {
      schema_version: 1,
      command: "verify",
      outcome: "passed",
      duration_ms: 15,
      data: {
        traces_replayed: 1,
        passed_count: 1,
        failed_count: 0,
        results: [passedEntry],
      },
    }),
  );
  assert.equal(passed.ok, true);
  assert.equal(passed.outcome, "passed");
  assert.equal(passed.exitCode, 0);
  assert.equal(passed.durationMs, 15);
  assert.equal(passed.tracesReplayed, 1);
  assert.equal(passed.passedCount, 1);
  assert.equal(passed.failedCount, 0);
  assert(Object.isFrozen(passed.raw));
  const _typedPassed: VerifyPassedResult = passed;
  const _passedExit: 0 = _typedPassed.exitCode;
  const _passedFailedCount: 0 = _typedPassed.failedCount;
  assert.equal(_passedExit, 0);
  assert.equal(_passedFailedCount, 0);
  assert.equal(_typedPassed.results.length, 1);
  const firstEntry: VerifyPassedEntryResult = _typedPassed.results[0]!;
  const _asUnion: VerifyEntryResult = firstEntry;
  assert.equal(_asUnion.status, "passed");
  assert.equal(firstEntry.name, "01_ok.trace");
  assert.equal(firstEntry.path, "traces/01_ok.trace");
  assert.equal(firstEntry.status, "passed");
  assert.equal(firstEntry.durationMs, 12);
  assert.equal(firstEntry.observedSiteCount, 3);
  assert.equal(firstEntry.coverageFeatures, 4);
  assert.deepEqual(firstEntry.faultsFired, [
    { worker: parseWorkerId(1), site_index: 0, kind: "ambiguous_commit" },
  ]);
  assert.deepEqual(firstEntry.choices, [
    { index: 0, worker: parseWorkerId(1), domain_len: 2, value: 1 },
  ]);
  assert.equal("reason" in firstEntry, false);

  // Domain-failure envelope (exit code 1) with invariant failure diagnostics.
  const failed: VerifyResult = parseVerifyResult({
    exitCode: 1,
    stderr: "verify stderr",
    stdout: JSON.stringify({
      schema_version: 1,
      command: "verify",
      outcome: "failed",
      duration_ms: 40,
      data: {
        traces_replayed: 2,
        passed_count: 1,
        failed_count: 1,
        results: [
          passedEntry,
          {
            name: "02_bad.trace",
            path: "traces/02_bad.trace",
            status: "failed",
            duration_ms: 25,
            reason: "harness exited with status 1",
            observed_site_count: 2,
            faults_fired: [],
            deadlocks: [[1, 2]],
            choices: [],
            coverage_features: 2,
            harness_stdout_tail: "out-tail",
            harness_stderr_tail: "err-tail",
            harness_exit_code: 1,
          },
        ],
      },
    }),
  });
  assert.equal(failed.ok, false);
  assert.equal(failed.outcome, "failed");
  assert.equal(failed.exitCode, 1);
  assert.equal(failed.stderr, "verify stderr");
  assert.equal(failed.passedCount, 1);
  assert.equal(failed.failedCount, 1);
  const _typedFailed: VerifyFailedResult = failed;
  const _failedExit: 1 | 3 = _typedFailed.exitCode;
  assert.equal(_failedExit, 1);
  const failedEntry = _typedFailed.results[1];
  assert(failedEntry !== undefined && failedEntry.status !== "passed");
  const _narrowedFailed: VerifyFailedEntryResult = failedEntry;
  assert.equal(_narrowedFailed.status, "failed");
  assert.equal(_narrowedFailed.reason, "harness exited with status 1");
  assert.equal(_narrowedFailed.harnessStdoutTail, "out-tail");
  assert.equal(_narrowedFailed.harnessStderrTail, "err-tail");
  assert.equal(_narrowedFailed.harnessExitCode, 1);
  assert.deepEqual(_narrowedFailed.deadlocks, [[parseWorkerId(1), parseWorkerId(2)]]);

  // Runtime/divergence envelope (exit code 3) with diverged and error statuses.
  const diverged = parseVerifyResult(
    mkExec(3, {
      schema_version: 1,
      command: "verify",
      outcome: "failed",
      duration_ms: 30,
      data: {
        traces_replayed: 2,
        passed_count: 0,
        failed_count: 2,
        results: [
          {
            name: "01_div.trace",
            path: "traces/01_div.trace",
            status: "diverged",
            duration_ms: 10,
            reason: "schedule diverged at step 4",
            observed_site_count: 0,
            faults_fired: [],
            deadlocks: [],
            choices: [],
            coverage_features: 0,
          },
          {
            name: "02_err.trace",
            path: "traces/02_err.trace",
            status: "error",
            duration_ms: 20,
            reason: "connection refused",
            observed_site_count: 0,
            faults_fired: [],
            deadlocks: [],
            choices: [],
            coverage_features: 0,
          },
        ],
      },
    }),
  );
  assert.equal(diverged.ok, false);
  assert.equal(diverged.exitCode, 3);
  assert.equal(diverged.results[0]?.status, "diverged");
  assert.equal(diverged.results[1]?.status, "error");

  // CLI error envelope (e.g., empty_trace_suite exit code 2).
  assert.throws(
    () =>
      parseVerifyResult(
        mkExec(2, {
          schema_version: 1,
          command: "verify",
          outcome: "error",
          error: { code: "empty_trace_suite", message: "trace suite contains no .trace files" },
        }),
      ),
    (err: unknown) =>
      err instanceof SidecarError &&
      err.code === "PROCESS_EXITED" &&
      err.errorCode === "empty_trace_suite" &&
      err.exitCode === 2,
  );

  // Invalid JSON output.
  assert.throws(
    () => parseVerifyResult({ exitCode: 0, stdout: "{not-json", stderr: "" }),
    (err: unknown) => err instanceof SidecarError && err.code === "PROTOCOL_ERROR",
  );

  // Wrong command.
  assert.throws(
    () =>
      parseVerifyResult(
        mkExec(0, {
          schema_version: 1,
          command: "replay",
          outcome: "passed",
          duration_ms: 1,
          data: { traces_replayed: 0, passed_count: 0, failed_count: 0, results: [] },
        }),
      ),
    (err: unknown) => err instanceof SidecarError && err.code === "PROTOCOL_ERROR",
  );

  // Wrong schema_version.
  assert.throws(
    () =>
      parseVerifyResult(
        mkExec(0, {
          schema_version: 99,
          command: "verify",
          outcome: "passed",
          duration_ms: 1,
          data: { traces_replayed: 0, passed_count: 0, failed_count: 0, results: [] },
        }),
      ),
    (err: unknown) =>
      err instanceof SidecarError &&
      err.code === "PROTOCOL_MISMATCH" &&
      err.serverVersion === 99 &&
      err.expectedVersion === CLI_SCHEMA_VERSION,
  );

  // Empty or whitespace-only name or path rejected.
  for (const field of ["name", "path"] as const) {
    for (const badVal of ["", "   \t\n"]) {
      const entry: Record<string, unknown> = {
        name: "01.trace",
        path: "traces/01.trace",
        status: "passed",
        duration_ms: 1,
        observed_site_count: 0,
        faults_fired: [],
        deadlocks: [],
        choices: [],
        coverage_features: 0,
      };
      entry[field] = badVal;
      assert.throws(
        () =>
          parseVerifyResult(
            mkExec(0, {
              schema_version: 1,
              command: "verify",
              outcome: "passed",
              duration_ms: 1,
              data: { traces_replayed: 1, passed_count: 1, failed_count: 0, results: [entry] },
            }),
          ),
        (err: unknown) => err instanceof SidecarError && err.code === "PROTOCOL_ERROR",
      );
    }
  }

  // Passed entries reject reason and harness_* diagnostics; non-passed entries require non-empty reason.
  for (const forbidden of [
    ["reason", "should not be present"],
    ["harness_stdout_tail", "out"],
    ["harness_stderr_tail", "err"],
    ["harness_exit_code", 1],
  ] as const) {
    assert.throws(
      () =>
        parseVerifyResult(
          mkExec(0, {
            schema_version: 1,
            command: "verify",
            outcome: "passed",
            duration_ms: 1,
            data: {
              traces_replayed: 1,
              passed_count: 1,
              failed_count: 0,
              results: [{ ...passedEntry, [forbidden[0]]: forbidden[1] }],
            },
          }),
        ),
      (err: unknown) =>
        err instanceof SidecarError &&
        err.code === "PROTOCOL_ERROR" &&
        err.message.includes(`'${forbidden[0]}'`) &&
        err.message.includes("results[0]"),
    );
  }

  for (const status of ["failed", "diverged", "error"] as const) {
    const exitCode = status === "failed" ? 1 : 3;
    for (const badReason of [undefined, "", "   ", 123] as const) {
      const entry: Record<string, unknown> = { ...passedEntry, status };
      if (badReason !== undefined) {
        entry.reason = badReason;
      }
      assert.throws(
        () =>
          parseVerifyResult(
            mkExec(exitCode, {
              schema_version: 1,
              command: "verify",
              outcome: "failed",
              duration_ms: 1,
              data: { traces_replayed: 1, passed_count: 0, failed_count: 1, results: [entry] },
            }),
          ),
        (err: unknown) =>
          err instanceof SidecarError &&
          err.code === "PROTOCOL_ERROR" &&
          err.message.includes("results[0].reason"),
      );
    }
  }

  // Unknown entry key rejected with entry index.
  assert.throws(
    () =>
      parseVerifyResult(
        mkExec(0, {
          schema_version: 1,
          command: "verify",
          outcome: "passed",
          duration_ms: 1,
          data: {
            traces_replayed: 1,
            passed_count: 1,
            failed_count: 0,
            results: [{ ...passedEntry, extra_key: true }],
          },
        }),
      ),
    (err: unknown) =>
      err instanceof SidecarError &&
      err.code === "PROTOCOL_ERROR" &&
      err.message.includes("'extra_key'") &&
      err.message.includes("results[0]"),
  );

  // Entry field error paths include results[i], and harness_exit_code is bounded to int32.
  for (const [entry, expectedSubstr] of [
    [{ ...passedEntry, duration_ms: -1 }, "results[1].duration_ms"],
    [{ ...passedEntry, deadlocks: [[]] }, "results[1].deadlocks[0]"],
    [
      { ...passedEntry, status: "failed", reason: "boom", harness_exit_code: 2_147_483_648 },
      "results[1].harness_exit_code",
    ],
    [
      { ...passedEntry, status: "failed", reason: "boom", harness_exit_code: -2_147_483_649 },
      "results[1].harness_exit_code",
    ],
    [
      { ...passedEntry, status: "failed", reason: "boom", harness_stderr_tail: 42 },
      "results[1].harness_stderr_tail",
    ],
  ] as const) {
    const isFail = "status" in entry && entry.status === "failed";
    assert.throws(
      () =>
        parseVerifyResult(
          mkExec(isFail ? 1 : 0, {
            schema_version: 1,
            command: "verify",
            outcome: isFail ? "failed" : "passed",
            duration_ms: 1,
            data: {
              traces_replayed: 2,
              passed_count: isFail ? 1 : 2,
              failed_count: isFail ? 1 : 0,
              results: [passedEntry, entry],
            },
          }),
        ),
      (err: unknown) =>
        err instanceof SidecarError &&
        err.code === "PROTOCOL_ERROR" &&
        err.message.includes(expectedSubstr),
      `expected error containing ${expectedSubstr}`,
    );
  }

  // Unexpected outcome and contradictory (exitCode, outcome).
  for (const bad of [
    mkExec(0, {
      schema_version: 1,
      command: "verify",
      outcome: "all_passed",
      duration_ms: 1,
      data: { traces_replayed: 0, passed_count: 0, failed_count: 0, results: [] },
    }),
    mkExec(1, {
      schema_version: 1,
      command: "verify",
      outcome: "passed",
      duration_ms: 1,
      data: { traces_replayed: 0, passed_count: 0, failed_count: 0, results: [] },
    }),
    mkExec(0, {
      schema_version: 1,
      command: "verify",
      outcome: "failed",
      duration_ms: 1,
      data: { traces_replayed: 0, passed_count: 0, failed_count: 0, results: [] },
    }),
    // Exit 1 with diverged/error entry.
    mkExec(1, {
      schema_version: 1,
      command: "verify",
      outcome: "failed",
      duration_ms: 1,
      data: {
        traces_replayed: 1,
        passed_count: 0,
        failed_count: 1,
        results: [{ ...passedEntry, status: "diverged", reason: "step mismatch" }],
      },
    }),
    // Exit 3 with failed-only entry.
    mkExec(3, {
      schema_version: 1,
      command: "verify",
      outcome: "failed",
      duration_ms: 1,
      data: {
        traces_replayed: 1,
        passed_count: 0,
        failed_count: 1,
        results: [{ ...passedEntry, status: "failed", reason: "boom" }],
      },
    }),
    // Unexpected non-zero exit codes (2, 42) with outcome "failed".
    mkExec(2, {
      schema_version: 1,
      command: "verify",
      outcome: "failed",
      duration_ms: 1,
      data: {
        traces_replayed: 1,
        passed_count: 0,
        failed_count: 1,
        results: [{ ...passedEntry, status: "failed", reason: "boom" }],
      },
    }),
    mkExec(42, {
      schema_version: 1,
      command: "verify",
      outcome: "failed",
      duration_ms: 1,
      data: {
        traces_replayed: 1,
        passed_count: 0,
        failed_count: 1,
        results: [{ ...passedEntry, status: "failed", reason: "boom" }],
      },
    }),
    // Invalid entry status.
    mkExec(1, {
      schema_version: 1,
      command: "verify",
      outcome: "failed",
      duration_ms: 1,
      data: {
        traces_replayed: 1,
        passed_count: 0,
        failed_count: 1,
        results: [{ ...passedEntry, status: "unknown" }],
      },
    }),
    // Count inconsistencies.
    mkExec(0, {
      schema_version: 1,
      command: "verify",
      outcome: "passed",
      duration_ms: 1,
      data: { traces_replayed: 2, passed_count: 1, failed_count: 0, results: [passedEntry] },
    }),
    mkExec(0, {
      schema_version: 1,
      command: "verify",
      outcome: "passed",
      duration_ms: 1,
      data: { traces_replayed: 2, passed_count: 1, failed_count: 1, results: [passedEntry] },
    }),
    mkExec(0, {
      schema_version: 1,
      command: "verify",
      outcome: "passed",
      duration_ms: 1,
      data: {
        traces_replayed: 1,
        passed_count: 0,
        failed_count: 1,
        results: [{ ...passedEntry, status: "failed" }],
      },
    }),
    mkExec(0, {
      schema_version: 1,
      command: "verify",
      outcome: "passed",
      duration_ms: 1,
      data: {
        traces_replayed: 1,
        passed_count: 1,
        failed_count: 0,
        results: [{ ...passedEntry, status: "failed" }],
      },
    }),
    // Missing results array.
    mkExec(0, {
      schema_version: 1,
      command: "verify",
      outcome: "passed",
      duration_ms: 1,
      data: { traces_replayed: 0, passed_count: 0, failed_count: 0 },
    }),
    // Missing entry name.
    mkExec(0, {
      schema_version: 1,
      command: "verify",
      outcome: "passed",
      duration_ms: 1,
      data: {
        traces_replayed: 1,
        passed_count: 1,
        failed_count: 0,
        results: [{ ...passedEntry, name: 123 }],
      },
    }),
  ]) {
    assert.throws(
      () => parseVerifyResult(bad),
      (err: unknown) => err instanceof SidecarError && err.code === "PROTOCOL_ERROR",
      bad.stdout,
    );
  }
});

test("verify, replayTraces, and assertTracesPass run end-to-end against mock CLI", async () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "pgsim-ts-verify-"));
  const argsFile = path.join(tmpDir, "args.json");
  const upstream = "postgres://postgres@127.0.0.1:5432/db";

  const makeScript = (name: string, body: string): string => {
    const filePath = path.join(tmpDir, name);
    fs.writeFileSync(filePath, `#!/usr/bin/env node\n${body}\n`, { mode: 0o755 });
    return filePath;
  };

  try {
    const passScript = makeScript(
      "verify-pass.mjs",
      `import fs from "node:fs";
fs.writeFileSync(${JSON.stringify(argsFile)}, JSON.stringify(process.argv.slice(2)));
process.stdout.write(JSON.stringify({
  schema_version: 1,
  command: "verify",
  outcome: "passed",
  duration_ms: 18,
  data: {
    traces_replayed: 1,
    passed_count: 1,
    failed_count: 0,
    results: [{
      name: "01_happy.trace",
      path: "./traces/01_happy.trace",
      status: "passed",
      duration_ms: 16,
      observed_site_count: 2,
      faults_fired: [],
      deadlocks: [],
      choices: [],
      coverage_features: 3
    }]
  }
}));`,
    );

    const direct = await verify("./traces", ["node", "app.js"], {
      binary: passScript,
      upstream,
      resetSql: "TRUNCATE t;",
      divergence: "strict",
      faultPolicy: "strict",
      failFast: true,
    });
    assert.equal(direct.ok, true);
    assert.equal(direct.passedCount, 1);
    assert.deepEqual(JSON.parse(fs.readFileSync(argsFile, "utf8")), [
      "verify",
      "./traces",
      "--divergence",
      "strict",
      "--fault-policy",
      "strict",
      "--fail-fast",
      "--upstream",
      upstream,
      "--reset-sql",
      "TRUNCATE t;",
      "--",
      "node",
      "app.js",
    ]);

    const replayedOk = await replayTraces("./traces", ["node", "app.js"], {
      binary: passScript,
      upstream,
    });
    assert.equal(replayedOk.ok, true);

    const assertedOk: VerifyPassedResult = await assertTracesPass("./traces", ["node", "app.js"], {
      binary: passScript,
      upstream,
    });
    assert.equal(assertedOk.ok, true);
    assert.equal(assertedOk.exitCode, 0);
    assert.equal(assertedOk.failedCount, 0);
    assert.equal(assertedOk.tracesReplayed, 1);

    // Verify omitting upstream relies on DATABASE_URL without emitting --upstream.
    const envOnly = await verify("./traces", ["node", "app.js"], { binary: passScript });
    assert.equal(envOnly.ok, true);
    assert.deepEqual(JSON.parse(fs.readFileSync(argsFile, "utf8")), [
      "verify",
      "./traces",
      "--",
      "node",
      "app.js",
    ]);

    const failScript = makeScript(
      "verify-fail.mjs",
      `process.stdout.write(JSON.stringify({
  schema_version: 1,
  command: "verify",
  outcome: "failed",
  duration_ms: 22,
  data: {
    traces_replayed: 2,
    passed_count: 1,
    failed_count: 1,
    results: [
      {
        name: "01_happy.trace",
        path: "./traces/01_happy.trace",
        status: "passed",
        duration_ms: 10,
        observed_site_count: 1,
        faults_fired: [],
        deadlocks: [],
        choices: [],
        coverage_features: 1
      },
      {
        name: "02_regression.trace",
        path: "./traces/02_regression.trace",
        status: "failed",
        duration_ms: 12,
        reason: "invariant violated",
        observed_site_count: 2,
        faults_fired: [],
        deadlocks: [],
        choices: [],
        coverage_features: 2,
        harness_exit_code: 42,
        harness_stdout_tail: "step 2 completed\\n",
        harness_stderr_tail: "balance dropped below zero\\n"
      }
    ]
  }
}));
process.exitCode = 1;`,
    );

    const replayedFail = await replayTraces("./traces", ["node", "app.js"], {
      binary: failScript,
      upstream,
    });
    assert.equal(replayedFail.ok, false);
    assert.equal(replayedFail.failedCount, 1);
    const formatted = formatVerifyFailure("./traces", replayedFail);
    assert.match(formatted, /stdout: step 2 completed/);
    assert.match(formatted, /stderr: balance dropped below zero/);

    await assert.rejects(
      () => assertTracesPass("./traces", ["node", "app.js"], { binary: failScript, upstream }),
      (err: unknown) => {
        assert(err instanceof Error);
        assert.match(err.message, /\.\/traces/);
        assert.match(err.message, /1\/2 failed/);
        assert.match(err.message, /exitCode=1/);
        assert.match(err.message, /02_regression\.trace \[failed\]: invariant violated/);
        assert.match(err.message, /harness_exit_code: 42/);
        assert.match(err.message, /stdout: step 2 completed/);
        assert.match(err.message, /stderr: balance dropped below zero/);
        return true;
      },
    );
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});

test("parseAttributionMode, sidecar/runner --attribution emission, and protocol re-exports", () => {
  assert.equal(parseAttributionMode, parseAttributionModeProtocol);

  const modes: readonly AttributionMode[] = ["explicit", "dynamic_session", "auto_assign"];
  for (const mode of modes) {
    const parsed: ProtocolAttributionMode = parseAttributionMode(mode);
    assert.equal(parsed, mode);
  }

  for (const bad of [
    "",
    "Explicit",
    "dynamic-session",
    "auto-assign",
    "auto",
    " explicit",
    "explicit ",
    123,
    null,
    undefined,
    true,
  ]) {
    assert.throws(
      () => parseAttributionMode(bad),
      (err: unknown) => err instanceof ParseError && err.field === "attribution",
      `expected ParseError for ${String(bad)}`,
    );
  }
  assert.throws(
    () => parseAttributionMode("bad", "customAttribution"),
    (err: unknown) => err instanceof ParseError && err.field === "customAttribution",
  );

  const upstreamStr = "postgres://postgres@127.0.0.1:5432/db";
  const upstreamEp = parsePostgresEndpoint(upstreamStr);

  // Sidecar args: omitted by default, emitted when provided, rejected when invalid.
  assert(!buildSidecarArgs({ kind: "proxy", upstream: upstreamEp }).includes("--attribution"));
  assert(
    !buildSidecarArgs({ kind: "replay", tracePath: "t.trace", upstream: upstreamEp }).includes(
      "--attribution",
    ),
  );

  for (const mode of modes) {
    const proxyArgs = buildSidecarArgs({ kind: "proxy", upstream: upstreamEp, attribution: mode });
    const proxyIdx = proxyArgs.indexOf("--attribution");
    assert(proxyIdx >= 0);
    assert.equal(proxyArgs[proxyIdx + 1], mode);

    const replaySidecarArgs = buildSidecarArgs({
      kind: "replay",
      tracePath: "t.trace",
      upstream: upstreamEp,
      attribution: mode,
    });
    const replayIdx = replaySidecarArgs.indexOf("--attribution");
    assert(replayIdx >= 0);
    assert.equal(replaySidecarArgs[replayIdx + 1], mode);
  }

  assert.throws(
    () =>
      buildSidecarArgs({
        kind: "proxy",
        upstream: upstreamEp,
        attribution: "bogus" as AttributionMode,
      }),
    (err: unknown) => err instanceof ParseError && err.field === "attribution",
  );
  assert.throws(
    () =>
      buildSidecarArgs({
        kind: "replay",
        tracePath: "t.trace",
        upstream: upstreamEp,
        attribution: "bogus" as AttributionMode,
      }),
    (err: unknown) => err instanceof ParseError && err.field === "attribution",
  );

  // Runner args: all 6 runners omit by default, emit when provided, reject invalid.
  const runnerBuilders: readonly {
    readonly name: string;
    readonly build: (attribution?: AttributionMode) => readonly string[];
  }[] = [
    {
      name: "explore",
      build: (attribution) =>
        buildExploreArgs(["node", "app.js"], { upstream: upstreamStr, attribution }),
    },
    {
      name: "sweep",
      build: (attribution) =>
        buildSweepArgs(["node", "app.js"], { upstream: upstreamStr, attribution }),
    },
    {
      name: "fuzz",
      build: (attribution) =>
        buildFuzzArgs(["node", "app.js"], { upstream: upstreamStr, attribution }),
    },
    {
      name: "shrink",
      build: (attribution) =>
        buildShrinkArgs("t.trace", ["node", "app.js"], { upstream: upstreamStr, attribution }),
    },
    {
      name: "replay",
      build: (attribution) =>
        buildReplayArgs("t.trace", ["node", "app.js"], { upstream: upstreamStr, attribution }),
    },
    {
      name: "verify",
      build: (attribution) =>
        buildVerifyArgs("./traces", ["node", "app.js"], { upstream: upstreamStr, attribution }),
    },
  ];

  for (const runner of runnerBuilders) {
    const defaultArgs = runner.build(undefined);
    assert(!defaultArgs.includes("--attribution"), `${runner.name} should omit --attribution`);

    for (const mode of modes) {
      const args = runner.build(mode);
      const idx = args.indexOf("--attribution");
      assert(idx >= 0, `${runner.name} should emit --attribution for ${mode}`);
      assert.equal(args[idx + 1], mode, `${runner.name} flag value mismatch`);
    }

    assert.throws(
      () => runner.build("invalid_mode" as AttributionMode),
      (err: unknown) => err instanceof ParseError && err.field === "attribution",
      `${runner.name} should reject invalid attribution`,
    );
  }
});

test("virtual clock constants, validators, and exact bigint bounds", () => {
  assert.equal(MIN_SIM_TIMESTAMP_MICROS, 0n);
  assert.equal(MAX_SIM_TIMESTAMP_MICROS, 253_402_300_799_999_999n);
  assert.equal(
    VIRTUAL_CLOCK_SEARCH_PATH_SQL,
    'SET search_path = pgsim_clock, "$user", public, pg_catalog;',
  );
  assert.equal(MIN_SIM_TIMESTAMP_MICROS_PROTOCOL, MIN_SIM_TIMESTAMP_MICROS);
  assert.equal(MAX_SIM_TIMESTAMP_MICROS_PROTOCOL, MAX_SIM_TIMESTAMP_MICROS);
  assert.equal(VIRTUAL_CLOCK_SEARCH_PATH_SQL_PROTOCOL, VIRTUAL_CLOCK_SEARCH_PATH_SQL);

  // parseSimTimestamp accepts safe numbers and bigints within 0..=MAX_SIM_TIMESTAMP_MICROS.
  assert.equal(parseSimTimestamp(0), 0n);
  assert.equal(parseSimTimestamp(-0), 0n);
  assert.equal(parseSimTimestamp(0n), 0n);
  assert.equal(parseSimTimestamp(1_700_000_000_000_000), 1_700_000_000_000_000n);
  assert.equal(parseSimTimestamp(Number.MAX_SAFE_INTEGER), BigInt(Number.MAX_SAFE_INTEGER));
  assert.equal(parseSimTimestamp(MAX_SIM_TIMESTAMP_MICROS), 253_402_300_799_999_999n);

  // Unsafe numbers are rejected instead of silently rounding microseconds.
  for (const bad of [
    -1,
    -1n,
    1.5,
    Number.NaN,
    Number.POSITIVE_INFINITY,
    Number.MAX_SAFE_INTEGER + 1,
    Number(MAX_SIM_TIMESTAMP_MICROS),
    MAX_SIM_TIMESTAMP_MICROS + 1n,
    "0",
    null,
    undefined,
    true,
  ]) {
    assert.throws(
      () => parseSimTimestamp(bad, "clockInitialUs"),
      (err: unknown) => err instanceof ParseError && err.field === "clockInitialUs",
      `expected ParseError for timestamp ${String(bad)}`,
    );
  }

  // parseClockDelta accepts non-negative safe integers and bigints in 0..=u64::MAX.
  const maxU64 = 18_446_744_073_709_551_615n;
  assert.equal(parseClockDelta(0), 0n);
  assert.equal(parseClockDelta(-0), 0n);
  assert.equal(parseClockDelta(0n), 0n);
  assert.equal(parseClockDelta(5_000_000), 5_000_000n);
  assert.equal(parseClockDelta(Number.MAX_SAFE_INTEGER), BigInt(Number.MAX_SAFE_INTEGER));
  assert.equal(parseClockDelta(maxU64), maxU64);

  for (const bad of [
    -1,
    -1n,
    0.5,
    Number.NaN,
    Number.POSITIVE_INFINITY,
    Number.MAX_SAFE_INTEGER + 1,
    maxU64 + 1n,
    "10",
    null,
    undefined,
    false,
  ]) {
    assert.throws(
      () => parseClockDelta(bad, "clockStepUs"),
      (err: unknown) => err instanceof ParseError && err.field === "clockStepUs",
      `expected ParseError for delta ${String(bad)}`,
    );
  }
});

test("virtual clock RPC codec preserves full precision beyond MAX_SAFE_INTEGER", () => {
  const maxU64 = 18_446_744_073_709_551_615n;
  const maxTs = MAX_SIM_TIMESTAMP_MICROS;
  const justPastSafe = BigInt(Number.MAX_SAFE_INTEGER) + 2n; // 9007199254740993

  // Request encoding
  assert.equal(encodeRpcRequestLine({ op: "clock_now" }), '{"op":"clock_now"}\n');
  assert.equal(
    encodeRpcRequestLine({ op: "advance_clock", delta_us: 0 }),
    '{"op":"advance_clock","delta_us":0}\n',
  );
  assert.equal(
    encodeRpcRequestLine({ op: "advance_clock", worker: null, delta_us: 123n }),
    '{"op":"advance_clock","delta_us":123}\n',
  );
  assert.equal(
    encodeRpcRequestLine({
      op: "advance_clock",
      worker: parseWorkerId(7),
      delta_us: maxU64,
    }),
    '{"op":"advance_clock","worker":7,"delta_us":18446744073709551615}\n',
  );

  // Request parsing
  assert.deepEqual(parseRpcRequest({ op: "clock_now" }), { op: "clock_now" });
  assert.deepEqual(parseRpcRequest({ op: "advance_clock", delta_us: 0 }), {
    op: "advance_clock",
    delta_us: 0n,
  });
  assert.deepEqual(parseRpcRequest({ op: "advance_clock", worker: 3, delta_us: maxU64 }), {
    op: "advance_clock",
    worker: parseWorkerId(3),
    delta_us: maxU64,
  });
  assert.deepEqual(parseRpcRequest({ op: "advance_clock", worker: null, delta_us: 50n }), {
    op: "advance_clock",
    worker: null,
    delta_us: 50n,
  });

  for (const badReq of [
    { op: "clock_now", extra: 1 },
    { op: "advance_clock" },
    { op: "advance_clock", delta_us: -1 },
    { op: "advance_clock", delta_us: Number.MAX_SAFE_INTEGER + 1 },
    { op: "advance_clock", delta_us: maxU64 + 1n },
    { op: "advance_clock", delta_us: "10" },
    { op: "advance_clock", worker: "1", delta_us: 10 },
    { op: "advance_clock", worker: 1, delta_us: 10, extra: true },
  ]) {
    assert.throws(() => parseRpcRequest(badReq), ParseError);
  }
  assert.throws(
    () =>
      encodeRpcRequestLine({
        op: "advance_clock",
        delta_us: Number.MAX_SAFE_INTEGER + 1,
      }),
    ParseError,
  );

  // Response parsing (exact raw JSON integers beyond MAX_SAFE_INTEGER)
  const expectedOk: readonly [string, bigint][] = [
    ['{"status":"clock","now_us":0}', 0n],
    ['{"status":"clock","now_us":1700000000000000}', 1_700_000_000_000_000n],
    [`{"status":"clock","now_us":${justPastSafe}}`, justPastSafe],
    [`{"now_us":${maxTs - 1n},"status":"clock"}`, maxTs - 1n],
    [`{ "status" : "clock" ,\n\t"now_us" : ${maxTs} }`, maxTs],
    ['{"status":"clock","\\u006eow_us":42}', 42n],
    [`{"status":"clock","now_us":1,"now_us":${maxTs - 1n}}`, maxTs - 1n],
  ];
  for (const [line, expected] of expectedOk) {
    const parsed = parseRpcResponse(line) as ClockResponse;
    assert.deepEqual(parsed, { status: "clock", nowUs: expected }, `failed for ${line}`);
  }

  // Error message mentioning now_us is unaffected.
  assert.deepEqual(
    parseRpcResponse('{"status":"error","message":"bad \\"now_us\\": 123"}'),
    { status: "error", message: 'bad "now_us": 123' },
  );

  // Invalid clock responses are rejected with ControlRpcError(INVALID_RESPONSE).
  for (const badLine of [
    '{"status":"clock"}',
    '{"status":"clock","now_us":-1}',
    '{"status":"clock","now_us":-0}',
    '{"status":"clock","now_us":01}',
    '{"status":"clock","now_us":1.0}',
    '{"status":"clock","now_us":1.5}',
    '{"status":"clock","now_us":1e6}',
    '{"status":"clock","now_us":1e400}',
    `{"status":"clock","now_us":${maxTs + 1n}}`,
    '{"status":"clock","now_us":"123"}',
    '{"status":"clock","now_us":true}',
    '{"status":"clock","now_us":null}',
    '{"status":"clock","now_us":123,"extra":1}',
  ]) {
    assert.throws(
      () => parseRpcResponse(badLine),
      (err: unknown) => err instanceof ControlRpcError && err.code === "INVALID_RESPONSE",
      `expected INVALID_RESPONSE for ${badLine}`,
    );
  }
});

test("ControlRpcClient and Worker support clockNow, advanceClock, and virtualClockSearchPathSql", async () => {
  const maxU64 = 18_446_744_073_709_551_615n;
  const rawLines: string[] = [];
  let currentUs = MAX_SIM_TIMESTAMP_MICROS - 10n;
  let respondUnexpected = false;

  const sockets = new Set<net.Socket>();
  const server = net.createServer((socket) => {
    sockets.add(socket);
    socket.once("close", () => sockets.delete(socket));
    const decoder = new LineFrameDecoder(1024 * 1024);
    socket.on("data", (chunk: Buffer) => {
      for (const line of decoder.push(chunk)) {
        if (line.trim().length === 0) {
          continue;
        }
        rawLines.push(line);
        const raw = JSON.parse(line) as { readonly op?: string };
        if (respondUnexpected) {
          socket.write('{"status":"ok"}\n');
          continue;
        }
        if (raw.op === "clock_now") {
          socket.write(`{"status":"clock","now_us":${currentUs}}\n`);
        } else if (raw.op === "advance_clock") {
          if (line.includes(`"delta_us":10`)) {
            currentUs += 10n;
          }
          socket.write(`{"status":"clock","now_us":${currentUs}}\n`);
        } else if (raw.op === "register" || raw.op === "shutdown") {
          socket.write('{"status":"ok"}\n');
          if (raw.op === "shutdown") {
            socket.end();
          }
        }
      }
    });
  });

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert(address !== null && typeof address === "object");

  const rpc = await ControlRpcClient.connect("127.0.0.1", address.port);
  try {
    const worker = new Worker(2, rpc);
    assert.equal(worker.virtualClockSearchPathSql(), VIRTUAL_CLOCK_SEARCH_PATH_SQL);

    assert.equal(await rpc.clockNow(), MAX_SIM_TIMESTAMP_MICROS - 10n);
    assert.equal(await rpc.advanceClock(0), MAX_SIM_TIMESTAMP_MICROS - 10n);
    assert.equal(await worker.advanceClock(10), MAX_SIM_TIMESTAMP_MICROS);
    assert.equal(await worker.clockNow(), MAX_SIM_TIMESTAMP_MICROS);
    assert.equal(await rpc.advanceClock(maxU64, 5), MAX_SIM_TIMESTAMP_MICROS);

    assert.deepEqual(rawLines, [
      '{"op":"clock_now"}',
      '{"op":"advance_clock","delta_us":0}',
      '{"op":"advance_clock","worker":2,"delta_us":10}',
      '{"op":"clock_now"}',
      '{"op":"advance_clock","worker":5,"delta_us":18446744073709551615}',
    ]);

    await assert.rejects(
      () => worker.advanceClock(Number.MAX_SAFE_INTEGER + 1),
      (err: unknown) => err instanceof ParseError && err.field === "deltaUs",
    );
    await assert.rejects(
      () => rpc.advanceClock(-1),
      (err: unknown) => err instanceof ParseError && err.field === "deltaUs",
    );

    respondUnexpected = true;
    await assert.rejects(
      () => rpc.clockNow(),
      (err: unknown) => err instanceof ControlRpcError && err.code === "UNEXPECTED_STATUS",
    );
    await assert.rejects(
      () => worker.advanceClock(1),
      (err: unknown) => err instanceof ControlRpcError && err.code === "UNEXPECTED_STATUS",
    );
  } finally {
    rpc.close();
    await new Promise<void>((resolve) => {
      for (const s of sockets) {
        s.destroy();
      }
      server.close(() => resolve());
    });
  }
});

test("clockInitialUs and clockStepUs flags work for 0, bigint max, and reject invalid values across sidecar and all 6 runners", () => {
  const upstreamStr = "postgres://postgres@127.0.0.1:5432/db";
  const upstreamEp = parsePostgresEndpoint(upstreamStr);
  const maxU64 = 18_446_744_073_709_551_615n;

  type ClockOpts = {
    readonly clockInitialUs?: number | bigint;
    readonly clockStepUs?: number | bigint;
  };

  const builders: readonly {
    readonly name: string;
    readonly build: (opts: ClockOpts) => readonly string[];
  }[] = [
    {
      name: "sidecar:proxy",
      build: (opts) => buildSidecarArgs({ kind: "proxy", upstream: upstreamEp, ...opts }),
    },
    {
      name: "sidecar:replay",
      build: (opts) =>
        buildSidecarArgs({ kind: "replay", tracePath: "t.trace", upstream: upstreamEp, ...opts }),
    },
    {
      name: "explore",
      build: (opts) => buildExploreArgs(["node", "app.js"], { upstream: upstreamStr, ...opts }),
    },
    {
      name: "sweep",
      build: (opts) => buildSweepArgs(["node", "app.js"], { upstream: upstreamStr, ...opts }),
    },
    {
      name: "fuzz",
      build: (opts) => buildFuzzArgs(["node", "app.js"], { upstream: upstreamStr, ...opts }),
    },
    {
      name: "shrink",
      build: (opts) =>
        buildShrinkArgs("t.trace", ["node", "app.js"], { upstream: upstreamStr, ...opts }),
    },
    {
      name: "replay",
      build: (opts) =>
        buildReplayArgs("t.trace", ["node", "app.js"], { upstream: upstreamStr, ...opts }),
    },
    {
      name: "verify",
      build: (opts) =>
        buildVerifyArgs("./traces", ["node", "app.js"], { upstream: upstreamStr, ...opts }),
    },
  ];

  for (const builder of builders) {
    // Omitted by default.
    const defaultArgs = builder.build({});
    assert(!defaultArgs.includes("--clock-initial-us"), `${builder.name} omitted initial`);
    assert(!defaultArgs.includes("--clock-step-us"), `${builder.name} omitted step`);

    // 0 (number) must be emitted, not skipped as falsy.
    const zeroArgs = builder.build({ clockInitialUs: 0, clockStepUs: 0 });
    const zInitIdx = zeroArgs.indexOf("--clock-initial-us");
    const zStepIdx = zeroArgs.indexOf("--clock-step-us");
    assert(zInitIdx >= 0, `${builder.name} should emit --clock-initial-us 0`);
    assert.equal(zeroArgs[zInitIdx + 1], "0");
    assert(zStepIdx >= 0, `${builder.name} should emit --clock-step-us 0`);
    assert.equal(zeroArgs[zStepIdx + 1], "0");

    // Full-range bigint values must be emitted verbatim.
    const maxArgs = builder.build({
      clockInitialUs: MAX_SIM_TIMESTAMP_MICROS,
      clockStepUs: maxU64,
    });
    assert.equal(maxArgs[maxArgs.indexOf("--clock-initial-us") + 1], "253402300799999999");
    assert.equal(maxArgs[maxArgs.indexOf("--clock-step-us") + 1], "18446744073709551615");

    // Invalid values rejected with ParseError.
    assert.throws(
      () => builder.build({ clockInitialUs: -1 }),
      (err: unknown) => err instanceof ParseError && err.field === "clockInitialUs",
      `${builder.name} rejects negative clockInitialUs`,
    );
    assert.throws(
      () => builder.build({ clockInitialUs: MAX_SIM_TIMESTAMP_MICROS + 1n }),
      (err: unknown) => err instanceof ParseError && err.field === "clockInitialUs",
      `${builder.name} rejects overflow clockInitialUs`,
    );
    assert.throws(
      () => builder.build({ clockInitialUs: Number(MAX_SIM_TIMESTAMP_MICROS) }),
      (err: unknown) => err instanceof ParseError && err.field === "clockInitialUs",
      `${builder.name} rejects unsafe number clockInitialUs`,
    );
    assert.throws(
      () => builder.build({ clockStepUs: -1 }),
      (err: unknown) => err instanceof ParseError && err.field === "clockStepUs",
      `${builder.name} rejects negative clockStepUs`,
    );
    assert.throws(
      () => builder.build({ clockStepUs: maxU64 + 1n }),
      (err: unknown) => err instanceof ParseError && err.field === "clockStepUs",
      `${builder.name} rejects overflow clockStepUs`,
    );
    assert.throws(
      () => builder.build({ clockStepUs: Number.MAX_SAFE_INTEGER + 1 }),
      (err: unknown) => err instanceof ParseError && err.field === "clockStepUs",
      `${builder.name} rejects unsafe number clockStepUs`,
    );
  }
});

test("parseUpstreamTlsMode, TLS flag emission, and boundary checks across sidecar and all 6 runners", () => {
  assert.equal(parseUpstreamTlsMode, parseUpstreamTlsModeProtocol);

  const modes: readonly UpstreamTlsMode[] = ["disabled", "require", "verify_ca", "verify_full"];
  for (const mode of modes) {
    const parsed: ProtocolUpstreamTlsMode = parseUpstreamTlsMode(mode);
    assert.equal(parsed, mode);
  }

  for (const bad of [
    "",
    "Disabled",
    "verify-ca",
    "verify-full",
    "prefer",
    "allow",
    " verify_full",
    "verify_full ",
    123,
    null,
    undefined,
    true,
  ]) {
    assert.throws(
      () => parseUpstreamTlsMode(bad),
      (err: unknown) => err instanceof ParseError && err.field === "upstreamTls",
      `expected ParseError for ${String(bad)}`,
    );
  }
  assert.throws(
    () => parseUpstreamTlsMode("invalid", "customTls"),
    (err: unknown) => err instanceof ParseError && err.field === "customTls",
  );

  const upstreamStr = "postgres://postgres@127.0.0.1:5432/db";
  const upstreamEp = parsePostgresEndpoint(upstreamStr);

  type TlsOpts = {
    readonly upstreamTls?: UpstreamTlsMode;
    readonly upstreamCaCert?: string;
    readonly clientTlsCert?: string;
    readonly clientTlsKey?: string;
  };

  const builders: readonly {
    readonly name: string;
    readonly build: (opts: TlsOpts) => readonly string[];
  }[] = [
    {
      name: "sidecar:proxy",
      build: (opts) => buildSidecarArgs({ kind: "proxy", upstream: upstreamEp, ...opts }),
    },
    {
      name: "sidecar:replay",
      build: (opts) =>
        buildSidecarArgs({ kind: "replay", tracePath: "t.trace", upstream: upstreamEp, ...opts }),
    },
    {
      name: "explore",
      build: (opts) => buildExploreArgs(["node", "app.js"], { upstream: upstreamStr, ...opts }),
    },
    {
      name: "sweep",
      build: (opts) => buildSweepArgs(["node", "app.js"], { upstream: upstreamStr, ...opts }),
    },
    {
      name: "fuzz",
      build: (opts) => buildFuzzArgs(["node", "app.js"], { upstream: upstreamStr, ...opts }),
    },
    {
      name: "shrink",
      build: (opts) =>
        buildShrinkArgs("t.trace", ["node", "app.js"], { upstream: upstreamStr, ...opts }),
    },
    {
      name: "replay",
      build: (opts) =>
        buildReplayArgs("t.trace", ["node", "app.js"], { upstream: upstreamStr, ...opts }),
    },
    {
      name: "verify",
      build: (opts) =>
        buildVerifyArgs("./traces", ["node", "app.js"], { upstream: upstreamStr, ...opts }),
    },
  ];

  const tlsFlags = [
    "--upstream-tls",
    "--upstream-ca-cert",
    "--client-tls-cert",
    "--client-tls-key",
  ] as const;

  for (const builder of builders) {
    // Omitted by default.
    const defaultArgs = builder.build({});
    for (const flag of tlsFlags) {
      assert(!defaultArgs.includes(flag), `${builder.name} should omit ${flag}`);
    }

    // All valid upstreamTls modes are emitted.
    for (const mode of modes) {
      const args = builder.build({ upstreamTls: mode });
      const idx = args.indexOf("--upstream-tls");
      assert(idx >= 0, `${builder.name} should emit --upstream-tls for ${mode}`);
      assert.equal(args[idx + 1], mode, `${builder.name} --upstream-tls value mismatch`);
      assert(!args.includes("--upstream-ca-cert"));
      assert(!args.includes("--client-tls-cert"));
      assert(!args.includes("--client-tls-key"));
    }

    // CA cert accepted with verify_ca and verify_full.
    for (const mode of ["verify_ca", "verify_full"] as const) {
      const args = builder.build({ upstreamTls: mode, upstreamCaCert: "/etc/ssl/ca.pem" });
      assert.equal(args[args.indexOf("--upstream-tls") + 1], mode);
      assert.equal(args[args.indexOf("--upstream-ca-cert") + 1], "/etc/ssl/ca.pem");
    }

    // Client TLS cert + key accepted together without upstreamTls.
    const clientOnly = builder.build({
      clientTlsCert: "/etc/ssl/server.crt",
      clientTlsKey: "/etc/ssl/server.key",
    });
    assert(!clientOnly.includes("--upstream-tls"));
    assert.equal(clientOnly[clientOnly.indexOf("--client-tls-cert") + 1], "/etc/ssl/server.crt");
    assert.equal(clientOnly[clientOnly.indexOf("--client-tls-key") + 1], "/etc/ssl/server.key");

    // Full combination emits all 4 flags.
    const allArgs = builder.build({
      upstreamTls: "verify_full",
      upstreamCaCert: "/etc/ssl/ca.pem",
      clientTlsCert: "/etc/ssl/server.crt",
      clientTlsKey: "/etc/ssl/server.key",
    });
    assert.equal(allArgs[allArgs.indexOf("--upstream-tls") + 1], "verify_full");
    assert.equal(allArgs[allArgs.indexOf("--upstream-ca-cert") + 1], "/etc/ssl/ca.pem");
    assert.equal(allArgs[allArgs.indexOf("--client-tls-cert") + 1], "/etc/ssl/server.crt");
    assert.equal(allArgs[allArgs.indexOf("--client-tls-key") + 1], "/etc/ssl/server.key");

    // Reject unknown upstreamTls.
    assert.throws(
      () => builder.build({ upstreamTls: "verify-full" as UpstreamTlsMode }),
      (err: unknown) => err instanceof ParseError && err.field === "upstreamTls",
      `${builder.name} rejects unknown upstreamTls`,
    );

    // Reject upstreamCaCert when upstreamTls is omitted, disabled, or require.
    assert.throws(
      () => builder.build({ upstreamCaCert: "/etc/ssl/ca.pem" }),
      (err: unknown) => err instanceof ParseError && err.field === "upstreamCaCert",
      `${builder.name} rejects upstreamCaCert when upstreamTls omitted`,
    );
    assert.throws(
      () => builder.build({ upstreamTls: "disabled", upstreamCaCert: "/etc/ssl/ca.pem" }),
      (err: unknown) => err instanceof ParseError && err.field === "upstreamCaCert",
      `${builder.name} rejects upstreamCaCert when upstreamTls disabled`,
    );
    assert.throws(
      () => builder.build({ upstreamTls: "require", upstreamCaCert: "/etc/ssl/ca.pem" }),
      (err: unknown) => err instanceof ParseError && err.field === "upstreamCaCert",
      `${builder.name} rejects upstreamCaCert when upstreamTls require`,
    );

    // Reject half-specified client TLS cert/key.
    assert.throws(
      () => builder.build({ clientTlsCert: "/etc/ssl/server.crt" }),
      (err: unknown) => err instanceof ParseError && err.field === "clientTlsKey",
      `${builder.name} rejects clientTlsCert without clientTlsKey`,
    );
    assert.throws(
      () => builder.build({ clientTlsKey: "/etc/ssl/server.key" }),
      (err: unknown) => err instanceof ParseError && err.field === "clientTlsCert",
      `${builder.name} rejects clientTlsKey without clientTlsCert`,
    );

    // Reject empty, whitespace-only, non-string, and leading-dash paths.
    for (const badPath of ["", "   ", "-flag.pem", "--flag.pem", 42 as unknown as string]) {
      assert.throws(
        () => builder.build({ upstreamTls: "verify_full", upstreamCaCert: badPath }),
        (err: unknown) => err instanceof ParseError && err.field === "upstreamCaCert",
        `${builder.name} rejects bad upstreamCaCert ${String(badPath)}`,
      );
      assert.throws(
        () => builder.build({ clientTlsCert: badPath, clientTlsKey: "/etc/ssl/server.key" }),
        (err: unknown) => err instanceof ParseError && err.field === "clientTlsCert",
        `${builder.name} rejects bad clientTlsCert ${String(badPath)}`,
      );
      assert.throws(
        () => builder.build({ clientTlsCert: "/etc/ssl/server.crt", clientTlsKey: badPath }),
        (err: unknown) => err instanceof ParseError && err.field === "clientTlsKey",
        `${builder.name} rejects bad clientTlsKey ${String(badPath)}`,
      );
    }
  }
});

test("ProxySidecar.start and ProxySidecar.replay forward TLS flags to the CLI binary", async () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "pgsim-ts-tls-"));
  const argsFile = path.join(tmpDir, "args.json");
  const mock = await startMockRpcServer(() => ({ status: "ok" }));

  try {
    const script = path.join(tmpDir, "mock-pgsim.mjs");
    fs.writeFileSync(
      script,
      `#!/usr/bin/env node
import fs from "node:fs";
fs.writeFileSync(${JSON.stringify(argsFile)}, JSON.stringify(process.argv.slice(2)));
process.stdout.write(JSON.stringify({
  schema_version: 1,
  event: "ready",
  protocol_version: 1,
  pgsim_version: "0.1.0-dev",
  proxy_listen: "127.0.0.1:1",
  rpc_listen: ${JSON.stringify(mock.addr)}
}) + "\\n");
process.stdout.write(JSON.stringify({
  schema_version: 1,
  event: "completed",
  trace: { format_version: 1 },
  observed_sites: [],
  faults_fired: [],
  deadlocks: [],
  choices: [],
  coverage_features: 0,
  duration_ms: 1
}) + "\\n");
setTimeout(() => {}, 10_000);
`,
      { mode: 0o755 },
    );

    const upstream = "postgres://postgres@127.0.0.1:5432/db";
    const proxy = await ProxySidecar.start(upstream, {
      binary: script,
      upstreamTls: "verify_full",
      upstreamCaCert: "/etc/ssl/ca.pem",
      clientTlsCert: "/etc/ssl/server.crt",
      clientTlsKey: "/etc/ssl/server.key",
      startupTimeoutMs: 2_000,
      shutdownTimeoutMs: 200,
    });
    await proxy.close();
    const proxyArgs = JSON.parse(fs.readFileSync(argsFile, "utf8")) as string[];
    assert.equal(proxyArgs[proxyArgs.indexOf("--upstream-tls") + 1], "verify_full");
    assert.equal(proxyArgs[proxyArgs.indexOf("--upstream-ca-cert") + 1], "/etc/ssl/ca.pem");
    assert.equal(proxyArgs[proxyArgs.indexOf("--client-tls-cert") + 1], "/etc/ssl/server.crt");
    assert.equal(proxyArgs[proxyArgs.indexOf("--client-tls-key") + 1], "/etc/ssl/server.key");

    const replaySidecar = await ProxySidecar.replay("/tmp/sample.trace", {
      upstream,
      binary: script,
      upstreamTls: "verify_ca",
      upstreamCaCert: "/etc/ssl/ca.pem",
      clientTlsCert: "/etc/ssl/server.crt",
      clientTlsKey: "/etc/ssl/server.key",
      startupTimeoutMs: 2_000,
      shutdownTimeoutMs: 200,
    });
    await replaySidecar.close();
    const replayArgs = JSON.parse(fs.readFileSync(argsFile, "utf8")) as string[];
    assert.equal(replayArgs[replayArgs.indexOf("--upstream-tls") + 1], "verify_ca");
    assert.equal(replayArgs[replayArgs.indexOf("--upstream-ca-cert") + 1], "/etc/ssl/ca.pem");
    assert.equal(replayArgs[replayArgs.indexOf("--client-tls-cert") + 1], "/etc/ssl/server.crt");
    assert.equal(replayArgs[replayArgs.indexOf("--client-tls-key") + 1], "/etc/ssl/server.key");

    await assert.rejects(
      () =>
        ProxySidecar.start(upstream, {
          binary: script,
          upstreamCaCert: "/etc/ssl/ca.pem",
        }),
      (err: unknown) => err instanceof ParseError && err.field === "upstreamCaCert",
    );
    await assert.rejects(
      () =>
        ProxySidecar.replay("/tmp/sample.trace", {
          upstream,
          binary: script,
          clientTlsCert: "/etc/ssl/server.crt",
        }),
      (err: unknown) => err instanceof ParseError && err.field === "clientTlsKey",
    );
  } finally {
    await mock.close();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});

test("parseExternalFault, parseEffectLabel, and external_step RPC protocol validation", () => {
  assert.equal(parseExternalFault, parseExternalFaultProtocol);
  assert.equal(parseEffectLabel, parseEffectLabelProtocol);
  assert.equal(MAX_EFFECT_LABEL_BYTES, MAX_EFFECT_LABEL_BYTES_PROTOCOL);
  assert.equal(MAX_EFFECT_LABEL_BYTES, MAX_CHECKPOINT_LABEL_BYTES);

  const faults: readonly ExternalFault[] = ["timeout", "unavailable", "ambiguous_outcome"];
  for (const fault of faults) {
    const parsed: ProtocolExternalFault = parseExternalFault(fault);
    assert.equal(parsed, fault);
  }
  for (const bad of [
    "",
    "Timeout",
    "ambiguous-outcome",
    "disconnect",
    " timeout",
    "timeout ",
    123,
    null,
    undefined,
    true,
  ]) {
    assert.throws(
      () => parseExternalFault(bad),
      (err: unknown) => err instanceof ParseError && err.field === "fault",
      `expected ParseError for ${String(bad)}`,
    );
  }
  assert.throws(
    () => parseExternalFault("bad", "customFault"),
    (err: unknown) => err instanceof ParseError && err.field === "customFault",
  );

  const label: ProtocolEffectLabel = parseEffectLabel("charge_stripe");
  const rootLabel: EffectLabel = label;
  assert.equal(rootLabel, "charge_stripe");
  assert.equal(parseEffectLabel("a".repeat(MAX_EFFECT_LABEL_BYTES)).length, MAX_EFFECT_LABEL_BYTES);
  // Multi-byte UTF-8: 43 * 3 = 129 bytes > 128 byte limit; 42 * 3 = 126 bytes fits.
  assert.equal(parseEffectLabel("€".repeat(42)), "€".repeat(42));
  for (const bad of [
    "",
    "a\nb",
    "a\r\nb",
    "a\x00b",
    "a\x1fb",
    "a\x7fb",
    "€".repeat(43),
    "x".repeat(MAX_EFFECT_LABEL_BYTES + 1),
    42 as unknown as string,
  ]) {
    assert.throws(
      () => parseEffectLabel(bad),
      (err: unknown) => err instanceof ParseError && err.field === "label",
      `expected ParseError for effect label ${JSON.stringify(bad)}`,
    );
  }

  // Request parsing and encoding.
  const req = parseRpcRequest({ op: "external_step", worker: 3, label: "send_email" });
  assert.deepEqual(req, { op: "external_step", worker: 3, label: "send_email" });
  assert.equal(
    encodeRpcRequestLine(req),
    '{"op":"external_step","worker":3,"label":"send_email"}\n',
  );
  for (const badReq of [
    { op: "external_step" },
    { op: "external_step", worker: 1 },
    { op: "external_step", label: "x" },
    { op: "external_step", worker: "1", label: "x" },
    { op: "external_step", worker: -1, label: "x" },
    { op: "external_step", worker: 1, label: 123 },
    { op: "external_step", worker: 1, label: "" },
    { op: "external_step", worker: 1, label: "a\nb" },
    { op: "external_step", worker: 1, label: "x".repeat(MAX_EFFECT_LABEL_BYTES + 1) },
    { op: "external_step", worker: 1, label: "x", extra: true },
  ]) {
    assert.throws(() => parseRpcRequest(badReq), ParseError, JSON.stringify(badReq));
  }
  assert.throws(
    () =>
      encodeRpcRequestLine({
        op: "external_step",
        worker: parseWorkerId(1),
        label: "" as EffectLabel,
      }),
    ParseError,
  );

  // Response parsing.
  const proceedOmitted = parseRpcResponse('{"status":"external_step"}') as ExternalStepResponse;
  assert.deepEqual(proceedOmitted, { status: "external_step" });
  assert.equal("fault" in proceedOmitted, false);

  const proceedNull = parseRpcResponse(
    '{"status":"external_step","fault":null}',
  ) as ExternalStepResponse;
  assert.deepEqual(proceedNull, { status: "external_step" });
  assert.equal("fault" in proceedNull, false);

  for (const fault of faults) {
    const parsed = parseRpcResponse(
      JSON.stringify({ status: "external_step", fault }),
    ) as ExternalStepResponse;
    assert.deepEqual(parsed, { status: "external_step", fault });
  }

  for (const badLine of [
    '{"status":"external_step","fault":"disconnect"}',
    '{"status":"external_step","fault":""}',
    '{"status":"external_step","fault":123}',
    '{"status":"external_step","fault":false}',
    '{"status":"external_step","fault":"timeout","extra":1}',
    '{"status":"external_step","extra":true}',
  ]) {
    assert.throws(
      () => parseRpcResponse(badLine),
      (err: unknown) => err instanceof ControlRpcError && err.code === "INVALID_RESPONSE",
      `expected INVALID_RESPONSE for ${badLine}`,
    );
  }
});

test("ControlRpcClient and Worker support externalStep", async () => {
  const outcomes: Array<ExternalFault | undefined> = [
    undefined,
    "timeout",
    "unavailable",
    "ambiguous_outcome",
  ];
  let idx = 0;
  let respondUnexpected = false;
  let respondError = false;

  const mock = await startMockRpcServer((req) => {
    if (req.op === "external_step") {
      if (respondUnexpected) {
        return { status: "ok" };
      }
      if (respondError) {
        return { status: "error", message: "external step rejected" };
      }
      const fault = outcomes[idx % outcomes.length];
      idx += 1;
      return fault === undefined
        ? { status: "external_step" }
        : { status: "external_step", fault };
    }
    return { status: "ok" };
  });

  try {
    const rpc = await ControlRpcClient.fromAddr(mock.addr);
    try {
      const worker = new Worker(2, rpc);

      assert.equal(await rpc.externalStep(1, "charge_stripe"), undefined);
      assert.equal(await worker.externalStep("charge_stripe"), "timeout");
      assert.equal(await rpc.externalStep(parseWorkerId(3), parseEffectLabel("send_email")), "unavailable");
      assert.equal(await worker.externalStep("webhook_notify"), "ambiguous_outcome");

      assert.deepEqual(mock.rawRequests, [
        { op: "external_step", worker: 1, label: "charge_stripe" },
        { op: "external_step", worker: 2, label: "charge_stripe" },
        { op: "external_step", worker: 3, label: "send_email" },
        { op: "external_step", worker: 2, label: "webhook_notify" },
      ]);

      await assert.rejects(
        () => worker.externalStep(""),
        (err: unknown) => err instanceof ParseError && err.field === "label",
      );
      await assert.rejects(
        () => worker.externalStep("bad\x00label"),
        (err: unknown) => err instanceof ParseError && err.field === "label",
      );
      await assert.rejects(
        () => rpc.externalStep(-1, "charge_stripe"),
        (err: unknown) => err instanceof ParseError && err.field === "workerId",
      );
      await assert.rejects(
        () => rpc.externalStep(1, "€".repeat(43)),
        (err: unknown) => err instanceof ParseError && err.field === "label",
      );

      respondError = true;
      await assert.rejects(
        () => worker.externalStep("charge_stripe"),
        (err: unknown) =>
          err instanceof ControlRpcError &&
          err.code === "RPC_ERROR" &&
          err.message.includes("external step rejected"),
      );

      respondError = false;
      respondUnexpected = true;
      await assert.rejects(
        () => rpc.externalStep(1, "charge_stripe"),
        (err: unknown) => err instanceof ControlRpcError && err.code === "UNEXPECTED_STATUS",
      );
      await assert.rejects(
        () => worker.externalStep("charge_stripe"),
        (err: unknown) => err instanceof ControlRpcError && err.code === "UNEXPECTED_STATUS",
      );
    } finally {
      rpc.close();
    }
  } finally {
    await mock.close();
  }
});

test("externalFaults flag emission and validation across sidecar and all 6 runners", () => {
  assert.deepEqual(parseExternalFaultSpecs([]), []);
  const validSpecs = [
    "w1:stripe:charge:0:timeout",
    "1:0:unavailable",
    "w2:refund:3:ambiguous_outcome",
  ];
  for (const spec of validSpecs) {
    assert.equal(parseExternalFaultSpec(spec), spec);
  }
  assert.deepEqual(parseExternalFaultSpecs(validSpecs), validSpecs);
  assert.deepEqual(parseExternalFaultSpecs(["1:0:timeout", "w2:charge:1:unavailable"]), [
    "1:0:timeout",
    "w2:charge:1:unavailable",
  ]);
  assert.throws(
    () => parseExternalFaultSpecs("1:0:timeout"),
    (err: unknown) => err instanceof ParseError && err.field === "externalFaults",
  );
  const malformedSpecs = [
    "",
    "   ",
    "-1:0:timeout",
    "--fault",
    "bogus",
    "1:0:unknown",
    "1:-1:timeout",
    "w1::0:timeout",
    "4294967296:0:timeout",
    "1:4294967296:timeout",
    "+1:0:timeout",
  ];
  for (const bad of [...malformedSpecs, 42 as unknown as string]) {
    assert.throws(
      () => parseExternalFaultSpecs([bad]),
      (err: unknown) => err instanceof ParseError && err.field === "externalFaults",
      `expected ParseError for ${String(bad)}`,
    );
  }

  const upstreamStr = "postgres://postgres@127.0.0.1:5432/db";
  const upstreamEp = parsePostgresEndpoint(upstreamStr);
  type ExternalFaultOpts = { readonly externalFaults?: readonly string[] };

  const builders: readonly {
    readonly name: string;
    readonly build: (opts: ExternalFaultOpts) => readonly string[];
  }[] = [
    {
      name: "sidecar:proxy",
      build: (opts) => buildSidecarArgs({ kind: "proxy", upstream: upstreamEp, ...opts }),
    },
    {
      name: "sidecar:replay",
      build: (opts) =>
        buildSidecarArgs({ kind: "replay", tracePath: "t.trace", upstream: upstreamEp, ...opts }),
    },
    {
      name: "explore",
      build: (opts) => buildExploreArgs(["node", "app.js"], { upstream: upstreamStr, ...opts }),
    },
    {
      name: "sweep",
      build: (opts) => buildSweepArgs(["node", "app.js"], { upstream: upstreamStr, ...opts }),
    },
    {
      name: "fuzz",
      build: (opts) => buildFuzzArgs(["node", "app.js"], { upstream: upstreamStr, ...opts }),
    },
    {
      name: "shrink",
      build: (opts) =>
        buildShrinkArgs("t.trace", ["node", "app.js"], { upstream: upstreamStr, ...opts }),
    },
    {
      name: "replay",
      build: (opts) =>
        buildReplayArgs("t.trace", ["node", "app.js"], { upstream: upstreamStr, ...opts }),
    },
    {
      name: "verify",
      build: (opts) =>
        buildVerifyArgs("./traces", ["node", "app.js"], { upstream: upstreamStr, ...opts }),
    },
  ];

  const extractExternalFaults = (args: readonly string[]): string[] => {
    const out: string[] = [];
    for (let i = 0; i < args.length; i += 1) {
      if (args[i] === "--external-fault") {
        assert(i + 1 < args.length, "missing value after --external-fault");
        out.push(args[i + 1]!);
      }
    }
    return out;
  };

  for (const builder of builders) {
    assert.deepEqual(
      extractExternalFaults(builder.build({})),
      [],
      `${builder.name} omits --external-fault by default`,
    );
    assert.deepEqual(
      extractExternalFaults(builder.build({ externalFaults: [] })),
      [],
      `${builder.name} omits --external-fault for empty array`,
    );
    const specs = ["1:0:timeout", "w2:charge_stripe:1:ambiguous_outcome"];
    assert.deepEqual(
      extractExternalFaults(builder.build({ externalFaults: specs })),
      specs,
      `${builder.name} emits repeated --external-fault flags in order`,
    );

    for (const bad of [
      "",
      "   ",
      "-1:0:timeout",
      "--foo",
      "bogus",
      "1:0:unknown",
      "1:-1:timeout",
      "w1::0:timeout",
      "4294967296:0:timeout",
      "1:4294967296:timeout",
      "+1:0:timeout",
    ]) {
      assert.throws(
        () => builder.build({ externalFaults: ["1:0:timeout", bad] }),
        (err: unknown) => err instanceof ParseError && err.field === "externalFaults",
        `${builder.name} rejects bad externalFaults entry ${JSON.stringify(bad)}`,
      );
    }
  }
});

test("ProxySidecar.start and ProxySidecar.replay forward externalFaults flags", async () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "pgsim-ts-ext-"));
  const argsFile = path.join(tmpDir, "args.json");
  const mock = await startMockRpcServer(() => ({ status: "ok" }));

  try {
    const script = path.join(tmpDir, "mock-pgsim.mjs");
    fs.writeFileSync(
      script,
      `#!/usr/bin/env node
import fs from "node:fs";
fs.writeFileSync(${JSON.stringify(argsFile)}, JSON.stringify(process.argv.slice(2)));
process.stdout.write(JSON.stringify({
  schema_version: 1,
  event: "ready",
  protocol_version: 1,
  pgsim_version: "0.1.0-dev",
  proxy_listen: "127.0.0.1:1",
  rpc_listen: ${JSON.stringify(mock.addr)}
}) + "\\n");
process.stdout.write(JSON.stringify({
  schema_version: 1,
  event: "completed",
  trace: { format_version: 1 },
  observed_sites: [],
  faults_fired: [],
  deadlocks: [],
  choices: [],
  coverage_features: 0,
  duration_ms: 1
}) + "\\n");
setTimeout(() => {}, 10_000);
`,
      { mode: 0o755 },
    );

    const upstream = "postgres://postgres@127.0.0.1:5432/db";
    const specs = ["1:0:timeout", "w2:charge:0:unavailable"];

    const proxy = await ProxySidecar.start(upstream, {
      binary: script,
      externalFaults: specs,
      startupTimeoutMs: 2_000,
      shutdownTimeoutMs: 200,
    });
    await proxy.close();
    const proxyArgs = JSON.parse(fs.readFileSync(argsFile, "utf8")) as string[];
    const proxyFlags = proxyArgs.flatMap((arg, i) =>
      arg === "--external-fault" ? [proxyArgs[i + 1]] : [],
    );
    assert.deepEqual(proxyFlags, specs);

    const replaySidecar = await ProxySidecar.replay("/tmp/sample.trace", {
      upstream,
      binary: script,
      externalFaults: specs,
      startupTimeoutMs: 2_000,
      shutdownTimeoutMs: 200,
    });
    await replaySidecar.close();
    const replayArgs = JSON.parse(fs.readFileSync(argsFile, "utf8")) as string[];
    const replayFlags = replayArgs.flatMap((arg, i) =>
      arg === "--external-fault" ? [replayArgs[i + 1]] : [],
    );
    assert.deepEqual(replayFlags, specs);

    await assert.rejects(
      () =>
        ProxySidecar.start(upstream, {
          binary: script,
          externalFaults: ["-bad"],
        }),
      (err: unknown) => err instanceof ParseError && err.field === "externalFaults",
    );
    await assert.rejects(
      () =>
        ProxySidecar.replay("/tmp/sample.trace", {
          upstream,
          binary: script,
          externalFaults: [""],
        }),
      (err: unknown) => err instanceof ParseError && err.field === "externalFaults",
    );
  } finally {
    await mock.close();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});
