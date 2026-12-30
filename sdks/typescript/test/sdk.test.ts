import assert from "node:assert/strict";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import test from "node:test";

import {
  CLI_SCHEMA_VERSION,
  ControlRpcClient,
  ControlRpcError,
  DEFAULT_MAX_LINE_BYTES,
  DEFAULT_RPC_TIMEOUT_MS,
  DEFAULT_SHUTDOWN_TIMEOUT_MS,
  DEFAULT_STARTUP_TIMEOUT_MS,
  Harness,
  LineFrameDecoder,
  MAX_CHECKPOINT_LABEL_BYTES,
  PROTOCOL_VERSION,
  ParseError,
  ProxySidecar,
  SidecarError,
  Worker,
  buildSidecarArgs,
  choiceRange,
  encodeRpcRequestLine,
  explore,
  formatHostPort,
  formatPostgresEndpoint,
  isWorkerActive,
  parseActiveWorkers,
  parseCheckpointLabel,
  parseChoiceDomain,
  parseHarnessEnv,
  parseHostPort,
  parsePostgresEndpoint,
  parseRpcRequest,
  parseRpcResponse,
  parseSidecarEvent,
  parseStepIndex,
  parseWorkerId,
  platformPackageName,
  resolveBinary,
  rewriteEndpointWithAppName,
  rewritePostgresEndpoint,
  sweep,
  workerApplicationName,
} from "../src/index.ts";
import type { RpcRequest } from "../src/index.ts";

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

      const noEndpointWorker = new Worker(8, rpc, {
        proxyUrl: "postgres://postgres@127.0.0.1:5432/app",
      });
      assert.throws(() => noEndpointWorker.url, ParseError);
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

test("explore and sweep runners handle args, domain failures, invalid JSON, errors, and timeouts", async () => {
  await assert.rejects(
    () => explore([], { upstream: "postgres://postgres@127.0.0.1:5432/db" }),
    ParseError,
  );
  await assert.rejects(
    () => explore(["true"], { upstream: "http://not-postgres/db" }),
    ParseError,
  );
  await assert.rejects(
    () => explore(["true"], { upstream: "postgres://postgres@127.0.0.1:5432/db", maxChoiceRuns: 0 }),
    ParseError,
  );
  await assert.rejects(
    () => sweep(["true"], { upstream: "postgres://postgres@127.0.0.1:5432/db", sampling: "bad" as never }),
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
  status: "all_passed",
  duration_ms: 12,
  runs_executed: 4,
  pruned_branches: 1,
  diverged_branches: 0,
  choices: [],
  observed_site_count: 6,
  deadlocks: [],
  coverage_features: 3
}));`,
    );
    const expPass = await explore(["node", "app.js"], {
      binary: explorePassScript,
      upstream: "postgres://postgres@127.0.0.1:5432/db",
      resetSql: "TRUNCATE t;",
      maxChoiceRuns: 1,
      maxDporRuns: 16,
    });
    assert.equal(expPass.ok, true);
    assert.equal(expPass.exitCode, 0);
    assert.equal(expPass.status, "all_passed");
    assert.equal(expPass.runsExecuted, 4);
    assert.equal(expPass.prunedBranches, 1);
    assert.equal(expPass.observedSiteCount, 6);
    const recordedExploreArgs = JSON.parse(fs.readFileSync(argsFile, "utf8")) as string[];
    assert.deepEqual(recordedExploreArgs, [
      "explore",
      "--max-choice-runs",
      "1",
      "--max-dpor-runs",
      "16",
      "--upstream",
      "postgres://postgres@127.0.0.1:5432/db",
      "--reset-sql",
      "TRUNCATE t;",
      "--json",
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
  status: "failure_found",
  duration_ms: 20,
  runs_executed: 2,
  run_index: 1,
  reason: "lost update",
  choices: [],
  observed_site_count: 5,
  deadlocks: [[1, 2]],
  coverage_features: 4
}));
process.exitCode = 1;`,
    );
    const expFail = await explore(["node", "app.js"], {
      binary: exploreFailScript,
      upstream: "postgres://postgres@127.0.0.1:5432/db",
    });
    assert.equal(expFail.ok, false);
    assert.equal(expFail.exitCode, 1);
    assert.equal(expFail.status, "failure_found");
    assert.equal(expFail.reason, "lost update");
    assert.equal(expFail.runIndex, 1);
    assert.deepEqual(expFail.deadlocks, [[1, 2]]);

    const sweepFailScript = makeScript(
      "sweep-fail.mjs",
      `import fs from "node:fs";
fs.writeFileSync(${JSON.stringify(argsFile)}, JSON.stringify(process.argv.slice(2)));
process.stdout.write(JSON.stringify({
  schema_version: 1,
  command: "sweep",
  outcome: "failure_found",
  status: "failure_found",
  duration_ms: 15,
  faults_tested: 1,
  reason: "duplicate ledger entry",
  fault: { worker: 1, site_index: 2, kind: "AmbiguousCommit" },
  observed_site_count: 3,
  faults_fired: [{ worker: 1, site_index: 2, kind: "AmbiguousCommit" }],
  deadlocks: [],
  coverage_features: 2
}));
process.exitCode = 1;`,
    );
    const swFail = await sweep(["node", "app.js"], {
      binary: sweepFailScript,
      upstream: "postgres://postgres@127.0.0.1:5432/db",
      faultKinds: ["ambiguous_commit"],
      siteKinds: ["commit_boundary"],
      includeTxControl: true,
      resetSql: "TRUNCATE t;",
    });
    assert.equal(swFail.ok, false);
    assert.equal(swFail.exitCode, 1);
    assert.equal(swFail.status, "failure_found");
    assert.equal(swFail.faultsTested, 1);
    assert.equal(swFail.reason, "duplicate ledger entry");
    assert.equal(swFail.faultsFired.length, 1);
    const recordedSweepArgs = JSON.parse(fs.readFileSync(argsFile, "utf8")) as string[];
    assert(recordedSweepArgs.includes("--include-tx-control"));
    assert(recordedSweepArgs.includes("--fault-kind"));
    assert(recordedSweepArgs.includes("ambiguous_commit"));
    assert(recordedSweepArgs.includes("--site-kind"));
    assert(recordedSweepArgs.includes("commit_boundary"));
    assert(recordedSweepArgs.includes("--json"));

    const sweepNoTxScript = makeScript(
      "sweep-notx.mjs",
      `import fs from "node:fs";
fs.writeFileSync(${JSON.stringify(argsFile)}, JSON.stringify(process.argv.slice(2)));
process.stdout.write(JSON.stringify({
  schema_version: 1,
  command: "sweep",
  outcome: "all_passed",
  status: "all_passed",
  duration_ms: 5,
  faults_tested: 2,
  observed_site_count: 2,
  faults_fired: [],
  deadlocks: [],
  coverage_features: 1
}));`,
    );
    const swPass = await sweep(["node", "app.js"], {
      binary: sweepNoTxScript,
      upstream: "postgres://postgres@127.0.0.1:5432/db",
    });
    assert.equal(swPass.ok, true);
    const recordedNoTxArgs = JSON.parse(fs.readFileSync(argsFile, "utf8")) as string[];
    assert(!recordedNoTxArgs.includes("--include-tx-control"));

    const badJsonScript = makeScript("bad-json.mjs", `process.stdout.write("not-json");`);
    await assert.rejects(
      () =>
        explore(["true"], {
          binary: badJsonScript,
          upstream: "postgres://postgres@127.0.0.1:5432/db",
        }),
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
      () =>
        sweep(["true"], {
          binary: errEnvScript,
          upstream: "postgres://postgres@127.0.0.1:5432/db",
        }),
      (err: unknown) =>
        err instanceof SidecarError && err.code === "PROCESS_EXITED" && err.errorCode === "invalid_arg",
    );

    await assert.rejects(
      () =>
        explore(["true"], {
          binary: path.join(tmpDir, "does-not-exist"),
          upstream: "postgres://postgres@127.0.0.1:5432/db",
        }),
      (err: unknown) => err instanceof SidecarError && err.code === "STARTUP_FAILED",
    );

    const hangScript = makeScript("hang.mjs", `setTimeout(() => {}, 30000);`);
    await assert.rejects(
      () =>
        sweep(["true"], {
          binary: hangScript,
          upstream: "postgres://postgres@127.0.0.1:5432/db",
          timeoutMs: 80,
        }),
      (err: unknown) => err instanceof SidecarError && err.code === "PROCESS_EXITED",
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
    seed: 7,
    faultPolicy: "strict",
    resetSql: "TRUNCATE t;",
  });
  assert.equal(proxyArgs[0], "proxy");
  assert(proxyArgs.includes("--seed"));
  assert(proxyArgs.includes("--fault-policy"));
  assert(proxyArgs.includes("strict"));

  const replayArgs = buildSidecarArgs({
    kind: "replay",
    tracePath: "/tmp/sample.trace",
    upstream,
    divergence: "fallback",
    resetSql: "TRUNCATE t;",
  });
  assert.equal(replayArgs[0], "replay");
  assert.equal(replayArgs[1], "/tmp/sample.trace");
  assert(replayArgs.includes("--divergence"));
  assert(replayArgs.includes("fallback"));

  await assert.rejects(() => ProxySidecar.start("http://bad-url"), ParseError);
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

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "pgsim-ts-wave4c-"));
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
    const sidecar = await ProxySidecar.start("postgres://postgres@127.0.0.1:5432/db", {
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
