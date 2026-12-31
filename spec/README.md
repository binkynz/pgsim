# `spec/`

Machine-readable wire contracts, generated JSON Schemas, and conformance test vectors shared by the Rust CLI/proxy and external language SDKs.

## Layout

| Path | Contents |
| --- | --- |
| `protocol.md` | Human-readable summary of env vars, exit codes, URL rewriting, Control RPC, `.trace` v1, and CLI JSON envelopes. |
| `constants.json` | Protocol versions, limits, exit codes, and environment variable definitions. |
| `schemas/trace.v1.schema.json` | Generated JSON Schema for `.trace` v1 (`pgsim_core::trace::Trace`). |
| `schemas/control-rpc.v1.schema.json` | Generated JSON Schema for Control RPC messages (`RpcRequest` / `RpcResponse`). |
| `schemas/cli-output.v1.schema.json` | Generated JSON Schema for CLI JSON envelopes and NDJSON streaming events. |
| `vectors/cli-envelopes.json` | Golden v1 CLI response envelopes and streaming events verified by Rust tests. |
| `vectors/rpc-framing.json` | Golden v1 Control RPC request/response messages verified by Rust and SDK tests. |
| `vectors/env-parse.json` | Conformance vectors for `PGSIM_WORKERS` parsing. |
| `vectors/url-rewrite.json` | Conformance vectors for host/port parsing and PostgreSQL URL rewriting. |

## Regenerating Schemas

Schemas under `spec/schemas/` are generated directly from the Rust wire types using `schemars` (behind the optional `schema` Cargo feature):

```sh
PGSIM_UPDATE_SCHEMAS=1 cargo test -p pgsim-cli --all-features --test cli schema
```

Without `PGSIM_UPDATE_SCHEMAS`, the `schema` test suite fails if checked-in schemas drift from the Rust types.
