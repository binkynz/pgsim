# `spec/`

Shared wire contracts, generated JSON Schemas, and golden test vectors that keep the Rust CLI/proxy and every language SDK in sync.

| Path | Contents |
| --- | --- |
| `protocol.md` | Readable reference for env vars, exit codes, URL rewriting, Control RPC, `.trace` v1, and CLI envelopes. |
| `constants.json` | Protocol versions, limits, exit codes, and environment variable names. |
| `schemas/trace.v1.schema.json` | JSON Schema for `.trace` v1 files. |
| `schemas/control-rpc.v1.schema.json` | JSON Schema for Control RPC messages. |
| `schemas/cli-output.v1.schema.json` | JSON Schema for CLI JSON envelopes and NDJSON events. |
| `vectors/*.json` | Golden test vectors for envelopes, RPC framing, `PGSIM_WORKERS`, and URL rewriting. |

## Regenerating Schemas

Schemas are generated directly from the Rust wire types using `schemars`:

```sh
PGSIM_UPDATE_SCHEMAS=1 cargo test -p pgsim-cli --all-features --test cli schema
```

Running the same test without `PGSIM_UPDATE_SCHEMAS` fails if checked-in schemas drift from the Rust code.
