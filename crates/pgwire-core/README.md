# pgwire-core

Sans-IO PostgreSQL v3.0/v3.2 wire-protocol codec and session state tracker.

`pgsim` needs to know where queries start and finish, whether a connection is inside a transaction, and when a `COMMIT` completes, all from raw bytes on the wire. `pgwire-core` parses message envelopes and tracks session state cleanly so the proxy can intercept traffic without doing I/O or decoding every application row value.

## Guarantees & Boundaries

- **Pure and safe:** `#![forbid(unsafe_code)]`, zero-copy borrowed views, and no async, network, clock, or OS-RNG dependencies.
- **Protocol-accurate state:** Walks `Handshake -> Authenticating -> Session`, including mixed simple and extended query pipelining and server-reported transaction status.
- **Envelope-only by design:** Focuses on framing and session boundaries; it does not decode full `DataRow` payloads or perform TLS termination itself (TLS lives in `pgsim-proxy`).
