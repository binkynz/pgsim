# pgsim-core

Sans-IO simulation engine for `pgsim`.

This crate is the deterministic brain behind every `pgsim` run. Given the same seed, worker registrations, and observed lock activity, it makes the exact same scheduling, fault, clock, and shrinking decisions on every machine.

## Guarantees

- **Strictly deterministic:** `#![forbid(unsafe_code)]` with zero async, network, clock, or OS-RNG dependencies.
- **Seed-driven state:** Uses explicit seeds and ordered collections (`BTreeMap` / `BTreeSet`) so replays never drift across runs.

## What It Handles

- **Scheduling & exploration:** Coordinates step ordering, detects wait-for deadlocks, and powers bounded-preemption scheduling (PCT), lock-driven DPOR (including relation locks, advisory locks, and external effect labels), `any()` choice trees, and coverage-guided fuzzing.
- **Faults & virtual time:** Models SQL error injection, ambiguous commits, disconnects, outbound external-effect faults, and a deterministic virtual SQL clock.
- **Traces & shrinking:** Reads and writes redacted `.trace` v1 files (no credentials or raw SQL parameters), renders text and Markdown timelines, computes structural diffs, and minimizes failing runs with 4-stage delta debugging (`faults -> preemptions -> choices -> workers`).

See [`spec/README.md`](../../spec/README.md) for the `.trace` v1 JSON Schema and conformance vectors.
