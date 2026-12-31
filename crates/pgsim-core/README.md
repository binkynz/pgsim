# pgsim-core

Sans-IO deterministic scheduling, exploration, fault injection, tracing, and shrinking engine for `pgsim`.

Given the same seed, observed lock footprints, and worker registrations, `pgsim-core` produces identical scheduling decisions and fault plans across hosts and runs.

## Guarantees

- `#![forbid(unsafe_code)]` with zero async, network, wall-clock, or OS-RNG dependencies (`ci/dag.sh`, `clippy.toml`).
- Deterministic state built exclusively from explicit `Seed` values and ordered collections (`BTreeMap` / `BTreeSet`).

## Capabilities

- **Coordination (`coordinator`, `lock_graph`):** Step scheduling, wait-for cycle detection, cascade wakeup drains, and teardown barriers.
- **Policies (`policy`, `choice`, `observer`):** PCT bounded preemptions (`PctOptions`), lock-driven DPOR (`DporExplorer` with `AccessFootprint` covering relation and advisory lock footprints, and `diverged_branches()`), bounded `any()` choice trees (`ChoiceTree`, `ChoiceTape`), and wire-coverage-guided evolutionary search (`CoverageCollector`, `CoverageExplorer`, `FuzzFaults`).
- **Faults (`fault`):** Non-empty `FaultSet` bitset, declarative `FaultRule`, `SiteFilter`, `SweepLimit` (`Exhaustive`, `Sample`), `SamplingStrategy` (`Uniform`, `Prefix`), `SweepFilter`, and fault kinds (`AmbiguousCommit`, `40001`, `40P01`, `55P03`, `57014`, `25006`, `Disconnect`). `SqlFingerprint` lives on `FaultSite`.
- **Traces & shrinking (`trace`, `shrink`):** Redacted `.trace` v1 codec (`format_version = 1`), `TraceSummary` / `Trace::summary`, deterministic `Trace::render_timeline` / `Trace::render_timeline_preview`, structural `Trace::diff`, and 4-stage `ddmin` (`ScenarioShrinker`: `faults -> preemptions -> choices -> workers`). `ShrinkScheduleMode::StickyFromFirstWorker` replays `bounded_exhaustive`/DPOR traces deterministically (recorded as `mode: "scripted"`), while `CoveragePct` uses the trace's PCT seed (`mode: "pct"`).

Core extension traits: `policy::Policy`, `fault::FaultInjector`, and `observer::Observer`.
