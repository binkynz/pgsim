#!/usr/bin/env bash
# Enforces the strict downward workspace DAG, bans async/network/OS-RNG deps from sans-IO core
# crates, and forbids mod.rs files across crates/ and verification/.
set -euo pipefail

cd "$(dirname "$0")/.."

mod_rs_hits=$(find crates verification -path '*/target' -prune -o -name 'mod.rs' -print | LC_ALL=C sort)
if [ -n "$mod_rs_hits" ]; then
    echo "$mod_rs_hits" >&2
    echo "mod.rs violation: use {mod}.rs + {mod}/ instead of mod.rs" >&2
    exit 1
fi

python3 - <<'PY'
import glob
import sys
import tomllib

for path in sorted(glob.glob("verification/*/Cargo.toml")):
    with open(path, "rb") as fh:
        data = tomllib.load(fh)
    if data.get("lints", {}).get("rust", {}).get("unsafe_code") != "forbid":
        print(f'lint violation: {path} must set [lints.rust] unsafe_code = "forbid"', file=sys.stderr)
        sys.exit(1)
PY

python3 - <<'PY'
import json
import subprocess
import sys

meta = subprocess.check_output(
    ["cargo", "metadata", "--format-version", "1"],
    text=True,
)
data = json.loads(meta)
packages = {p["id"]: p for p in data["packages"]}
resolve = {n["id"]: n for n in data["resolve"]["nodes"]}
workspace_ids = set(data["workspace_members"])
workspace_by_name = {packages[i]["name"]: i for i in workspace_ids}

allowed_ws_deps = {
    "pgwire-core": set(),
    "pgsim-core": {"pgwire-core"},
    "pgsim-proxy": {"pgwire-core", "pgsim-core"},
    "pgsim": {"pgwire-core", "pgsim-core", "pgsim-proxy"},
    "pgsim-cli": {"pgsim", "pgsim-proxy", "pgsim-core", "pgwire-core"},
    "pgsim-examples": {"pgsim", "pgsim-proxy", "pgsim-core", "pgwire-core"},
    "pgsim-testdb": {"pgsim", "pgsim-proxy", "pgsim-core", "pgwire-core"},
}

banned_transitive = {
    "pgwire-core": {"tokio", "mio", "async-std", "getrandom", "rand", "socket2", "rustls", "tokio-postgres"},
    "pgsim-core": {"tokio", "mio", "async-std", "getrandom", "rand", "socket2", "rustls", "tokio-postgres"},
}

def normal_deps(pkg_id):
    out = set()
    for dep in resolve[pkg_id]["deps"]:
        kinds = {k["kind"] for k in dep.get("dep_kinds", [])}
        if not kinds or None in kinds:
            out.add(dep["pkg"])
    return out

def transitive_normal_deps(pkg_name):
    # Resolve per-crate so dev-dependency feature unification in other workspace
    # members (e.g. bolero -> rand -> rand_core/os_rng) does not falsely pull
    # getrandom into a sans-IO core crate's normal dependency graph.
    out = subprocess.check_output(
        [
            "cargo",
            "tree",
            "-p",
            pkg_name,
            "-e",
            "normal",
            "--prefix",
            "none",
            "--format",
            "{p}",
        ],
        text=True,
    )
    seen = set()
    for line in out.splitlines():
        parts = line.split()
        if parts:
            seen.add(parts[0])
    seen.discard(pkg_name)
    return seen

errors = []

for name, pkg_id in sorted(workspace_by_name.items()):
    direct_ws = {
        packages[d]["name"]
        for d in normal_deps(pkg_id)
        if d in workspace_ids
    }
    allowed = allowed_ws_deps.get(name)
    if allowed is None:
        errors.append(f"unknown workspace crate '{name}'; register it in ci/dag.sh")
        continue
    illegal = sorted(direct_ws - allowed)
    if illegal:
        errors.append(f"{name}: disallowed workspace normal deps: {illegal} (allowed: {sorted(allowed)})")
    if name != "pgsim-testdb" and "pgsim-testdb" in direct_ws:
        errors.append(f"{name}: runtime crate must not take a normal dep on pgsim-testdb")

for core_name, banned in sorted(banned_transitive.items()):
    if core_name not in workspace_by_name:
        errors.append(f"missing expected core crate '{core_name}'")
        continue
    trans_names = transitive_normal_deps(core_name)
    hits = sorted(trans_names & banned)
    if hits:
        errors.append(f"{core_name}: banned transitive normal deps found: {hits}")

if errors:
    for err in errors:
        print(f"DAG violation: {err}", file=sys.stderr)
    sys.exit(1)

print("DAG check passed.")
PY
