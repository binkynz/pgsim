#!/usr/bin/env bash
# Verifies lockstep version consistency across Cargo workspace, SDKs, and examples/rust.
# Optionally accepts an expected version or tag (e.g. "0.1.0-dev" or "v0.1.0-dev").
set -euo pipefail

cd "$(dirname "$0")/.."

expected_arg="${1:-}"

python3 - "$expected_arg" <<'PY'
import json
import re
import sys
import tomllib
from pathlib import Path

INTERNAL_DEPS = (
    "pgwire-core",
    "pgsim-core",
    "pgsim-proxy",
    "pgsim",
    "pgsim-testdb",
)

def fail(msg: str) -> None:
    print(f"version-sync error: {msg}", file=sys.stderr)
    sys.exit(1)

def read_toml(path: str) -> dict:
    p = Path(path)
    if not p.is_file():
        fail(f"missing required file: {path}")
    with p.open("rb") as fh:
        return tomllib.load(fh)

def read_regex(path: str, pattern: str, label: str) -> str:
    p = Path(path)
    if not p.is_file():
        fail(f"missing required file: {path}")
    text = p.read_text(encoding="utf-8")
    m = re.search(pattern, text, re.MULTILINE)
    if not m:
        fail(f"could not find {label} in {path}")
    return m.group(1)

found: list[tuple[str, str]] = []

cargo = read_toml("Cargo.toml")
ws_ver = cargo.get("workspace", {}).get("package", {}).get("version")
if not isinstance(ws_ver, str) or not ws_ver:
    fail("Cargo.toml missing [workspace.package].version")
found.append(("Cargo.toml [workspace.package].version", ws_ver))

ws_deps = cargo.get("workspace", {}).get("dependencies", {})
for dep in INTERNAL_DEPS:
    entry = ws_deps.get(dep)
    ver = entry.get("version") if isinstance(entry, dict) else None
    if not isinstance(ver, str) or not ver:
        fail(f"Cargo.toml missing [workspace.dependencies].{dep}.version")
    found.append((f"Cargo.toml [workspace.dependencies].{dep}.version", ver))

py_pkg = read_toml("sdks/python/pyproject.toml")
py_ver = py_pkg.get("project", {}).get("version")
if not isinstance(py_ver, str) or not py_ver:
    fail("sdks/python/pyproject.toml missing [project].version")
found.append(("sdks/python/pyproject.toml [project].version", py_ver))

bin_extra = py_pkg.get("project", {}).get("optional-dependencies", {}).get("bin")
if not isinstance(bin_extra, list) or len(bin_extra) != 1 or not isinstance(bin_extra[0], str):
    fail("sdks/python/pyproject.toml must declare optional-dependencies.bin = [\"pgsim-bin==<ver>\"]")
m = re.fullmatch(r"pgsim-bin==([^\s]+)", bin_extra[0])
if not m:
    fail(f"invalid optional-dependencies.bin entry: {bin_extra[0]!r}")
found.append(("sdks/python/pyproject.toml optional-dependencies.bin", m.group(1)))

py_bin_pkg = read_toml("sdks/python/bin_pkg/pyproject.toml")
py_bin_ver = py_bin_pkg.get("project", {}).get("version")
if not isinstance(py_bin_ver, str) or not py_bin_ver:
    fail("sdks/python/bin_pkg/pyproject.toml missing [project].version")
found.append(("sdks/python/bin_pkg/pyproject.toml [project].version", py_bin_ver))

found.append((
    "sdks/python/pgsim/_protocol.py SDK_VERSION",
    read_regex(
        "sdks/python/pgsim/_protocol.py",
        r'^SDK_VERSION(?:\s*:\s*[^=]+)?\s*=\s*"([^"]+)"',
        "SDK_VERSION",
    ),
))

ts_pkg_path = Path("sdks/typescript/package.json")
if not ts_pkg_path.is_file():
    fail("missing required file: sdks/typescript/package.json")
ts_pkg = json.loads(ts_pkg_path.read_text(encoding="utf-8"))
ts_ver = ts_pkg.get("version")
if not isinstance(ts_ver, str) or not ts_ver:
    fail("sdks/typescript/package.json missing version")
found.append(("sdks/typescript/package.json version", ts_ver))

found.append((
    "sdks/typescript/src/protocol.ts SDK_VERSION",
    read_regex(
        "sdks/typescript/src/protocol.ts",
        r'^export const SDK_VERSION\s*=\s*"([^"]+)";',
        "SDK_VERSION",
    ),
))

found.append((
    "sdks/go/rpc.go SDKVersion",
    read_regex(
        "sdks/go/rpc.go",
        r'^\s*SDKVersion\s*=\s*"([^"]+)"',
        "SDKVersion",
    ),
))

ex_rust = read_toml("examples/rust/Cargo.toml")
ex_ver = ex_rust.get("package", {}).get("version")
if not isinstance(ex_ver, str) or not ex_ver:
    fail("examples/rust/Cargo.toml missing [package].version")
found.append(("examples/rust/Cargo.toml [package].version", ex_ver))

for verify_path in (
    "verification/kani/Cargo.toml",
    "verification/stateright/Cargo.toml",
):
    verify_toml = read_toml(verify_path)
    verify_ver = verify_toml.get("package", {}).get("version")
    if not isinstance(verify_ver, str) or not verify_ver:
        fail(f"{verify_path} missing [package].version")
    found.append((f"{verify_path} [package].version", verify_ver))

expected_arg = sys.argv[1]
target_ver = expected_arg.removeprefix("v") if expected_arg else ws_ver

mismatches = [(label, ver) for label, ver in found if ver != target_ver]
if mismatches:
    print(f"version-sync mismatch (expected {target_ver}):", file=sys.stderr)
    for label, ver in mismatches:
        print(f"  {label}: {ver}", file=sys.stderr)
    sys.exit(1)

print(f"version-sync OK ({target_ver}, {len(found)} locations checked)")
PY
