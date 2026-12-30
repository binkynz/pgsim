"""Thin registry and CLI dispatcher for the five canonical pgsim Python examples."""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

_EXAMPLES_PYTHON = Path(__file__).resolve().parent
if str(_EXAMPLES_PYTHON) not in sys.path:
    sys.path.insert(0, str(_EXAMPLES_PYTHON))

try:
    from pgsim import Harness
except ImportError:  # pragma: no cover - fallback when SDK is not installed editable
    _SDKS_PYTHON = Path(__file__).resolve().parents[2] / "sdks" / "python"
    if str(_SDKS_PYTHON) not in sys.path:
        sys.path.insert(0, str(_SDKS_PYTHON))
    from pgsim import Harness

import s01_lost_update  # noqa: E402
import s02_write_skew  # noqa: E402
import s03_ambiguous_commit  # noqa: E402
import s04_timeout_recovery  # noqa: E402
import s05_failover_readonly  # noqa: E402

_MODULES = {
    "01-lost-update": s01_lost_update,
    "02-write-skew": s02_write_skew,
    "03-ambiguous-commit": s03_ambiguous_commit,
    "04-timeout-recovery": s04_timeout_recovery,
    "05-failover-readonly": s05_failover_readonly,
}

SCENARIOS: tuple[str, ...] = tuple(_MODULES)
MODES: tuple[str, ...] = ("buggy", "fixed")


class InvariantError(RuntimeError):
    """Raised when a scenario finishes with a violated database invariant."""


def reset_sql_for_scenario(scenario: str) -> str:
    """Return idempotent setup/reset SQL suitable for ``pgsim --reset-sql``."""
    module = _MODULES.get(scenario)
    if module is None:
        raise ValueError(f"unknown scenario {scenario!r}")
    return module.RESET_SQL


def build_parser() -> argparse.ArgumentParser:
    """Build the CLI argument parser for ``scenarios.py``."""
    parser = argparse.ArgumentParser(
        description="Run a canonical pgsim Python example scenario."
    )
    parser.add_argument(
        "--scenario",
        required=True,
        choices=SCENARIOS,
        help="Canonical scenario identifier.",
    )
    parser.add_argument(
        "--mode",
        required=True,
        choices=MODES,
        help="Run the buggy implementation or the fixed implementation.",
    )
    return parser


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    """Parse and validate CLI arguments."""
    return build_parser().parse_args(argv)


def _import_psycopg() -> Any:
    try:
        import psycopg  # type: ignore[import-not-found]
    except ImportError as exc:
        raise RuntimeError(
            "psycopg (psycopg3) is required to execute live scenarios; "
            "install with: pip install 'psycopg[binary]>=3.2'"
        ) from exc
    return psycopg


def run_scenario(scenario: str, mode: str) -> None:
    """Execute one canonical scenario against the active ``pgsim`` harness environment."""
    module = _MODULES.get(scenario)
    if module is None:
        raise ValueError(f"unknown scenario {scenario!r}")
    if mode not in MODES:
        raise ValueError(f"unknown mode {mode!r}")

    fn = module.buggy if mode == "buggy" else module.fixed
    psycopg = _import_psycopg()
    with Harness.from_env() as harness:
        try:
            fn(harness, psycopg)
        except RuntimeError as exc:
            if isinstance(exc, InvariantError):
                raise
            raise InvariantError(str(exc)) from exc


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point returning 0 on invariant pass and non-zero on failure."""
    args = parse_args(argv)
    try:
        run_scenario(args.scenario, args.mode)
    except Exception as exc:
        sqlstate = getattr(exc, "sqlstate", None)
        detail = f"sqlstate={sqlstate}: {exc}" if isinstance(sqlstate, str) else str(exc)
        print(f"{args.scenario} ({args.mode}) failed: {detail}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
