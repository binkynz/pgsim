"""Offline and live conformance tests for the Python pgsim examples."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import unittest
import uuid
from pathlib import Path

_EXAMPLES_PYTHON = Path(__file__).resolve().parent
if str(_EXAMPLES_PYTHON) not in sys.path:
    sys.path.insert(0, str(_EXAMPLES_PYTHON))

import scenarios  # noqa: E402

_EXPECTED_SCENARIOS = (
    "01-lost-update",
    "02-write-skew",
    "03-ambiguous-commit",
    "04-timeout-recovery",
    "05-failover-readonly",
)


def _has_psycopg() -> bool:
    try:
        import psycopg  # type: ignore[import-not-found]  # noqa: F401
    except ImportError:
        return False
    return True


def _pgsim_command(
    pgsim_bin: str,
    upstream: str,
    scenario: str,
    mode: str,
    reset_sql: str,
) -> list[str]:
    script = str(_EXAMPLES_PYTHON / "scenarios.py")
    harness_cmd = [sys.executable, "-B", script, "--scenario", scenario, "--mode", mode]
    if scenario in ("01-lost-update", "02-write-skew"):
        return [
            pgsim_bin,
            "explore",
            "--upstream",
            upstream,
            "--reset-sql",
            reset_sql,
            "--max-choice-runs",
            "1",
            "--max-dpor-runs",
            "16",
            "--json",
            "--",
            *harness_cmd,
        ]

    fault_kind = {
        "03-ambiguous-commit": "ambiguous_commit",
        "04-timeout-recovery": "statement_timeout",
        "05-failover-readonly": "read_only_transaction",
    }[scenario]
    cmd = [
        pgsim_bin,
        "sweep",
        "--upstream",
        upstream,
        "--fault-kind",
        fault_kind,
    ]
    if scenario == "03-ambiguous-commit":
        cmd.extend(["--site-kind", "commit_boundary"])
    cmd.extend(["--reset-sql", reset_sql, "--json", "--", *harness_cmd])
    return cmd


class OfflineExampleTests(unittest.TestCase):
    """Offline checks for scenario registry, CLI validation, and reset SQL."""

    def test_registry_contains_five_canonical_scenarios(self) -> None:
        self.assertEqual(scenarios.SCENARIOS, _EXPECTED_SCENARIOS)
        self.assertEqual(scenarios.MODES, ("buggy", "fixed"))

    def test_parse_args_accepts_all_scenarios_and_modes(self) -> None:
        for scenario in _EXPECTED_SCENARIOS:
            for mode in ("buggy", "fixed"):
                parsed = scenarios.parse_args(["--scenario", scenario, "--mode", mode])
                self.assertEqual(parsed.scenario, scenario)
                self.assertEqual(parsed.mode, mode)

    def test_parse_args_rejects_invalid_scenario_and_mode(self) -> None:
        with self.assertRaises(SystemExit) as ctx:
            scenarios.parse_args(["--scenario", "99-unknown", "--mode", "buggy"])
        self.assertEqual(ctx.exception.code, 2)

        with self.assertRaises(SystemExit) as ctx:
            scenarios.parse_args(["--scenario", "01-lost-update", "--mode", "broken"])
        self.assertEqual(ctx.exception.code, 2)

        with self.assertRaises(SystemExit) as ctx:
            scenarios.parse_args(["--scenario", "01-lost-update"])
        self.assertEqual(ctx.exception.code, 2)

    def test_reset_sql_and_schema_validation(self) -> None:
        for scenario in _EXPECTED_SCENARIOS:
            unqualified = scenarios.reset_sql_for_scenario(scenario)
            self.assertIn("CREATE TABLE IF NOT EXISTS", unqualified)
            self.assertIn("TRUNCATE TABLE", unqualified)

            qualified = scenarios.reset_sql_for_scenario(scenario, schema="ex_test")
            self.assertIn("ex_test.", qualified)

        with self.assertRaises(ValueError):
            scenarios.validate_schema_name("bad; DROP TABLE users")

        with self.assertRaises(ValueError):
            scenarios.reset_sql_for_scenario("99-unknown")


class LiveExampleConformanceTests(unittest.TestCase):
    """Live pgsim CLI conformance tests for all 5 canonical bugs."""

    def setUp(self) -> None:
        self.pgsim_bin = os.environ.get("PGSIM_BIN")
        self.db_url = os.environ.get("PGSIM_TEST_DATABASE_URL")
        if not self.pgsim_bin or not self.db_url:
            self.skipTest(
                "PGSIM_BIN and PGSIM_TEST_DATABASE_URL are required for live tests"
            )
        if not _has_psycopg():
            self.skipTest("psycopg (psycopg3) is not installed")

    def _run_conformance(self, scenario: str, mode: str) -> tuple[int, dict[str, object]]:
        import psycopg  # type: ignore[import-not-found]

        schema = f"pgsim_py_{uuid.uuid4().hex[:12]}"
        reset_sql = scenarios.reset_sql_for_scenario(scenario, schema=schema)
        with psycopg.connect(self.db_url, autocommit=True) as conn:
            conn.execute(f"CREATE SCHEMA {schema}")

        try:
            env = os.environ.copy()
            env["PGSIM_EXAMPLE_SCHEMA"] = schema
            cmd = _pgsim_command(self.pgsim_bin, self.db_url, scenario, mode, reset_sql)
            proc = subprocess.run(
                cmd,
                env=env,
                capture_output=True,
                text=True,
                timeout=120,
                check=False,
            )
            payload = json.loads(proc.stdout)
            return proc.returncode, payload
        finally:
            with psycopg.connect(self.db_url, autocommit=True) as conn:
                conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")

    def test_all_scenarios_buggy_fail_and_fixed_pass(self) -> None:
        for scenario in _EXPECTED_SCENARIOS:
            with self.subTest(scenario=scenario, mode="buggy"):
                code, payload = self._run_conformance(scenario, "buggy")
                self.assertNotEqual(code, 0, msg=f"expected failure: {payload}")
                self.assertEqual(payload.get("outcome"), "failure_found", msg=payload)

            with self.subTest(scenario=scenario, mode="fixed"):
                code, payload = self._run_conformance(scenario, "fixed")
                self.assertEqual(code, 0, msg=f"expected pass: {payload}")
                self.assertEqual(payload.get("outcome"), "all_passed", msg=payload)


if __name__ == "__main__":
    unittest.main()
