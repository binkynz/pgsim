"""Offline and live conformance tests for the Python pgsim examples."""

from __future__ import annotations

import os
import sys
import tempfile
import unittest
import uuid
from pathlib import Path
from urllib.parse import parse_qsl, quote, urlencode, urlsplit, urlunsplit

_EXAMPLES_PYTHON = Path(__file__).resolve().parent
_SDKS_PYTHON = _EXAMPLES_PYTHON.parents[1] / "sdks" / "python"
for _path in (_EXAMPLES_PYTHON, _SDKS_PYTHON):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

import s01_lost_update  # noqa: E402
import s02_write_skew  # noqa: E402
import s03_ambiguous_commit  # noqa: E402
import s04_timeout_recovery  # noqa: E402
import s05_failover_readonly  # noqa: E402
import scenarios  # noqa: E402
from pgsim import ExploreResult, ProxySidecar, SweepResult, explore, replay, shrink, sweep  # noqa: E402

_EXPECTED_SCENARIOS = (
    "01-lost-update",
    "02-write-skew",
    "03-ambiguous-commit",
    "04-timeout-recovery",
    "05-failover-readonly",
)
_SCENARIO_MODULES = (
    s01_lost_update,
    s02_write_skew,
    s03_ambiguous_commit,
    s04_timeout_recovery,
    s05_failover_readonly,
)


def _has_psycopg() -> bool:
    try:
        import psycopg  # type: ignore[import-not-found]  # noqa: F401
    except ImportError:
        return False
    return True


def _with_search_path(url: str, schema: str) -> str:
    parts = urlsplit(url)
    params = list(parse_qsl(parts.query, keep_blank_values=True))
    existing_opts = [v for k, v in params if k == "options"]
    params = [(k, v) for k, v in params if k != "options"]
    params.append(("options", " ".join([*existing_opts, f"-csearch_path={schema}"])))
    query = urlencode(params, quote_via=lambda s, *_: quote(s, safe="-_"))
    return urlunsplit((parts.scheme, parts.netloc, parts.path, query, parts.fragment))


class OfflineExampleTests(unittest.TestCase):
    """Offline checks for scenario registry, CLI validation, and reset SQL."""

    def test_registry_contains_five_canonical_scenarios(self) -> None:
        self.assertEqual(scenarios.SCENARIOS, _EXPECTED_SCENARIOS)
        self.assertEqual(scenarios.MODES, ("buggy", "fixed"))

    def test_each_module_exports_reset_sql_buggy_and_fixed(self) -> None:
        for mod in _SCENARIO_MODULES:
            with self.subTest(module=mod.__name__):
                self.assertIsInstance(mod.RESET_SQL, str)
                self.assertIn("CREATE TABLE IF NOT EXISTS", mod.RESET_SQL)
                self.assertIn("TRUNCATE TABLE", mod.RESET_SQL)
                self.assertTrue(callable(mod.buggy))
                self.assertTrue(callable(mod.fixed))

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

    def test_reset_sql_uses_unqualified_table_names(self) -> None:
        expected_tables = {
            "01-lost-update": ("accounts",),
            "02-write-skew": ("on_call",),
            "03-ambiguous-commit": ("payments", "ledger"),
            "04-timeout-recovery": ("jobs",),
            "05-failover-readonly": ("orders",),
        }
        for scenario, tables in expected_tables.items():
            sql = scenarios.reset_sql_for_scenario(scenario)
            for table in tables:
                self.assertIn(table, sql)

        with self.assertRaises(ValueError):
            scenarios.reset_sql_for_scenario("99-unknown")

    def test_with_search_path_preserves_query_and_fragment(self) -> None:
        self.assertEqual(
            _with_search_path(
                "postgres://postgres@127.0.0.1:5432/db?sslmode=disable#frag",
                "pgsim_py_abc",
            ),
            "postgres://postgres@127.0.0.1:5432/db?sslmode=disable&options=-csearch_path%3Dpgsim_py_abc#frag",
        )
        self.assertEqual(
            _with_search_path(
                "postgres://postgres@127.0.0.1:5432/db?options=-cwork_mem=4MB",
                "pgsim_py_abc",
            ),
            "postgres://postgres@127.0.0.1:5432/db?options=-cwork_mem%3D4MB%20-csearch_path%3Dpgsim_py_abc",
        )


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

    def _run_conformance(self, scenario: str, mode: str) -> ExploreResult | SweepResult:
        import psycopg  # type: ignore[import-not-found]

        schema = f"pgsim_py_{uuid.uuid4().hex[:12]}"
        reset_sql = scenarios.reset_sql_for_scenario(scenario)
        upstream = _with_search_path(self.db_url, schema)
        script = str(_EXAMPLES_PYTHON / "scenarios.py")
        harness_cmd = [
            sys.executable,
            "-B",
            script,
            "--scenario",
            scenario,
            "--mode",
            mode,
        ]

        with psycopg.connect(self.db_url, autocommit=True) as conn:
            conn.execute(f"CREATE SCHEMA {schema}")

        try:
            if scenario in ("01-lost-update", "02-write-skew"):
                return explore(
                    harness_cmd,
                    upstream=upstream,
                    reset_sql=reset_sql,
                    max_choice_runs=1,
                    max_dpor_runs=16,
                    binary=self.pgsim_bin,
                )

            fault_kind = {
                "03-ambiguous-commit": "ambiguous_commit",
                "04-timeout-recovery": "statement_timeout",
                "05-failover-readonly": "read_only_transaction",
            }[scenario]
            site_kinds = (
                ("commit_boundary",) if scenario == "03-ambiguous-commit" else ()
            )
            return sweep(
                harness_cmd,
                upstream=upstream,
                fault_kinds=(fault_kind,),
                site_kinds=site_kinds,
                reset_sql=reset_sql,
                binary=self.pgsim_bin,
            )
        finally:
            with psycopg.connect(self.db_url, autocommit=True) as conn:
                conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")

    def test_all_scenarios_buggy_fail_and_fixed_pass(self) -> None:
        expected_reasons = {
            "01-lost-update": ("lost update",),
            "02-write-skew": ("write skew",),
            "03-ambiguous-commit": ("ambiguous commit",),
            "04-timeout-recovery": (
                "25p02",
                "current transaction is aborted",
                "timeout recovery failed",
            ),
            "05-failover-readonly": (
                "25006",
                "read-only transaction",
                "failover readonly",
            ),
        }
        for scenario in _EXPECTED_SCENARIOS:
            with self.subTest(scenario=scenario, mode="buggy"):
                result = self._run_conformance(scenario, "buggy")
                self.assertFalse(result.ok, msg=f"expected failure: {result}")
                self.assertEqual(result.outcome, "failure_found", msg=result)
                reason_lower = (result.reason or "").lower()
                self.assertTrue(
                    any(sub in reason_lower for sub in expected_reasons[scenario]),
                    msg=(
                        f"unexpected buggy failure reason {result.reason!r} for {scenario}; "
                        f"expected one of {expected_reasons[scenario]}"
                    ),
                )

            with self.subTest(scenario=scenario, mode="fixed"):
                result = self._run_conformance(scenario, "fixed")
                self.assertTrue(result.ok, msg=f"expected pass: {result}")
                self.assertEqual(result.outcome, "all_passed", msg=result)

    def test_catch_shrink_and_replay_lost_update(self) -> None:
        import psycopg  # type: ignore[import-not-found]

        schema = f"pgsim_py_csr_{uuid.uuid4().hex[:10]}"
        setup_sql = "CREATE TABLE IF NOT EXISTS accounts (id INT PRIMARY KEY, balance INT NOT NULL);"
        reset_sql = (
            "TRUNCATE TABLE accounts; "
            "INSERT INTO accounts (id, balance) VALUES (1, 100);"
        )
        upstream = _with_search_path(self.db_url, schema)
        script = str(_EXAMPLES_PYTHON / "scenarios.py")
        harness_cmd = [
            sys.executable,
            "-B",
            script,
            "--scenario",
            "01-lost-update",
            "--mode",
            "buggy",
        ]

        with psycopg.connect(self.db_url, autocommit=True) as conn:
            conn.execute(f"CREATE SCHEMA {schema}")

        try:
            with tempfile.TemporaryDirectory() as tmp:
                raw_trace = Path(tmp) / "failing.trace"
                min_trace = Path(tmp) / "minimal.trace"

                caught = explore(
                    harness_cmd,
                    upstream=upstream,
                    setup_sql=setup_sql,
                    reset_sql=reset_sql,
                    max_choice_runs=1,
                    max_dpor_runs=16,
                    trace_out=raw_trace,
                    binary=self.pgsim_bin,
                )
                self.assertFalse(caught.ok)
                self.assertEqual(caught.outcome, "failure_found")
                self.assertTrue(raw_trace.is_file())

                shrunk = shrink(
                    raw_trace,
                    harness_cmd,
                    upstream=upstream,
                    setup_sql=setup_sql,
                    reset_sql=reset_sql,
                    trace_out=min_trace,
                    binary=self.pgsim_bin,
                )
                self.assertTrue(shrunk.ok, msg=f"shrink failed: {shrunk}")
                self.assertTrue(shrunk.reproduced)
                self.assertTrue(min_trace.is_file())

                with ProxySidecar.replay(
                    min_trace,
                    upstream=upstream,
                    setup_sql=setup_sql,
                    reset_sql=reset_sql,
                    binary=self.pgsim_bin,
                ) as sidecar_replay:
                    env = dict(os.environ)
                    env.update(
                        {
                            "PGSIM_PROXY_ADDR": sidecar_replay.proxy_listen,
                            "PGSIM_PROXY_URL": sidecar_replay.connection_url(upstream, "pgsim:replay"),
                            "PGSIM_RPC_ADDR": sidecar_replay.rpc_listen,
                            "PGSIM_UPSTREAM_URL": upstream,
                            "PGSIM_RUN_INDEX": "0",
                            "PGSIM_PHASE": "shrink",
                        }
                    )
                    if shrunk.workers:
                        env["PGSIM_WORKERS"] = ",".join(str(w) for w in shrunk.workers)
                    import subprocess

                    proc = subprocess.run(
                        harness_cmd,
                        env=env,
                        capture_output=True,
                        text=True,
                        check=False,
                    )
                    self.assertNotEqual(
                        proc.returncode,
                        0,
                        msg=f"expected replayed minimal trace to reproduce bug: stdout={proc.stdout!r}",
                    )

                buggy_replay = replay(
                    min_trace,
                    harness_cmd,
                    upstream=upstream,
                    divergence="strict",
                    setup_sql=setup_sql,
                    reset_sql=reset_sql,
                    binary=self.pgsim_bin,
                )
                self.assertFalse(buggy_replay.ok, msg=f"expected buggy replay failure: {buggy_replay}")
                self.assertEqual(buggy_replay.outcome, "failed")

                # Replay the unshrunk trace for `fixed`: shrink can drop worker 2
                # because a single +10 delta also fails the balance==130 assertion.
                fixed_cmd = [
                    sys.executable,
                    "-B",
                    script,
                    "--scenario",
                    "01-lost-update",
                    "--mode",
                    "fixed",
                ]
                fixed_replay = replay(
                    raw_trace,
                    fixed_cmd,
                    upstream=upstream,
                    divergence="fallback",
                    setup_sql=setup_sql,
                    reset_sql=reset_sql,
                    binary=self.pgsim_bin,
                )
                self.assertTrue(fixed_replay.ok, msg=f"expected fixed replay pass: {fixed_replay}")
                self.assertEqual(fixed_replay.outcome, "passed")
        finally:
            with psycopg.connect(self.db_url, autocommit=True) as conn:
                conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")


if __name__ == "__main__":
    unittest.main()
