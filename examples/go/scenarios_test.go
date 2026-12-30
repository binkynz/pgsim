package examples_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	examples "github.com/binkynz/pgsim/examples/go"
)

var expectedScenarios = []string{
	"01-lost-update",
	"02-write-skew",
	"03-ambiguous-commit",
	"04-timeout-recovery",
	"05-failover-readonly",
}

func TestScenarioRegistry(t *testing.T) {
	if !slices.Equal(examples.Scenarios, expectedScenarios) {
		t.Fatalf("Scenarios = %v, want %v", examples.Scenarios, expectedScenarios)
	}
	if !slices.Equal(examples.Modes, []string{"buggy", "fixed"}) {
		t.Fatalf("Modes = %v, want [buggy fixed]", examples.Modes)
	}
}

func TestParseArgsValidAndInvalid(t *testing.T) {
	for _, scenario := range expectedScenarios {
		for _, mode := range examples.Modes {
			cfg, err := examples.ParseArgs([]string{"-scenario", scenario, "-mode", mode})
			if err != nil {
				t.Fatalf("ParseArgs(%s, %s) failed: %v", scenario, mode, err)
			}
			if cfg.Scenario != scenario || cfg.Mode != mode {
				t.Fatalf("got %+v, want {%s %s}", cfg, scenario, mode)
			}
		}
	}

	badInputs := [][]string{
		{"-scenario", "99-unknown", "-mode", "buggy"},
		{"-scenario", "01-lost-update", "-mode", "broken"},
		{"-scenario", "01-lost-update"},
		{"-mode", "fixed"},
		{"-scenario", "01-lost-update", "-mode", "fixed", "extra"},
	}
	for _, args := range badInputs {
		if _, err := examples.ParseArgs(args); err == nil {
			t.Errorf("ParseArgs(%v) succeeded, want error", args)
		}
	}
}

func TestResetSQLAndSchemaValidation(t *testing.T) {
	for _, scenario := range expectedScenarios {
		plain, err := examples.ResetSQLForScenario(scenario, "")
		if err != nil {
			t.Fatalf("ResetSQLForScenario(%s) failed: %v", scenario, err)
		}
		if !strings.Contains(plain, "CREATE TABLE IF NOT EXISTS") || !strings.Contains(plain, "TRUNCATE TABLE") {
			t.Fatalf("unexpected reset SQL for %s: %s", scenario, plain)
		}
		scoped, err := examples.ResetSQLForScenario(scenario, "ex_test")
		if err != nil {
			t.Fatalf("ResetSQLForScenario(%s, ex_test) failed: %v", scenario, err)
		}
		if !strings.Contains(scoped, "ex_test.") {
			t.Fatalf("expected schema prefix in reset SQL for %s: %s", scenario, scoped)
		}
	}
	if _, err := examples.ValidateSchemaName("bad; DROP TABLE users"); err == nil {
		t.Fatal("ValidateSchemaName accepted unsafe identifier")
	}
	if _, err := examples.ResetSQLForScenario("99-unknown", ""); err == nil {
		t.Fatal("ResetSQLForScenario accepted unknown scenario")
	}
}

func pgsimArgs(upstream, harnessBin, scenario, mode, resetSQL string) []string {
	harnessCmd := []string{harnessBin, "-scenario", scenario, "-mode", mode}
	if scenario == "01-lost-update" || scenario == "02-write-skew" {
		args := []string{
			"explore",
			"--upstream", upstream,
			"--reset-sql", resetSQL,
			"--max-choice-runs", "1",
			"--max-dpor-runs", "16",
			"--json",
			"--",
		}
		return append(args, harnessCmd...)
	}

	faultKind := "read_only_transaction"
	switch scenario {
	case "03-ambiguous-commit":
		faultKind = "ambiguous_commit"
	case "04-timeout-recovery":
		faultKind = "statement_timeout"
	}
	args := []string{
		"sweep",
		"--upstream", upstream,
		"--fault-kind", faultKind,
	}
	if scenario == "03-ambiguous-commit" {
		args = append(args, "--site-kind", "commit_boundary")
	}
	args = append(args, "--reset-sql", resetSQL, "--json", "--")
	return append(args, harnessCmd...)
}

func randomSchema(prefix string) string {
	var buf [6]byte
	_, _ = rand.Read(buf[:])
	return prefix + "_" + hex.EncodeToString(buf[:])
}

func TestLiveConformance(t *testing.T) {
	pgsimBin := os.Getenv("PGSIM_BIN")
	dbURL := os.Getenv("PGSIM_TEST_DATABASE_URL")
	if pgsimBin == "" || dbURL == "" {
		t.Skip("PGSIM_BIN and PGSIM_TEST_DATABASE_URL are required for live tests")
	}

	harnessBin := filepath.Join(t.TempDir(), "harness")
	build := exec.Command("go", "build", "-o", harnessBin, "./cmd/harness")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("failed to build harness binary: %v\n%s", err, out)
	}

	for _, scenario := range expectedScenarios {
		for _, mode := range examples.Modes {
			t.Run(scenario+"/"+mode, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
				defer cancel()

				schema := randomSchema("pgsim_go")
				resetSQL, err := examples.ResetSQLForScenario(scenario, schema)
				if err != nil {
					t.Fatal(err)
				}

				admin, err := pgx.Connect(ctx, dbURL)
				if err != nil {
					t.Fatalf("admin connect failed: %v", err)
				}
				defer func() {
					_, _ = admin.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
					_ = admin.Close(context.Background())
				}()
				if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
					t.Fatalf("create schema failed: %v", err)
				}

				cmd := exec.CommandContext(ctx, pgsimBin, pgsimArgs(dbURL, harnessBin, scenario, mode, resetSQL)...)
				cmd.Env = append(os.Environ(), "PGSIM_EXAMPLE_SCHEMA="+schema)
				out, runErr := cmd.Output()

				var envelope struct {
					Outcome string `json:"outcome"`
				}
				if err := json.Unmarshal(out, &envelope); err != nil {
					t.Fatalf("failed to decode pgsim JSON output: %v\nstdout: %s\nrunErr: %v", err, out, runErr)
				}

				if mode == "buggy" {
					if runErr == nil {
						t.Fatalf("expected non-zero exit for buggy mode, output: %s", out)
					}
					if envelope.Outcome != "failure_found" {
						t.Fatalf("outcome = %q, want failure_found (stdout: %s)", envelope.Outcome, out)
					}
				} else {
					if runErr != nil {
						t.Fatalf("expected exit 0 for fixed mode, err=%v, output: %s", runErr, out)
					}
					if envelope.Outcome != "all_passed" {
						t.Fatalf("outcome = %q, want all_passed (stdout: %s)", envelope.Outcome, out)
					}
				}
			})
		}
	}
}
