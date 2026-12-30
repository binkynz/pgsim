package examples_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	examples "github.com/binkynz/pgsim/examples/go"
	"github.com/binkynz/pgsim/sdks/go"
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

func TestResetSQLForScenario(t *testing.T) {
	for _, scenario := range expectedScenarios {
		sql, err := examples.ResetSQLForScenario(scenario)
		if err != nil {
			t.Fatalf("ResetSQLForScenario(%s) failed: %v", scenario, err)
		}
		if !strings.Contains(sql, "CREATE TABLE IF NOT EXISTS") || !strings.Contains(sql, "TRUNCATE TABLE") {
			t.Fatalf("unexpected reset SQL for %s: %s", scenario, sql)
		}
	}
	if _, err := examples.ResetSQLForScenario("99-unknown"); err == nil {
		t.Fatal("ResetSQLForScenario accepted unknown scenario")
	}
}

func withSearchPath(rawURL, schema string) (string, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", err
	}
	opt := "-csearch_path=" + schema
	if u.RawQuery == "" {
		u.RawQuery = "options=" + opt
		return u.String(), nil
	}
	parts := strings.Split(u.RawQuery, "&")
	merged := false
	for i, part := range parts {
		if part == "options" {
			parts[i] = "options=" + opt
			merged = true
			break
		}
		if strings.HasPrefix(part, "options=") {
			val := strings.TrimPrefix(part, "options=")
			if val == "" {
				parts[i] = "options=" + opt
			} else {
				parts[i] = "options=" + val + "%20" + opt
			}
			merged = true
			break
		}
	}
	if !merged {
		parts = append(parts, "options="+opt)
	}
	u.RawQuery = strings.Join(parts, "&")
	return u.String(), nil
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
				resetSQL, err := examples.ResetSQLForScenario(scenario)
				if err != nil {
					t.Fatal(err)
				}
				scopedURL, err := withSearchPath(dbURL, schema)
				if err != nil {
					t.Fatalf("withSearchPath failed: %v", err)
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

				harnessCmd := []string{harnessBin, "-scenario", scenario, "-mode", mode}
				var (
					ok      bool
					outcome string
					reason  string
					raw     string
				)
				if scenario == "01-lost-update" || scenario == "02-write-skew" {
					res, err := pgsim.Explore(ctx, harnessCmd, pgsim.ExploreOptions{
						Upstream:      scopedURL,
						Binary:        pgsimBin,
						ResetSQL:      resetSQL,
						MaxChoiceRuns: pgsim.Ptr(1),
						MaxDporRuns:   pgsim.Ptr(16),
					})
					if err != nil {
						t.Fatalf("pgsim.Explore failed: %v", err)
					}
					ok, outcome, reason, raw = res.OK, res.Outcome, res.Reason, string(res.Raw)
				} else {
					faultKind := pgsim.FaultKindReadOnlyTransaction
					var siteKinds []pgsim.SiteKind
					switch scenario {
					case "03-ambiguous-commit":
						faultKind = pgsim.FaultKindAmbiguousCommit
						siteKinds = []pgsim.SiteKind{pgsim.SiteKindCommitBoundary}
					case "04-timeout-recovery":
						faultKind = pgsim.FaultKindStatementTimeout
					}
					res, err := pgsim.Sweep(ctx, harnessCmd, pgsim.SweepOptions{
						Upstream:   scopedURL,
						Binary:     pgsimBin,
						ResetSQL:   resetSQL,
						FaultKinds: []pgsim.FaultKind{faultKind},
						SiteKinds:  siteKinds,
					})
					if err != nil {
						t.Fatalf("pgsim.Sweep failed: %v", err)
					}
					ok, outcome, reason, raw = res.OK, res.Outcome, res.Reason, string(res.Raw)
				}

				if mode == "buggy" {
					if ok {
						t.Fatalf("expected failure for buggy mode, output: %s", raw)
					}
					if outcome != "failure_found" {
						t.Fatalf("outcome = %q, want failure_found (stdout: %s)", outcome, raw)
					}
					expectedSubstrings := map[string][]string{
						"01-lost-update":      {"lost update"},
						"02-write-skew":       {"write skew"},
						"03-ambiguous-commit": {"ambiguous commit"},
						"04-timeout-recovery": {"25p02", "current transaction is aborted", "timeout recovery failed"},
						"05-failover-readonly": {"25006", "read-only transaction", "failover readonly"},
					}[scenario]
					lowerReason := strings.ToLower(reason)
					matched := false
					for _, sub := range expectedSubstrings {
						if strings.Contains(lowerReason, sub) {
							matched = true
							break
						}
					}
					if !matched {
						t.Fatalf("unexpected buggy failure reason %q for %s (want one of %v, stdout: %s)", reason, scenario, expectedSubstrings, raw)
					}
				} else {
					if !ok {
						t.Fatalf("expected success for fixed mode, output: %s", raw)
					}
					if outcome != "all_passed" {
						t.Fatalf("outcome = %q, want all_passed (stdout: %s)", outcome, raw)
					}
				}
			})
		}
	}
}
