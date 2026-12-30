// Package examples implements the five canonical pgsim concurrency and fault-recovery scenarios.
package examples

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"slices"
	"strings"
	"syscall"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/binkynz/pgsim/sdks/go"
)

const (
	// MaxAttempts bounds retries for fault-recovery scenarios.
	MaxAttempts = 3

	sqlStateStatementTimeout    = "57014"
	sqlStateReadOnlyTransaction = "25006"
)

// Scenarios lists the five canonical pgsim example bug identifiers.
var Scenarios = []string{
	"01-lost-update",
	"02-write-skew",
	"03-ambiguous-commit",
	"04-timeout-recovery",
	"05-failover-readonly",
}

// Modes lists supported execution modes for each scenario.
var Modes = []string{"buggy", "fixed"}

// Config holds parsed CLI arguments for the Go example harness.
type Config struct {
	Scenario string
	Mode     string
}

// ParseArgs parses and validates -scenario and -mode flags.
func ParseArgs(args []string) (Config, error) {
	fs := flag.NewFlagSet("harness", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	scenario := fs.String("scenario", "", "canonical scenario identifier")
	mode := fs.String("mode", "", "execution mode: buggy or fixed")
	if err := fs.Parse(args); err != nil {
		return Config{}, err
	}
	if fs.NArg() > 0 {
		return Config{}, fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	if !slices.Contains(Scenarios, *scenario) {
		return Config{}, fmt.Errorf("invalid or missing -scenario %q (expected one of %s)", *scenario, strings.Join(Scenarios, ", "))
	}
	if !slices.Contains(Modes, *mode) {
		return Config{}, fmt.Errorf("invalid or missing -mode %q (expected one of %s)", *mode, strings.Join(Modes, ", "))
	}

	return Config{Scenario: *scenario, Mode: *mode}, nil
}

// ResetSQLForScenario returns idempotent DDL + reset SQL suitable for `pgsim --reset-sql`.
func ResetSQLForScenario(scenario string) (string, error) {
	switch scenario {
	case "01-lost-update":
		return "CREATE TABLE IF NOT EXISTS accounts (id INT PRIMARY KEY, balance INT NOT NULL); " +
			"TRUNCATE TABLE accounts; " +
			"INSERT INTO accounts (id, balance) VALUES (1, 100);", nil
	case "02-write-skew":
		return "CREATE TABLE IF NOT EXISTS on_call (doctor_id INT PRIMARY KEY, on_call BOOLEAN NOT NULL); " +
			"TRUNCATE TABLE on_call; " +
			"INSERT INTO on_call (doctor_id, on_call) VALUES (1, TRUE), (2, TRUE);", nil
	case "03-ambiguous-commit":
		return "CREATE TABLE IF NOT EXISTS payments (idempotency_key TEXT PRIMARY KEY, amount INT NOT NULL); " +
			"CREATE TABLE IF NOT EXISTS ledger (id SERIAL PRIMARY KEY, idempotency_key TEXT NOT NULL, amount INT NOT NULL); " +
			"TRUNCATE TABLE payments, ledger RESTART IDENTITY;", nil
	case "04-timeout-recovery":
		return "CREATE TABLE IF NOT EXISTS jobs (id INT PRIMARY KEY, status TEXT NOT NULL, attempts INT NOT NULL); " +
			"TRUNCATE TABLE jobs; " +
			"INSERT INTO jobs (id, status, attempts) VALUES (1, 'pending', 0);", nil
	case "05-failover-readonly":
		return "CREATE TABLE IF NOT EXISTS orders (id INT PRIMARY KEY, status TEXT NOT NULL); " +
			"TRUNCATE TABLE orders;", nil
	default:
		return "", fmt.Errorf("unknown scenario %q", scenario)
	}
}

// RunScenario executes one canonical scenario against the active pgsim harness environment.
func RunScenario(ctx context.Context, cfg Config) error {
	harness, err := pgsim.FromEnv(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = harness.Close() }()

	switch cfg.Scenario {
	case "01-lost-update":
		if cfg.Mode == "fixed" {
			return runLostUpdateFixed(ctx, harness)
		}
		return runLostUpdateBuggy(ctx, harness)
	case "02-write-skew":
		if cfg.Mode == "fixed" {
			return runWriteSkewFixed(ctx, harness)
		}
		return runWriteSkewBuggy(ctx, harness)
	case "03-ambiguous-commit":
		if cfg.Mode == "fixed" {
			return runAmbiguousCommitFixed(ctx, harness)
		}
		return runAmbiguousCommitBuggy(ctx, harness)
	case "04-timeout-recovery":
		if cfg.Mode == "fixed" {
			return runTimeoutRecoveryFixed(ctx, harness)
		}
		return runTimeoutRecoveryBuggy(ctx, harness)
	case "05-failover-readonly":
		if cfg.Mode == "fixed" {
			return runFailoverReadonlyFixed(ctx, harness)
		}
		return runFailoverReadonlyBuggy(ctx, harness)
	default:
		return fmt.Errorf("unknown scenario %q", cfg.Scenario)
	}
}

func isSQLState(err error, code string) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == code
}

func isConnectionResetError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EPIPE) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unexpected eof") ||
		strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "conn closed") ||
		strings.Contains(msg, "closed connection")
}
