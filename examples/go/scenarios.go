// Package examples implements the five canonical pgsim concurrency and fault-recovery scenarios.
package examples

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"
	"syscall"

	"github.com/jackc/pgx/v5"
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

var schemaRegexp = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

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

// ValidateSchemaName validates an optional PostgreSQL schema identifier.
func ValidateSchemaName(raw string) (string, error) {
	if raw == "" {
		return "", nil
	}
	if !schemaRegexp.MatchString(raw) {
		return "", fmt.Errorf("invalid schema name %q: expected [A-Za-z_][A-Za-z0-9_]*", raw)
	}
	return raw, nil
}

// TableName returns a schema-qualified table name when schema is non-empty.
func TableName(name, schema string) (string, error) {
	validated, err := ValidateSchemaName(schema)
	if err != nil {
		return "", err
	}
	if validated == "" {
		return name, nil
	}
	return validated + "." + name, nil
}

// ResetSQLForScenario returns idempotent DDL + reset SQL suitable for `pgsim --reset-sql`.
func ResetSQLForScenario(scenario, schema string) (string, error) {
	if !slices.Contains(Scenarios, scenario) {
		return "", fmt.Errorf("unknown scenario %q", scenario)
	}

	switch scenario {
	case "01-lost-update":
		accounts, err := TableName("accounts", schema)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf(
			"CREATE TABLE IF NOT EXISTS %s (id INT PRIMARY KEY, balance INT NOT NULL); "+
				"TRUNCATE TABLE %s; "+
				"INSERT INTO %s (id, balance) VALUES (1, 100);",
			accounts, accounts, accounts,
		), nil
	case "02-write-skew":
		onCall, err := TableName("on_call", schema)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf(
			"CREATE TABLE IF NOT EXISTS %s (doctor_id INT PRIMARY KEY, on_call BOOLEAN NOT NULL); "+
				"TRUNCATE TABLE %s; "+
				"INSERT INTO %s (doctor_id, on_call) VALUES (1, TRUE), (2, TRUE);",
			onCall, onCall, onCall,
		), nil
	case "03-ambiguous-commit":
		payments, err := TableName("payments", schema)
		if err != nil {
			return "", err
		}
		ledger, err := TableName("ledger", schema)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf(
			"CREATE TABLE IF NOT EXISTS %s (idempotency_key TEXT PRIMARY KEY, amount INT NOT NULL); "+
				"CREATE TABLE IF NOT EXISTS %s (id SERIAL PRIMARY KEY, idempotency_key TEXT NOT NULL, amount INT NOT NULL); "+
				"TRUNCATE TABLE %s, %s RESTART IDENTITY;",
			payments, ledger, payments, ledger,
		), nil
	case "04-timeout-recovery":
		jobs, err := TableName("jobs", schema)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf(
			"CREATE TABLE IF NOT EXISTS %s (id INT PRIMARY KEY, status TEXT NOT NULL, attempts INT NOT NULL); "+
				"TRUNCATE TABLE %s; "+
				"INSERT INTO %s (id, status, attempts) VALUES (1, 'pending', 0);",
			jobs, jobs, jobs,
		), nil
	case "05-failover-readonly":
		orders, err := TableName("orders", schema)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf(
			"CREATE TABLE IF NOT EXISTS %s (id INT PRIMARY KEY, status TEXT NOT NULL); "+
				"TRUNCATE TABLE %s;",
			orders, orders,
		), nil
	default:
		return "", fmt.Errorf("unknown scenario %q", scenario)
	}
}

// RunScenario executes one canonical scenario against the active pgsim harness environment.
func RunScenario(ctx context.Context, cfg Config, schema string) error {
	validatedSchema, err := ValidateSchemaName(schema)
	if err != nil {
		return err
	}

	harness, err := pgsim.FromEnv(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = harness.Close() }()

	switch cfg.Scenario {
	case "01-lost-update":
		return runLostUpdate(ctx, harness, cfg.Mode, validatedSchema)
	case "02-write-skew":
		return runWriteSkew(ctx, harness, cfg.Mode, validatedSchema)
	case "03-ambiguous-commit":
		return runAmbiguousCommit(ctx, harness, cfg.Mode, validatedSchema)
	case "04-timeout-recovery":
		return runTimeoutRecovery(ctx, harness, cfg.Mode, validatedSchema)
	case "05-failover-readonly":
		return runFailoverReadonly(ctx, harness, cfg.Mode, validatedSchema)
	default:
		return fmt.Errorf("unknown scenario %q", cfg.Scenario)
	}
}

func checkpoint(ctx context.Context, w *pgsim.Worker, raw string) error {
	label, err := pgsim.ParseCheckpointLabel(raw)
	if err != nil {
		return err
	}
	return w.Checkpoint(ctx, label)
}

func connectWorker(ctx context.Context, h *pgsim.Harness, w *pgsim.Worker) (*pgx.Conn, error) {
	ep, err := w.ConnectionURL(h.ProxyURL())
	if err != nil {
		return nil, err
	}
	return pgx.Connect(ctx, ep.String())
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

func runLostUpdate(ctx context.Context, h *pgsim.Harness, mode, schema string) error {
	accounts, err := TableName("accounts", schema)
	if err != nil {
		return err
	}
	selectSQL := fmt.Sprintf("SELECT balance FROM %s WHERE id = 1", accounts)
	if mode == "fixed" {
		selectSQL += " FOR UPDATE"
	}

	makeWorker := func(delta int) func(context.Context, *pgsim.Worker) error {
		return func(ctx context.Context, w *pgsim.Worker) error {
			conn, err := connectWorker(ctx, h, w)
			if err != nil {
				return err
			}
			defer func() { _ = conn.Close(ctx) }()

			tx, err := conn.Begin(ctx)
			if err != nil {
				return err
			}
			defer func() { _ = tx.Rollback(ctx) }()

			if err := checkpoint(ctx, w, "before_read"); err != nil {
				return err
			}
			var balance int
			if err := tx.QueryRow(ctx, selectSQL).Scan(&balance); err != nil {
				return err
			}
			if err := checkpoint(ctx, w, "before_update"); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, fmt.Sprintf("UPDATE %s SET balance = $1 WHERE id = 1", accounts), balance+delta); err != nil {
				return err
			}
			return tx.Commit(ctx)
		}
	}

	if err := h.RunWorkers(ctx, map[pgsim.WorkerID]func(context.Context, *pgsim.Worker) error{
		1: makeWorker(10),
		2: makeWorker(20),
	}); err != nil {
		return err
	}

	check, err := pgx.Connect(ctx, h.UpstreamURL().String())
	if err != nil {
		return err
	}
	defer func() { _ = check.Close(ctx) }()

	var balance int
	if err := check.QueryRow(ctx, fmt.Sprintf("SELECT balance FROM %s WHERE id = 1", accounts)).Scan(&balance); err != nil {
		return err
	}
	if balance != 130 {
		return fmt.Errorf("lost update detected: expected balance=130, got %d", balance)
	}
	return nil
}

func runWriteSkew(ctx context.Context, h *pgsim.Harness, mode, schema string) error {
	onCall, err := TableName("on_call", schema)
	if err != nil {
		return err
	}

	makeWorker := func(doctorID int) func(context.Context, *pgsim.Worker) error {
		return func(ctx context.Context, w *pgsim.Worker) error {
			conn, err := connectWorker(ctx, h, w)
			if err != nil {
				return err
			}
			defer func() { _ = conn.Close(ctx) }()

			isoLevel := pgx.RepeatableRead
			if mode == "fixed" {
				isoLevel = pgx.ReadCommitted
			}
			tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: isoLevel})
			if err != nil {
				return err
			}
			defer func() { _ = tx.Rollback(ctx) }()

			if err := checkpoint(ctx, w, "before_check"); err != nil {
				return err
			}

			var activeCount int
			if mode == "fixed" {
				rows, err := tx.Query(ctx, fmt.Sprintf("SELECT doctor_id, on_call FROM %s ORDER BY doctor_id FOR UPDATE", onCall))
				if err != nil {
					return err
				}
				for rows.Next() {
					var id int
					var flag bool
					if err := rows.Scan(&id, &flag); err != nil {
						rows.Close()
						return err
					}
					if flag {
						activeCount++
					}
				}
				if err := rows.Err(); err != nil {
					rows.Close()
					return err
				}
				rows.Close()
			} else {
				if err := tx.QueryRow(ctx, fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE on_call = TRUE", onCall)).Scan(&activeCount); err != nil {
					return err
				}
			}

			if activeCount >= 2 {
				if err := checkpoint(ctx, w, "before_update"); err != nil {
					return err
				}
				if _, err := tx.Exec(ctx, fmt.Sprintf("UPDATE %s SET on_call = FALSE WHERE doctor_id = $1", onCall), doctorID); err != nil {
					return err
				}
			}
			return tx.Commit(ctx)
		}
	}

	if err := h.RunWorkers(ctx, map[pgsim.WorkerID]func(context.Context, *pgsim.Worker) error{
		1: makeWorker(1),
		2: makeWorker(2),
	}); err != nil {
		return err
	}

	check, err := pgx.Connect(ctx, h.UpstreamURL().String())
	if err != nil {
		return err
	}
	defer func() { _ = check.Close(ctx) }()

	var remaining int
	if err := check.QueryRow(ctx, fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE on_call = TRUE", onCall)).Scan(&remaining); err != nil {
		return err
	}
	if remaining < 1 {
		return fmt.Errorf("write skew detected: expected at least 1 doctor on call, got %d", remaining)
	}
	return nil
}

func runAmbiguousCommit(ctx context.Context, h *pgsim.Harness, mode, schema string) error {
	payments, err := TableName("payments", schema)
	if err != nil {
		return err
	}
	ledger, err := TableName("ledger", schema)
	if err != nil {
		return err
	}
	const idemKey = "pay-001"
	const amount = 50

	var lastErr error
	for attempt := 1; attempt <= MaxAttempts; attempt++ {
		w := h.Worker(pgsim.WorkerID(attempt))
		if err := w.Register(ctx); err != nil {
			return err
		}
		err := func() error {
			defer func() {
				doneCtx, cancel := context.WithTimeout(context.Background(), pgsim.DefaultDoneTimeout)
				defer cancel()
				_ = w.Done(doneCtx)
			}()

			conn, err := connectWorker(ctx, h, w)
			if err != nil {
				return err
			}
			defer func() { _ = conn.Close(ctx) }()

			if err := checkpoint(ctx, w, fmt.Sprintf("attempt_%d", attempt)); err != nil {
				return err
			}
			tx, err := conn.Begin(ctx)
			if err != nil {
				return err
			}
			defer func() { _ = tx.Rollback(ctx) }()

			if mode == "fixed" {
				var inserted string
				err := tx.QueryRow(
					ctx,
					fmt.Sprintf("INSERT INTO %s (idempotency_key, amount) VALUES ($1, $2) ON CONFLICT (idempotency_key) DO NOTHING RETURNING idempotency_key", payments),
					idemKey,
					amount,
				).Scan(&inserted)
				if err != nil && !errors.Is(err, pgx.ErrNoRows) {
					return err
				}
				if err == nil {
					if _, err := tx.Exec(ctx, fmt.Sprintf("INSERT INTO %s (idempotency_key, amount) VALUES ($1, $2)", ledger), idemKey, amount); err != nil {
						return err
					}
				}
			} else {
				if _, err := tx.Exec(ctx, fmt.Sprintf("INSERT INTO %s (idempotency_key, amount) VALUES ($1, $2)", ledger), idemKey, amount); err != nil {
					return err
				}
			}
			return tx.Commit(ctx)
		}()
		if err == nil {
			lastErr = nil
			break
		}
		if !isConnectionResetError(err) {
			return err
		}
		lastErr = err
	}
	if lastErr != nil {
		return lastErr
	}

	check, err := pgx.Connect(ctx, h.UpstreamURL().String())
	if err != nil {
		return err
	}
	defer func() { _ = check.Close(ctx) }()

	var count, total int
	if err := check.QueryRow(
		ctx,
		fmt.Sprintf("SELECT COUNT(*), COALESCE(SUM(amount), 0) FROM %s WHERE idempotency_key = $1", ledger),
		idemKey,
	).Scan(&count, &total); err != nil {
		return err
	}
	if count != 1 || total != amount {
		return fmt.Errorf("ambiguous commit violated ledger invariant: count=%d, total=%d", count, total)
	}
	return nil
}

func runTimeoutRecovery(ctx context.Context, h *pgsim.Harness, mode, schema string) error {
	jobs, err := TableName("jobs", schema)
	if err != nil {
		return err
	}

	if err := h.RunWorkers(ctx, map[pgsim.WorkerID]func(context.Context, *pgsim.Worker) error{
		1: func(ctx context.Context, w *pgsim.Worker) error {
			conn, err := connectWorker(ctx, h, w)
			if err != nil {
				return err
			}
			defer func() { _ = conn.Close(ctx) }()

			if mode == "buggy" {
				if err := checkpoint(ctx, w, "before_claim"); err != nil {
					return err
				}
				if _, err := conn.Exec(ctx, "BEGIN"); err != nil {
					return err
				}
				if _, err := conn.Exec(ctx, fmt.Sprintf("UPDATE %s SET status = 'running', attempts = attempts + 1 WHERE id = 1", jobs)); err != nil && !isSQLState(err, sqlStateStatementTimeout) {
					_, _ = conn.Exec(ctx, "ROLLBACK")
					return err
				}
				// Bug: ignore 57014 without ROLLBACK so the next statement fails with 25P02.
				if _, err := conn.Exec(ctx, fmt.Sprintf("UPDATE %s SET status = 'done' WHERE id = 1", jobs)); err != nil {
					_, _ = conn.Exec(ctx, "ROLLBACK")
					return err
				}
				_, err := conn.Exec(ctx, "COMMIT")
				return err
			}

			var lastErr error
			for attempt := 1; attempt <= MaxAttempts; attempt++ {
				err := func() error {
					if err := checkpoint(ctx, w, fmt.Sprintf("attempt_%d", attempt)); err != nil {
						return err
					}
					if _, err := conn.Exec(ctx, "BEGIN"); err != nil {
						return err
					}
					if _, err := conn.Exec(ctx, fmt.Sprintf("UPDATE %s SET status = 'running', attempts = attempts + 1 WHERE id = 1 AND status = 'pending'", jobs)); err != nil {
						return err
					}
					if _, err := conn.Exec(ctx, fmt.Sprintf("UPDATE %s SET status = 'done' WHERE id = 1 AND status IN ('pending', 'running')", jobs)); err != nil {
						return err
					}
					_, err := conn.Exec(ctx, "COMMIT")
					return err
				}()
				if err == nil {
					return nil
				}
				if !isSQLState(err, sqlStateStatementTimeout) {
					return err
				}
				lastErr = err
				_, _ = conn.Exec(ctx, "ROLLBACK")
			}
			return lastErr
		},
	}); err != nil {
		return err
	}

	check, err := pgx.Connect(ctx, h.UpstreamURL().String())
	if err != nil {
		return err
	}
	defer func() { _ = check.Close(ctx) }()

	var status string
	var attempts int
	if err := check.QueryRow(ctx, fmt.Sprintf("SELECT status, attempts FROM %s WHERE id = 1", jobs)).Scan(&status, &attempts); err != nil {
		return err
	}
	if status != "done" || attempts < 1 {
		return fmt.Errorf("timeout recovery failed: status=%q, attempts=%d", status, attempts)
	}
	return nil
}

func runFailoverReadonly(ctx context.Context, h *pgsim.Harness, mode, schema string) error {
	orders, err := TableName("orders", schema)
	if err != nil {
		return err
	}

	if mode == "buggy" {
		if err := h.RunWorkers(ctx, map[pgsim.WorkerID]func(context.Context, *pgsim.Worker) error{
			1: func(ctx context.Context, w *pgsim.Worker) error {
				conn, err := connectWorker(ctx, h, w)
				if err != nil {
					return err
				}
				defer func() { _ = conn.Close(ctx) }()
				if err := checkpoint(ctx, w, "before_insert"); err != nil {
					return err
				}
				tx, err := conn.Begin(ctx)
				if err != nil {
					return err
				}
				defer func() { _ = tx.Rollback(ctx) }()
				if _, err := tx.Exec(ctx, fmt.Sprintf("INSERT INTO %s (id, status) VALUES (1, 'created')", orders)); err != nil {
					return err
				}
				return tx.Commit(ctx)
			},
		}); err != nil {
			return err
		}
	} else {
		var lastErr error
		for attempt := 1; attempt <= MaxAttempts; attempt++ {
			w := h.Worker(pgsim.WorkerID(attempt))
			if err := w.Register(ctx); err != nil {
				return err
			}
			err := func() error {
				defer func() {
					doneCtx, cancel := context.WithTimeout(context.Background(), pgsim.DefaultDoneTimeout)
					defer cancel()
					_ = w.Done(doneCtx)
				}()

				conn, err := connectWorker(ctx, h, w)
				if err != nil {
					return err
				}
				defer func() { _ = conn.Close(ctx) }()
				if err := checkpoint(ctx, w, fmt.Sprintf("attempt_%d", attempt)); err != nil {
					return err
				}
				if _, err := conn.Exec(ctx, "BEGIN"); err != nil {
					return err
				}
				if _, err := conn.Exec(ctx, fmt.Sprintf("INSERT INTO %s (id, status) VALUES (1, 'created') ON CONFLICT (id) DO NOTHING", orders)); err != nil {
					_, _ = conn.Exec(ctx, "ROLLBACK")
					return err
				}
				if _, err := conn.Exec(ctx, "COMMIT"); err != nil {
					_, _ = conn.Exec(ctx, "ROLLBACK")
					return err
				}
				return nil
			}()
			if err == nil {
				lastErr = nil
				break
			}
			if !isSQLState(err, sqlStateReadOnlyTransaction) {
				return err
			}
			lastErr = err
		}
		if lastErr != nil {
			return lastErr
		}
	}

	check, err := pgx.Connect(ctx, h.UpstreamURL().String())
	if err != nil {
		return err
	}
	defer func() { _ = check.Close(ctx) }()

	var status string
	if err := check.QueryRow(ctx, fmt.Sprintf("SELECT status FROM %s WHERE id = 1", orders)).Scan(&status); err != nil {
		return err
	}
	if status != "created" {
		return fmt.Errorf("failover readonly violated invariant: status=%q", status)
	}
	return nil
}
