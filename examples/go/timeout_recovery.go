package examples

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/binkynz/pgsim/sdks/go"
)

func runTimeoutRecoveryBuggy(ctx context.Context, h *pgsim.Harness) error {
	if err := h.Run(ctx, func(ctx context.Context, w *pgsim.Worker) error {
		conn, err := pgx.Connect(ctx, w.URL())
		if err != nil {
			return err
		}
		defer func() { _ = conn.Close(ctx) }()

		if err := w.Checkpoint(ctx, "before_claim"); err != nil {
			return err
		}
		if _, err := conn.Exec(ctx, "BEGIN"); err != nil {
			return err
		}
		if _, err := conn.Exec(ctx, "UPDATE jobs SET status = 'running', attempts = attempts + 1 WHERE id = 1"); err != nil && !isSQLState(err, sqlStateStatementTimeout) {
			_, _ = conn.Exec(ctx, "ROLLBACK")
			return err
		}
		// Bug: ignore 57014 without ROLLBACK so the next statement fails with 25P02.
		if _, err := conn.Exec(ctx, "UPDATE jobs SET status = 'done' WHERE id = 1"); err != nil {
			_, _ = conn.Exec(ctx, "ROLLBACK")
			return err
		}
		_, err = conn.Exec(ctx, "COMMIT")
		return err
	}); err != nil {
		return err
	}

	return verifyTimeoutRecoveryJob(ctx, h)
}

func runTimeoutRecoveryFixed(ctx context.Context, h *pgsim.Harness) error {
	if err := h.Run(ctx, func(ctx context.Context, w *pgsim.Worker) error {
		conn, err := pgx.Connect(ctx, w.URL())
		if err != nil {
			return err
		}
		defer func() { _ = conn.Close(ctx) }()

		var lastErr error
		for attempt := 1; attempt <= MaxAttempts; attempt++ {
			err := func() error {
				if err := w.Checkpoint(ctx, fmt.Sprintf("attempt_%d", attempt)); err != nil {
					return err
				}
				if _, err := conn.Exec(ctx, "BEGIN"); err != nil {
					return err
				}
				if _, err := conn.Exec(ctx, "UPDATE jobs SET status = 'running', attempts = attempts + 1 WHERE id = 1 AND status = 'pending'"); err != nil {
					return err
				}
				if _, err := conn.Exec(ctx, "UPDATE jobs SET status = 'done' WHERE id = 1 AND status IN ('pending', 'running')"); err != nil {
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
	}); err != nil {
		return err
	}

	return verifyTimeoutRecoveryJob(ctx, h)
}

func verifyTimeoutRecoveryJob(ctx context.Context, h *pgsim.Harness) error {
	check, err := pgx.Connect(ctx, h.UpstreamURL().String())
	if err != nil {
		return err
	}
	defer func() { _ = check.Close(ctx) }()

	var status string
	var attempts int
	if err := check.QueryRow(ctx, "SELECT status, attempts FROM jobs WHERE id = 1").Scan(&status, &attempts); err != nil {
		return err
	}
	if status != "done" || attempts < 1 {
		return fmt.Errorf("timeout recovery failed: status=%q, attempts=%d", status, attempts)
	}
	return nil
}
