package examples

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/binkynz/pgsim/sdks/go"
)

func runLostUpdateBuggy(ctx context.Context, h *pgsim.Harness) error {
	makeWorker := func(delta int) pgsim.WorkerFunc {
		return func(ctx context.Context, w *pgsim.Worker) error {
			conn, err := pgx.Connect(ctx, w.URL())
			if err != nil {
				return err
			}
			defer func() { _ = conn.Close(ctx) }()

			tx, err := conn.Begin(ctx)
			if err != nil {
				return err
			}
			defer func() { _ = tx.Rollback(ctx) }()

			if err := w.Checkpoint(ctx, "before_read"); err != nil {
				return err
			}
			var balance int
			if err := tx.QueryRow(ctx, "SELECT balance FROM accounts WHERE id = 1").Scan(&balance); err != nil {
				return err
			}
			if err := w.Checkpoint(ctx, "before_update"); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, "UPDATE accounts SET balance = $1 WHERE id = 1", balance+delta); err != nil {
				return err
			}
			return tx.Commit(ctx)
		}
	}

	if err := h.Run(ctx, makeWorker(10), makeWorker(20)); err != nil {
		return err
	}
	return verifyLostUpdateBalance(ctx, h)
}

func runLostUpdateFixed(ctx context.Context, h *pgsim.Harness) error {
	makeWorker := func(delta int) pgsim.WorkerFunc {
		return func(ctx context.Context, w *pgsim.Worker) error {
			conn, err := pgx.Connect(ctx, w.URL())
			if err != nil {
				return err
			}
			defer func() { _ = conn.Close(ctx) }()

			tx, err := conn.Begin(ctx)
			if err != nil {
				return err
			}
			defer func() { _ = tx.Rollback(ctx) }()

			if err := w.Checkpoint(ctx, "before_read"); err != nil {
				return err
			}
			var balance int
			if err := tx.QueryRow(ctx, "SELECT balance FROM accounts WHERE id = 1 FOR UPDATE").Scan(&balance); err != nil {
				return err
			}
			if err := w.Checkpoint(ctx, "before_update"); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, "UPDATE accounts SET balance = $1 WHERE id = 1", balance+delta); err != nil {
				return err
			}
			return tx.Commit(ctx)
		}
	}

	if err := h.Run(ctx, makeWorker(10), makeWorker(20)); err != nil {
		return err
	}
	return verifyLostUpdateBalance(ctx, h)
}

func verifyLostUpdateBalance(ctx context.Context, h *pgsim.Harness) error {
	check, err := pgx.Connect(ctx, h.UpstreamURL().String())
	if err != nil {
		return err
	}
	defer func() { _ = check.Close(ctx) }()

	var balance int
	if err := check.QueryRow(ctx, "SELECT balance FROM accounts WHERE id = 1").Scan(&balance); err != nil {
		return err
	}
	if balance != 130 {
		return fmt.Errorf("lost update detected: expected balance=130, got %d", balance)
	}
	return nil
}
