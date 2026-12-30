package examples

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/binkynz/pgsim/sdks/go"
)

const (
	ambiguousCommitIdemKey = "pay-001"
	ambiguousCommitAmount  = 50
)

func runAmbiguousCommitBuggy(ctx context.Context, h *pgsim.Harness) error {
	if err := h.Run(ctx, func(ctx context.Context, w *pgsim.Worker) error {
		var lastErr error
		for attempt := 1; attempt <= MaxAttempts; attempt++ {
			err := func() error {
				conn, err := pgx.Connect(ctx, w.URL())
				if err != nil {
					return err
				}
				defer func() { _ = conn.Close(ctx) }()

				if err := w.Checkpoint(ctx, fmt.Sprintf("attempt_%d", attempt)); err != nil {
					return err
				}
				tx, err := conn.Begin(ctx)
				if err != nil {
					return err
				}
				defer func() { _ = tx.Rollback(ctx) }()

				if _, err := tx.Exec(
					ctx,
					"INSERT INTO ledger (idempotency_key, amount) VALUES ($1, $2)",
					ambiguousCommitIdemKey,
					ambiguousCommitAmount,
				); err != nil {
					return err
				}
				return tx.Commit(ctx)
			}()
			if err == nil {
				return nil
			}
			if !isConnectionResetError(err) {
				return err
			}
			lastErr = err
		}
		return lastErr
	}); err != nil {
		return err
	}

	return verifyAmbiguousCommitLedger(ctx, h)
}

func runAmbiguousCommitFixed(ctx context.Context, h *pgsim.Harness) error {
	if err := h.Run(ctx, func(ctx context.Context, w *pgsim.Worker) error {
		var lastErr error
		for attempt := 1; attempt <= MaxAttempts; attempt++ {
			err := func() error {
				conn, err := pgx.Connect(ctx, w.URL())
				if err != nil {
					return err
				}
				defer func() { _ = conn.Close(ctx) }()

				if err := w.Checkpoint(ctx, fmt.Sprintf("attempt_%d", attempt)); err != nil {
					return err
				}
				tx, err := conn.Begin(ctx)
				if err != nil {
					return err
				}
				defer func() { _ = tx.Rollback(ctx) }()

				var inserted string
				err = tx.QueryRow(
					ctx,
					"INSERT INTO payments (idempotency_key, amount) VALUES ($1, $2) ON CONFLICT (idempotency_key) DO NOTHING RETURNING idempotency_key",
					ambiguousCommitIdemKey,
					ambiguousCommitAmount,
				).Scan(&inserted)
				if err != nil && !errors.Is(err, pgx.ErrNoRows) {
					return err
				}
				if err == nil {
					if _, err := tx.Exec(
						ctx,
						"INSERT INTO ledger (idempotency_key, amount) VALUES ($1, $2)",
						ambiguousCommitIdemKey,
						ambiguousCommitAmount,
					); err != nil {
						return err
					}
				}
				return tx.Commit(ctx)
			}()
			if err == nil {
				return nil
			}
			if !isConnectionResetError(err) {
				return err
			}
			lastErr = err
		}
		return lastErr
	}); err != nil {
		return err
	}

	return verifyAmbiguousCommitLedger(ctx, h)
}

func verifyAmbiguousCommitLedger(ctx context.Context, h *pgsim.Harness) error {
	check, err := pgx.Connect(ctx, h.UpstreamURL().String())
	if err != nil {
		return err
	}
	defer func() { _ = check.Close(ctx) }()

	var count, total int
	if err := check.QueryRow(
		ctx,
		"SELECT COUNT(*), COALESCE(SUM(amount), 0) FROM ledger WHERE idempotency_key = $1",
		ambiguousCommitIdemKey,
	).Scan(&count, &total); err != nil {
		return err
	}
	if count != 1 || total != ambiguousCommitAmount {
		return fmt.Errorf("ambiguous commit violated ledger invariant: count=%d, total=%d", count, total)
	}
	return nil
}
