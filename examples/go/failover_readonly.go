package examples

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/binkynz/pgsim/sdks/go"
)

func runFailoverReadonlyBuggy(ctx context.Context, h *pgsim.Harness) error {
	if err := h.Run(ctx, func(ctx context.Context, w *pgsim.Worker) error {
		conn, err := pgx.Connect(ctx, w.URL())
		if err != nil {
			return err
		}
		defer func() { _ = conn.Close(ctx) }()

		if err := w.Checkpoint(ctx, "before_insert"); err != nil {
			return err
		}
		tx, err := conn.Begin(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback(ctx) }()

		if _, err := tx.Exec(ctx, "INSERT INTO orders (id, status) VALUES (1, 'created')"); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}); err != nil {
		return err
	}

	return verifyFailoverReadonlyOrder(ctx, h)
}

func runFailoverReadonlyFixed(ctx context.Context, h *pgsim.Harness) error {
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
				if _, err := conn.Exec(ctx, "BEGIN"); err != nil {
					return err
				}
				if _, err := conn.Exec(ctx, "INSERT INTO orders (id, status) VALUES (1, 'created') ON CONFLICT (id) DO NOTHING"); err != nil {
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
				return nil
			}
			if !isSQLState(err, sqlStateReadOnlyTransaction) {
				return err
			}
			lastErr = err
		}
		return lastErr
	}); err != nil {
		return err
	}

	return verifyFailoverReadonlyOrder(ctx, h)
}

func verifyFailoverReadonlyOrder(ctx context.Context, h *pgsim.Harness) error {
	check, err := pgx.Connect(ctx, h.UpstreamURL().String())
	if err != nil {
		return err
	}
	defer func() { _ = check.Close(ctx) }()

	var status string
	if err := check.QueryRow(ctx, "SELECT status FROM orders WHERE id = 1").Scan(&status); err != nil {
		return err
	}
	if status != "created" {
		return fmt.Errorf("failover readonly violated invariant: status=%q", status)
	}
	return nil
}
