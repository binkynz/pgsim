package examples

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/binkynz/pgsim/sdks/go"
)

func runWriteSkewBuggy(ctx context.Context, h *pgsim.Harness) error {
	makeWorker := func(doctorID int) pgsim.WorkerFunc {
		return func(ctx context.Context, w *pgsim.Worker) error {
			conn, err := pgx.Connect(ctx, w.URL())
			if err != nil {
				return err
			}
			defer func() { _ = conn.Close(ctx) }()

			tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
			if err != nil {
				return err
			}
			defer func() { _ = tx.Rollback(ctx) }()

			if err := w.Checkpoint(ctx, "before_check"); err != nil {
				return err
			}

			var activeCount int
			if err := tx.QueryRow(ctx, "SELECT COUNT(*) FROM on_call WHERE on_call = TRUE").Scan(&activeCount); err != nil {
				return err
			}
			if activeCount >= 2 {
				if err := w.Checkpoint(ctx, "before_update"); err != nil {
					return err
				}
				if _, err := tx.Exec(ctx, "UPDATE on_call SET on_call = FALSE WHERE doctor_id = $1", doctorID); err != nil {
					return err
				}
			}
			return tx.Commit(ctx)
		}
	}

	if err := h.Run(ctx, makeWorker(1), makeWorker(2)); err != nil {
		return err
	}
	return verifyWriteSkewInvariant(ctx, h)
}

func runWriteSkewFixed(ctx context.Context, h *pgsim.Harness) error {
	makeWorker := func(doctorID int) pgsim.WorkerFunc {
		return func(ctx context.Context, w *pgsim.Worker) error {
			conn, err := pgx.Connect(ctx, w.URL())
			if err != nil {
				return err
			}
			defer func() { _ = conn.Close(ctx) }()

			tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
			if err != nil {
				return err
			}
			defer func() { _ = tx.Rollback(ctx) }()

			if err := w.Checkpoint(ctx, "before_check"); err != nil {
				return err
			}

			rows, err := tx.Query(ctx, "SELECT doctor_id, on_call FROM on_call ORDER BY doctor_id FOR UPDATE")
			if err != nil {
				return err
			}
			var activeCount int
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

			if activeCount >= 2 {
				if err := w.Checkpoint(ctx, "before_update"); err != nil {
					return err
				}
				if _, err := tx.Exec(ctx, "UPDATE on_call SET on_call = FALSE WHERE doctor_id = $1", doctorID); err != nil {
					return err
				}
			}
			return tx.Commit(ctx)
		}
	}

	if err := h.Run(ctx, makeWorker(1), makeWorker(2)); err != nil {
		return err
	}
	return verifyWriteSkewInvariant(ctx, h)
}

func verifyWriteSkewInvariant(ctx context.Context, h *pgsim.Harness) error {
	check, err := pgx.Connect(ctx, h.UpstreamURL().String())
	if err != nil {
		return err
	}
	defer func() { _ = check.Close(ctx) }()

	var remaining int
	if err := check.QueryRow(ctx, "SELECT COUNT(*) FROM on_call WHERE on_call = TRUE").Scan(&remaining); err != nil {
		return err
	}
	if remaining < 1 {
		return fmt.Errorf("write skew detected: expected at least 1 doctor on call, got %d", remaining)
	}
	return nil
}
