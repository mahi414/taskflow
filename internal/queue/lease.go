package queue

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

// RenewLease extends the job lease and updates worker heartbeat.
func RenewLease(
	ctx context.Context,
	pool *pgxpool.Pool,
	jobID string,
	workerID string,
) error {

	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	tag, err := tx.Exec(
		ctx,
		`UPDATE jobs
		 SET lease_expires_at = NOW() + INTERVAL '30 seconds'
		 WHERE id = $1
		   AND status = 'active'
		   AND locked_by = $2`,
		jobID,
		workerID,
	)
	if err != nil {
		return fmt.Errorf("failed to renew job lease: %w", err)
	}

	if tag.RowsAffected() != 1 {
		return fmt.Errorf("job lease renewal rejected: worker no longer owns job")
	}

	_, err = tx.Exec(
		ctx,
		`UPDATE workers
		 SET last_heartbeat_at = NOW()
		 WHERE id = $1`,
		workerID,
	)
	if err != nil {
		return fmt.Errorf("failed to update worker heartbeat: %w", err)
	}

	return tx.Commit(ctx)
}
