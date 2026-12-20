package recovery

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

// RecoverJobs finds jobs abandoned by workers
// and makes them available for execution again.
func RecoverJobs(
	ctx context.Context,
	pool *pgxpool.Pool,
) (int64, error) {

	tag, err := pool.Exec(
		ctx,
		`UPDATE jobs
		 SET
		     status = CASE
		         WHEN attempts >= max_attempts THEN 'dead'
		         ELSE 'waiting'
		     END,
		     next_run_at = NOW(),
		     locked_by = NULL,
		     lease_expires_at = NULL,
		     last_error = COALESCE(
		         last_error,
		         'Worker lease expired'
		     )
		 WHERE status = 'active'
		   AND (
		       lease_expires_at < NOW()
		       OR locked_by IS NULL
		   )`,
	)

	if err != nil {
		return 0, fmt.Errorf("failed to recover jobs: %w", err)
	}

	return tag.RowsAffected(), nil
}