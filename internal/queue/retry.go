package queue

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// RetryJob schedules another attempt or moves the job to the dead state.
func RetryJob(
	ctx context.Context,
	pool *pgxpool.Pool,
	job *Job,
	executionErr error,
) (string, error) {

	// Exponential backoff: 2s, 4s, 8s, 16s...
	delay := 2 * time.Second

	for i := 1; i < job.Attempts && delay < 300*time.Second; i++ {
		delay *= 2
	}

	if delay > 300*time.Second {
		delay = 300 * time.Second
	}

	var status string

	err := pool.QueryRow(
		ctx,
		`
		UPDATE jobs
		SET
			status = CASE
				WHEN attempts >= max_attempts THEN 'dead'
				ELSE 'waiting'
			END,
			next_run_at = CASE
				WHEN attempts >= max_attempts THEN next_run_at
				ELSE NOW() + ($1 * INTERVAL '1 second')
			END,
			last_error = $2,
			locked_by = NULL,
			lease_expires_at = NULL
		WHERE id = $3
		  AND status = 'active'
		RETURNING status
		`,
		delay.Seconds(),
		executionErr.Error(),
		job.ID,
	).Scan(&status)

	if err != nil {
		return "", fmt.Errorf("failed to schedule retry: %w", err)
	}

	return status, nil
}
