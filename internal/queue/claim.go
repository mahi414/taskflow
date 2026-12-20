
package queue

import (
    "context"

    "github.com/jackc/pgx/v5"
    "github.com/jackc/pgx/v5/pgxpool"
)

type Job struct {
    ID       string
    Type     string
    Payload  []byte
    Attempts int
}

// ClaimJob atomically claims one waiting job.
func ClaimJob(
    ctx context.Context,
    pool *pgxpool.Pool,
    workerID string,
) (*Job, error) {

    var job Job

    err := pool.QueryRow(
        ctx,
        `
        WITH next_job AS (
            SELECT id
            FROM jobs
            WHERE status = 'waiting'
              AND next_run_at <= NOW()
            ORDER BY priority DESC, created_at ASC
            FOR UPDATE SKIP LOCKED
            LIMIT 1
        )
        UPDATE jobs
        SET
            status = 'active',
            locked_by = $1,
            attempts = attempts + 1,
            started_at = COALESCE(started_at, NOW()),
            lease_expires_at = NOW() + INTERVAL '30 seconds'
        WHERE id = (SELECT id FROM next_job)
        RETURNING id, type, payload, attempts
        `,
        workerID,
    ).Scan(
        &job.ID,
        &job.Type,
        &job.Payload,
        &job.Attempts,
    )

    if err != nil {
        if err == pgx.ErrNoRows {
            return nil, nil
        }

        return nil, err
    }

    return &job, nil
}
