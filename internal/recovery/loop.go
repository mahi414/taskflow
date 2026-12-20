package recovery

import (
	"context"
	"log"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func StartRecoveryLoop(
	ctx context.Context,
	pool *pgxpool.Pool,
) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	log.Println("Recovery loop started")

	for {
		select {
		case <-ticker.C:
			recovered, err := RecoverJobs(ctx, pool)

			if err != nil {
				log.Println("Recovery failed:", err)
				continue
			}

			if recovered > 0 {
				log.Printf("Recovered %d jobs\n", recovered)
			}

		case <-ctx.Done():
			log.Println("Recovery loop stopped")
			return
		}
	}
}