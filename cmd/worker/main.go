package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"taskflow/internal/database"
	"taskflow/internal/queue"

	"taskflow/internal/recovery"
)

func startLeaseRenewal(
	jobID string,
	workerID string,
	pool *pgxpool.Pool,
) (func(), <-chan error) {

	stop := make(chan struct{})
	done := make(chan struct{})
	lost := make(chan error, 1)

	var once sync.Once

	go func() {
		defer close(done)

		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				ctx, cancel := context.WithTimeout(
					context.Background(),
					5*time.Second,
				)

				err := queue.RenewLease(
					ctx,
					pool,
					jobID,
					workerID,
				)

				cancel()

				if err != nil {
					log.Println("Lease renewal failed:", err)
					lost <- err
					return
				}

				log.Println("Lease renewed for job:", jobID)

			case <-stop:
				return
			}
		}
	}()

	stopRenewal := func() {
		once.Do(func() {
			close(stop)
			<-done
		})
	}

	return stopRenewal, lost
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := database.NewPool(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	fmt.Println("Worker connected to PostgreSQL!")

	// Start automatic job recovery
	recoveryCtx, stopRecovery := context.WithCancel(
		context.Background(),
	)
	defer stopRecovery()

	go recovery.StartRecoveryLoop(recoveryCtx, pool)

	hostname, err := os.Hostname()
	if err != nil {
		log.Fatal(err)
	}

	var workerID string

	err = pool.QueryRow(
		ctx,
		`INSERT INTO workers (hostname, pid, concurrency)
		 VALUES ($1, $2, $3)
		 RETURNING id`,
		hostname,
		os.Getpid(),
		1,
	).Scan(&workerID)

	if err != nil {
		log.Fatal(err)
	}

	fmt.Println("Worker registered:", workerID)
	fmt.Println("Worker looking for jobs...")

	for {
		jobCtx, jobCancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)

		job, err := queue.ClaimJob(jobCtx, pool, workerID)
		jobCancel()

		if err != nil {
			log.Println("Error claiming job:", err)
			time.Sleep(time.Second)
			continue
		}

		if job == nil {
			time.Sleep(time.Second)
			continue
		}

		fmt.Println("Job claimed!")
		fmt.Println("Job ID:", job.ID)
		fmt.Println("Job Type:", job.Type)
		fmt.Println("Payload:", string(job.Payload))
		fmt.Println("Attempt:", job.Attempts)

		// Record the beginning of this execution attempt
		var attemptID string

		attemptCtx, attemptCancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)

		err = pool.QueryRow(
			attemptCtx,
			`INSERT INTO job_attempts (
                job_id,
                worker_id,
                attempt_no
            )
            VALUES ($1, $2, $3)
            RETURNING id`,
			job.ID,
			workerID,
			job.Attempts,
		).Scan(&attemptID)

		attemptCancel()

		if err != nil {
			log.Println("Failed to record job attempt:", err)
			continue
		}

		stopLeaseRenewal, leaseLost := startLeaseRenewal(
			job.ID,
			workerID,
			pool,
		)

		// Execute job
		fmt.Println("Executing job...")

		var executionErr error

		switch job.Type {

		case "long_test":
			fmt.Println("Starting long-running job...")

			select {
			case <-time.After(25 * time.Second):
				fmt.Println("Long-running job finished!")

			case err := <-leaseLost:
				executionErr = fmt.Errorf(
					"job execution stopped because lease was lost: %w",
					err,
				)
			}
		case "send_email":
			fmt.Println("Simulating email delivery...")
			fmt.Println("Email payload:", string(job.Payload))

		case "fail_test":
			executionErr = fmt.Errorf("simulated job failure")

		default:
			executionErr = fmt.Errorf(
				"unknown job type: %s", job.Type,
			)
		}

		// Handle failed execution
		if executionErr != nil {

			// Stop renewing before changing job ownership.
			stopLeaseRenewal()

			// Record failed attempt
			failureCtx, failureCancel := context.WithTimeout(
				context.Background(),
				5*time.Second,
			)

			_, historyErr := pool.Exec(
				failureCtx,
				`UPDATE job_attempts
                SET finished_at = NOW(),
                    outcome = 'failure',
                    error = $1
                WHERE id = $2`,
				executionErr.Error(),
				attemptID,
			)

			failureCancel()

			if historyErr != nil {
				log.Println("Failed to update attempt history:", historyErr)
			}

			retryCtx, retryCancel := context.WithTimeout(
				context.Background(),
				5*time.Second,
			)

			status, retryErr := queue.RetryJob(
				retryCtx,
				pool,
				job,
				executionErr,
			)

			retryCancel()

			if retryErr != nil {
				log.Println("Retry failed:", retryErr)
			} else {
				fmt.Println("Job execution failed:", executionErr)
				fmt.Println("Job status:", status)
			}

			continue
		}

		stopLeaseRenewal()

		// Acknowledge successful execution
		completeCtx, completeCancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)

		tag, err := pool.Exec(
			completeCtx,
			`UPDATE jobs
            SET status = 'completed',
                completed_at = NOW(),
                locked_by = NULL,
                lease_expires_at = NULL
            WHERE id = $1
            AND status = 'active'
            AND locked_by = $2
            AND lease_expires_at > NOW()`,
			job.ID,
			workerID,
		)
		completeCancel()

		if err != nil {
			log.Println("Failed to complete job:", err)
			continue
		}

		if tag.RowsAffected() != 1 {
			log.Println("Job completion rejected: lease expired or ownership lost")
			continue
		}

		// Record successful attempt
		historyCtx, historyCancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)

		_, historyErr := pool.Exec(
			historyCtx,
			`UPDATE job_attempts
            SET finished_at = NOW(),
                outcome = 'success'
            WHERE id = $1`,
			attemptID,
		)

		historyCancel()

		if historyErr != nil {
			log.Println("Failed to update attempt history:", historyErr)
		}

		stopLeaseRenewal()

		fmt.Println("Job completed successfully!")
	}
}
