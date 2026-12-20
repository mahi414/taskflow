package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"taskflow/internal/database"
	"taskflow/internal/queue"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := database.NewPool(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	fmt.Println("Worker connected to PostgreSQL!")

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

		// Execute job
		fmt.Println("Executing job...")

		var executionErr error

		switch job.Type {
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

		// Acknowledge successful execution
		completeCtx, completeCancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)

		_, err = pool.Exec(
			completeCtx,
			`UPDATE jobs
			 SET status = 'completed',
			     completed_at = NOW(),
			     locked_by = NULL,
			     lease_expires_at = NULL
			 WHERE id = $1
			   AND status = 'active'
			   AND locked_by = $2`,
			job.ID,
			workerID,
		)

		completeCancel()

		if err != nil {
			log.Println("Failed to complete job:", err)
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

		fmt.Println("Job completed successfully!")
	}
}
