
package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"time"

	"taskflow/internal/database"
	"taskflow/internal/handlers"
)

func healthHandler(w http.ResponseWriter, r *http.Request) {
	fmt.Fprintln(w, "TaskFlow API is healthy!")
}

func main() {

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	// Connect to PostgreSQL
	pool, err := database.NewPool(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	fmt.Println("Connected to PostgreSQL!")

	// Create job handler
	jobHandler := &handlers.JobHandler{
		DB: pool,
	}

	// Register API routes
	http.HandleFunc("/health", healthHandler)
	http.HandleFunc("/jobs", jobHandler.CreateJob)
	http.HandleFunc("GET /jobs/{id}", jobHandler.GetJob)

	fmt.Println("TaskFlow API running on port 8000")

	err = http.ListenAndServe(":8000", nil)
	if err != nil {
		log.Fatal(err)
	}
}
