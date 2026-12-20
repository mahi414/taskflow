package handlers

import (
	"errors"
    "time"
	"encoding/json"
	"net/http"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type JobRequest struct {
	Type     string          `json:"type"`
	Payload  json.RawMessage `json:"payload"`
	Priority int             `json:"priority"`
}

type JobHandler struct {
	DB *pgxpool.Pool
}

func (h *JobHandler) CreateJob(w http.ResponseWriter, r *http.Request) {

	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var job JobRequest

	err := json.NewDecoder(r.Body).Decode(&job)
	if err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	if job.Type == "" || len(job.Payload) == 0 {
		http.Error(w, "Type and payload are required", http.StatusBadRequest)
		return
	}

	var jobID string

	err = h.DB.QueryRow(
		r.Context(),
		`INSERT INTO jobs (type, payload, priority)
		 VALUES ($1, $2, $3)
		 RETURNING id`,
		job.Type,
		job.Payload,
		job.Priority,
	).Scan(&jobID)

	if err != nil {
		http.Error(w, "Failed to create job", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)

	json.NewEncoder(w).Encode(map[string]string{
		"message": "Job created successfully",
		"job_id":  jobID,
		"status":  "waiting",
	})
}


func (h *JobHandler) GetJob(w http.ResponseWriter, r *http.Request) {
    // Extract job ID from URL
    jobID := r.PathValue("id")

    var job struct {
        ID          string    `json:"id"`
        Type        string    `json:"type"`
        Payload     []byte    `json:"payload"`
        Status      string    `json:"status"`
        Priority    int       `json:"priority"`
        Attempts    int       `json:"attempts"`
        MaxAttempts int       `json:"max_attempts"`
        CreatedAt   time.Time `json:"created_at"`
    }

    // Fetch job from PostgreSQL
    err := h.DB.QueryRow(
        r.Context(),
        `SELECT id, type, payload, status, priority,
                attempts, max_attempts, created_at
         FROM jobs
         WHERE id = $1`,
        jobID,
    ).Scan(
        &job.ID,
        &job.Type,
        &job.Payload,
        &job.Status,
        &job.Priority,
        &job.Attempts,
        &job.MaxAttempts,
        &job.CreatedAt,
    )

    if errors.Is(err, pgx.ErrNoRows) {
        http.Error(w, "Job not found", http.StatusNotFound)
        return
    }

    if err != nil {
        http.Error(w, "Failed to fetch job", http.StatusInternalServerError)
        return
    }

    w.Header().Set("Content-Type", "application/json")
    json.NewEncoder(w).Encode(job)
}
