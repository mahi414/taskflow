# ⚙️ TaskFlow — Distributed Background Job Processing Engine

A Go-based background job processing system built to explore the engineering problems behind reliable asynchronous execution: concurrent job claiming, worker coordination, retries, lease-based ownership, and failure recovery.

TaskFlow separates request handling from background execution. The API accepts work and persists it in PostgreSQL; independent worker processes continuously look for eligible jobs, claim them safely, execute registered handlers, and record their outcomes.

**Tech Stack:** Go 1.25, PostgreSQL, Docker, SQL transactions. Metrics and operational hardening are in progress.

---

## 🚀 Engineering Journey

| Stage | Engineering problem | Implementation / status |
|---|---|---|
| 1. API & persistence | Accept work without executing it in the request | Go API and PostgreSQL-backed job creation |
| 2. Worker execution | Run jobs outside the API process | Standalone Go worker process and handler dispatch |
| 3. Concurrent claiming | Prevent two workers from taking the same job | PostgreSQL transactions with `FOR UPDATE SKIP LOCKED` |
| 4. Retry handling | Recover from temporary handler failures | Exponential retry delay: 2s, 4s, 8s… capped at 300s |
| 5. Worker ownership | Detect jobs held by workers that stop making progress | Lease expiry and renewal *(renewal/completion edge case being fixed)* |
| 6. Recovery & operations | Recover abandoned work and operate safely | Recovery, observability, and operational hardening remain in progress |

> **Project status:** Active development. The core API, worker process, database-backed claiming, handler execution, and retry flow have been implemented and exercised. Lease renewal/completion and production-hardening features are still being validated. This README distinguishes implemented behavior from work in progress.

---

## 🏗️ System Architecture

```mermaid
flowchart TD
    Client[Client / API Consumer]
    API[Go API Server]
    DB[(PostgreSQL)]
    W1[Worker Process 1]
    W2[Worker Process 2]
    WN[Worker Process N]
    Handler[Registered Job Handler]
    Attempts[(job_attempts)]
    Workers[(workers)]

    Client -->|POST /jobs| API
    API -->|Persist waiting job| DB
    W1 -->|Poll and claim| DB
    W2 -->|Poll and claim| DB
    WN -->|Poll and claim| DB
    DB -->|Claimed job| W1
    DB -->|Claimed job| W2
    DB -->|Claimed job| WN
    W1 --> Handler
    W2 --> Handler
    WN --> Handler
    Handler -->|Success / failure| DB
    DB --> Attempts
    W1 -. register / heartbeat .-> Workers
    W2 -. register / heartbeat .-> Workers
    WN -. register / heartbeat .-> Workers
```

### Core components

| Component | Responsibility |
|---|---|
| API server (`cmd/api`) | Receives job requests and persists them; it does not perform the background task itself |
| Worker (`cmd/worker`) | Starts an independent process that polls for jobs, claims work, and invokes handlers |
| Queue / claim logic (`internal/queue`) | Selects eligible jobs and coordinates safe claiming in PostgreSQL |
| Job handlers (`internal/worker`) | Performs the actual work for each supported job type |
| Database (`internal/database`) | Manages PostgreSQL connectivity |
| Recovery (`internal/recovery`) | Recovery-related logic; full crash-recovery behavior is still being completed |
| Metrics (`internal/metrics`) | Metrics-related code; end-to-end observability is still being completed |

---

## 🔄 Job Lifecycle — From API Request to Completion

A job is data stored in PostgreSQL. Creating a job does not execute it. A worker process must claim it and dispatch it to the matching handler.

```mermaid
stateDiagram-v2
    [*] --> Waiting
    Waiting --> Active: Worker claims job
    Active --> Completed: Handler succeeds
    Active --> Waiting: Handler fails / retry scheduled
    Active --> Waiting: Lease expires and recovery requeues
    Waiting --> Active: Worker claims again
    Completed --> [*]
```

1. **Submit:** A client sends a request to `POST /jobs`.
2. **Persist:** The API inserts a job with a waiting status and its type, payload, and priority.
3. **Poll:** Worker processes independently poll PostgreSQL for eligible jobs.
4. **Claim:** A worker claims an available job using a transactional locking strategy.
5. **Execute:** The worker looks up the job type and invokes its registered handler.
6. **Record:** The outcome and attempt information are persisted.
7. **Retry or finish:** Successful jobs are marked completed. Failed jobs are scheduled for another attempt according to the retry delay.

### Starting a worker is not the same as executing a job

```bash
go run ./cmd/worker
```

This starts a worker process. It does **not** mean a job is immediately executed. The process registers itself, connects to PostgreSQL, and waits for eligible work. Actual job code runs only after the worker successfully claims a job and dispatches it to the appropriate handler.

---

## ⚡ Concurrent Job Claiming

If multiple workers poll at the same time, only one should own a particular job. TaskFlow uses PostgreSQL row locking with:

```sql
FOR UPDATE SKIP LOCKED
```

At a high level:

- A worker begins a database transaction.
- It selects an eligible waiting job while locking the selected row.
- `SKIP LOCKED` makes competing workers skip rows already locked by another transaction.
- The claiming transaction updates job ownership/status and commits.
- Other workers can claim different available jobs instead of waiting on the same row.

The database is the shared source of truth. The API does not need to know which worker is free, and workers do not need to communicate with each other directly.

---

## 🔁 Retry Strategy — Exponential Backoff

Transient failures should not cause a worker to retry continuously. TaskFlow schedules failed jobs with an exponentially increasing delay.

| Retry | Delay |
|---:|---:|
| 1 | 2 seconds |
| 2 | 4 seconds |
| 3 | 8 seconds |
| 4 | 16 seconds |
| Further retries | Continues doubling, capped at 300 seconds |

The retry delay reduces repeated pressure on a dependency or handler that may be temporarily unhealthy.

### Current test handlers

| Job type | Purpose |
|---|---|
| `send_email` | Exercises a successful handler path |
| `fail_test` | Intentionally fails to exercise retry scheduling |
| `long_test` | Exercises long-running work and lease renewal |

These are development handlers. `send_email` does not imply that a production email-provider integration is configured.

---

## ⏱️ Lease-Based Job Ownership

A worker should not own a job forever if it crashes or becomes unresponsive. TaskFlow uses a time-limited lease for active jobs.

- A claimed job receives an ownership record and a lease expiry.
- The lease duration used in development is 30 seconds.
- A long-running worker is expected to renew its lease before it expires.
- Completion should be accepted only when the worker still owns a valid lease.

---

## 🗄️ Data Model

| Table | Purpose |
|---|---|
| `jobs` | Stores job type, JSON payload, status, priority, and execution/ownership metadata |
| `workers` | Stores worker registration and worker-related state |
| `job_attempts` | Stores the history of individual execution attempts |

The schema may evolve as recovery, dead-letter handling, and operational features are completed. Apply the migrations in the repository rather than relying on a schema copied from this overview.

---

## 🧰 Tech Stack

| Layer | Technology |
|---|---|
| Language | Go 1.25 |
| API | Go HTTP server |
| Database | PostgreSQL |
| Concurrency coordination | PostgreSQL transactions and row-level locks |
| Local infrastructure | Docker, Docker Compose |
| Database inspection | Beekeeper Studio (optional GUI client) |
| Testing | Go tests and manual API/worker flow tests |
| Observability | Metrics package present; full instrumentation/dashboard workflow in progress |

---

## 📁 Project Structure

```text
taskflow/
├── cmd/
│   ├── api/                 # API server entry point
│   └── worker/              # Worker process entry point
├── internal/
│   ├── api/                 # API setup and routing
│   ├── config/              # Configuration
│   ├── database/            # PostgreSQL connection
│   ├── handlers/            # HTTP handlers
│   ├── metrics/             # Metrics-related code
│   ├── queue/               # Job selection and claiming
│   ├── recovery/            # Recovery-related logic
│   └── worker/              # Worker execution and job handlers
├── migrations/              # Database migrations
├── scripts/                 # Development scripts
├── go.mod
└── README.md
```

---

## 🖥️ Local Development

### Prerequisites

- Go 1.25+
- Docker and Docker Compose
- Git
- Optional: Beekeeper Studio for viewing PostgreSQL tables

### 1. Clone the repository

```bash
git clone <your-repository-url>
cd taskflow
```

### 2. Configure PostgreSQL

The development setup uses PostgreSQL in Docker. The local configuration used during development is:

| Setting | Value |
|---|---|
| Container | `taskflow-postgres` |
| Database | `taskflow` |
| User | `taskflow` |
| Host port | `5432` |
| Persistent volume | `taskflow_pgdata` |

Use the repository's Compose file and migration instructions to create the database and tables. Do not commit local credentials or `.env` files.

### 3. Start the API

```bash
go run ./cmd/api
```

### 4. Start one or more workers

In separate terminals:

```bash
go run ./cmd/worker
```

To test concurrency, start additional worker processes. Each process runs the same worker program and competes for eligible work through PostgreSQL.

> Exact environment variable names, Compose commands, migration commands, and port configuration should be taken from the current source files and Compose configuration. They are intentionally not guessed here.

---

## 🧪 Testing the Job Flow

Submit a job using the API's current request contract:

```bash
curl -X POST http://localhost:8000/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "type": "send_email",
    "payload": {
      "to": "developer@example.com"
    }
  }'
```

This illustrates the flow; adjust the JSON fields to match the request validator in the current code.

Then inspect the database:

- `jobs`: check whether the job moves from waiting to active and then completed.
- `workers`: inspect registered worker records.
- `job_attempts`: inspect recorded execution attempts.

### Useful manual scenarios

1. **Successful execution:** submit a `send_email` job and verify its final state.
2. **Retry behavior:** submit a `fail_test` job and observe the retry schedule and attempt history.
3. **Multiple workers:** start several worker processes and submit multiple jobs; verify that different workers can claim different jobs.
4. **No available jobs:** leave workers running with an empty queue; they should continue polling and wait for new work.
5. **Long-running execution:** submit `long_test` and inspect lease-renewal and completion behavior. The known lease issue above is not yet resolved.

---

## 📌 Implementation Status

| Capability | Status |
|---|---|
| Go API and job creation | Implemented |
| PostgreSQL persistence | Implemented |
| Standalone worker process | Implemented |
| Job handler dispatch | Implemented for development handlers |
| Atomic concurrent claiming | Implemented using `FOR UPDATE SKIP LOCKED` |
| Attempt history | Implemented |
| Exponential retry scheduling | Implemented and manually exercised |
| Worker registration | Implemented |
| Lease expiry | Implemented in development flow |
| Lease renewal + successful completion for long jobs | Needs fixing / further validation |
| Crash recovery and stale-worker requeue | In progress |
| Maximum attempts and dead-letter queue | Planned / not yet verified complete |
| Graceful shutdown and heartbeat hardening | Planned |
| Idempotency for external side effects | Planned |
| Complete metrics, dashboards, and load testing | In progress |
| Production deployment | Not yet claimed |

---

## 🛣️ Roadmap

### Reliability
- [ ] Fix lease renewal and completion ownership checks.
- [ ] Add and verify recovery for jobs abandoned by crashed workers.
- [ ] Define maximum attempts and dead-letter handling.
- [ ] Add manual retry for dead-lettered jobs.
- [ ] Add graceful worker shutdown and safe in-flight job handling.

### Correctness and concurrency
- [ ] Add tests with multiple workers claiming jobs concurrently.
- [ ] Test worker crashes during execution.
- [ ] Test database restarts and temporary connection failures.
- [ ] Add idempotency support for handlers with external side effects.
- [ ] Verify job state transitions and ownership invariants.

### Operations and performance
- [ ] Add worker heartbeat and stale-worker detection.
- [ ] Complete metrics for queue depth, execution duration, retries, and failures.
- [ ] Add structured logs and useful dashboards.
- [ ] Benchmark throughput and latency at different worker counts.
- [ ] Document deployment and operational configuration.

---

## 🧠 Key Engineering Decisions

| Decision | Why it matters |
|---|---|
| Persist jobs in PostgreSQL | Jobs survive API process restarts and can be inspected |
| Run workers as separate processes | API request handling and background execution can scale independently |
| Use `FOR UPDATE SKIP LOCKED` | Workers can claim different rows without blocking on already-claimed rows |
| Record attempts separately | Makes retries and execution history observable |
| Use exponential backoff | Avoids hammering a failing handler or dependency |
| Use leases for active work | Creates a basis for detecting abandoned ownership |
| Treat execution as at-least-once | A crash around completion can lead to re-execution; handlers must tolerate duplicates |

### Delivery semantics

TaskFlow should be treated as an **at-least-once** job execution system, not an exactly-once system. A worker may perform a side effect and crash before persisting completion. A later retry can execute the handler again. Production handlers should therefore use idempotency keys, deduplication, or naturally idempotent operations.

---

## 💡 What This Project Demonstrates

- Building an asynchronous job execution flow with Go and PostgreSQL.
- Separating API request handling from background processing.
- Coordinating concurrent workers using database transactions and row locks.
- Designing retry scheduling and attempt history.
- Understanding leases, ownership, and the failure cases of long-running jobs.
- Thinking about delivery guarantees, idempotency, recovery, and operational visibility.

---

## 👩‍💻 Author

**Mahi Jha**  
MCA Student | Backend & Software Engineering

- GitHub: [mahi414](https://github.com/mahi414)
- LinkedIn: [mahijha](https://www.linkedin.com/in/mahijha/)

---

*TaskFlow is an actively evolving engineering project. Features marked in progress or planned should not be interpreted as production-ready capabilities.*
