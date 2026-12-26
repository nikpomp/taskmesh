# TaskMesh

Distributed Background Job & Task Queue Engine built from scratch with **Node.js**, **TypeScript**, and **PostgreSQL**.

## Features

- **PostgreSQL Backing**: Single source of truth with atomic `SELECT ... FOR UPDATE SKIP LOCKED` polling to prevent race conditions across distributed workers.
- **Job Lifecycle States**: `pending`, `active`, `completed`, `failed`, `delayed`, `dead_letter`.
- **Concurrency Worker Pools**: Configurable concurrent worker execution.
- **Automatic Retries & Exponential Backoff**: Automatically schedules retries with exponential backoff multipliers.
- **Dead-Letter Queue (DLQ)**: Automatically routes permanently failed jobs to a DLQ for inspection.
- **Scheduled Jobs**: `runAt` holds a job until its time arrives.
- **Crash Recovery**: Workers send heartbeats. If one dies, its job returns to the queue once the lease (`leaseMs`, default 30s) expires. A worker that lost its lease cannot overwrite the new owner's result.
- **Graceful Shutdown**: Catches termination signals to finish active jobs cleanly.

---

## Getting Started

### 1. Database Setup
Ensure PostgreSQL is running and create a database:
```sql
CREATE DATABASE taskmesh;
```
Run the schema setup script:
```bash
psql -d taskmesh -f schema.sql
```

### 2. Installation
```bash
npm install
```

### 3. Run Demo
Set your database connection string and run the demo:
```bash
export DATABASE_URL="postgresql://localhost:5432/taskmesh"
npm start
```

### 4. Run Tests
The tests use a real PostgreSQL database with `schema.sql` loaded.
```bash
DATABASE_URL="postgresql://localhost:5432/taskmesh" npm test
```

## Delivery guarantee

Delivery is **at least once**. A job can run twice if a worker dies, or stalls past its lease, after doing the work but before saving the result. Handlers should be idempotent.
