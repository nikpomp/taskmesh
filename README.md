# TaskMesh

Distributed Background Job & Task Queue Engine built from scratch with **Node.js**, **TypeScript**, and **PostgreSQL**.

## Features

- **PostgreSQL Backing**: Single source of truth with atomic `SELECT ... FOR UPDATE SKIP LOCKED` polling to prevent race conditions across distributed workers.
- **Job Lifecycle States**: `pending`, `active`, `completed`, `failed`, `delayed`, `dead_letter`.
- **Concurrency Worker Pools**: Configurable concurrent worker execution.
- **Automatic Retries & Exponential Backoff**: Automatically schedules retries with exponential backoff multipliers.
- **Dead-Letter Queue (DLQ)**: Automatically routes permanently failed jobs to a DLQ for inspection.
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
```bash
npm test
```
