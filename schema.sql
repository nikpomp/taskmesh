-- Enums for job status
CREATE TYPE job_status AS ENUM ('pending', 'active', 'completed', 'failed', 'delayed', 'dead_letter');

-- Main Jobs Table
CREATE TABLE IF NOT EXISTS taskmesh_jobs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    queue_name VARCHAR(255) NOT NULL,
    name VARCHAR(255) NOT NULL,
    payload JSONB NOT NULL DEFAULT '{}',
    status job_status NOT NULL DEFAULT 'pending',
    priority INT NOT NULL DEFAULT 0,
    attempts INT NOT NULL DEFAULT 0,
    max_attempts INT NOT NULL DEFAULT 3,
    backoff_seconds INT NOT NULL DEFAULT 5,
    run_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    locked_at TIMESTAMPTZ,
    locked_by VARCHAR(255),
    error_message TEXT,
    result JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Indexes for lightning-fast polling using SKIP LOCKED
CREATE INDEX IF NOT EXISTS idx_taskmesh_jobs_poll 
ON taskmesh_jobs (queue_name, status, priority DESC, run_at ASC) 
WHERE status IN ('pending', 'delayed');

CREATE INDEX IF NOT EXISTS idx_taskmesh_jobs_status 
ON taskmesh_jobs (status);

-- Lets workers find jobs whose lease has expired
CREATE INDEX IF NOT EXISTS idx_taskmesh_jobs_lease
ON taskmesh_jobs (queue_name, locked_at)
WHERE status = 'active';
