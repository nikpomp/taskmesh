import { pool } from './db';
import { Job } from './queue';

export type JobHandler = (job: Job) => Promise<any>;

export interface WorkerOptions {
  queueName?: string;
  concurrency?: number;
  pollIntervalMs?: number;
  workerId?: string;
  /** How long a worker may hold a job without a heartbeat before others can reclaim it. */
  leaseMs?: number;
}

export class Worker {
  private queueName: string;
  private concurrency: number;
  private pollIntervalMs: number;
  private workerId: string;
  private handlers: Map<string, JobHandler> = new Map();
  private isRunning: boolean = false;
  private activeJobsCount: number = 0;
  private leaseMs: number;
  private pollTimer?: NodeJS.Timeout;

  constructor(options: WorkerOptions = {}) {
    this.queueName = options.queueName || 'default';
    this.concurrency = options.concurrency || 5;
    this.pollIntervalMs = options.pollIntervalMs || 1000;
    this.workerId = options.workerId || `worker-${Math.random().toString(36).substring(2, 9)}`;
    this.leaseMs = options.leaseMs ?? 30000;
  }

  register(jobName: string, handler: JobHandler) {
    this.handlers.set(jobName, handler);
  }

  start() {
    if (this.isRunning) return;
    this.isRunning = true;
    console.log(`[Worker ${this.workerId}] Started polling queue "${this.queueName}" with concurrency ${this.concurrency}`);
    this.poll();
  }

  async stop() {
    if (!this.isRunning) return;
    this.isRunning = false;
    if (this.pollTimer) clearTimeout(this.pollTimer);
    console.log(`[Worker ${this.workerId}] Stopping... Waiting for active jobs (${this.activeJobsCount}) to finish.`);
    
    while (this.activeJobsCount > 0) {
      await new Promise((resolve) => setTimeout(resolve, 200));
    }
    console.log(`[Worker ${this.workerId}] Stopped gracefully.`);
  }

  private async poll() {
    if (!this.isRunning) return;

    try {
      await this.reclaimExpiredJobs();
      while (this.activeJobsCount < this.concurrency && this.isRunning) {
        const job = await this.fetchNextJob();
        if (!job) break; // No jobs available right now

        // Process job asynchronously in worker pool slot
        this.activeJobsCount++;
        this.processJob(job)
          .catch((err) => {
            // The job keeps its lease and is reclaimed once that expires.
            console.error(`[Worker ${this.workerId}] Could not record result of job ${job.id}:`, err);
          })
          .finally(() => {
            this.activeJobsCount--;
          });
      }
    } catch (err) {
      console.error(`[Worker ${this.workerId}] Error during polling:`, err);
    }

    if (this.isRunning) {
      this.pollTimer = setTimeout(() => this.poll(), this.pollIntervalMs);
    }
  }

  /**
   * Recover jobs whose worker died: an active job with no heartbeat inside the
   * lease goes back to the queue, or to the dead-letter state if it has no
   * attempts left.
   */
  private async reclaimExpiredJobs(): Promise<void> {
    const { rows } = await pool.query(
      `UPDATE taskmesh_jobs
       SET status = CASE WHEN attempts >= max_attempts THEN 'dead_letter' ELSE 'pending' END::job_status,
           error_message = 'Lease expired: worker ' || COALESCE(locked_by, 'unknown') || ' stopped responding',
           run_at = NOW(), locked_at = NULL, locked_by = NULL, updated_at = NOW()
       WHERE id IN (
         SELECT id FROM taskmesh_jobs
         WHERE queue_name = $1 AND status = 'active'
           AND locked_at < NOW() - INTERVAL '1 millisecond' * $2
         FOR UPDATE SKIP LOCKED
       )
       RETURNING id, status;`,
      [this.queueName, this.leaseMs]
    );
    for (const row of rows) {
      console.warn(`[Worker ${this.workerId}] Reclaimed job ${row.id} -> ${row.status}`);
    }
  }

  private startHeartbeat(job: Job): NodeJS.Timeout {
    return setInterval(() => {
      pool
        .query(
          `UPDATE taskmesh_jobs SET locked_at = NOW()
           WHERE id = $1 AND locked_by = $2 AND attempts = $3 AND status = 'active'`,
          [job.id, this.workerId, job.attempts]
        )
        .catch((err) => console.error(`[Worker ${this.workerId}] Heartbeat failed for ${job.id}:`, err));
    }, Math.max(10, Math.floor(this.leaseMs / 3)));
  }

  private async fetchNextJob(): Promise<Job | null> {
    const client = await pool.connect();
    try {
      await client.query('BEGIN');

      // Atomic SKIP LOCKED job fetching
      const selectQuery = `
        SELECT * FROM taskmesh_jobs
        WHERE queue_name = $1
          AND status IN ('pending', 'delayed')
          AND run_at <= NOW()
        ORDER BY priority DESC, run_at ASC
        LIMIT 1
        FOR UPDATE SKIP LOCKED;
      `;

      const { rows } = await client.query(selectQuery, [this.queueName]);
      if (rows.length === 0) {
        await client.query('COMMIT');
        return null;
      }

      const job = rows[0];

      // Mark job as active and locked by this worker
      const updateQuery = `
        UPDATE taskmesh_jobs
        SET status = 'active', locked_at = NOW(), locked_by = $1, attempts = attempts + 1, updated_at = NOW()
        WHERE id = $2
        RETURNING *;
      `;

      const updateResult = await client.query(updateQuery, [this.workerId, job.id]);
      await client.query('COMMIT');
      return updateResult.rows[0];
    } catch (err) {
      await client.query('ROLLBACK');
      throw err;
    } finally {
      client.release();
    }
  }

  private async processJob(job: Job) {
    const handler = this.handlers.get(job.name);
    console.log(`[Worker ${this.workerId}] Processing job ${job.id} (${job.name}), attempt ${job.attempts}/${job.max_attempts}`);

    if (!handler) {
      await this.handleJobFailure(job, new Error(`No handler registered for job type: ${job.name}`));
      return;
    }

    const heartbeat = this.startHeartbeat(job);
    try {
      let result: any;
      try {
        result = await handler(job);
      } catch (err: any) {
        await this.handleJobFailure(job, err instanceof Error ? err : new Error(String(err)));
        return;
      }
      await this.handleJobSuccess(job, result);
    } finally {
      clearInterval(heartbeat);
    }
  }

  private logLostLease(job: Job) {
    console.warn(`[Worker ${this.workerId}] Lost the lease on job ${job.id}; result discarded.`);
  }

  private async handleJobSuccess(job: Job, result: any) {
    const query = `
      UPDATE taskmesh_jobs
      SET status = 'completed', result = $1, locked_at = NULL, locked_by = NULL, updated_at = NOW()
      WHERE id = $2 AND locked_by = $3 AND attempts = $4 AND status = 'active';
    `;
    const { rowCount } = await pool.query(query, [JSON.stringify(result ?? {}), job.id, this.workerId, job.attempts]);
    if (!rowCount) return this.logLostLease(job);
    console.log(`[Worker ${this.workerId}] Job ${job.id} (${job.name}) COMPLETED successfully.`);
  }

  private async handleJobFailure(job: Job, error: Error) {
    console.error(`[Worker ${this.workerId}] Job ${job.id} (${job.name}) FAILED: ${error.message}`);

    if (job.attempts < job.max_attempts) {
      // Exponential Backoff calculation: backoff * (2 ^ (attempts - 1))
      const delaySeconds = job.backoff_seconds * Math.pow(2, job.attempts - 1);
      const query = `
        UPDATE taskmesh_jobs
        SET status = 'delayed', 
            run_at = NOW() + INTERVAL '1 second' * $1, 
            error_message = $2, 
            locked_at = NULL, 
            locked_by = NULL, 
            updated_at = NOW()
        WHERE id = $3 AND locked_by = $4 AND attempts = $5 AND status = 'active';
      `;
      const { rowCount } = await pool.query(query, [delaySeconds, error.message, job.id, this.workerId, job.attempts]);
      if (!rowCount) return this.logLostLease(job);
      console.log(`[Worker ${this.workerId}] Job ${job.id} scheduled for retry in ${delaySeconds}s (Attempt ${job.attempts}/${job.max_attempts})`);
    } else {
      // Move to Dead-Letter Queue (DLQ)
      const query = `
        UPDATE taskmesh_jobs
        SET status = 'dead_letter', 
            error_message = $1, 
            locked_at = NULL, 
            locked_by = NULL, 
            updated_at = NOW()
        WHERE id = $2 AND locked_by = $3 AND attempts = $4 AND status = 'active';
      `;
      const { rowCount } = await pool.query(query, [error.message, job.id, this.workerId, job.attempts]);
      if (!rowCount) return this.logLostLease(job);
      console.error(`[Worker ${this.workerId}] Job ${job.id} (${job.name}) moved to DEAD-LETTER QUEUE after ${job.attempts} attempts.`);
    }
  }
}
