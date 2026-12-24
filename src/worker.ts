import { pool } from './db';
import { Job } from './queue';

export type JobHandler = (job: Job) => Promise<any>;

export interface WorkerOptions {
  queueName?: string;
  concurrency?: number;
  pollIntervalMs?: number;
  workerId?: string;
}

export class Worker {
  private queueName: string;
  private concurrency: number;
  private pollIntervalMs: number;
  private workerId: string;
  private handlers: Map<string, JobHandler> = new Map();
  private isRunning: boolean = false;
  private activeJobsCount: number = 0;
  private pollTimer?: NodeJS.Timeout;

  constructor(options: WorkerOptions = {}) {
    this.queueName = options.queueName || 'default';
    this.concurrency = options.concurrency || 5;
    this.pollIntervalMs = options.pollIntervalMs || 1000;
    this.workerId = options.workerId || `worker-${Math.random().toString(36).substring(2, 9)}`;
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
      while (this.activeJobsCount < this.concurrency && this.isRunning) {
        const job = await this.fetchNextJob();
        if (!job) break; // No jobs available right now

        // Process job asynchronously in worker pool slot
        this.activeJobsCount++;
        this.processJob(job).finally(() => {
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

  private async fetchNextJob(): Promise<Job | null> {
    const client = await pool.connect();
    try {
      await client.query('BEGIN');

      // Atomic SKIP LOCKED job fetching
      const selectQuery = `
        SELECT * FROM taskmesh_jobs
        WHERE queue_name = $1
          AND (
            status = 'pending' 
            OR (status = 'delayed' AND run_at <= NOW())
          )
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

    try {
      const result = await handler(job);
      await this.handleJobSuccess(job, result);
    } catch (err: any) {
      await this.handleJobFailure(job, err);
    }
  }

  private async handleJobSuccess(job: Job, result: any) {
    const query = `
      UPDATE taskmesh_jobs
      SET status = 'completed', result = $1, locked_at = NULL, locked_by = NULL, updated_at = NOW()
      WHERE id = $2;
    `;
    await pool.query(query, [JSON.stringify(result || {}), job.id]);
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
        WHERE id = $3;
      `;
      await pool.query(query, [delaySeconds, error.message, job.id]);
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
        WHERE id = $2;
      `;
      await pool.query(query, [error.message, job.id]);
      console.error(`[Worker ${this.workerId}] Job ${job.id} (${job.name}) moved to DEAD-LETTER QUEUE after ${job.attempts} attempts.`);
    }
  }
}
