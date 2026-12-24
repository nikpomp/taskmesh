import { pool } from './db';

export interface EnqueueOptions {
  queueName?: string;
  priority?: number;
  maxAttempts?: number;
  backoffSeconds?: number;
  runAt?: Date;
}

export interface Job {
  id: string;
  queue_name: string;
  name: string;
  payload: any;
  status: string;
  priority: number;
  attempts: number;
  max_attempts: number;
  backoff_seconds: number;
  run_at: Date;
  error_message?: string;
  result?: any;
  created_at: Date;
}

export class Queue {
  private queueName: string;

  constructor(queueName: string = 'default') {
    this.queueName = queueName;
  }

  async enqueue(name: string, payload: any, options: EnqueueOptions = {}): Promise<Job> {
    const priority = options.priority ?? 0;
    const maxAttempts = options.maxAttempts ?? 3;
    const backoffSeconds = options.backoffSeconds ?? 5;
    const runAt = options.runAt ?? new Date();

    const query = `
      INSERT INTO taskmesh_jobs (queue_name, name, payload, priority, max_attempts, backoff_seconds, run_at)
      VALUES ($1, $2, $3, $4, $5, $6, $7)
      RETURNING *;
    `;

    const values = [this.queueName, name, JSON.stringify(payload), priority, maxAttempts, backoffSeconds, runAt];
    const { rows } = await pool.query(query, values);
    return rows[0];
  }

  async getJob(id: string): Promise<Job | null> {
    const { rows } = await pool.query('SELECT * FROM taskmesh_jobs WHERE id = $1', [id]);
    return rows[0] || null;
  }

  async getQueueStats(): Promise<any> {
    const query = `
      SELECT status, COUNT(*) as count
      FROM taskmesh_jobs
      WHERE queue_name = $1
      GROUP BY status;
    `;
    const { rows } = await pool.query(query, [this.queueName]);
    return rows;
  }
}
