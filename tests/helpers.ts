import { pool } from '../src/db';
import { Job, Queue } from '../src/queue';

export const uniqueQueue = () => `test-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
export const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

export async function waitForStatus(queue: Queue, id: string, status: string, timeoutMs = 4000): Promise<Job> {
  const deadline = Date.now() + timeoutMs;
  let job = await queue.getJob(id);
  while (job?.status !== status) {
    if (Date.now() > deadline) throw new Error(`Job ${id} is ${job?.status}, expected ${status}`);
    await sleep(25);
    job = await queue.getJob(id);
  }
  return job;
}

/** Put a job in the state left behind by a worker that was killed mid-job. */
export async function simulateCrash(id: string, attempts = 1) {
  await pool.query(
    `UPDATE taskmesh_jobs SET status = 'active', locked_by = 'dead-worker', attempts = $2,
     locked_at = NOW() - INTERVAL '1 hour' WHERE id = $1`,
    [id, attempts]
  );
}
