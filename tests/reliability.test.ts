import { pool } from '../src/db';
import { Queue } from '../src/queue';
import { Worker, WorkerOptions } from '../src/worker';
import { simulateCrash, sleep, uniqueQueue, waitForStatus } from './helpers';

describe('Reliability', () => {
  let queueName: string;
  let queue: Queue;
  let workers: Worker[];

  const makeWorker = (options: WorkerOptions = {}) => {
    const worker = new Worker({ queueName, pollIntervalMs: 30, ...options });
    workers.push(worker);
    return worker;
  };

  beforeEach(() => {
    jest.spyOn(console, 'log').mockImplementation(() => {});
    jest.spyOn(console, 'warn').mockImplementation(() => {});
    jest.spyOn(console, 'error').mockImplementation(() => {});
    queueName = uniqueQueue();
    queue = new Queue(queueName);
    workers = [];
  });

  afterEach(async () => {
    await Promise.all(workers.map((w) => w.stop()));
    await pool.query('DELETE FROM taskmesh_jobs WHERE queue_name = $1', [queueName]);
    jest.restoreAllMocks();
  });

  afterAll(() => pool.end());

  test('a scheduled job does not run before runAt', async () => {
    const job = await queue.enqueue('later', {}, { runAt: new Date(Date.now() + 700) });
    const worker = makeWorker();
    worker.register('later', async () => ({ ok: true }));
    worker.start();
    await sleep(300);
    expect((await queue.getJob(job.id))?.status).toBe('pending');
    await waitForStatus(queue, job.id, 'completed');
  });

  test('a job left active by a crashed worker is run again', async () => {
    const job = await queue.enqueue('recover', {});
    await simulateCrash(job.id);
    const worker = makeWorker();
    worker.register('recover', async () => ({ recovered: true }));
    worker.start();
    const done = await waitForStatus(queue, job.id, 'completed');
    expect(done.attempts).toBe(2);
    expect(done.result).toEqual({ recovered: true });
  });

  test('a crashed job with no attempts left goes to the dead-letter state', async () => {
    const job = await queue.enqueue('recover', {}, { maxAttempts: 1 });
    await simulateCrash(job.id, 1);
    const handler = jest.fn(async () => ({}));
    const worker = makeWorker();
    worker.register('recover', handler);
    worker.start();
    const dead = await waitForStatus(queue, job.id, 'dead_letter');
    expect(dead.error_message).toContain('dead-worker');
    expect(handler).not.toHaveBeenCalled();
  });

  test('heartbeats stop a long job from being reclaimed', async () => {
    const job = await queue.enqueue('long', {});
    const handler = jest.fn(async () => {
      await sleep(900);
      return {};
    });
    for (let i = 0; i < 2; i++) {
      const worker = makeWorker({ leaseMs: 300 });
      worker.register('long', handler);
      worker.start();
    }
    const done = await waitForStatus(queue, job.id, 'completed');
    expect(done.attempts).toBe(1);
    expect(handler).toHaveBeenCalledTimes(1);
  });

  test('a worker that lost its lease cannot overwrite the result', async () => {
    const job = await queue.enqueue('slow', {});
    let release!: () => void;
    const blocked = new Promise<void>((resolve) => (release = resolve));
    const worker = makeWorker();
    worker.register('slow', async () => {
      await blocked;
      return { from: 'stale' };
    });
    worker.start();
    await waitForStatus(queue, job.id, 'active');
    await pool.query(
      `UPDATE taskmesh_jobs SET status = 'completed', locked_by = NULL, attempts = 2, result = '{"from":"new"}' WHERE id = $1`,
      [job.id]
    );
    release();
    await worker.stop();
    expect((await queue.getJob(job.id))?.result).toEqual({ from: 'new' });
  });

  test('a failing job is retried, then dead-lettered', async () => {
    const job = await queue.enqueue('fail', {}, { maxAttempts: 2, backoffSeconds: 0 });
    const handler = jest.fn(async () => {
      throw new Error('boom');
    });
    const worker = makeWorker();
    worker.register('fail', handler);
    worker.start();
    const dead = await waitForStatus(queue, job.id, 'dead_letter');
    expect(handler).toHaveBeenCalledTimes(2);
    expect(dead.error_message).toBe('boom');
  });

  test('three workers run 60 jobs exactly once each', async () => {
    const jobs = await Promise.all(Array.from({ length: 60 }, (_, n) => queue.enqueue('count', { n })));
    const seen: number[] = [];
    for (let i = 0; i < 3; i++) {
      const worker = makeWorker({ concurrency: 5 });
      worker.register('count', async (j) => {
        seen.push(j.payload.n);
        return {};
      });
      worker.start();
    }
    await Promise.all(jobs.map((j) => waitForStatus(queue, j.id, 'completed', 8000)));
    expect(seen).toHaveLength(60);
    expect(new Set(seen).size).toBe(60);
  }, 10000);
});
