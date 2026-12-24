import { Queue } from '../src/queue';
import { Worker } from '../src/worker';
import { pool } from '../src/db';

describe('TaskMesh Queue & Worker Integration', () => {
  const testQueueName = `test-queue-${Math.random().toString(36).substring(2, 7)}`;
  let queue: Queue;

  beforeAll(async () => {
    queue = new Queue(testQueueName);
  });

  afterAll(async () => {
    await pool.query('DELETE FROM taskmesh_jobs WHERE queue_name = $1', [testQueueName]);
    await pool.end();
  });

  test('should enqueue a job and retrieve it', async () => {
    const job = await queue.enqueue('test-task', { foo: 'bar' }, { priority: 5 });
    expect(job).toBeDefined();
    expect(job.name).toBe('test-task');
    expect(job.status).toBe('pending');
    expect(job.priority).toBe(5);

    const fetched = await queue.getJob(job.id);
    expect(fetched).toBeDefined();
    expect(fetched?.payload.foo).toBe('bar');
  });

  test('worker should process job successfully', async () => {
    const job = await queue.enqueue('math-task', { a: 5, b: 10 });
    
    const worker = new Worker({ queueName: testQueueName, concurrency: 1, pollIntervalMs: 100, workerId: 'test-worker' });
    worker.register('math-task', async (j) => {
      return { sum: j.payload.a + j.payload.b };
    });

    worker.start();
    
    // Wait for worker to pick up and process
    await new Promise((resolve) => setTimeout(resolve, 1500));
    await worker.stop();

    const completedJob = await queue.getJob(job.id);
    expect(completedJob?.status).toBe('completed');
    expect(completedJob?.result.sum).toBe(15);
  });
});
