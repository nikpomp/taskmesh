import { Queue } from './queue';
import { Worker } from './worker';
import { pool } from './db';

async function main() {
  console.log('=== TaskMesh Distributed Background Job Engine Demo ===\n');

  // Test database connection
  try {
    const res = await pool.query('SELECT NOW()');
    console.log(`[Database] Connected successfully at ${res.rows[0].now}`);
  } catch (err) {
    console.error('[Database] Connection failed. Make sure PostgreSQL is running and DATABASE_URL is set.', err);
    process.exit(1);
  }

  const queueName = 'demo-queue';
  const queue = new Queue(queueName);
  const worker = new Worker({ queueName, concurrency: 2, pollIntervalMs: 500 });

  // Register task handlers
  worker.register('send-email', async (job) => {
    console.log(`[Task:send-email] Sending email to ${job.payload.to} with subject "${job.payload.subject}"...`);
    await new Promise((resolve) => setTimeout(resolve, 1000)); // simulate work
    if (job.payload.shouldFail && job.attempts < 2) {
      throw new Error('SMTP connection timeout');
    }
    return { sent: true, timestamp: new Date().toISOString() };
  });

  worker.register('process-payment', async (job) => {
    console.log(`[Task:process-payment] Processing payment of $${job.payload.amount} for user ${job.payload.userId}...`);
    await new Promise((resolve) => setTimeout(resolve, 1500)); // simulate work
    return { transactionId: `txn_${Math.random().toString(36).substring(2, 9)}`, status: 'success' };
  });

  // Start worker
  worker.start();

  // Enqueue test jobs
  console.log('\n[Producer] Enqueuing jobs...');

  await queue.enqueue('send-email', { to: 'alice@example.com', subject: 'Welcome to TaskMesh!' }, { priority: 1 });
  
  // This job is designed to fail once to test retry & exponential backoff
  await queue.enqueue('send-email', { to: 'bob@example.com', subject: 'Urgent Notification', shouldFail: true }, { priority: 5, maxAttempts: 3, backoffSeconds: 2 });
  
  await queue.enqueue('process-payment', { userId: 'usr_123', amount: 99.99 }, { priority: 10 });

  // Let worker run for 10 seconds to process jobs
  await new Promise((resolve) => setTimeout(resolve, 10000));

  // Print queue stats
  const stats = await queue.getQueueStats();
  console.log('\n=== Queue Statistics ===');
  console.table(stats);

  // Graceful shutdown
  console.log('\n[System] Shutting down worker...');
  await worker.stop();
  await pool.end();
  console.log('[System] Demo completed successfully.');
}

if (require.main === module) {
  main().catch(console.error);
}
