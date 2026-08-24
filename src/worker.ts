import { randomUUID } from 'crypto';
import { Pool, PoolClient } from 'pg';
import {
  createRedisClient,
  ensureConsumerGroup,
  readBatch,
  acknowledgeMessages,
  reclaimPendingMessages,
  type StreamEntry,
} from './streamer';

const REDIS_URL = process.env.REDIS_URL ?? 'redis://localhost:6379';
const DB_URL = process.env.DATABASE_URL ?? 'postgresql://postgres:postgres@localhost:5432/events';
const BATCH_SIZE = parseInt(process.env.BATCH_SIZE ?? '1000', 10);
const POOL_SIZE = parseInt(process.env.POOL_SIZE ?? '10', 10);
const BACKPRESSURE_THRESHOLD = parseInt(process.env.BACKPRESSURE_THRESHOLD ?? '8', 10);
const BACKPRESSURE_POLL_MS = parseInt(process.env.BACKPRESSURE_POLL_MS ?? '200', 10);
const RECLAIM_IDLE_MS = parseInt(process.env.RECLAIM_IDLE_MS ?? '30000', 10);
const MOCK_DB = process.env.MOCK_DB === 'true' || process.env.DATABASE_URL === undefined;

const CONSUMER_NAME = `worker-${randomUUID().slice(0, 8)}`;

interface WorkerMetrics {
  processed: number;
  failed: number;
  backpressureEvents: number;
  lastBatchAt: string | null;
}

const metrics: WorkerMetrics = {
  processed: 0,
  failed: 0,
  backpressureEvents: 0,
  lastBatchAt: null,
};

function createPool(): Pool {
  return new Pool({
    connectionString: DB_URL,
    max: POOL_SIZE,
    idleTimeoutMillis: 30000,
    connectionTimeoutMillis: 5000,
  });
}

async function isPoolSaturated(pool: Pool): Promise<boolean> {
  return pool.totalCount - pool.idleCount >= BACKPRESSURE_THRESHOLD;
}

async function waitForCapacity(pool: Pool): Promise<void> {
  while (await isPoolSaturated(pool)) {
    metrics.backpressureEvents++;
    console.warn(
      `[Backpressure] Pool saturated (${pool.totalCount - pool.idleCount}/${BACKPRESSURE_THRESHOLD} active). Waiting ${BACKPRESSURE_POLL_MS}ms...`
    );
    await new Promise((resolve) => setTimeout(resolve, BACKPRESSURE_POLL_MS));
  }
}

async function mockPersist(events: StreamEntry[]): Promise<void> {
  const delay = Math.min(events.length * 0.05, 50);
  await new Promise((resolve) => setTimeout(resolve, delay));
  console.info(`[MockDB] Persisted batch of ${events.length} events (simulated ${delay.toFixed(1)}ms write)`);
}

async function persistBatch(pool: Pool, events: StreamEntry[]): Promise<void> {
  if (MOCK_DB) {
    await mockPersist(events);
    return;
  }

  let client!: PoolClient;
  try {
    client = await pool.connect();
    await client.query('BEGIN');

    await client.query(`
      CREATE TABLE IF NOT EXISTS events (
        id UUID PRIMARY KEY,
        type TEXT NOT NULL,
        source TEXT NOT NULL,
        timestamp TIMESTAMPTZ NOT NULL,
        data JSONB NOT NULL,
        ingested_at TIMESTAMPTZ DEFAULT NOW()
      )
    `);

    const values: unknown[] = [];
    const placeholders: string[] = [];

    events.forEach((event, i) => {
      const base = i * 5;
      placeholders.push(`($${base + 1}, $${base + 2}, $${base + 3}, $${base + 4}, $${base + 5})`);
      values.push(event.id, event.type, event.source, event.timestamp, JSON.stringify(event.data));
    });

    await client.query(
      `INSERT INTO events (id, type, source, timestamp, data)
       VALUES ${placeholders.join(', ')}
       ON CONFLICT (id) DO NOTHING`,
      values
    );

    await client.query('COMMIT');
  } catch (err) {
    if (client) await client.query('ROLLBACK').catch(() => undefined);
    throw err;
  } finally {
    if (client) client.release();
  }
}

async function processBatch(
  redis: ReturnType<typeof createRedisClient>,
  pool: Pool,
  events: StreamEntry[]
): Promise<void> {
  if (events.length === 0) return;

  await waitForCapacity(pool);

  try {
    await persistBatch(pool, events);
    await acknowledgeMessages(
      redis,
      events.map((e) => e.streamId)
    );
    metrics.processed += events.length;
    metrics.lastBatchAt = new Date().toISOString();
    console.info(`[Worker:${CONSUMER_NAME}] Committed ${events.length} events. Total: ${metrics.processed}`);
  } catch (err) {
    metrics.failed += events.length;
    console.error(`[Worker:${CONSUMER_NAME}] Batch failed:`, err);
    throw err;
  }
}

async function run(): Promise<void> {
  console.info(`[Worker:${CONSUMER_NAME}] Starting. BATCH_SIZE=${BATCH_SIZE}, MOCK_DB=${MOCK_DB}`);

  const redis = createRedisClient(REDIS_URL);
  const pool = createPool();

  await ensureConsumerGroup(redis);
  console.info(`[Worker:${CONSUMER_NAME}] Consumer group ready`);

  let reclaimCycle = 0;

  const shutdown = async (): Promise<void> => {
    console.info(`[Worker:${CONSUMER_NAME}] Shutting down. Metrics:`, metrics);
    await redis.quit();
    await pool.end();
    process.exit(0);
  };

  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);

  while (true) {
    try {
      if (reclaimCycle++ % 50 === 0) {
        const stale = await reclaimPendingMessages(redis, CONSUMER_NAME, RECLAIM_IDLE_MS, BATCH_SIZE);
        if (stale.length > 0) {
          console.warn(`[Worker:${CONSUMER_NAME}] Reclaimed ${stale.length} stale messages`);
          await processBatch(redis, pool, stale);
        }
      }

      const events = await readBatch(redis, CONSUMER_NAME, BATCH_SIZE);

      if (events.length === 0) {
        continue;
      }

      await processBatch(redis, pool, events);
    } catch (err) {
      console.error(`[Worker:${CONSUMER_NAME}] Loop error:`, err);
      await new Promise((resolve) => setTimeout(resolve, 1000));
    }
  }
}

run().catch((err) => {
  console.error('Fatal worker error:', err);
  process.exit(1);
});
