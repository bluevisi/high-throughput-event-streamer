import Fastify from 'fastify';
import compress from '@fastify/compress';
import rateLimit from '@fastify/rate-limit';
import { randomUUID } from 'crypto';
import { createRedisClient, publishEvents, getStreamLength, pingRedis } from './streamer';

const logger = {
  level: process.env.LOG_LEVEL ?? 'info',
  transport:
    process.env.NODE_ENV !== 'production'
      ? { target: 'pino-pretty', options: { colorize: true } }
      : undefined,
};

const app = Fastify({ logger });

const REDIS_URL = process.env.REDIS_URL ?? 'redis://localhost:6379';
const PORT = parseInt(process.env.PORT ?? '3000', 10);
const HOST = process.env.HOST ?? '0.0.0.0';
const MAX_BATCH_SIZE = parseInt(process.env.MAX_BATCH_SIZE ?? '5000', 10);
const RATE_LIMIT_MAX = parseInt(process.env.RATE_LIMIT_MAX ?? '500', 10);

export interface EventPayload {
  id?: string;
  type: string;
  source: string;
  timestamp?: string;
  data: Record<string, unknown>;
}

async function bootstrap(): Promise<void> {
  const redis = createRedisClient(REDIS_URL);

  await app.register(compress);
  await app.register(rateLimit, {
    max: RATE_LIMIT_MAX,
    timeWindow: '1 minute',
  });

  app.post<{ Body: { events: EventPayload[] } }>(
    '/ingest',
    {
      schema: {
        body: {
          type: 'object',
          required: ['events'],
          properties: {
            events: {
              type: 'array',
              minItems: 1,
              maxItems: MAX_BATCH_SIZE,
              items: {
                type: 'object',
                required: ['type', 'source', 'data'],
                properties: {
                  id: { type: 'string' },
                  type: { type: 'string', minLength: 1 },
                  source: { type: 'string', minLength: 1 },
                  timestamp: { type: 'string' },
                  data: { type: 'object' },
                },
              },
            },
          },
        },
      },
    },
    async (request, reply) => {
      const { events } = request.body;

      const enriched = events.map((e) => ({
        ...e,
        id: e.id ?? randomUUID(),
        timestamp: e.timestamp ?? new Date().toISOString(),
      }));

      const messageIds = await publishEvents(redis, enriched);

      return reply.status(202).send({
        accepted: messageIds.length,
        messageIds,
      });
    }
  );

  app.get('/health', { logLevel: 'silent' }, async (_request, reply) => {
    const redisOk = await pingRedis(redis);
    const streamLength = redisOk ? await getStreamLength(redis) : null;

    const status = redisOk ? 'ok' : 'degraded';
    return reply.status(redisOk ? 200 : 503).send({
      status,
      timestamp: new Date().toISOString(),
      services: {
        redis: {
          status: redisOk ? 'connected' : 'disconnected',
          streamBacklog: streamLength,
        },
      },
    });
  });

  app.get('/metrics', async (_request, reply) => {
    const streamLength = await getStreamLength(redis);
    const memUsage = process.memoryUsage();

    return reply.send({
      stream: { backlog: streamLength },
      process: {
        heapUsedMb: Math.round(memUsage.heapUsed / 1024 / 1024),
        heapTotalMb: Math.round(memUsage.heapTotal / 1024 / 1024),
        rssMb: Math.round(memUsage.rss / 1024 / 1024),
        uptimeSeconds: Math.round(process.uptime()),
      },
    });
  });

  const shutdown = async (): Promise<void> => {
    app.log.info('Shutting down...');
    await app.close();
    await redis.quit();
    process.exit(0);
  };

  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);

  await app.listen({ port: PORT, host: HOST });
  app.log.info(`Event streamer listening on ${HOST}:${PORT}`);
}

bootstrap().catch((err) => {
  console.error('Fatal startup error:', err);
  process.exit(1);
});
