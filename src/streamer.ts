import Redis from 'ioredis';
import type { EventPayload } from './index';

export const STREAM_KEY = process.env.STREAM_KEY ?? 'events:raw';
export const CONSUMER_GROUP = process.env.CONSUMER_GROUP ?? 'event-workers';
const STREAM_MAX_LEN = parseInt(process.env.STREAM_MAX_LEN ?? '1000000', 10);

export function createRedisClient(url: string): Redis {
  const client = new Redis(url, {
    maxRetriesPerRequest: 3,
    enableReadyCheck: true,
    lazyConnect: false,
    connectTimeout: 5000,
    commandTimeout: 5000,
  });

  client.on('error', (err) => {
    console.error('[Redis] Connection error:', err.message);
  });

  client.on('connect', () => {
    console.info('[Redis] Connected');
  });

  client.on('reconnecting', () => {
    console.warn('[Redis] Reconnecting...');
  });

  return client;
}

export async function publishEvents(
  redis: Redis,
  events: (EventPayload & { id: string; timestamp: string })[]
): Promise<string[]> {
  const pipeline = redis.pipeline();

  for (const event of events) {
    pipeline.xadd(
      STREAM_KEY,
      'MAXLEN',
      '~',
      STREAM_MAX_LEN,
      '*',
      'id', event.id,
      'type', event.type,
      'source', event.source,
      'timestamp', event.timestamp,
      'data', JSON.stringify(event.data)
    );
  }

  const results = await pipeline.exec();
  if (!results) throw new Error('Redis pipeline returned null');

  const messageIds: string[] = [];
  for (const [err, id] of results) {
    if (err) throw err;
    messageIds.push(id as string);
  }

  return messageIds;
}

export async function ensureConsumerGroup(redis: Redis): Promise<void> {
  try {
    await redis.xgroup('CREATE', STREAM_KEY, CONSUMER_GROUP, '$', 'MKSTREAM');
  } catch (err: unknown) {
    if (err instanceof Error && err.message.includes('BUSYGROUP')) {
      return;
    }
    throw err;
  }
}

export interface StreamEntry {
  streamId: string;
  id: string;
  type: string;
  source: string;
  timestamp: string;
  data: Record<string, unknown>;
}

export async function readBatch(
  redis: Redis,
  consumerName: string,
  batchSize: number,
  blockMs: number = 1000
): Promise<StreamEntry[]> {
  const result = await redis.xreadgroup(
    'GROUP',
    CONSUMER_GROUP,
    consumerName,
    'COUNT',
    batchSize,
    'BLOCK',
    blockMs,
    'STREAMS',
    STREAM_KEY,
    '>'
  );

  if (!result || result.length === 0) return [];

  const [, messages] = result[0] as [string, [string, string[]][]];
  if (!messages || messages.length === 0) return [];

  return messages.map(([streamId, fields]) => {
    const fieldMap: Record<string, string> = {};
    for (let i = 0; i < fields.length; i += 2) {
      fieldMap[fields[i]] = fields[i + 1];
    }
    return {
      streamId,
      id: fieldMap['id'] ?? '',
      type: fieldMap['type'] ?? '',
      source: fieldMap['source'] ?? '',
      timestamp: fieldMap['timestamp'] ?? '',
      data: JSON.parse(fieldMap['data'] ?? '{}') as Record<string, unknown>,
    };
  });
}

export async function acknowledgeMessages(
  redis: Redis,
  streamIds: string[]
): Promise<void> {
  if (streamIds.length === 0) return;
  await redis.xack(STREAM_KEY, CONSUMER_GROUP, ...streamIds);
}

export async function reclaimPendingMessages(
  redis: Redis,
  consumerName: string,
  minIdleMs: number,
  batchSize: number
): Promise<StreamEntry[]> {
  const result = await redis.xautoclaim(
    STREAM_KEY,
    CONSUMER_GROUP,
    consumerName,
    minIdleMs,
    '0-0',
    'COUNT',
    batchSize
  );

  const entries = (result as unknown[][])?.[1] as [string, string[]][] | undefined;
  if (!entries || entries.length === 0) return [];

  return entries.filter(Boolean).map(([streamId, fields]) => {
    const fieldMap: Record<string, string> = {};
    for (let i = 0; i < fields.length; i += 2) {
      fieldMap[fields[i]] = fields[i + 1];
    }
    return {
      streamId,
      id: fieldMap['id'] ?? '',
      type: fieldMap['type'] ?? '',
      source: fieldMap['source'] ?? '',
      timestamp: fieldMap['timestamp'] ?? '',
      data: JSON.parse(fieldMap['data'] ?? '{}') as Record<string, unknown>,
    };
  });
}

export async function getStreamLength(redis: Redis): Promise<number> {
  return redis.xlen(STREAM_KEY);
}

export async function pingRedis(redis: Redis): Promise<boolean> {
  try {
    const result = await redis.ping();
    return result === 'PONG';
  } catch {
    return false;
  }
}
