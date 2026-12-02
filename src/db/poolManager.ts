import { Pool } from 'pg';
import { logger } from '../utils/logger.js';

export interface DbPoolConfig {
  metaDatabaseUrl: string;
  shardDatabaseUrls: string[];
  poolMax: number;
}

export interface DbHealthResult {
  healthy: boolean;
  meta: { healthy: boolean; error?: string };
  shards: Array<{ shardId: number; healthy: boolean; error?: string }>;
}

export class DbPoolManager {
  public readonly metaPool: Pool;
  public readonly shardPools: Pool[];

  constructor(config: DbPoolConfig) {
    this.metaPool = new Pool({
      connectionString: config.metaDatabaseUrl,
      max: config.poolMax,
      idleTimeoutMillis: 30_000,
      connectionTimeoutMillis: 5_000,
    });

    this.metaPool.on('error', (err) => {
      logger.error({ err: err.message }, 'Unexpected error on metadata PostgreSQL pool');
    });

    this.shardPools = config.shardDatabaseUrls.map((url, idx) => {
      const pool = new Pool({
        connectionString: url,
        max: config.poolMax,
        idleTimeoutMillis: 30_000,
        connectionTimeoutMillis: 5_000,
      });

      pool.on('error', (err) => {
        logger.error({ shardId: idx, err: err.message }, 'Unexpected error on shard PostgreSQL pool');
      });

      return pool;
    });
  }

  getShardPool(shardIndex: number): Pool {
    const pool = this.shardPools[shardIndex];
    if (!pool) {
      throw new Error(`Invalid shard index ${shardIndex}; valid range 0..${this.shardPools.length - 1}`);
    }
    return pool;
  }

  async checkHealth(): Promise<DbHealthResult> {
    const metaCheck = this.metaPool
      .query('SELECT 1')
      .then(() => ({ healthy: true }))
      .catch((err: unknown) => ({
        healthy: false,
        error: err instanceof Error ? err.message : String(err),
      }));

    const shardChecks = this.shardPools.map((pool, shardId) =>
      pool
        .query('SELECT 1')
        .then(() => ({ shardId, healthy: true }))
        .catch((err: unknown) => ({
          shardId,
          healthy: false,
          error: err instanceof Error ? err.message : String(err),
        })),
    );

    const [meta, shards] = await Promise.all([metaCheck, Promise.all(shardChecks)]);
    const healthy = meta.healthy && shards.every((s) => s.healthy);

    return { healthy, meta, shards };
  }

  async closeAll(): Promise<void> {
    await Promise.all([
      this.metaPool.end(),
      ...this.shardPools.map((pool) => pool.end()),
    ]);
  }
}

