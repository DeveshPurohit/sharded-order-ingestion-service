import fs from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { loadConfig } from '../config/env.js';
import { DbPoolManager } from './poolManager.js';
import { logger } from '../utils/logger.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const SQL_DIR = path.resolve(__dirname, '../../sql');

export async function runMigrations(poolManager: DbPoolManager): Promise<void> {
  const [metaSql, shardSql] = await Promise.all([
    fs.readFile(path.join(SQL_DIR, 'init-meta.sql'), 'utf-8'),
    fs.readFile(path.join(SQL_DIR, 'init-shard.sql'), 'utf-8'),
  ]);

  logger.info('Running metadata database migrations...');
  await poolManager.metaPool.query(metaSql);

  logger.info(
    { shardCount: poolManager.shardPools.length },
    'Running shard database migrations across all shards...',
  );

  await Promise.all(
    poolManager.shardPools.map(async (pool, shardId) => {
      await pool.query(shardSql);
      logger.info({ shardId }, 'Shard schema migrated successfully');
    }),
  );
}

// Allow standalone execution via `npm run migrate`
const isDirectRun =
  process.argv[1] && path.resolve(process.argv[1]) === path.resolve(__filename);

if (isDirectRun) {
  const config = loadConfig();
  const poolManager = new DbPoolManager(config.db);

  runMigrations(poolManager)
    .then(async () => {
      logger.info('All database migrations completed successfully');
      await poolManager.closeAll();
      process.exit(0);
    })
    .catch(async (err) => {
      logger.error({ err }, 'Database migration failed');
      await poolManager.closeAll().catch(() => undefined);
      process.exit(1);
    });
}

