import { createApp } from './app.js';
import { loadConfig } from './config/env.js';
import { runMigrations } from './db/migrate.js';
import { DbPoolManager } from './db/poolManager.js';
import { GcsClient } from './storage/gcsClient.js';
import { logger } from './utils/logger.js';

async function main() {
  const config = loadConfig();

  const poolManager = new DbPoolManager(config.db);
  const storage = new GcsClient(config.gcs);

  if (process.env.AUTO_MIGRATE !== 'false') {
    await runMigrations(poolManager);
  }

  // Verify bucket readiness on startup (creates bucket automatically if using local GCS emulator)
  await storage.ensureBucketReady().catch((err) => {
    logger.warn(
      { err: err instanceof Error ? err.message : String(err), bucket: config.gcs.bucketName },
      'GCS bucket readiness check warning (uploads will fail until bucket and ADC are configured)',
    );
  });

  const { app, ingestionQueue } = createApp({ config, poolManager, storage });

  const server = app.listen(config.port, () => {
    logger.info(
      {
        port: config.port,
        shardCount: poolManager.shardPools.length,
        processingMode: config.processingMode,
        batchSize: config.batchSize,
        gcsBucket: config.gcs.bucketName,
        gcsEmulator: Boolean(config.gcs.emulatorHost),
      },
      'Orders ingestion server listening',
    );
  });

  let shuttingDown = false;
  const shutdown = async (signal: string) => {
    if (shuttingDown) return;
    shuttingDown = true;

    logger.info({ signal }, 'Graceful shutdown initiated');
    server.close(async () => {
      try {
        await ingestionQueue.drain();
        await poolManager.closeAll();
        logger.info('Graceful shutdown completed');
        process.exit(0);
      } catch (err) {
        logger.error({ err }, 'Error during graceful shutdown');
        process.exit(1);
      }
    });

    // Force exit if connections hang beyond 15s
    setTimeout(() => {
      logger.error('Forced shutdown after timeout');
      process.exit(1);
    }, 15_000).unref();
  };

  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
}

main().catch((err) => {
  logger.error({ err }, 'Fatal startup error');
  process.exit(1);
});

