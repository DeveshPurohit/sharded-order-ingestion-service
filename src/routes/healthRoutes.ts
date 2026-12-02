import { Router } from 'express';
import { DbPoolManager } from '../db/poolManager.js';
import { OrderRepository } from '../db/orderRepository.js';
import { StorageProvider } from '../storage/gcsClient.js';
import { MetricsCollector } from '../utils/metrics.js';
import { IngestionQueue } from '../workers/ingestionQueue.js';

export function createHealthRouter(deps: {
  poolManager: DbPoolManager;
  storage: StorageProvider;
  orderRepository: OrderRepository;
  metrics: MetricsCollector;
  ingestionQueue: IngestionQueue;
}): Router {
  const router = Router();

  router.get('/health', async (_req, res) => {
    const [dbHealth, gcsHealth] = await Promise.all([
      deps.poolManager.checkHealth(),
      deps.storage.checkHealth(),
    ]);

    const healthy = dbHealth.healthy && gcsHealth.healthy;

    res.status(healthy ? 200 : 503).json({
      status: healthy ? 'ok' : 'degraded',
      timestamp: new Date().toISOString(),
      dependencies: {
        postgres: dbHealth,
        gcs: {
          bucket: deps.storage.bucketName,
          ...gcsHealth,
        },
      },
    });
  });

  router.get('/metrics', async (_req, res, next) => {
    try {
      const shardOrderCounts = await deps.orderRepository.getShardOrderCounts();
      res.json({
        ...deps.metrics.snapshot(),
        queue: deps.ingestionQueue.getStats(),
        databaseShardOrderCounts: shardOrderCounts,
      });
    } catch (err) {
      next(err);
    }
  });

  return router;
}

