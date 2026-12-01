import express, { Express } from 'express';
import { AppConfig } from './config/env.js';
import { JobRepository } from './db/jobRepository.js';
import { OrderRepository } from './db/orderRepository.js';
import { DbPoolManager } from './db/poolManager.js';
import { errorHandler, notFoundHandler } from './middleware/errorHandler.js';
import { createHealthRouter } from './routes/healthRoutes.js';
import { createOrdersRouter } from './routes/ordersRoutes.js';
import { ShardRouter } from './sharding/shardRouter.js';
import { StorageProvider } from './storage/gcsClient.js';
import { MetricsCollector } from './utils/metrics.js';
import { IngestionQueue } from './workers/ingestionQueue.js';

export interface AppContext {
  app: Express;
  poolManager: DbPoolManager;
  shardRouter: ShardRouter;
  ingestionQueue: IngestionQueue;
  metrics: MetricsCollector;
}

export function createApp(deps: {
  config: AppConfig;
  poolManager: DbPoolManager;
  storage: StorageProvider;
  orderRepository?: OrderRepository;
  jobRepository?: JobRepository;
}): AppContext {
  const { config, poolManager, storage } = deps;

  const shardRouter = new ShardRouter(poolManager.shardPools.length);
  const orderRepository =
    deps.orderRepository ??
    new OrderRepository(poolManager, shardRouter, {
      maxRetries: config.db.maxRetries,
      retryBaseMs: config.db.retryBaseMs,
    });
  const jobRepository = deps.jobRepository ?? new JobRepository(poolManager);
  const metrics = new MetricsCollector();

  const ingestionQueue = new IngestionQueue({
    storage,
    shardRouter,
    orderRepository,
    jobRepository,
    metrics,
    batchSize: config.batchSize,
  });

  const app = express();
  app.disable('x-powered-by');
  app.use(express.json());

  app.use(
    createHealthRouter({
      poolManager,
      storage,
      orderRepository,
      metrics,
      ingestionQueue,
    }),
  );

  app.use(
    createOrdersRouter({
      config,
      storage,
      jobRepository,
      orderRepository,
      ingestionQueue,
      metrics,
    }),
  );

  app.use(notFoundHandler);
  app.use(errorHandler);

  return {
    app,
    poolManager,
    shardRouter,
    ingestionQueue,
    metrics,
  };
}
