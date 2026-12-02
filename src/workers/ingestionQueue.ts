import { JobRepository } from '../db/jobRepository.js';
import { OrderRepository } from '../db/orderRepository.js';
import {
  processOrdersCsvStream,
  StreamIngestionResult,
} from '../ingestion/orderStreamProcessor.js';
import { ShardRouter } from '../sharding/shardRouter.js';
import { StorageProvider } from '../storage/gcsClient.js';
import { logger } from '../utils/logger.js';
import { MetricsCollector } from '../utils/metrics.js';

export interface IngestionJobPayload {
  jobId: string;
  gcsObjectPath: string;
}

interface QueuedTask {
  payload: IngestionJobPayload;
  resolve: (result: StreamIngestionResult) => void;
  reject: (err: unknown) => void;
}

/**
 * In-process asynchronous worker queue for streaming GCS -> CSV -> Sharded PostgreSQL ingestion.
 * Supports both fire-and-forget async mode (202 Accepted) and awaited sync mode.
 */
export class IngestionQueue {
  private readonly queue: QueuedTask[] = [];
  private activeCount = 0;
  private isShuttingDown = false;
  private drainResolvers: Array<() => void> = [];

  constructor(
    private readonly deps: {
      storage: StorageProvider;
      shardRouter: ShardRouter;
      orderRepository: OrderRepository;
      jobRepository: JobRepository;
      metrics: MetricsCollector;
      batchSize: number;
      concurrency?: number;
    },
  ) {}

  private get concurrency(): number {
    return this.deps.concurrency ?? 2;
  }

  getStats() {
    return {
      queued: this.queue.length,
      active: this.activeCount,
      concurrency: this.concurrency,
    };
  }

  enqueue(payload: IngestionJobPayload): void {
    this.enqueueAndWait(payload).catch((err) => {
      logger.error(
        { jobId: payload.jobId, err: err instanceof Error ? err.message : String(err) },
        'Background ingestion job failed',
      );
    });
  }

  enqueueAndWait(payload: IngestionJobPayload): Promise<StreamIngestionResult> {
    if (this.isShuttingDown) {
      return Promise.reject(new Error('Ingestion queue is shutting down'));
    }

    return new Promise<StreamIngestionResult>((resolve, reject) => {
      this.queue.push({ payload, resolve, reject });
      this.pump();
    });
  }

  private pump(): void {
    while (this.activeCount < this.concurrency && this.queue.length > 0) {
      const task = this.queue.shift()!;
      this.activeCount += 1;

      this.runTask(task.payload)
        .then((res) => task.resolve(res))
        .catch((err) => task.reject(err))
        .finally(() => {
          this.activeCount -= 1;
          this.pump();
          if (this.activeCount === 0 && this.queue.length === 0) {
            const resolvers = this.drainResolvers.splice(0);
            resolvers.forEach((r) => r());
          }
        });
    }
  }

  private async runTask(payload: IngestionJobPayload): Promise<StreamIngestionResult> {
    const { jobId, gcsObjectPath } = payload;
    logger.info({ jobId, gcsObjectPath }, 'Starting stream processing from GCS');

    try {
      await this.deps.jobRepository.markProcessing(jobId);

      const gcsReadStream = this.deps.storage.createDownloadStream(gcsObjectPath);

      const result = await processOrdersCsvStream({
        jobId,
        inputStream: gcsReadStream,
        shardRouter: this.deps.shardRouter,
        orderWriter: this.deps.orderRepository,
        failedWriter: this.deps.jobRepository,
        batchSize: this.deps.batchSize,
      });

      await this.deps.jobRepository.markCompleted(jobId, result);
      this.deps.metrics.recordUploadCompleted(result);

      logger.info(
        { jobId, status: result.failedRows > 0 ? 'completed_with_errors' : 'completed', ...result },
        'Job processing finished',
      );

      return result;
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.deps.metrics.recordUploadFailed();
      await this.deps.jobRepository.markFailed(jobId, message).catch((dbErr) => {
        logger.error({ jobId, dbErr }, 'Failed to mark job as failed in metadata DB');
      });
      logger.error({ jobId, err: message }, 'Job processing failed');
      throw err;
    }
  }

  async drain(): Promise<void> {
    this.isShuttingDown = true;
    if (this.activeCount === 0 && this.queue.length === 0) {
      return;
    }
    await new Promise<void>((resolve) => {
      this.drainResolvers.push(resolve);
    });
  }
}

