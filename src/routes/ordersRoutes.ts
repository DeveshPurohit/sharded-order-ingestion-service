import crypto from 'node:crypto';
import path from 'node:path';
import { Transform } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import busboy from 'busboy';
import { Router, Request, Response, NextFunction } from 'express';
import { AppConfig } from '../config/env.js';
import { JobRepository } from '../db/jobRepository.js';
import { OrderRepository } from '../db/orderRepository.js';
import { InvalidCsvHeaderError } from '../ingestion/orderStreamProcessor.js';
import { StorageProvider } from '../storage/gcsClient.js';
import { HttpError } from '../middleware/errorHandler.js';
import { logger } from '../utils/logger.js';
import { MetricsCollector } from '../utils/metrics.js';
import { IngestionQueue } from '../workers/ingestionQueue.js';

const UUID_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

function sanitizeFileName(fileName: string): string {
  const base = path.basename(fileName || 'orders.csv');
  return base.replace(/[^a-zA-Z0-9._-]/g, '_');
}

function isAllowedCsvFile(fileName: string, mimeType: string): boolean {
  const ext = path.extname(fileName).toLowerCase();
  if (ext === '.csv') return true;
  if (
    mimeType === 'text/csv' ||
    mimeType === 'application/csv' ||
    mimeType === 'application/vnd.ms-excel'
  ) {
    return ext === '' || ext === '.csv';
  }
  return false;
}

export function createOrdersRouter(deps: {
  config: AppConfig;
  storage: StorageProvider;
  jobRepository: JobRepository;
  orderRepository: OrderRepository;
  ingestionQueue: IngestionQueue;
  metrics: MetricsCollector;
}): Router {
  const router = Router();

  /**
   * POST /upload-orders
   * Streams multipart CSV directly into GCS (via ADC) without buffering the full file in memory,
   * then streams from GCS -> CSV parser -> batch sharded PostgreSQL inserts.
   */
  router.post('/upload-orders', async (req: Request, res: Response, next: NextFunction) => {
    const contentType = req.headers['content-type'] ?? '';
    if (!contentType.toLowerCase().includes('multipart/form-data')) {
      return next(
        new HttpError(400, 'Content-Type must be multipart/form-data with a CSV file field'),
      );
    }

    const idempotencyKeyHeader = req.headers['idempotency-key'];
    const idempotencyKey =
      typeof idempotencyKeyHeader === 'string' && idempotencyKeyHeader.trim()
        ? idempotencyKeyHeader.trim().slice(0, 128)
        : undefined;

    try {
      if (idempotencyKey) {
        const existingJob = await deps.jobRepository.findByIdempotencyKey(idempotencyKey);
        if (existingJob) {
          logger.info(
            { jobId: existingJob.job_id, idempotencyKey },
            'Returning existing job for idempotent upload request',
          );
          return res.status(200).json({
            idempotentReplay: true,
            jobId: existingJob.job_id,
            status: existingJob.status,
            fileName: existingJob.file_name,
            gcsUri: existingJob.gcs_uri,
            fileSizeBytes: existingJob.file_size_bytes,
            totalRows: existingJob.total_rows,
            validRows: existingJob.valid_rows,
            insertedRows: existingJob.inserted_rows,
            duplicateRows: existingJob.duplicate_rows,
            failedRows: existingJob.failed_rows,
            shardDistribution: existingJob.shard_distribution,
            statusUrl: `/jobs/${existingJob.job_id}`,
          });
        }
      }

      const asyncQuery = req.query.async;
      const runAsync =
        asyncQuery === 'true'
          ? true
          : asyncQuery === 'false'
            ? false
            : deps.config.processingMode === 'async';

      const jobId = crypto.randomUUID();
      let uploadedFileInfo: {
        fileName: string;
        objectPath: string;
        gcsUri: string;
        bytesReceived: number;
      } | null = null;

      let uploadPromise: Promise<void> | null = null;
      let fileLimitExceeded = false;
      let invalidFileTypeError: HttpError | null = null;

      const bb = busboy({
        headers: req.headers,
        limits: {
          files: 1,
          fileSize: deps.config.maxFileSizeBytes,
        },
      });

      bb.on('file', (_fieldName, fileStream, info) => {
        const originalName = sanitizeFileName(info.filename || 'orders.csv');

        if (!isAllowedCsvFile(originalName, info.mimeType)) {
          invalidFileTypeError = new HttpError(
            400,
            `Unsupported file format for "${originalName}". Only .csv files are accepted.`,
          );
          fileStream.resume();
          return;
        }

        const datePrefix = new Date().toISOString().slice(0, 10);
        const prefix = deps.config.gcs.uploadPrefix ? `${deps.config.gcs.uploadPrefix}/` : '';
        const objectPath = `${prefix}${datePrefix}/${jobId}-${originalName}`;
        const gcsUri = `gs://${deps.storage.bucketName}/${objectPath}`;

        let bytesReceived = 0;
        const byteCounter = new Transform({
          transform(chunk: Buffer, _encoding, callback) {
            bytesReceived += chunk.length;
            callback(null, chunk);
          },
        });

        fileStream.on('limit', () => {
          fileLimitExceeded = true;
          const limitErr = new HttpError(
            413,
            `Uploaded file exceeds maximum allowed size of ${Math.round(deps.config.maxFileSizeBytes / (1024 * 1024))} MB`,
          );
          byteCounter.destroy(limitErr);
        });

        logger.info(
          { jobId, fileName: originalName, gcsUri },
          'Upload started: streaming file to Google Cloud Storage',
        );
        deps.metrics.recordUploadStarted();

        uploadPromise = (async () => {
          await deps.jobRepository.createJob({
            jobId,
            idempotencyKey,
            fileName: originalName,
            gcsBucket: deps.storage.bucketName,
            gcsObjectPath: objectPath,
            gcsUri,
            status: 'uploading',
          });

          const gcsWriteStream = deps.storage.createUploadStream(objectPath, 'text/csv');
          await pipeline(fileStream, byteCounter, gcsWriteStream);

          uploadedFileInfo = {
            fileName: originalName,
            objectPath,
            gcsUri,
            bytesReceived,
          };

          await deps.jobRepository.updateFileUploadComplete(jobId, bytesReceived, 'queued');
          logger.info(
            { jobId, fileName: originalName, gcsUri, bytesReceived },
            'Upload finished: file stored in Google Cloud Storage',
          );
        })();

        // Prevent unhandledRejection if pipeline rejects before busboy finishes closing
        uploadPromise.catch(() => undefined);
      });

      await new Promise<void>((resolve, reject) => {
        bb.on('close', () => resolve());
        bb.on('error', (err) => reject(err));
        req.pipe(bb);
      });

      if (invalidFileTypeError) {
        return next(invalidFileTypeError);
      }

      if (!uploadPromise) {
        return next(
          new HttpError(400, 'No CSV file provided. Upload a file using multipart field "file".'),
        );
      }

      try {
        await uploadPromise;
      } catch (err) {
        deps.metrics.recordUploadFailed();
        const errMessage = err instanceof Error ? err.message : String(err);
        await deps.jobRepository.markFailed(jobId, errMessage).catch(() => undefined);

        if (fileLimitExceeded || err instanceof HttpError) {
          return next(err);
        }
        logger.error({ jobId, err: errMessage }, 'Failed to upload file stream to GCS');
        return next(new HttpError(502, `Failed to upload file to Google Cloud Storage: ${errMessage}`));
      }

      if (!uploadedFileInfo) {
        return next(new HttpError(500, 'Upload finished unexpectedly without file metadata'));
      }

      const fileMeta: {
        fileName: string;
        objectPath: string;
        gcsUri: string;
        bytesReceived: number;
      } = uploadedFileInfo;

      if (runAsync) {
        deps.ingestionQueue.enqueue({
          jobId,
          gcsObjectPath: fileMeta.objectPath,
        });

        return res.status(202).json({
          message: 'File uploaded to GCS and queued for background processing',
          jobId,
          status: 'queued',
          fileName: fileMeta.fileName,
          gcsUri: fileMeta.gcsUri,
          fileSizeBytes: fileMeta.bytesReceived,
          statusUrl: `/jobs/${jobId}`,
        });
      }

      try {
        const result = await deps.ingestionQueue.enqueueAndWait({
          jobId,
          gcsObjectPath: fileMeta.objectPath,
        });

        const status = result.failedRows > 0 ? 'completed_with_errors' : 'completed';
        return res.status(201).json({
          message: 'Orders file uploaded to GCS and processed into sharded PostgreSQL',
          jobId,
          status,
          fileName: fileMeta.fileName,
          gcsUri: fileMeta.gcsUri,
          fileSizeBytes: fileMeta.bytesReceived,
          totalRows: result.totalRows,
          validRows: result.validRows,
          insertedRows: result.insertedRows,
          duplicateRows: result.duplicateRows,
          failedRows: result.failedRows,
          shardDistribution: result.shardDistribution,
          durationMs: result.durationMs,
          statusUrl: `/jobs/${jobId}`,
        });
      } catch (err) {
        if (err instanceof InvalidCsvHeaderError) {
          return next(new HttpError(422, err.message));
        }
        return next(err);
      }
    } catch (err) {
      return next(err);
    }
  });

  /**
   * GET /jobs/:jobId
   * Returns ingestion job status, metrics, and a sample of failed rows (if any).
   */
  router.get('/jobs/:jobId', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const jobId = typeof req.params.jobId === 'string' ? req.params.jobId : '';
      if (!UUID_REGEX.test(jobId)) {
        return next(new HttpError(400, 'Invalid jobId format; expected UUID'));
      }

      const job = await deps.jobRepository.findById(jobId);
      if (!job) {
        return next(new HttpError(404, `Job "${jobId}" not found`));
      }

      const failedRecordsSample =
        job.failed_rows > 0 ? await deps.jobRepository.getFailedRecords(jobId, 50) : [];

      return res.json({
        jobId: job.job_id,
        idempotencyKey: job.idempotency_key,
        status: job.status,
        fileName: job.file_name,
        gcsUri: job.gcs_uri,
        fileSizeBytes: job.file_size_bytes,
        totalRows: job.total_rows,
        validRows: job.valid_rows,
        insertedRows: job.inserted_rows,
        duplicateRows: job.duplicate_rows,
        failedRows: job.failed_rows,
        shardDistribution: job.shard_distribution,
        errorMessage: job.error_message,
        createdAt: job.created_at,
        startedAt: job.started_at,
        completedAt: job.completed_at,
        failedRecordsSample,
      });
    } catch (err) {
      return next(err);
    }
  });

  /**
   * GET /orders?customerId=...&limit=50&offset=0
   * Routes directly to the single PostgreSQL shard owning customerId.
   */
  router.get('/orders', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const customerIdRaw = req.query.customerId;
      if (typeof customerIdRaw !== 'string' || !customerIdRaw.trim()) {
        return next(new HttpError(400, 'Query parameter "customerId" is required'));
      }

      const limitRaw = req.query.limit ? Number(req.query.limit) : 50;
      const offsetRaw = req.query.offset ? Number(req.query.offset) : 0;

      if (!Number.isFinite(limitRaw) || limitRaw < 1 || !Number.isFinite(offsetRaw) || offsetRaw < 0) {
        return next(new HttpError(400, 'Invalid pagination parameters: limit >= 1, offset >= 0'));
      }

      const customerId = customerIdRaw.trim();
      const result = await deps.orderRepository.findOrdersByCustomerId(customerId, {
        limit: Math.floor(limitRaw),
        offset: Math.floor(offsetRaw),
      });

      return res.json({
        customerId,
        shardId: result.shardId,
        total: result.total,
        limit: Math.min(Math.floor(limitRaw), 500),
        offset: Math.floor(offsetRaw),
        orders: result.orders,
      });
    } catch (err) {
      return next(err);
    }
  });

  /**
   * GET /orders/:orderId?customerId=...
   * Queries a single order. Routes to 1 shard when customerId is provided,
   * otherwise fans out across all shards in parallel.
   */
  router.get('/orders/:orderId', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const orderId = typeof req.params.orderId === 'string' ? req.params.orderId.trim() : '';
      if (!orderId) {
        return next(new HttpError(400, 'orderId parameter is required'));
      }

      const customerIdHint =
        typeof req.query.customerId === 'string' && req.query.customerId.trim()
          ? req.query.customerId.trim()
          : undefined;

      const order = await deps.orderRepository.findOrderById(orderId, customerIdHint);
      if (!order) {
        return next(new HttpError(404, `Order "${orderId}" not found`));
      }

      return res.json(order);
    } catch (err) {
      return next(err);
    }
  });

  return router;
}
