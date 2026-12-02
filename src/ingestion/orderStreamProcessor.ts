import { Readable } from 'node:stream';
import { parse } from 'csv-parse';
import { ShardRouter } from '../sharding/shardRouter.js';
import { FailedOrderRecord, ValidatedOrder } from '../types/order.js';
import { validateCsvHeaders, validateOrderRow } from './orderValidator.js';
import { logger } from '../utils/logger.js';
import { BatchInsertResult } from '../db/orderRepository.js';

export interface OrderBatchWriter {
  insertOrderBatch(
    shardIndex: number,
    uploadJobId: string,
    orders: ValidatedOrder[],
  ): Promise<BatchInsertResult>;
}

export interface FailedRecordWriter {
  insertFailedRecordsBatch(jobId: string, records: FailedOrderRecord[]): Promise<void>;
}

export interface StreamIngestionResult {
  totalRows: number;
  validRows: number;
  insertedRows: number;
  duplicateRows: number;
  failedRows: number;
  shardDistribution: Record<number, number>;
  durationMs: number;
}

export class InvalidCsvHeaderError extends Error {
  constructor(missingColumns: string[]) {
    super(`CSV file is missing required header columns: ${missingColumns.join(', ')}`);
    this.name = 'InvalidCsvHeaderError';
  }
}

/**
 * Streams an orders CSV from a Readable stream, validates each record on the fly,
 * routes valid orders to per-shard buffers via ShardRouter, and flushes batches
 * inside PostgreSQL transactions without ever loading the full file into memory.
 */
export async function processOrdersCsvStream(params: {
  jobId: string;
  inputStream: Readable;
  shardRouter: ShardRouter;
  orderWriter: OrderBatchWriter;
  failedWriter: FailedRecordWriter;
  batchSize: number;
}): Promise<StreamIngestionResult> {
  const { jobId, inputStream, shardRouter, orderWriter, failedWriter, batchSize } = params;
  const startedAt = Date.now();

  const shardCount = shardRouter.getShardCount();
  const shardBuffers = new Map<number, ValidatedOrder[]>();
  const shardDistribution: Record<number, number> = {};

  for (let i = 0; i < shardCount; i += 1) {
    shardBuffers.set(i, []);
    shardDistribution[i] = 0;
  }

  let failedBuffer: FailedOrderRecord[] = [];
  let totalRows = 0;
  let validRows = 0;
  let insertedRows = 0;
  let duplicateRows = 0;
  let failedRows = 0;
  let rowNumber = 1; // 1-based data row counter (header is line 1, first data row is line 2)
  let headerValidated = false;

  const parser = inputStream.pipe(
    parse({
      columns: (headers: string[]) => {
        const headerCheck = validateCsvHeaders(headers);
        if (!headerCheck.valid) {
          throw new InvalidCsvHeaderError(headerCheck.missing);
        }
        headerValidated = true;
        return headers.map((h) => h.trim());
      },
      bom: true,
      trim: true,
      skip_empty_lines: true,
      skip_records_with_error: true,
    }),
  );

  // Capture malformed CSV lines (e.g. column count mismatch or broken quoting) without aborting stream
  parser.on('skip', (err: Error, rawRecord: unknown) => {
    rowNumber += 1;
    totalRows += 1;
    failedRows += 1;

    const failedRecord: FailedOrderRecord = {
      rowNumber,
      rawData: Array.isArray(rawRecord)
        ? { rawColumns: rawRecord }
        : { raw: String(rawRecord ?? '') },
      orderId: null,
      customerId: null,
      errorReason: `CSV parse error: ${err.message}`,
    };

    failedBuffer.push(failedRecord);
    logger.warn({ jobId, rowNumber, reason: failedRecord.errorReason }, 'Skipped malformed CSV row');
  });

  const flushShardBatch = async (shardIndex: number) => {
    const batch = shardBuffers.get(shardIndex);
    if (!batch || batch.length === 0) return;

    shardBuffers.set(shardIndex, []);
    const result = await orderWriter.insertOrderBatch(shardIndex, jobId, batch);
    insertedRows += result.insertedCount;
    duplicateRows += result.duplicateCount;
    shardDistribution[shardIndex] += result.insertedCount;
  };

  const flushFailedBatch = async () => {
    if (failedBuffer.length === 0) return;
    const batch = failedBuffer;
    failedBuffer = [];
    await failedWriter.insertFailedRecordsBatch(jobId, batch);
  };

  try {
    for await (const rawRecord of parser) {
      rowNumber += 1;
      totalRows += 1;

      const validation = validateOrderRow(rawRecord as Record<string, unknown>);
      if (!validation.valid) {
        failedRows += 1;
        failedBuffer.push({
          rowNumber,
          rawData: rawRecord as Record<string, unknown>,
          orderId: validation.orderId,
          customerId: validation.customerId,
          errorReason: validation.reason,
        });

        if (failedBuffer.length >= batchSize) {
          await flushFailedBatch();
        }
        continue;
      }

      validRows += 1;
      const order = validation.order;
      const shardIndex = shardRouter.getShardIndex(order.customerId);
      const buffer = shardBuffers.get(shardIndex)!;
      buffer.push(order);

      if (buffer.length >= batchSize) {
        await flushShardBatch(shardIndex);

        if (totalRows % (batchSize * 4) === 0) {
          logger.info(
            { jobId, totalRows, insertedRows, failedRows },
            'Streaming ingestion progress',
          );
        }
      }

      if (failedBuffer.length >= batchSize) {
        await flushFailedBatch();
      }
    }

    // Handle empty file with no header
    if (!headerValidated && totalRows === 0) {
      throw new InvalidCsvHeaderError([
        'order_id',
        'customer_id',
        'order_date',
        'order_amount',
        'status',
      ]);
    }

    // Flush all remaining buffered batches across shards in parallel
    await Promise.all([
      ...Array.from(shardBuffers.keys()).map((shardIndex) => flushShardBatch(shardIndex)),
      flushFailedBatch(),
    ]);
  } catch (err) {
    // Ensure underlying input stream is destroyed to avoid socket/file descriptor leaks
    inputStream.destroy();
    throw err;
  }

  const durationMs = Date.now() - startedAt;
  logger.info(
    {
      jobId,
      totalRows,
      validRows,
      insertedRows,
      duplicateRows,
      failedRows,
      shardDistribution,
      durationMs,
    },
    'Completed streaming order ingestion',
  );

  return {
    totalRows,
    validRows,
    insertedRows,
    duplicateRows,
    failedRows,
    shardDistribution,
    durationMs,
  };
}

