import http from 'node:http';
import { PassThrough, Readable, Writable } from 'node:stream';
import { beforeAll, describe, expect, it } from 'vitest';
import { createApp } from '../src/app.js';
import { AppConfig } from '../src/config/env.js';
import { CreateJobInput, JobRepository } from '../src/db/jobRepository.js';
import { OrderRepository } from '../src/db/orderRepository.js';
import { DbPoolManager } from '../src/db/poolManager.js';
import { ShardRouter } from '../src/sharding/shardRouter.js';
import { StorageProvider } from '../src/storage/gcsClient.js';
import {
  FailedOrderRecord,
  JobStatus,
  StoredOrder,
  UploadJobRecord,
  ValidatedOrder,
} from '../src/types/order.js';

class InMemoryGcsStorage implements StorageProvider {
  public readonly bucketName = 'test-orders-bucket';
  public readonly objects = new Map<string, Buffer>();

  createUploadStream(objectPath: string): Writable {
    const chunks: Buffer[] = [];
    const pass = new PassThrough();
    pass.on('data', (chunk: Buffer) => chunks.push(chunk));
    pass.on('finish', () => {
      this.objects.set(objectPath, Buffer.concat(chunks));
    });
    return pass;
  }

  createDownloadStream(objectPath: string): Readable {
    const buf = this.objects.get(objectPath);
    if (!buf) {
      return new Readable({
        read() {
          this.destroy(new Error(`Object not found: ${objectPath}`));
        },
      });
    }
    return Readable.from([buf]);
  }

  async ensureBucketReady(): Promise<void> {}

  async checkHealth() {
    return { healthy: true };
  }
}

class InMemoryJobRepository {
  private readonly jobs = new Map<string, UploadJobRecord>();
  private readonly failed = new Map<string, FailedOrderRecord[]>();

  async findByIdempotencyKey(key: string): Promise<UploadJobRecord | null> {
    for (const job of this.jobs.values()) {
      if (job.idempotency_key === key) return job;
    }
    return null;
  }

  async findById(jobId: string): Promise<UploadJobRecord | null> {
    return this.jobs.get(jobId) ?? null;
  }

  async getFailedRecords(jobId: string, limit = 100): Promise<FailedOrderRecord[]> {
    return (this.failed.get(jobId) ?? []).slice(0, limit);
  }

  async createJob(input: CreateJobInput): Promise<UploadJobRecord> {
    const now = new Date();
    const record: UploadJobRecord = {
      job_id: input.jobId,
      idempotency_key: input.idempotencyKey ?? null,
      file_name: input.fileName,
      gcs_bucket: input.gcsBucket,
      gcs_object_path: input.gcsObjectPath,
      gcs_uri: input.gcsUri,
      file_size_bytes: input.fileSizeBytes ?? null,
      status: input.status,
      total_rows: 0,
      valid_rows: 0,
      inserted_rows: 0,
      duplicate_rows: 0,
      failed_rows: 0,
      shard_distribution: {},
      error_message: null,
      created_at: now,
      started_at: null,
      completed_at: null,
      updated_at: now,
    };
    this.jobs.set(input.jobId, record);
    return record;
  }

  async updateFileUploadComplete(jobId: string, bytes: number, status: JobStatus) {
    const job = this.jobs.get(jobId)!;
    job.file_size_bytes = bytes;
    job.status = status;
  }

  async markProcessing(jobId: string) {
    const job = this.jobs.get(jobId)!;
    job.status = 'processing';
    job.started_at = new Date();
  }

  async markCompleted(
    jobId: string,
    stats: {
      totalRows: number;
      validRows: number;
      insertedRows: number;
      duplicateRows: number;
      failedRows: number;
      shardDistribution: Record<number, number>;
    },
  ): Promise<UploadJobRecord> {
    const job = this.jobs.get(jobId)!;
    job.status = stats.failedRows > 0 ? 'completed_with_errors' : 'completed';
    job.total_rows = stats.totalRows;
    job.valid_rows = stats.validRows;
    job.inserted_rows = stats.insertedRows;
    job.duplicate_rows = stats.duplicateRows;
    job.failed_rows = stats.failedRows;
    job.shard_distribution = Object.fromEntries(
      Object.entries(stats.shardDistribution).map(([k, v]) => [k, v]),
    );
    job.completed_at = new Date();
    return job;
  }

  async markFailed(jobId: string, errorMessage: string) {
    const job = this.jobs.get(jobId);
    if (job) {
      job.status = 'failed';
      job.error_message = errorMessage;
      job.completed_at = new Date();
    }
  }

  async insertFailedRecordsBatch(jobId: string, records: FailedOrderRecord[]) {
    const existing = this.failed.get(jobId) ?? [];
    existing.push(...records);
    this.failed.set(jobId, existing);
  }
}

class InMemoryOrderRepository {
  private readonly shards = new Map<number, Map<string, StoredOrder>>([
    [0, new Map()],
    [1, new Map()],
    [2, new Map()],
  ]);

  constructor(private readonly shardRouter: ShardRouter) {}

  async insertOrderBatch(shardIndex: number, uploadJobId: string, orders: ValidatedOrder[]) {
    const store = this.shards.get(shardIndex)!;
    let insertedCount = 0;
    for (const o of orders) {
      if (!store.has(o.orderId)) {
        const now = new Date();
        store.set(o.orderId, {
          order_id: o.orderId,
          customer_id: o.customerId,
          order_date: o.orderDate,
          order_amount: o.orderAmount,
          status: o.status,
          currency: o.currency,
          upload_job_id: uploadJobId,
          shard_id: shardIndex,
          created_at: now,
          updated_at: now,
        });
        insertedCount += 1;
      }
    }
    return { insertedCount, duplicateCount: orders.length - insertedCount };
  }

  async findOrdersByCustomerId(
    customerId: string,
    options: { limit?: number; offset?: number } = {},
  ) {
    const shardId = this.shardRouter.getShardIndex(customerId);
    const store = this.shards.get(shardId)!;
    const all = Array.from(store.values())
      .filter((o) => o.customer_id === customerId)
      .sort((a, b) => b.order_date.getTime() - a.order_date.getTime());

    const limit = options.limit ?? 50;
    const offset = options.offset ?? 0;
    return {
      shardId,
      total: all.length,
      orders: all.slice(offset, offset + limit),
    };
  }

  async findOrderById(orderId: string, customerIdHint?: string): Promise<StoredOrder | null> {
    if (customerIdHint) {
      const shardId = this.shardRouter.getShardIndex(customerIdHint);
      return this.shards.get(shardId)!.get(orderId) ?? null;
    }
    for (const store of this.shards.values()) {
      const found = store.get(orderId);
      if (found) return found;
    }
    return null;
  }

  async getShardOrderCounts(): Promise<Record<number, number>> {
    return {
      0: this.shards.get(0)!.size,
      1: this.shards.get(1)!.size,
      2: this.shards.get(2)!.size,
    };
  }
}

/**
 * Dispatches a request directly through the Express app using Node streams
 * without opening a TCP socket.
 */
async function dispatchRequest(
  app: http.RequestListener,
  opts: {
    method: string;
    url: string;
    headers?: Record<string, string>;
    body?: Buffer;
  },
): Promise<{ status: number; json: <T>() => T }> {
  const reqStream = new PassThrough();
  const req = reqStream as unknown as http.IncomingMessage;
  req.method = opts.method;
  req.url = opts.url;
  req.headers = Object.fromEntries(
    Object.entries(opts.headers ?? {}).map(([k, v]) => [k.toLowerCase(), v]),
  );

  const res = new http.ServerResponse(req);
  const bodyChunks: Buffer[] = [];
  const fakeSocket = new PassThrough() as unknown as NodeJS.Socket;
  // Ignore raw HTTP header write; capture body via res.write / res.end overrides
  res.assignSocket(fakeSocket);

  const origWrite = res.write.bind(res);
  const origEnd = res.end.bind(res);

  res.write = ((chunk: unknown, ...rest: unknown[]) => {
    if (chunk) {
      bodyChunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(String(chunk)));
    }
    return (origWrite as (...args: unknown[]) => boolean)(chunk, ...rest);
  }) as typeof res.write;

  const done = new Promise<{ status: number; json: <T>() => T }>((resolve) => {
    res.end = ((chunk?: unknown, ...rest: unknown[]) => {
      if (chunk && typeof chunk !== 'function') {
        bodyChunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(String(chunk)));
      }
      const result = (origEnd as (...args: unknown[]) => http.ServerResponse)(chunk, ...rest);
      const text = Buffer.concat(bodyChunks).toString('utf-8');
      resolve({
        status: res.statusCode,
        json: <T>() => JSON.parse(text) as T,
      });
      return result;
    }) as typeof res.end;
  });

  app(req, res);

  if (opts.body) {
    reqStream.push(opts.body);
  }
  reqStream.push(null);

  return done;
}

function buildMultipartBody(params: {
  fieldName: string;
  fileName: string;
  contentType: string;
  content: string;
}): { boundary: string; body: Buffer } {
  const boundary = '----VitestBoundary7MA4YWxkTrZu0gW';
  const payload = [
    `--${boundary}`,
    `Content-Disposition: form-data; name="${params.fieldName}"; filename="${params.fileName}"`,
    `Content-Type: ${params.contentType}`,
    '',
    params.content,
    `--${boundary}--`,
    '',
  ].join('\r\n');

  return { boundary, body: Buffer.from(payload, 'utf-8') };
}

describe('HTTP API Integration Tests', () => {
  let app: http.RequestListener;
  let storage: InMemoryGcsStorage;

  beforeAll(() => {
    storage = new InMemoryGcsStorage();
    const shardRouter = new ShardRouter(3);
    const fakePoolManager = {
      shardPools: [{}, {}, {}],
      async checkHealth() {
        return {
          healthy: true,
          meta: { healthy: true },
          shards: [
            { shardId: 0, healthy: true },
            { shardId: 1, healthy: true },
            { shardId: 2, healthy: true },
          ],
        };
      },
      async closeAll() {},
    } as unknown as DbPoolManager;

    const config: AppConfig = {
      port: 0,
      nodeEnv: 'test',
      logLevel: 'silent',
      processingMode: 'sync',
      batchSize: 50,
      maxFileSizeBytes: 1024 * 1024,
      gcs: {
        bucketName: storage.bucketName,
        uploadPrefix: 'orders-uploads',
        maxRetries: 1,
      },
      db: {
        metaDatabaseUrl: 'postgres://test',
        shardDatabaseUrls: ['postgres://s0', 'postgres://s1', 'postgres://s2'],
        poolMax: 2,
        maxRetries: 1,
        retryBaseMs: 1,
      },
    };

    const created = createApp({
      config,
      poolManager: fakePoolManager,
      storage,
      orderRepository: new InMemoryOrderRepository(shardRouter) as unknown as OrderRepository,
      jobRepository: new InMemoryJobRepository() as unknown as JobRepository,
    });
    app = created.app;
  });

  it('GET /health returns 200 with postgres and gcs status', async () => {
    const res = await dispatchRequest(app, { method: 'GET', url: '/health' });
    expect(res.status).toBe(200);
    const body = res.json<{ status: string; dependencies: { gcs: { healthy: boolean } } }>();
    expect(body.status).toBe('ok');
    expect(body.dependencies.gcs.healthy).toBe(true);
  });

  it('POST /upload-orders ingests CSV to GCS and sharded DB, supports idempotency and queries', async () => {
    const csv = [
      'order_id,customer_id,order_date,order_amount,status',
      'ord-101,cust-alpha,2026-06-01T10:00:00Z,99.95,paid',
      'ord-102,cust-alpha,2026-06-02T10:00:00Z,49.50,shipped',
      'ord-103,cust-beta,2026-06-03T10:00:00Z,12.00,pending',
      'ord-bad,cust-beta,invalid-date,12.00,pending',
    ].join('\n');

    const mp1 = buildMultipartBody({
      fieldName: 'file',
      fileName: 'orders.csv',
      contentType: 'text/csv',
      content: csv,
    });

    const uploadRes = await dispatchRequest(app, {
      method: 'POST',
      url: '/upload-orders',
      headers: {
        'Content-Type': `multipart/form-data; boundary=${mp1.boundary}`,
        'Idempotency-Key': 'idem-key-1',
      },
      body: mp1.body,
    });

    expect(uploadRes.status).toBe(201);
    const uploadBody = uploadRes.json<{
      jobId: string;
      status: string;
      totalRows: number;
      insertedRows: number;
      failedRows: number;
    }>();

    expect(uploadBody.status).toBe('completed_with_errors');
    expect(uploadBody.totalRows).toBe(4);
    expect(uploadBody.insertedRows).toBe(3);
    expect(uploadBody.failedRows).toBe(1);
    expect(storage.objects.size).toBe(1);

    // Idempotent retry returns existing jobId
    const mp2 = buildMultipartBody({
      fieldName: 'file',
      fileName: 'orders.csv',
      contentType: 'text/csv',
      content: csv,
    });
    const replayRes = await dispatchRequest(app, {
      method: 'POST',
      url: '/upload-orders',
      headers: {
        'Content-Type': `multipart/form-data; boundary=${mp2.boundary}`,
        'Idempotency-Key': 'idem-key-1',
      },
      body: mp2.body,
    });
    expect(replayRes.status).toBe(200);
    const replayBody = replayRes.json<{ idempotentReplay: boolean; jobId: string }>();
    expect(replayBody.idempotentReplay).toBe(true);
    expect(replayBody.jobId).toBe(uploadBody.jobId);

    // GET /orders?customerId=cust-alpha
    const custRes = await dispatchRequest(app, {
      method: 'GET',
      url: '/orders?customerId=cust-alpha',
    });
    expect(custRes.status).toBe(200);
    const custBody = custRes.json<{ total: number; orders: Array<{ order_id: string }> }>();
    expect(custBody.total).toBe(2);
    expect(custBody.orders.map((o) => o.order_id)).toEqual(['ord-102', 'ord-101']);

    // GET /orders/:orderId
    const orderRes = await dispatchRequest(app, {
      method: 'GET',
      url: '/orders/ord-103',
    });
    expect(orderRes.status).toBe(200);
    const orderBody = orderRes.json<{ customer_id: string }>();
    expect(orderBody.customer_id).toBe('cust-beta');

    // GET /jobs/:jobId includes failed record sample
    const jobRes = await dispatchRequest(app, {
      method: 'GET',
      url: `/jobs/${uploadBody.jobId}`,
    });
    expect(jobRes.status).toBe(200);
    const jobBody = jobRes.json<{ failedRecordsSample: Array<{ orderId: string | null }> }>();
    expect(jobBody.failedRecordsSample).toHaveLength(1);
    expect(jobBody.failedRecordsSample[0].orderId).toBe('ord-bad');
  });

  it('POST /upload-orders?async=true returns 202 Accepted and processes in background', async () => {
    const csv = [
      'order_id,customer_id,order_date,order_amout,status',
      'ord-async-1,cust-gamma,2026-07-01T10:00:00Z,75.00,processing',
    ].join('\n');

    const mp = buildMultipartBody({
      fieldName: 'file',
      fileName: 'async-orders.csv',
      contentType: 'text/csv',
      content: csv,
    });

    const res = await dispatchRequest(app, {
      method: 'POST',
      url: '/upload-orders?async=true',
      headers: {
        'Content-Type': `multipart/form-data; boundary=${mp.boundary}`,
      },
      body: mp.body,
    });

    expect(res.status).toBe(202);
    const body = res.json<{ jobId: string; status: string }>();
    expect(body.status).toBe('queued');

    let jobStatus = 'queued';
    for (let i = 0; i < 20; i += 1) {
      const check = await dispatchRequest(app, { method: 'GET', url: `/jobs/${body.jobId}` });
      jobStatus = check.json<{ status: string }>().status;
      if (jobStatus === 'completed') break;
      await new Promise((r) => setTimeout(r, 20));
    }
    expect(jobStatus).toBe('completed');
  });

  it('rejects non-CSV files and missing required CSV headers cleanly', async () => {
    const badExt = buildMultipartBody({
      fieldName: 'file',
      fileName: 'notes.txt',
      contentType: 'text/plain',
      content: 'hello',
    });
    const badExtRes = await dispatchRequest(app, {
      method: 'POST',
      url: '/upload-orders',
      headers: { 'Content-Type': `multipart/form-data; boundary=${badExt.boundary}` },
      body: badExt.body,
    });
    expect(badExtRes.status).toBe(400);

    const badHeaders = buildMultipartBody({
      fieldName: 'file',
      fileName: 'bad.csv',
      contentType: 'text/csv',
      content: 'col_a,col_b\n1,2\n',
    });
    const badHeaderRes = await dispatchRequest(app, {
      method: 'POST',
      url: '/upload-orders',
      headers: { 'Content-Type': `multipart/form-data; boundary=${badHeaders.boundary}` },
      body: badHeaders.body,
    });
    expect(badHeaderRes.status).toBe(422);
  });

  it('GET /metrics returns runtime and shard counts', async () => {
    const res = await dispatchRequest(app, { method: 'GET', url: '/metrics' });
    expect(res.status).toBe(200);
    const body = res.json<{
      records: { inserted: number };
      databaseShardOrderCounts: Record<string, number>;
    }>();
    expect(body.records.inserted).toBeGreaterThanOrEqual(4);
    expect(Object.keys(body.databaseShardOrderCounts)).toHaveLength(3);
  });
});
