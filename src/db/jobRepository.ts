import { DbPoolManager } from './poolManager.js';
import { FailedOrderRecord, JobStatus, UploadJobRecord } from '../types/order.js';

export interface CreateJobInput {
  jobId: string;
  idempotencyKey?: string;
  fileName: string;
  gcsBucket: string;
  gcsObjectPath: string;
  gcsUri: string;
  fileSizeBytes?: number;
  status: JobStatus;
}

export class JobRepository {
  constructor(private readonly poolManager: DbPoolManager) {}

  async findByIdempotencyKey(idempotencyKey: string): Promise<UploadJobRecord | null> {
    const res = await this.poolManager.metaPool.query<UploadJobRecord>(
      'SELECT * FROM upload_jobs WHERE idempotency_key = $1 LIMIT 1',
      [idempotencyKey],
    );
    return res.rows[0] ?? null;
  }

  async findById(jobId: string): Promise<UploadJobRecord | null> {
    const res = await this.poolManager.metaPool.query<UploadJobRecord>(
      'SELECT * FROM upload_jobs WHERE job_id = $1 LIMIT 1',
      [jobId],
    );
    return res.rows[0] ?? null;
  }

  async getFailedRecords(jobId: string, limit = 100): Promise<FailedOrderRecord[]> {
    const res = await this.poolManager.metaPool.query<{
      row_number: number;
      raw_data: Record<string, unknown>;
      order_id: string | null;
      customer_id: string | null;
      error_reason: string;
    }>(
      `SELECT row_number, raw_data, order_id, customer_id, error_reason
       FROM failed_order_records
       WHERE job_id = $1
       ORDER BY row_number ASC
       LIMIT $2`,
      [jobId, limit],
    );

    return res.rows.map((r) => ({
      rowNumber: r.row_number,
      rawData: r.raw_data,
      orderId: r.order_id,
      customerId: r.customer_id,
      errorReason: r.error_reason,
    }));
  }

  async createJob(input: CreateJobInput): Promise<UploadJobRecord> {
    const res = await this.poolManager.metaPool.query<UploadJobRecord>(
      `INSERT INTO upload_jobs (
         job_id, idempotency_key, file_name, gcs_bucket, gcs_object_path, gcs_uri,
         file_size_bytes, status
       )
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
       RETURNING *`,
      [
        input.jobId,
        input.idempotencyKey ?? null,
        input.fileName,
        input.gcsBucket,
        input.gcsObjectPath,
        input.gcsUri,
        input.fileSizeBytes ?? null,
        input.status,
      ],
    );
    return res.rows[0];
  }

  async updateFileUploadComplete(
    jobId: string,
    fileSizeBytes: number,
    nextStatus: JobStatus,
  ): Promise<void> {
    await this.poolManager.metaPool.query(
      `UPDATE upload_jobs
       SET file_size_bytes = $2, status = $3, updated_at = NOW()
       WHERE job_id = $1`,
      [jobId, fileSizeBytes, nextStatus],
    );
  }

  async markProcessing(jobId: string): Promise<void> {
    await this.poolManager.metaPool.query(
      `UPDATE upload_jobs
       SET status = 'processing', started_at = COALESCE(started_at, NOW()), updated_at = NOW()
       WHERE job_id = $1`,
      [jobId],
    );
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
    const finalStatus: JobStatus = stats.failedRows > 0 ? 'completed_with_errors' : 'completed';

    const res = await this.poolManager.metaPool.query<UploadJobRecord>(
      `UPDATE upload_jobs
       SET status = $2,
           total_rows = $3,
           valid_rows = $4,
           inserted_rows = $5,
           duplicate_rows = $6,
           failed_rows = $7,
           shard_distribution = $8::jsonb,
           completed_at = NOW(),
           updated_at = NOW()
       WHERE job_id = $1
       RETURNING *`,
      [
        jobId,
        finalStatus,
        stats.totalRows,
        stats.validRows,
        stats.insertedRows,
        stats.duplicateRows,
        stats.failedRows,
        JSON.stringify(stats.shardDistribution),
      ],
    );
    return res.rows[0];
  }

  async markFailed(jobId: string, errorMessage: string): Promise<void> {
    await this.poolManager.metaPool.query(
      `UPDATE upload_jobs
       SET status = 'failed',
           error_message = $2,
           completed_at = NOW(),
           updated_at = NOW()
       WHERE job_id = $1`,
      [jobId, errorMessage.slice(0, 2000)],
    );
  }

  async insertFailedRecordsBatch(jobId: string, records: FailedOrderRecord[]): Promise<void> {
    if (records.length === 0) return;

    const jobIds = new Array<string>(records.length).fill(jobId);
    const rowNumbers = records.map((r) => r.rowNumber);
    const rawDataList = records.map((r) => JSON.stringify(r.rawData));
    const orderIds = records.map((r) => r.orderId);
    const customerIds = records.map((r) => r.customerId);
    const reasons = records.map((r) => r.errorReason);

    const client = await this.poolManager.metaPool.connect();
    try {
      await client.query('BEGIN');
      await client.query(
        `INSERT INTO failed_order_records (
           job_id, row_number, raw_data, order_id, customer_id, error_reason
         )
         SELECT * FROM UNNEST(
           $1::uuid[],
           $2::integer[],
           $3::jsonb[],
           $4::varchar[],
           $5::varchar[],
           $6::text[]
         )`,
        [jobIds, rowNumbers, rawDataList, orderIds, customerIds, reasons],
      );
      await client.query('COMMIT');
    } catch (err) {
      await client.query('ROLLBACK').catch(() => undefined);
      throw err;
    } finally {
      client.release();
    }
  }
}

