export interface ValidatedOrder {
  orderId: string;
  customerId: string;
  orderDate: Date;
  orderAmount: string; // Decimal string with 2dp, e.g. "149.99"
  status: string;
  currency: string;
}

export interface StoredOrder {
  order_id: string;
  customer_id: string;
  order_date: Date;
  order_amount: string;
  status: string;
  currency: string;
  upload_job_id: string;
  shard_id: number;
  created_at: Date;
  updated_at: Date;
}

export interface FailedOrderRecord {
  rowNumber: number;
  rawData: Record<string, unknown>;
  orderId: string | null;
  customerId: string | null;
  errorReason: string;
}

export type JobStatus =
  | 'queued'
  | 'uploading'
  | 'processing'
  | 'completed'
  | 'completed_with_errors'
  | 'failed';

export interface UploadJobRecord {
  job_id: string;
  idempotency_key: string | null;
  file_name: string;
  gcs_bucket: string;
  gcs_object_path: string;
  gcs_uri: string;
  file_size_bytes: number | null;
  status: JobStatus;
  total_rows: number;
  valid_rows: number;
  inserted_rows: number;
  duplicate_rows: number;
  failed_rows: number;
  shard_distribution: Record<string, number>;
  error_message: string | null;
  created_at: Date;
  started_at: Date | null;
  completed_at: Date | null;
  updated_at: Date;
}

