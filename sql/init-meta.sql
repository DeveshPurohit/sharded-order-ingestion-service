-- Metadata Database Schema
-- Stores upload job tracking, idempotency keys, and invalid/malformed CSV records.

CREATE TABLE IF NOT EXISTS upload_jobs (
  job_id UUID PRIMARY KEY,
  idempotency_key VARCHAR(128) UNIQUE,
  file_name VARCHAR(255) NOT NULL,
  gcs_bucket VARCHAR(255) NOT NULL,
  gcs_object_path VARCHAR(512) NOT NULL,
  gcs_uri VARCHAR(768) NOT NULL,
  file_size_bytes BIGINT,
  status VARCHAR(32) NOT NULL CHECK (
    status IN ('queued', 'uploading', 'processing', 'completed', 'completed_with_errors', 'failed')
  ),
  total_rows INTEGER NOT NULL DEFAULT 0,
  valid_rows INTEGER NOT NULL DEFAULT 0,
  inserted_rows INTEGER NOT NULL DEFAULT 0,
  duplicate_rows INTEGER NOT NULL DEFAULT 0,
  failed_rows INTEGER NOT NULL DEFAULT 0,
  shard_distribution JSONB NOT NULL DEFAULT '{}'::jsonb,
  error_message TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  started_at TIMESTAMPTZ,
  completed_at TIMESTAMPTZ,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_upload_jobs_status ON upload_jobs (status);
CREATE INDEX IF NOT EXISTS idx_upload_jobs_created_at ON upload_jobs (created_at DESC);

CREATE TABLE IF NOT EXISTS failed_order_records (
  id BIGSERIAL PRIMARY KEY,
  job_id UUID NOT NULL REFERENCES upload_jobs(job_id) ON DELETE CASCADE,
  row_number INTEGER NOT NULL,
  raw_data JSONB NOT NULL,
  order_id VARCHAR(128),
  customer_id VARCHAR(128),
  error_reason TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_failed_order_records_job_id ON failed_order_records (job_id);

