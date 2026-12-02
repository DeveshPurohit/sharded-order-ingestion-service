-- Shard Database Schema
-- Applied identically to every PostgreSQL shard instance (e.g., shard-0, shard-1, shard-2).
-- Orders are routed deterministically by consistent hashing on customer_id.

CREATE TABLE IF NOT EXISTS orders (
  order_id VARCHAR(128) PRIMARY KEY,
  customer_id VARCHAR(128) NOT NULL,
  order_date TIMESTAMPTZ NOT NULL,
  order_amount NUMERIC(14, 2) NOT NULL CHECK (order_amount >= 0),
  status VARCHAR(32) NOT NULL,
  currency VARCHAR(8) NOT NULL DEFAULT 'USD',
  upload_job_id UUID NOT NULL,
  shard_id SMALLINT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Co-locates and optimizes customer order history queries (GET /orders?customerId=...)
CREATE INDEX IF NOT EXISTS idx_orders_customer_date
  ON orders (customer_id, order_date DESC);

-- Supports operational filtering by order status
CREATE INDEX IF NOT EXISTS idx_orders_status
  ON orders (status);

-- Supports batch/job-level traceability and auditing
CREATE INDEX IF NOT EXISTS idx_orders_upload_job_id
  ON orders (upload_job_id);

-- Supports time-window queries across shards
CREATE INDEX IF NOT EXISTS idx_orders_order_date
  ON orders (order_date DESC);

