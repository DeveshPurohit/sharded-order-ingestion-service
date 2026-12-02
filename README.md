# Orders Ingestion Service (Node.js + Sharded PostgreSQL + GCS ADC)

A scalable backend service that ingests large order CSV datasets (~10,000+ records) using **O(1) memory streaming**, persists raw files to **Google Cloud Storage (GCS)** authenticated via **Application Default Credentials (ADC)**, and writes validated records in **transactional batches** across an **application-sharded PostgreSQL** cluster.

---

## Architecture Overview

```
Client (multipart/form-data CSV)
   │
   ▼
[POST /upload-orders] ──(Idempotency-Key check)──► [PostgreSQL Meta DB: upload_jobs]
   │
   │  busboy stream ─► byte counter ─► GCS WriteStream (O(1) memory, no disk/buffer)
   ▼
[Google Cloud Storage Bucket] (ADC auth)
   │
   │  GCS ReadStream ─► csv-parse ─► Row Validator
   ▼
[IngestionQueue Worker]
   ├──► Valid rows ──► ShardRouter (Consistent Hash on customer_id)
   │                      ├──► Shard 0 Pool ──► BEGIN; INSERT UNNEST ... ON CONFLICT DO NOTHING; COMMIT
   │                      ├──► Shard 1 Pool ──► BEGIN; INSERT UNNEST ... ON CONFLICT DO NOTHING; COMMIT
   │                      └──► Shard 2 Pool ──► BEGIN; INSERT UNNEST ... ON CONFLICT DO NOTHING; COMMIT
   └──► Invalid/malformed rows ──► Meta DB (failed_order_records) + structured logs
```

---

## Features Implemented

- **True Streaming Upload & Processing**: `busboy` streams the incoming multipart CSV directly to GCS (`createWriteStream`), and the ingestion worker streams from GCS (`createReadStream`) through `csv-parse` using async iteration (`for await`) for automatic backpressure. The full file is **never** loaded into memory.
- **Application-Level Sharding**: Consistent Hash Ring (SHA-256 with 150 virtual nodes per shard) keyed on `customer_id`, routing batches across independent PostgreSQL shard pools (`shard-0`, `shard-1`, `shard-2`).
- **High-Throughput Transactional Batch Inserts**: Uses PostgreSQL `UNNEST(...)` parameterized arrays (only 8 bind parameters per batch regardless of batch size) inside explicit `BEGIN ... COMMIT` transactions with `ON CONFLICT (order_id) DO NOTHING`.
- **Google Cloud ADC Integration**: Uses `@google-cloud/storage` with Application Default Credentials (`gcloud auth application-default login` locally, or Workload Identity in GCP). No service account key JSON files are ever stored or committed.
- **Graceful Error Handling & Retries**:
  - Malformed CSV rows or validation failures are captured per-row, logged with context, and stored in `failed_order_records` without aborting valid rows.
  - Accepts both `order_amount` and `order_amout` header spellings.
  - Exponential backoff with jitter (`withRetry`) handles transient PostgreSQL and GCS errors.
  - `Idempotency-Key` header prevents duplicate job creation on client retries.
- **Sync & Async Background Processing**: Supports synchronous completion (`PROCESSING_MODE=sync` or `?async=false`) and non-blocking background worker execution (`PROCESSING_MODE=async` or `?async=true`, returning `202 Accepted` + `GET /jobs/:jobId`).
- **Observability**: Structured `pino` JSON logging, `GET /health`, and `GET /metrics`.

---

## API Endpoints

### 1. `POST /upload-orders` (Required)
Uploads a CSV file (`multipart/form-data`, field name `file`) to GCS and ingests orders into sharded PostgreSQL.

- **Optional Headers**: `Idempotency-Key: <unique-key>`
- **Optional Query Params**: `?async=true|false` (overrides `PROCESSING_MODE`)
- **Required CSV Columns**: `order_id`, `customer_id`, `order_date`, `order_amount` (or `order_amout`), `status`
- **Optional CSV Columns**: `currency` (defaults to `USD`)

**Example:**
```bash
curl -X POST http://localhost:3000/upload-orders \
  -H "Idempotency-Key: batch-2026-12-01-001" \
  -F "file=@samples/orders-10k.csv"
```

**Sample Response (`201 Created` in sync mode):**
```json
{
  "message": "Orders file uploaded to GCS and processed into sharded PostgreSQL",
  "jobId": "6f291c3a-2b74-4d6f-9c88-112233445566",
  "status": "completed",
  "fileName": "orders-10k.csv",
  "gcsUri": "gs://orders-ingestion-bucket/orders-uploads/2026-12-01/6f291c3a-...-orders-10k.csv",
  "fileSizeBytes": 812450,
  "totalRows": 10000,
  "validRows": 10000,
  "insertedRows": 10000,
  "duplicateRows": 0,
  "failedRows": 0,
  "shardDistribution": {
    "0": 3342,
    "1": 3318,
    "2": 3340
  },
  "durationMs": 420,
  "statusUrl": "/jobs/6f291c3a-2b74-4d6f-9c88-112233445566"
}
```

### 2. `GET /orders?customerId=<id>&limit=50&offset=0` (Bonus)
Routes directly to the **single shard** owning `customerId` via `ShardRouter` and returns paginated orders sorted by `order_date DESC`.

### 3. `GET /orders/:orderId` (Bonus)
Fetches an order by `orderId`. Pass optional `?customerId=<id>` for single-shard O(1) routing; otherwise queries all shards in parallel.

### 4. `GET /jobs/:jobId` (Bonus)
Returns upload job status, row counts, per-shard breakdown, and a sample of `failed_order_records`.

### 5. `GET /health` & `GET /metrics` (Bonus)
- `GET /health`: Verifies connectivity to the metadata DB, every PostgreSQL shard, and the GCS bucket.
- `GET /metrics`: Returns runtime uptime, ingestion totals, queue depth, memory footprint, and live per-shard row counts.

---

## Google Application Default Credentials (ADC) Setup

This application uses the official `@google-cloud/storage` SDK (`new Storage({ projectId })`) without any key-file paths or hardcoded secrets. Google ADC resolves credentials automatically in the following order:

1. **Local Development (Recommended)**:
   ```bash
   gcloud auth application-default login
   gcloud config set project YOUR_GCP_PROJECT_ID
   ```
   Ensure your account/principal has `roles/storage.objectAdmin` (or `roles/storage.objectCreator` + `roles/storage.objectViewer`) on `GCS_BUCKET_NAME`.

2. **GCP Production (Cloud Run / GKE / Compute Engine)**:
   Attach a Google Service Account with Storage Object Admin permissions via **Workload Identity** (GKE) or the **Service Account** setting (Cloud Run). ADC obtains short-lived tokens automatically from the metadata server.

3. **Security Guardrails**:
   - `.gitignore` explicitly blocks `*.json`, `*service-account*.json`, `*credentials*.json`, and `.env` so no credentials can be committed.

---

## Sharding Strategy Explanation

### Chosen Strategy: Application-Level Sharding via Consistent Hashing on `customer_id`

- **Mechanism**: `ShardRouter` ([src/sharding/shardRouter.ts](file:///Users/deveshpurohit/Projects/backend-assesment/src/sharding/shardRouter.ts)) constructs a **Consistent Hash Ring** with **150 virtual nodes (vnodes)** per physical PostgreSQL shard. Each vnode and incoming `customer_id` is hashed with `SHA-256` (32-bit big-endian token) and located via binary search (`O(log(N * 150))`).
- **Why `customer_id`?**
  1. **Customer Data Co-location**: All orders belonging to a customer live on the exact same shard. Queries like `GET /orders?customerId=cust-0042` hit **1 shard** instead of fanning out.
  2. **Uniform Distribution**: Virtual nodes smooth out hash skew—even with 500 distinct customers, each of 3 shards receives ~33% of rows.
  3. **High-Throughput Parallelism**: During CSV ingestion, rows are buffered per shard and flushed in independent `UNNEST` transactions across shard pools.
- **Why Consistent Hashing over `hash(customer_id) % N`?**
  - Naive modulo sharding remaps nearly `(N-1)/N` (~75%+) of all keys when scaling from `N` to `N+1` shards. Consistent hashing limits key movement to ~`1/(N+1)` during resharding.

---

## Design Decisions & Trade-offs

| Decision | Trade-off & Rationale |
|---|---|
| **Consistent Hashing on `customer_id`** | **Pro**: Single-shard customer lookups, balanced load, easy horizontal scaling.<br>**Con**: `GET /orders/:orderId` without `?customerId=` requires parallel scatter-gather across all `N` shards (fast for small `N`, mitigated by optional `?customerId=` hint; at very high shard counts, a global `order_id -> shard_id` lookup table or sharding by `order_id` would be used). |
| **PostgreSQL `UNNEST` Batch Inserts** | **Pro**: Inserts 500+ rows in a single round-trip with only 8 bind parameters inside one transaction, avoiding PostgreSQL's 65,535 parameter limit and minimizing WAL/network overhead.<br>**Con**: `ON CONFLICT (order_id) DO NOTHING` guarantees idempotency within each shard, while cross-shard `order_id` collisions are prevented upstream by UUIDs/customer scoping. |
| **Two-Stage Streaming (Client -> GCS -> DB)** | **Pro**: Uploading directly to GCS via `busboy` + `pipeline` ensures the raw audit artifact is durably persisted before processing and keeps server memory flat (`O(batchSize)`). Streaming back from GCS decouples upload from ingestion so background/async mode and retries work cleanly.<br>**Con**: Slightly higher total latency in `sync` mode compared to teeing into memory/DB simultaneously. |
| **Separate Metadata DB + Shard DBs** | **Pro**: Keeps `upload_jobs` and `failed_order_records` centralized for single-query status reporting while keeping `orders` horizontally sharded.<br>**Con**: Requires maintaining one metadata database alongside shard instances. |
| **In-Process `IngestionQueue`** | **Pro**: Zero external broker dependencies (no Redis/RabbitMQ needed to run) while still providing bounded concurrency, graceful drain on `SIGTERM`, and async `202` mode.<br>**Con**: Queued jobs are in-memory until processed; for multi-replica horizontal API scaling, replace `IngestionQueue` with Cloud Tasks, Pub/Sub, or BullMQ. |

---

## Setup & Running Instructions

### Option A: Docker Compose (Recommended — Zero Local Setup)

Spins up 1 Metadata PostgreSQL instance, 3 Sharded PostgreSQL instances (`shard-0`, `shard-1`, `shard-2`), `fake-gcs-server` (for zero-credential local GCS testing), and the Node.js API server.

```bash
# 1. Start the full stack
docker compose up --build -d

# 2. Verify health (wait ~5s for Postgres healthchecks)
curl http://localhost:3000/health

# 3. Generate (or use pre-generated) 10,000-row sample CSV and upload
npm run seed:csv
curl -X POST http://localhost:3000/upload-orders -F "file=@samples/orders-10k.csv"

# 4. Query orders by customer (routed to a single shard)
curl "http://localhost:3000/orders?customerId=cust-0001"

# 5. Inspect live shard counts & metrics
curl http://localhost:3000/metrics
```

> **Running Docker against Real GCS (ADC)**:
> Remove or unset `STORAGE_EMULATOR_HOST`, set `GCS_BUCKET_NAME` & `GCS_PROJECT_ID`, and mount your ADC file read-only (`~/.config/gcloud/application_default_credentials.json:/root/.config/gcloud/application_default_credentials.json:ro` or set `GOOGLE_APPLICATION_CREDENTIALS`).

### Option B: Local Node.js + Real Google Cloud Storage (ADC)

1. **Install dependencies**:
   ```bash
   npm install
   ```
2. **Configure Google ADC**:
   ```bash
   gcloud auth application-default login
   ```
3. **Configure environment**:
   ```bash
   cp .env.example .env
   # Edit .env with your GCS_BUCKET_NAME, GCS_PROJECT_ID, and PostgreSQL shard URLs
   ```
4. **Run database migrations**:
   ```bash
   npm run migrate
   ```
5. **Start the server**:
   ```bash
   # Development (hot reload)
   npm run dev

   # Production build
   npm run build && npm start
   ```

---

## Testing

```bash
# Run unit & streaming pipeline tests
npm test

# Generate a 10,000-row CSV with intentional malformed rows to test error handling
npx tsx scripts/generate-orders-csv.ts --count 10000 --with-errors --out samples/orders-10k-errors.csv
```

---

## Project Structure

```
├── sql/
│   ├── init-meta.sql              # Metadata DB schema (upload_jobs, failed_order_records)
│   └── init-shard.sql             # Shard DB schema (orders + composite/status indexes)
├── src/
│   ├── config/env.ts              # Environment configuration loader & validation
│   ├── db/
│   │   ├── poolManager.ts         # Meta + N-shard pg.Pool lifecycle & health checks
│   │   ├── migrate.ts             # Idempotent schema migration runner
│   │   ├── orderRepository.ts     # Transactional UNNEST batch inserts & sharded queries
│   │   └── jobRepository.ts       # Upload job tracking, idempotency & failed record batches
│   ├── sharding/
│   │   └── shardRouter.ts         # Consistent Hash Ring router (SHA-256 + 150 vnodes)
│   ├── storage/
│   │   └── gcsClient.ts           # Google Cloud Storage client using ADC
│   ├── ingestion/
│   │   ├── orderValidator.ts      # Strict order schema & header validation
│   │   └── orderStreamProcessor.ts# Streaming CSV parser + backpressure batch flusher
│   ├── workers/
│   │   └── ingestionQueue.ts      # Bounded-concurrency async/sync worker queue
│   ├── routes/
│   │   ├── ordersRoutes.ts        # POST /upload-orders, GET /orders, GET /jobs/:jobId
│   │   └── healthRoutes.ts        # GET /health, GET /metrics
│   ├── middleware/errorHandler.ts # Typed HttpError & centralized error middleware
│   ├── utils/                     # Pino logger, exponential backoff retry, metrics
│   ├── app.ts                     # Express app factory with dependency injection
│   └── server.ts                  # Entrypoint & graceful shutdown
├── scripts/
│   └── generate-orders-csv.ts     # 10,000-row sample CSV generator
├── tests/                         # Vitest unit & integration test suites
├── Dockerfile
├── docker-compose.yml
└── .env.example
```

