import dotenv from 'dotenv';

dotenv.config();

export type ProcessingMode = 'sync' | 'async';

export interface AppConfig {
  port: number;
  nodeEnv: string;
  logLevel: string;
  processingMode: ProcessingMode;
  batchSize: number;
  maxFileSizeBytes: number;
  gcs: {
    bucketName: string;
    projectId?: string;
    uploadPrefix: string;
    maxRetries: number;
    emulatorHost?: string;
  };
  db: {
    metaDatabaseUrl: string;
    shardDatabaseUrls: string[];
    poolMax: number;
    maxRetries: number;
    retryBaseMs: number;
  };
}

function parsePositiveInt(value: string | undefined, fallback: number, name: string): number {
  if (!value) return fallback;
  const parsed = Number.parseInt(value, 10);
  if (!Number.isFinite(parsed) || parsed <= 0) {
    throw new Error(`Invalid environment variable ${name}: expected positive integer, got "${value}"`);
  }
  return parsed;
}

export function loadConfig(): AppConfig {
  const shardUrlsRaw =
    process.env.SHARD_DATABASE_URLS ??
    'postgresql://postgres:postgres@localhost:5433/orders_shard_0,postgresql://postgres:postgres@localhost:5434/orders_shard_1,postgresql://postgres:postgres@localhost:5435/orders_shard_2';

  const shardDatabaseUrls = shardUrlsRaw
    .split(',')
    .map((u) => u.trim())
    .filter(Boolean);

  if (shardDatabaseUrls.length === 0) {
    throw new Error('SHARD_DATABASE_URLS must contain at least one PostgreSQL connection URL');
  }

  const processingModeRaw = (process.env.PROCESSING_MODE ?? 'sync').toLowerCase();
  if (processingModeRaw !== 'sync' && processingModeRaw !== 'async') {
    throw new Error(`Invalid PROCESSING_MODE "${processingModeRaw}". Expected "sync" or "async".`);
  }

  const maxFileSizeMb = parsePositiveInt(process.env.MAX_FILE_SIZE_MB, 100, 'MAX_FILE_SIZE_MB');

  return {
    port: parsePositiveInt(process.env.PORT, 3000, 'PORT'),
    nodeEnv: process.env.NODE_ENV ?? 'development',
    logLevel: process.env.LOG_LEVEL ?? 'info',
    processingMode: processingModeRaw,
    batchSize: parsePositiveInt(process.env.BATCH_SIZE, 500, 'BATCH_SIZE'),
    maxFileSizeBytes: maxFileSizeMb * 1024 * 1024,
    gcs: {
      bucketName: process.env.GCS_BUCKET_NAME ?? 'orders-ingestion-bucket',
      projectId: process.env.GCS_PROJECT_ID || undefined,
      uploadPrefix: (process.env.GCS_UPLOAD_PREFIX ?? 'orders-uploads').replace(/^\/+|\/+$/g, ''),
      maxRetries: parsePositiveInt(process.env.GCS_MAX_RETRIES, 3, 'GCS_MAX_RETRIES'),
      emulatorHost: process.env.STORAGE_EMULATOR_HOST || undefined,
    },
    db: {
      metaDatabaseUrl:
        process.env.META_DATABASE_URL ?? 'postgresql://postgres:postgres@localhost:5432/orders_meta',
      shardDatabaseUrls,
      poolMax: parsePositiveInt(process.env.PG_POOL_MAX, 10, 'PG_POOL_MAX'),
      maxRetries: parsePositiveInt(process.env.DB_MAX_RETRIES, 3, 'DB_MAX_RETRIES'),
      retryBaseMs: parsePositiveInt(process.env.DB_RETRY_BASE_MS, 100, 'DB_RETRY_BASE_MS'),
    },
  };
}

