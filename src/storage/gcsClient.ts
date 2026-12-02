import { Storage } from '@google-cloud/storage';
import { Readable, Writable } from 'node:stream';
import { logger } from '../utils/logger.js';
import { isTransientGcsError, withRetry } from '../utils/retry.js';

export interface GcsClientConfig {
  bucketName: string;
  projectId?: string;
  maxRetries: number;
  emulatorHost?: string;
}

export interface StorageProvider {
  readonly bucketName: string;
  createUploadStream(objectPath: string, contentType?: string): Writable;
  createDownloadStream(objectPath: string): Readable;
  ensureBucketReady(): Promise<void>;
  checkHealth(): Promise<{ healthy: boolean; error?: string }>;
}

/**
 * Google Cloud Storage client authenticated strictly via Application Default Credentials (ADC).
 * - Local development: `gcloud auth application-default login`
 * - Cloud Run / GKE / GCE: attached Workload Identity / service account metadata
 * - Local Docker emulator: `STORAGE_EMULATOR_HOST` environment variable
 */
export class GcsClient implements StorageProvider {
  private readonly storage: Storage;
  public readonly bucketName: string;
  private readonly maxRetries: number;
  private readonly isEmulator: boolean;

  constructor(config: GcsClientConfig) {
    this.bucketName = config.bucketName;
    this.maxRetries = config.maxRetries;
    this.isEmulator = Boolean(config.emulatorHost || process.env.STORAGE_EMULATOR_HOST);

    const apiEndpoint = config.emulatorHost || process.env.STORAGE_EMULATOR_HOST;

    // @google-cloud/storage v7 sets `baseUrl = process.env.STORAGE_EMULATOR_HOST` without `/storage/v1`,
    // which causes 404s against fake-gcs-server (`/storage/v1/b`). Passing `apiEndpoint` with
    // STORAGE_EMULATOR_HOST unset sets `baseUrl = ${apiEndpoint}/storage/v1` and disables auth via customEndpoint.
    if (apiEndpoint && process.env.STORAGE_EMULATOR_HOST) {
      delete process.env.STORAGE_EMULATOR_HOST;
    }

    this.storage = new Storage({
      ...(config.projectId ? { projectId: config.projectId } : {}),
      ...(apiEndpoint ? { apiEndpoint, useAuthWithCustomEndpoint: false } : {}),
    });
  }

  createUploadStream(objectPath: string, contentType = 'text/csv'): Writable {
    const file = this.storage.bucket(this.bucketName).file(objectPath);

    return file.createWriteStream({
      // Disable resumable upload for streaming unknown-size multipart payloads in emulator or small streams,
      // while real GCS still streams efficiently via chunked transfer.
      resumable: !this.isEmulator,
      contentType,
      metadata: {
        contentType,
      },
    });
  }

  createDownloadStream(objectPath: string): Readable {
    const file = this.storage.bucket(this.bucketName).file(objectPath);
    return file.createReadStream();
  }

  async ensureBucketReady(): Promise<void> {
    const bucket = this.storage.bucket(this.bucketName);
    await withRetry(
      async () => {
        const [exists] = await bucket.exists();
        if (!exists) {
          if (this.isEmulator) {
            logger.info({ bucket: this.bucketName }, 'Creating bucket in GCS emulator');
            await this.storage.createBucket(this.bucketName);
          } else {
            throw new Error(
              `GCS bucket "${this.bucketName}" does not exist or is inaccessible with current ADC credentials`,
            );
          }
        }
      },
      {
        maxRetries: this.maxRetries,
        baseDelayMs: 200,
        operationName: `gcs.ensureBucketReady(${this.bucketName})`,
        isRetryable: isTransientGcsError,
      },
    );
  }

  async checkHealth(): Promise<{ healthy: boolean; error?: string }> {
    try {
      const [exists] = await this.storage.bucket(this.bucketName).exists();
      if (!exists) {
        return { healthy: false, error: `Bucket "${this.bucketName}" not found` };
      }
      return { healthy: true };
    } catch (err) {
      return {
        healthy: false,
        error: err instanceof Error ? err.message : String(err),
      };
    }
  }
}

