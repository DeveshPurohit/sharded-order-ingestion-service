import { logger } from './logger.js';

export interface RetryOptions {
  maxRetries: number;
  baseDelayMs: number;
  operationName: string;
  isRetryable?: (err: unknown) => boolean;
}

const TRANSIENT_PG_CODES = new Set([
  '40001', // serialization_failure
  '40P01', // deadlock_detected
  '57P01', // admin_shutdown
  '57P02', // crash_shutdown
  '57P03', // cannot_connect_now
  '08000', // connection_exception
  '08003', // connection_does_not_exist
  '08006', // connection_failure
  '53300', // too_many_connections
]);

const TRANSIENT_NETWORK_CODES = new Set([
  'ECONNRESET',
  'ECONNREFUSED',
  'ETIMEDOUT',
  'EPIPE',
  'EAI_AGAIN',
]);

export function isTransientDbError(err: unknown): boolean {
  if (!err || typeof err !== 'object') return false;
  const e = err as { code?: string };
  if (e.code && (TRANSIENT_PG_CODES.has(e.code) || TRANSIENT_NETWORK_CODES.has(e.code))) {
    return true;
  }
  return false;
}

export function isTransientGcsError(err: unknown): boolean {
  if (!err || typeof err !== 'object') return false;
  const e = err as { code?: number | string };
  if (typeof e.code === 'number') {
    return e.code === 408 || e.code === 429 || (e.code >= 500 && e.code < 600);
  }
  if (typeof e.code === 'string' && TRANSIENT_NETWORK_CODES.has(e.code)) {
    return true;
  }
  return false;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export async function withRetry<T>(
  fn: () => Promise<T>,
  options: RetryOptions,
): Promise<T> {
  const { maxRetries, baseDelayMs, operationName, isRetryable = () => true } = options;

  let attempt = 0;
  // eslint-disable-next-line no-constant-condition
  while (true) {
    try {
      return await fn();
    } catch (err) {
      attempt += 1;
      if (attempt > maxRetries || !isRetryable(err)) {
        throw err;
      }

      const exponentialDelay = baseDelayMs * 2 ** (attempt - 1);
      const jitter = Math.floor(Math.random() * baseDelayMs);
      const delayMs = exponentialDelay + jitter;

      logger.warn(
        {
          operationName,
          attempt,
          maxRetries,
          delayMs,
          err: err instanceof Error ? err.message : String(err),
        },
        'Transient failure detected; retrying operation',
      );

      await sleep(delayMs);
    }
  }
}

