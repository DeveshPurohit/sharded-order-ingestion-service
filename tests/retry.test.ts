import { describe, expect, it, vi } from 'vitest';
import { isTransientDbError, withRetry } from '../src/utils/retry.js';

describe('withRetry', () => {
  it('retries transient errors and resolves when a subsequent attempt succeeds', async () => {
    const fn = vi
      .fn<() => Promise<string>>()
      .mockRejectedValueOnce(Object.assign(new Error('deadlock'), { code: '40P01' }))
      .mockResolvedValueOnce('ok');

    const res = await withRetry(fn, {
      maxRetries: 2,
      baseDelayMs: 1,
      operationName: 'test-op',
      isRetryable: isTransientDbError,
    });

    expect(res).toBe('ok');
    expect(fn).toHaveBeenCalledTimes(2);
  });

  it('does not retry non-retryable errors', async () => {
    const fn = vi
      .fn<() => Promise<string>>()
      .mockRejectedValue(Object.assign(new Error('syntax error'), { code: '42601' }));

    await expect(
      withRetry(fn, {
        maxRetries: 3,
        baseDelayMs: 1,
        operationName: 'test-op',
        isRetryable: isTransientDbError,
      }),
    ).rejects.toThrow('syntax error');

    expect(fn).toHaveBeenCalledTimes(1);
  });
});

