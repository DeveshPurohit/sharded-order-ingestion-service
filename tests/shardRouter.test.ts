import { describe, expect, it } from 'vitest';
import { ShardRouter } from '../src/sharding/shardRouter.js';

describe('ShardRouter', () => {
  it('deterministically maps the same customer_id to the same shard', () => {
    const router = new ShardRouter(3);
    const first = router.getShardIndex('cust-0042');
    for (let i = 0; i < 20; i += 1) {
      expect(router.getShardIndex('cust-0042')).toBe(first);
    }
  });

  it('trims whitespace around customer_id before hashing', () => {
    const router = new ShardRouter(3);
    expect(router.getShardIndex('cust-0100')).toBe(router.getShardIndex('  cust-0100  '));
  });

  it('distributes 1,500 distinct customers roughly evenly across 3 shards', () => {
    const router = new ShardRouter(3);
    const counts = [0, 0, 0];

    for (let i = 0; i < 1500; i += 1) {
      const shard = router.getShardIndex(`cust-${i}`);
      counts[shard] += 1;
    }

    expect(counts.reduce((a, b) => a + b, 0)).toBe(1500);
    for (const count of counts) {
      // With 150 vnodes, each shard should comfortably fall within 25%..42% of keys
      expect(count).toBeGreaterThan(375);
      expect(count).toBeLessThan(630);
    }
  });

  it('throws on invalid shardCount or empty customer_id', () => {
    expect(() => new ShardRouter(0)).toThrow();
    expect(() => new ShardRouter(-1)).toThrow();

    const router = new ShardRouter(3);
    expect(() => router.getShardIndex('')).toThrow();
    expect(() => router.getShardIndex('   ')).toThrow();
  });

  it('always returns shard 0 when shardCount is 1', () => {
    const router = new ShardRouter(1);
    expect(router.getShardIndex('cust-a')).toBe(0);
    expect(router.getShardIndex('cust-z')).toBe(0);
  });
});

