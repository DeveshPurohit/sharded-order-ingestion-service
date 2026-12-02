import crypto from 'node:crypto';

interface RingNode {
  hash: number;
  shardIndex: number;
}

/**
 * Application-level shard router using a Consistent Hash Ring with virtual nodes.
 *
 * Shard key: `customer_id`
 * - Co-locates all orders for a given customer on the same PostgreSQL shard.
 * - Uses 150 virtual nodes per physical shard for uniform distribution across shards.
 * - Uses SHA-256 truncated to 32-bit unsigned integer for deterministic, collision-resistant hashing.
 */
export class ShardRouter {
  private readonly shardCount: number;
  private readonly vnodesPerShard: number;
  private readonly ring: RingNode[] = [];

  constructor(shardCount: number, vnodesPerShard = 150) {
    if (!Number.isInteger(shardCount) || shardCount <= 0) {
      throw new Error(`ShardRouter requires shardCount >= 1, got ${shardCount}`);
    }
    if (!Number.isInteger(vnodesPerShard) || vnodesPerShard <= 0) {
      throw new Error(`ShardRouter requires vnodesPerShard >= 1, got ${vnodesPerShard}`);
    }

    this.shardCount = shardCount;
    this.vnodesPerShard = vnodesPerShard;

    for (let shardIndex = 0; shardIndex < shardCount; shardIndex += 1) {
      for (let vnode = 0; vnode < vnodesPerShard; vnode += 1) {
        const key = `shard-${shardIndex}#vnode-${vnode}`;
        this.ring.push({
          hash: ShardRouter.hashKey(key),
          shardIndex,
        });
      }
    }

    this.ring.sort((a, b) => a.hash - b.hash);
  }

  static hashKey(key: string): number {
    const digest = crypto.createHash('sha256').update(key).digest();
    return digest.readUInt32BE(0);
  }

  getShardCount(): number {
    return this.shardCount;
  }

  /**
   * Maps a `customer_id` deterministically to a shard index in [0, shardCount - 1].
   */
  getShardIndex(customerId: string): number {
    const trimmed = customerId.trim();
    if (!trimmed) {
      throw new Error('Cannot route shard: customer_id must be a non-empty string');
    }

    if (this.shardCount === 1) {
      return 0;
    }

    const targetHash = ShardRouter.hashKey(trimmed);

    // Binary search for the first ring node with hash >= targetHash
    let low = 0;
    let high = this.ring.length - 1;

    if (targetHash > this.ring[high].hash) {
      return this.ring[0].shardIndex;
    }

    while (low < high) {
      const mid = (low + high) >>> 1;
      if (this.ring[mid].hash >= targetHash) {
        high = mid;
      } else {
        low = mid + 1;
      }
    }

    return this.ring[low].shardIndex;
  }
}

