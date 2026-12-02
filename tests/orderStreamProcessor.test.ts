import { Readable } from 'node:stream';
import { describe, expect, it } from 'vitest';
import {
  FailedRecordWriter,
  InvalidCsvHeaderError,
  OrderBatchWriter,
  processOrdersCsvStream,
} from '../src/ingestion/orderStreamProcessor.js';
import { ShardRouter } from '../src/sharding/shardRouter.js';
import { FailedOrderRecord, ValidatedOrder } from '../src/types/order.js';

describe('processOrdersCsvStream', () => {
  it('streams 10,000+ records in batches across shards and isolates invalid rows', async () => {
    const shardRouter = new ShardRouter(3);
    const shardStores = new Map<number, Map<string, ValidatedOrder>>([
      [0, new Map()],
      [1, new Map()],
      [2, new Map()],
    ]);
    const batchSizesObserved: number[] = [];
    const failedStored: FailedOrderRecord[] = [];

    const orderWriter: OrderBatchWriter = {
      async insertOrderBatch(shardIndex, _jobId, orders) {
        batchSizesObserved.push(orders.length);
        const store = shardStores.get(shardIndex)!;
        let insertedCount = 0;
        for (const order of orders) {
          if (!store.has(order.orderId)) {
            store.set(order.orderId, order);
            insertedCount += 1;
          }
        }
        return { insertedCount, duplicateCount: orders.length - insertedCount };
      },
    };

    const failedWriter: FailedRecordWriter = {
      async insertFailedRecordsBatch(_jobId, records) {
        failedStored.push(...records);
      },
    };

    // Build a generator-backed stream of 10,000 valid rows + 2 invalid rows + 1 duplicate + 1 malformed column row
    async function* generateLines() {
      yield 'order_id,customer_id,order_date,order_amout,status\n';
      for (let i = 1; i <= 10_000; i += 1) {
        yield `ord-${i},cust-${(i % 200) + 1},2026-02-01T12:00:00Z,${(i * 1.25).toFixed(2)},completed\n`;
      }
      // Duplicate order_id
      yield 'ord-1,cust-2,2026-02-01T12:00:00Z,10.00,completed\n';
      // Invalid negative amount
      yield 'ord-bad-1,cust-10,2026-02-01T12:00:00Z,-5.00,pending\n';
      // Invalid date
      yield 'ord-bad-2,cust-11,invalid-date,20.00,pending\n';
      // Malformed column count (triggers csv-parse skip event)
      yield 'ord-bad-3,cust-12,2026-02-01T12:00:00Z,20.00,pending,extra1,extra2\n';
    }

    const inputStream = Readable.from(generateLines());

    const result = await processOrdersCsvStream({
      jobId: '00000000-0000-0000-0000-000000000001',
      inputStream,
      shardRouter,
      orderWriter,
      failedWriter,
      batchSize: 500,
    });

    expect(result.totalRows).toBe(10_004);
    expect(result.validRows).toBe(10_001);
    expect(result.insertedRows).toBe(10_000);
    expect(result.duplicateRows).toBe(1);
    expect(result.failedRows).toBe(3);
    expect(failedStored).toHaveLength(3);

    // Verify batching avoided 1-by-1 inserts
    expect(Math.max(...batchSizesObserved)).toBe(500);

    // Verify every customer's orders landed exclusively on their designated shard
    for (const [shardIndex, store] of shardStores.entries()) {
      expect(store.size).toBeGreaterThan(2500);
      for (const order of store.values()) {
        expect(shardRouter.getShardIndex(order.customerId)).toBe(shardIndex);
      }
    }

    const totalStored =
      shardStores.get(0)!.size + shardStores.get(1)!.size + shardStores.get(2)!.size;
    expect(totalStored).toBe(10_000);
  });

  it('throws InvalidCsvHeaderError when required columns are missing', async () => {
    const shardRouter = new ShardRouter(2);
    const orderWriter: OrderBatchWriter = {
      async insertOrderBatch() {
        return { insertedCount: 0, duplicateCount: 0 };
      },
    };
    const failedWriter: FailedRecordWriter = {
      async insertFailedRecordsBatch() {},
    };

    const inputStream = Readable.from(['foo,bar,baz\n1,2,3\n']);

    await expect(
      processOrdersCsvStream({
        jobId: '00000000-0000-0000-0000-000000000002',
        inputStream,
        shardRouter,
        orderWriter,
        failedWriter,
        batchSize: 100,
      }),
    ).rejects.toThrow(InvalidCsvHeaderError);
  });
});

