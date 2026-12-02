import { DbPoolManager } from './poolManager.js';
import { ShardRouter } from '../sharding/shardRouter.js';
import { StoredOrder, ValidatedOrder } from '../types/order.js';
import { isTransientDbError, withRetry } from '../utils/retry.js';

export interface BatchInsertResult {
  insertedCount: number;
  duplicateCount: number;
}

export interface OrderRepoRetryConfig {
  maxRetries: number;
  retryBaseMs: number;
}

export class OrderRepository {
  constructor(
    private readonly poolManager: DbPoolManager,
    private readonly shardRouter: ShardRouter,
    private readonly retryConfig: OrderRepoRetryConfig,
  ) {}

  /**
   * Batch inserts orders into the target shard using a parameterized UNNEST query
   * wrapped in an explicit PostgreSQL transaction with retry on transient errors.
   */
  async insertOrderBatch(
    shardIndex: number,
    uploadJobId: string,
    orders: ValidatedOrder[],
  ): Promise<BatchInsertResult> {
    if (orders.length === 0) {
      return { insertedCount: 0, duplicateCount: 0 };
    }

    const pool = this.poolManager.getShardPool(shardIndex);

    const orderIds = new Array<string>(orders.length);
    const customerIds = new Array<string>(orders.length);
    const orderDates = new Array<string>(orders.length);
    const orderAmounts = new Array<string>(orders.length);
    const statuses = new Array<string>(orders.length);
    const currencies = new Array<string>(orders.length);
    const jobIds = new Array<string>(orders.length);
    const shardIds = new Array<number>(orders.length);

    for (let i = 0; i < orders.length; i += 1) {
      const o = orders[i];
      orderIds[i] = o.orderId;
      customerIds[i] = o.customerId;
      orderDates[i] = o.orderDate.toISOString();
      orderAmounts[i] = o.orderAmount;
      statuses[i] = o.status;
      currencies[i] = o.currency;
      jobIds[i] = uploadJobId;
      shardIds[i] = shardIndex;
    }

    const sql = `
      INSERT INTO orders (
        order_id,
        customer_id,
        order_date,
        order_amount,
        status,
        currency,
        upload_job_id,
        shard_id
      )
      SELECT * FROM UNNEST(
        $1::varchar[],
        $2::varchar[],
        $3::timestamptz[],
        $4::numeric[],
        $5::varchar[],
        $6::varchar[],
        $7::uuid[],
        $8::smallint[]
      )
      ON CONFLICT (order_id) DO NOTHING
      RETURNING order_id
    `;

    return withRetry(
      async () => {
        const client = await pool.connect();
        try {
          await client.query('BEGIN');
          const result = await client.query<{ order_id: string }>(sql, [
            orderIds,
            customerIds,
            orderDates,
            orderAmounts,
            statuses,
            currencies,
            jobIds,
            shardIds,
          ]);
          await client.query('COMMIT');

          const insertedCount = result.rowCount ?? result.rows.length;
          return {
            insertedCount,
            duplicateCount: orders.length - insertedCount,
          };
        } catch (err) {
          await client.query('ROLLBACK').catch(() => undefined);
          throw err;
        } finally {
          client.release();
        }
      },
      {
        maxRetries: this.retryConfig.maxRetries,
        baseDelayMs: this.retryConfig.retryBaseMs,
        operationName: `insertOrderBatch(shard=${shardIndex},size=${orders.length})`,
        isRetryable: isTransientDbError,
      },
    );
  }

  /**
   * Finds all orders for a given customer_id by routing directly to the single owning shard.
   */
  async findOrdersByCustomerId(
    customerId: string,
    options: { limit?: number; offset?: number } = {},
  ): Promise<{ shardId: number; total: number; orders: StoredOrder[] }> {
    const shardId = this.shardRouter.getShardIndex(customerId);
    const pool = this.poolManager.getShardPool(shardId);
    const limit = Math.min(Math.max(options.limit ?? 50, 1), 500);
    const offset = Math.max(options.offset ?? 0, 0);

    const [countRes, rowsRes] = await Promise.all([
      pool.query<{ count: string }>(
        'SELECT COUNT(*)::text AS count FROM orders WHERE customer_id = $1',
        [customerId],
      ),
      pool.query<StoredOrder>(
        `SELECT order_id, customer_id, order_date, order_amount, status, currency,
                upload_job_id, shard_id, created_at, updated_at
         FROM orders
         WHERE customer_id = $1
         ORDER BY order_date DESC
         LIMIT $2 OFFSET $3`,
        [customerId, limit, offset],
      ),
    ]);

    return {
      shardId,
      total: Number.parseInt(countRes.rows[0]?.count ?? '0', 10),
      orders: rowsRes.rows,
    };
  }

  /**
   * Finds a single order by order_id.
   * If customerIdHint is provided, routes directly to one shard; otherwise fans out across all shards in parallel.
   */
  async findOrderById(
    orderId: string,
    customerIdHint?: string,
  ): Promise<StoredOrder | null> {
    const query = `
      SELECT order_id, customer_id, order_date, order_amount, status, currency,
             upload_job_id, shard_id, created_at, updated_at
      FROM orders
      WHERE order_id = $1
      LIMIT 1
    `;

    if (customerIdHint) {
      const shardId = this.shardRouter.getShardIndex(customerIdHint);
      const pool = this.poolManager.getShardPool(shardId);
      const res = await pool.query<StoredOrder>(query, [orderId]);
      return res.rows[0] ?? null;
    }

    const results = await Promise.all(
      this.poolManager.shardPools.map((pool) => pool.query<StoredOrder>(query, [orderId])),
    );

    for (const res of results) {
      if (res.rows[0]) {
        return res.rows[0];
      }
    }
    return null;
  }

  async getShardOrderCounts(): Promise<Record<number, number>> {
    const counts: Record<number, number> = {};
    await Promise.all(
      this.poolManager.shardPools.map(async (pool, shardId) => {
        const res = await pool.query<{ count: string }>('SELECT COUNT(*)::text AS count FROM orders');
        counts[shardId] = Number.parseInt(res.rows[0]?.count ?? '0', 10);
      }),
    );
    return counts;
  }
}

