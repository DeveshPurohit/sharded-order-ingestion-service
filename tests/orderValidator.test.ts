import { describe, expect, it } from 'vitest';
import { validateCsvHeaders, validateOrderRow } from '../src/ingestion/orderValidator.js';

describe('validateCsvHeaders', () => {
  it('accepts standard order_amount header', () => {
    const res = validateCsvHeaders([
      'order_id',
      'customer_id',
      'order_date',
      'order_amount',
      'status',
    ]);
    expect(res.valid).toBe(true);
    expect(res.missing).toEqual([]);
  });

  it('accepts assessment PDF spelling order_amout (case-insensitive)', () => {
    const res = validateCsvHeaders([
      'ORDER_ID',
      ' customer_id ',
      'order_date',
      'order_amout',
      'status',
    ]);
    expect(res.valid).toBe(true);
  });

  it('reports missing required headers', () => {
    const res = validateCsvHeaders(['order_id', 'customer_id']);
    expect(res.valid).toBe(false);
    expect(res.missing).toContain('order_date');
    expect(res.missing).toContain('status');
    expect(res.missing).toContain('order_amount');
  });
});

describe('validateOrderRow', () => {
  it('validates and normalizes a valid order row', () => {
    const res = validateOrderRow({
      order_id: '550e8400-e29b-41d4-a716-446655440000',
      customer_id: 'cust-123',
      order_date: '2026-05-01T14:30:00Z',
      order_amount: '149.9',
      status: 'PAID',
      currency: 'eur',
    });

    expect(res.valid).toBe(true);
    if (res.valid) {
      expect(res.order.orderId).toBe('550e8400-e29b-41d4-a716-446655440000');
      expect(res.order.customerId).toBe('cust-123');
      expect(res.order.orderAmount).toBe('149.90');
      expect(res.order.status).toBe('paid');
      expect(res.order.currency).toBe('EUR');
      expect(res.order.orderDate.toISOString()).toBe('2026-05-01T14:30:00.000Z');
    }
  });

  it('supports order_amout column and defaults currency to USD', () => {
    const res = validateOrderRow({
      order_id: 'ORD-1001',
      customer_id: 'cust-999',
      order_date: '2026-05-01',
      order_amout: '25.00',
      status: 'pending',
    });

    expect(res.valid).toBe(true);
    if (res.valid) {
      expect(res.order.orderAmount).toBe('25.00');
      expect(res.order.currency).toBe('USD');
    }
  });

  it('rejects negative amounts, bad dates, and missing IDs', () => {
    const neg = validateOrderRow({
      order_id: 'ORD-1',
      customer_id: 'cust-1',
      order_date: '2026-01-01T00:00:00Z',
      order_amount: '-10.00',
      status: 'pending',
    });
    expect(neg.valid).toBe(false);

    const badDate = validateOrderRow({
      order_id: 'ORD-2',
      customer_id: 'cust-1',
      order_date: 'not-a-timestamp',
      order_amount: '10.00',
      status: 'pending',
    });
    expect(badDate.valid).toBe(false);

    const missingCust = validateOrderRow({
      order_id: 'ORD-3',
      customer_id: '   ',
      order_date: '2026-01-01T00:00:00Z',
      order_amount: '10.00',
      status: 'pending',
    });
    expect(missingCust.valid).toBe(false);
  });
});

