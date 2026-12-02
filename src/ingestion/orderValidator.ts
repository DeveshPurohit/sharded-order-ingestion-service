import { ValidatedOrder } from '../types/order.js';

export type OrderValidationResult =
  | { valid: true; order: ValidatedOrder }
  | { valid: false; reason: string; orderId: string | null; customerId: string | null };

const REQUIRED_FIELDS = ['order_id', 'customer_id', 'order_date', 'status'] as const;
const AMOUNT_REGEX = /^[+-]?\d+(?:\.\d+)?$/;
const CURRENCY_REGEX = /^[A-Z]{3,8}$/;

function normalizeRecordKeys(raw: Record<string, unknown>): Record<string, string> {
  const normalized: Record<string, string> = {};
  for (const [key, val] of Object.entries(raw)) {
    const cleanKey = key.trim().toLowerCase();
    normalized[cleanKey] = val === null || val === undefined ? '' : String(val).trim();
  }
  return normalized;
}

/**
 * Validates that the CSV header row contains all mandatory order columns.
 * Accepts both `order_amount` and `order_amout` (to support the assessment spec spelling).
 */
export function validateCsvHeaders(headers: string[]): { valid: boolean; missing: string[] } {
  const normalized = new Set(headers.map((h) => h.trim().toLowerCase()));
  const missing: string[] = [];

  for (const field of REQUIRED_FIELDS) {
    if (!normalized.has(field)) {
      missing.push(field);
    }
  }

  if (!normalized.has('order_amount') && !normalized.has('order_amout')) {
    missing.push('order_amount');
  }

  return { valid: missing.length === 0, missing };
}

/**
 * Validates and normalizes a single parsed CSV order record.
 */
export function validateOrderRow(rawRecord: Record<string, unknown>): OrderValidationResult {
  const record = normalizeRecordKeys(rawRecord);

  const rawOrderId = record.order_id ?? '';
  const rawCustomerId = record.customer_id ?? '';
  const orderIdOrNull = rawOrderId || null;
  const customerIdOrNull = rawCustomerId || null;

  if (!rawOrderId) {
    return {
      valid: false,
      reason: 'Missing or empty order_id',
      orderId: orderIdOrNull,
      customerId: customerIdOrNull,
    };
  }
  if (rawOrderId.length > 128) {
    return {
      valid: false,
      reason: 'order_id exceeds maximum length of 128 characters',
      orderId: rawOrderId.slice(0, 128),
      customerId: customerIdOrNull,
    };
  }

  if (!rawCustomerId) {
    return {
      valid: false,
      reason: 'Missing or empty customer_id',
      orderId: orderIdOrNull,
      customerId: customerIdOrNull,
    };
  }
  if (rawCustomerId.length > 128) {
    return {
      valid: false,
      reason: 'customer_id exceeds maximum length of 128 characters',
      orderId: orderIdOrNull,
      customerId: rawCustomerId.slice(0, 128),
    };
  }

  const rawDate = record.order_date ?? '';
  if (!rawDate) {
    return {
      valid: false,
      reason: 'Missing or empty order_date',
      orderId: orderIdOrNull,
      customerId: customerIdOrNull,
    };
  }

  const parsedMs = Date.parse(rawDate);
  if (Number.isNaN(parsedMs)) {
    return {
      valid: false,
      reason: `Invalid order_date "${rawDate}"`,
      orderId: orderIdOrNull,
      customerId: customerIdOrNull,
    };
  }
  const orderDate = new Date(parsedMs);
  const year = orderDate.getUTCFullYear();
  if (year < 1970 || year > 2100) {
    return {
      valid: false,
      reason: `order_date out of valid range (1970-2100): "${rawDate}"`,
      orderId: orderIdOrNull,
      customerId: customerIdOrNull,
    };
  }

  // Support both `order_amount` and the assessment spec's `order_amout` column name
  const rawAmount = record.order_amount ?? record.order_amout ?? '';
  if (!rawAmount || !AMOUNT_REGEX.test(rawAmount)) {
    return {
      valid: false,
      reason: `Invalid order_amount "${rawAmount}"`,
      orderId: orderIdOrNull,
      customerId: customerIdOrNull,
    };
  }

  const numericAmount = Number(rawAmount);
  if (!Number.isFinite(numericAmount) || numericAmount < 0) {
    return {
      valid: false,
      reason: `order_amount must be a finite non-negative number, got "${rawAmount}"`,
      orderId: orderIdOrNull,
      customerId: customerIdOrNull,
    };
  }
  if (numericAmount > 999_999_999_999.99) {
    return {
      valid: false,
      reason: `order_amount exceeds NUMERIC(14,2) precision: "${rawAmount}"`,
      orderId: orderIdOrNull,
      customerId: customerIdOrNull,
    };
  }

  const rawStatus = record.status ?? '';
  if (!rawStatus) {
    return {
      valid: false,
      reason: 'Missing or empty status',
      orderId: orderIdOrNull,
      customerId: customerIdOrNull,
    };
  }
  if (rawStatus.length > 32) {
    return {
      valid: false,
      reason: 'status exceeds maximum length of 32 characters',
      orderId: orderIdOrNull,
      customerId: customerIdOrNull,
    };
  }

  const rawCurrency = (record.currency ?? '').toUpperCase();
  const currency = rawCurrency || 'USD';
  if (!CURRENCY_REGEX.test(currency)) {
    return {
      valid: false,
      reason: `Invalid currency code "${rawCurrency}"`,
      orderId: orderIdOrNull,
      customerId: customerIdOrNull,
    };
  }

  return {
    valid: true,
    order: {
      orderId: rawOrderId,
      customerId: rawCustomerId,
      orderDate,
      orderAmount: numericAmount.toFixed(2),
      status: rawStatus.toLowerCase(),
      currency,
    },
  };
}

