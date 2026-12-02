import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';

const STATUSES = ['pending', 'processing', 'paid', 'shipped', 'delivered', 'cancelled'];
const CURRENCIES = ['USD', 'EUR', 'GBP'];

function parseArgs() {
  const args = process.argv.slice(2);
  let count = 10_000;
  let outPath = path.resolve(process.cwd(), 'samples/orders-10k.csv');
  let includeInvalid = false;

  for (let i = 0; i < args.length; i += 1) {
    if (args[i] === '--count' && args[i + 1]) {
      count = Number.parseInt(args[i + 1], 10);
      i += 1;
    } else if (args[i] === '--out' && args[i + 1]) {
      outPath = path.resolve(process.cwd(), args[i + 1]);
      i += 1;
    } else if (args[i] === '--with-errors') {
      includeInvalid = true;
    }
  }

  return { count, outPath, includeInvalid };
}

function main() {
  const { count, outPath, includeInvalid } = parseArgs();
  fs.mkdirSync(path.dirname(outPath), { recursive: true });

  const stream = fs.createWriteStream(outPath, { encoding: 'utf-8' });
  stream.write('order_id,customer_id,order_date,order_amount,status,currency\n');

  const baseTime = Date.UTC(2026, 0, 1, 0, 0, 0);

  for (let i = 1; i <= count; i += 1) {
    if (includeInvalid && i === 5) {
      // Negative amount
      stream.write(`${crypto.randomUUID()},cust-0005,2026-01-05T10:00:00Z,-45.00,pending,USD\n`);
      continue;
    }
    if (includeInvalid && i === 12) {
      // Invalid timestamp
      stream.write(`${crypto.randomUUID()},cust-0012,not-a-date,99.50,paid,USD\n`);
      continue;
    }
    if (includeInvalid && i === 25) {
      // Missing customer_id
      stream.write(`${crypto.randomUUID()},,2026-01-10T12:00:00Z,120.00,shipped,USD\n`);
      continue;
    }

    const orderId = crypto.randomUUID();
    const customerNum = ((i - 1) % 500) + 1;
    const customerId = `cust-${String(customerNum).padStart(4, '0')}`;
    const orderDate = new Date(baseTime + i * 60_000).toISOString();
    const orderAmount = ((i % 250) + 9.99).toFixed(2);
    const status = STATUSES[i % STATUSES.length];
    const currency = CURRENCIES[i % CURRENCIES.length];

    stream.write(`${orderId},${customerId},${orderDate},${orderAmount},${status},${currency}\n`);
  }

  stream.end(() => {
    console.log(`Generated ${count} order records at ${outPath}`);
  });
}

main();

