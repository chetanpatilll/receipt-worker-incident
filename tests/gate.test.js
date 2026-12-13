'use strict';

// Only clear winners are matched automatically.
// Incident evidence (prod scores): every correct match scored >= 0.91, every wrong one 0.52-0.71.

const test = require('node:test');
const assert = require('node:assert');

const { body } = require('./helpers');
const { Consumer } = require('../worker/consumer');
const { Store } = require('../worker/store');
const { InMemoryQueue, ManualClock } = require('../worker/queue');
const matcher = require('../worker/matcher');

async function oneReceiptOneTxn(receipt, txn) {
  const store = new Store();
  await store.insertTransaction({ corporate_id: 'corp_x', card_id: 'card_1', ...txn });
  await store.insertReceipt({ corporate_id: 'corp_x', card_id: 'card_1', ...receipt });
  const queue = new InMemoryQueue({ clock: new ManualClock() });
  queue.send(body(receipt.id));
  const [message] = await queue.receive();
  return { store, queue, message };
}

test('a low-confidence best match goes to NEEDS_REVIEW with a suggestion, and the transaction stays free', async () => {
  const receipt = { id: 'rcp_g1', merchant: 'Careem Food', amount: 84.5, receipt_date: '2026-12-06' };
  const txn = { id: 'txn_r1', merchant: 'CAREEM RIDE', amount: 84.5, txn_date: '2026-12-03' };
  const s = matcher.score(receipt, txn);
  assert.ok(s >= matcher.MIN_SCORE && s < 0.7, `fixture scores ${s}`);
  const { store, queue, message } = await oneReceiptOneTxn(receipt, txn);
  await new Consumer(store, queue).handle(message);
  const r = await store.getReceipt('rcp_g1');
  assert.strictEqual(r.status, 'NEEDS_REVIEW');
  assert.strictEqual(r.suggested_transaction_id, 'txn_r1');
  assert.deepStrictEqual([...await store.matchedTransactionIds(['txn_r1'])], [], 'not taken from other receipts');
  assert.strictEqual(queue.pending(), 0, 'the outcome is final, so the message is deleted');
});

test('the gate is configurable: a 0.9 match is held for review at AUTO_MATCH_MIN 0.95 and matched at the default', async () => {
  const receipt = { id: 'rcp_g2', merchant: 'Careem Food', amount: 84.5, receipt_date: '2026-12-04' };
  const txn = { id: 'txn_f1', merchant: 'CAREEM FOOD DUBAI', amount: 84.5, txn_date: '2026-12-02' };
  assert.strictEqual(matcher.score(receipt, txn), 0.9);

  const strict = await oneReceiptOneTxn(receipt, txn);
  await new Consumer(strict.store, strict.queue, undefined, { config: { autoMatchMin: 0.95 } }).handle(strict.message);
  assert.strictEqual((await strict.store.getReceipt('rcp_g2')).status, 'NEEDS_REVIEW');

  const normal = await oneReceiptOneTxn(receipt, txn);
  await new Consumer(normal.store, normal.queue).handle(normal.message);
  assert.strictEqual((await normal.store.getReceipt('rcp_g2')).status, 'MATCHED');
});
