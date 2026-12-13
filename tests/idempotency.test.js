'use strict';

// A receipt is matched at most once, whatever SQS delivers.
// Incident evidence: 227 receipts with >1 match row (202 SQS redeliveries, 25 two-attachment receipts).

const test = require('node:test');
const assert = require('node:assert');

const { makeEnv, body } = require('./helpers');
const { Consumer } = require('../worker/consumer');
const { Store } = require('../worker/store');
const { InMemoryQueue, ManualClock } = require('../worker/queue');

const matched = async (store, id) => (await store.getMatches(id)).filter((m) => m.status === 'MATCHED');

test('a redelivered message produces exactly one match row, and the redelivery is deleted', async () => {
  const { store, queue, clock } = await makeEnv();
  queue.send(body('rcp_001'));
  const consumer = new Consumer(store, queue);
  const realDelete = queue.delete.bind(queue);
  let loseNextDelete = true; // the first ack is lost (pod killed after the save, before the delete)
  queue.delete = async (handle) => {
    if (loseNextDelete) { loseNextDelete = false; return; }
    await realDelete(handle);
  };
  const [first] = await queue.receive();
  await consumer.handle(first);
  clock.advance(1000);
  const [again] = await queue.receive();
  assert.ok(again, 'SQS redelivers the undeleted message');
  assert.strictEqual(again.messageId, first.messageId);
  await consumer.handle(again);
  assert.deepStrictEqual((await matched(store, 'rcp_001')).map((m) => m.transaction_id), ['txn_a1']);
  assert.strictEqual(queue.pending(), 0);
});

test('two concurrent deliveries of the same receipt produce one match row', async () => {
  const { store, queue } = await makeEnv();
  queue.send(body('rcp_001'));
  queue.send(body('rcp_001')); // e.g. a receipt with two attachments: one message per attachment
  const consumer = new Consumer(store, queue);
  const messages = await queue.receive(2);
  assert.strictEqual(messages.length, 2);
  await Promise.all(messages.map((m) => consumer.handle(m)));
  assert.deepStrictEqual((await matched(store, 'rcp_001')).map((m) => m.transaction_id), ['txn_a1']);
  assert.strictEqual(queue.pending(), 0);
});

test('a re-run that overlaps the first run keeps the SAME transaction, never the next-best one', async () => {
  // Pattern of rcp_0fssv9vwb69v: attempt 2 starts while attempt 1 is still running,
  // attempt 1 saves the right transaction, then attempt 2 must not save the runner-up.
  const { store, queue } = await makeEnv();
  queue.send(body('rcp_001'));
  queue.send(body('rcp_001'));
  const [m1, m2] = await queue.receive(2);
  const consumer = new Consumer(store, queue);
  const realFind = store.findCandidateTransactions.bind(store);
  let calls = 0;
  let releaseSecond;
  const secondMayContinue = new Promise((resolve) => { releaseSecond = resolve; });
  store.findCandidateTransactions = async (...args) => {
    calls += 1;
    if (calls === 2) await secondMayContinue; // hold the second run until the first one has saved
    return realFind(...args);
  };
  const first = consumer.handle(m1);
  const second = consumer.handle(m2);
  await first;
  releaseSecond();
  await second;
  assert.deepStrictEqual((await matched(store, 'rcp_001')).map((m) => m.transaction_id), ['txn_a1']);
  assert.strictEqual((await store.getReceipt('rcp_001')).status, 'MATCHED');
});

test('a receipt that is already matched never flips to NO_MATCH when its message comes again', async () => {
  const store = new Store();
  await store.insertTransaction({ id: 'txn_only', corporate_id: 'corp_x', card_id: 'card_9', merchant: 'CAREEM FOOD DUBAI', amount: 84.5, txn_date: '2026-12-02' });
  await store.insertReceipt({ id: 'rcp_one', corporate_id: 'corp_x', card_id: 'card_9', merchant: 'Careem Food', amount: 84.5, receipt_date: '2026-12-02' });
  const queue = new InMemoryQueue({ clock: new ManualClock() });
  queue.send(body('rcp_one'));
  queue.send(body('rcp_one'));
  const [m1, m2] = await queue.receive(2);
  const consumer = new Consumer(store, queue);
  await consumer.handle(m1);
  await consumer.handle(m2);
  assert.strictEqual((await store.getReceipt('rcp_one')).status, 'MATCHED');
  assert.deepStrictEqual((await store.getMatches('rcp_one')).map((m) => [m.status, m.transaction_id]), [['MATCHED', 'txn_only']]);
});

test('a receipt with no match keeps one NO_MATCH row however often its message comes', async () => {
  const store = new Store();
  await store.insertReceipt({ id: 'rcp_none', corporate_id: 'corp_x', card_id: 'card_7', merchant: 'Starbucks', amount: 31, receipt_date: '2026-12-04' });
  const queue = new InMemoryQueue({ clock: new ManualClock() });
  const consumer = new Consumer(store, queue);
  for (let i = 0; i < 3; i += 1) {
    queue.send(body('rcp_none'));
    const [m] = await queue.receive();
    await consumer.handle(m);
  }
  assert.deepStrictEqual((await store.getMatches('rcp_none')).map((m) => m.status), ['NO_MATCH']);
  assert.strictEqual((await store.getReceipt('rcp_none')).status, 'NO_MATCH');
  assert.strictEqual(queue.pending(), 0);
});

test('matchedTransactionIds can exclude the receipt\'s own earlier match', async () => {
  const { store, queue } = await makeEnv();
  queue.send(body('rcp_001'));
  const [m] = await queue.receive();
  await new Consumer(store, queue).handle(m);
  assert.deepStrictEqual([...await store.matchedTransactionIds(['txn_a1'])], ['txn_a1']);
  assert.deepStrictEqual([...await store.matchedTransactionIds(['txn_a1'], { excludeReceiptId: 'rcp_001' })], []);
});

test('two receipts racing for one transaction: one is matched, the other goes to NEEDS_REVIEW', async () => {
  const store = new Store();
  await store.insertTransaction({ id: 'txn_noon', corporate_id: 'corp_x', card_id: 'card_5', merchant: 'NOON.COM', amount: 129.99, txn_date: '2026-12-02' });
  for (const id of ['rcp_a', 'rcp_b']) {
    await store.insertReceipt({ id, corporate_id: 'corp_x', card_id: 'card_5', merchant: 'noon', amount: 129.99, receipt_date: '2026-12-02' });
  }
  const queue = new InMemoryQueue({ clock: new ManualClock() });
  queue.send(body('rcp_a'));
  queue.send(body('rcp_b'));
  const consumer = new Consumer(store, queue);
  await Promise.all((await queue.receive(2)).map((m) => consumer.handle(m)));
  const rows = [...await matched(store, 'rcp_a'), ...await matched(store, 'rcp_b')];
  assert.strictEqual(rows.length, 1, 'one transaction, one receipt');
  const loser = rows[0].receipt_id === 'rcp_a' ? 'rcp_b' : 'rcp_a';
  const r = await store.getReceipt(loser);
  assert.strictEqual(r.status, 'NEEDS_REVIEW');
  assert.match(r.status_reason, /claimed/);
});
