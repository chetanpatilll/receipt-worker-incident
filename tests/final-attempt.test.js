'use strict';

// Last-attempt degraded mode and an honest status.
// Incident evidence: 25 receipts were OOM-killed on every attempt, dead-lettered, and left PROCESSING forever.
// An OOM kill runs no code, so the status is written BEFORE the final attempt starts.

const test = require('node:test');
const assert = require('node:assert');

const { makeEnv, body } = require('./helpers');
const { Consumer } = require('../worker/consumer');
const { Message } = require('../worker/queue');

const flush = () => new Promise((resolve) => setImmediate(resolve));

function fakeQueue() {
  const deleted = [];
  return { deleted, delete: async (h) => { deleted.push(h); }, changeVisibility: async () => {} };
}

function recordingBudget() {
  const calls = [];
  let released = 0;
  return {
    calls,
    released: () => released,
    acquire: async (pages, opts = {}) => {
      calls.push({ pages, exclusive: !!opts.exclusive });
      return { release() { released += 1; } };
    },
  };
}

const msg = (receiptId, receiveCount) => new Message(`m-${receiptId}-${receiveCount}`, `rh-${receiveCount}`, body(receiptId), receiveCount);

test('attempt maxReceiveCount-1 runs in degraded mode: it takes the whole page budget (runs alone)', async () => {
  const budget = recordingBudget();
  const { store } = await makeEnv();
  await new Consumer(store, fakeQueue(), undefined, { pageBudget: budget }).handle(msg('rcp_001', 2));
  const fresh = await makeEnv();
  await new Consumer(fresh.store, fakeQueue(), undefined, { pageBudget: budget }).handle(msg('rcp_001', 1));
  assert.deepStrictEqual(budget.calls, [{ pages: 1, exclusive: true }, { pages: 1, exclusive: false }]);
  assert.strictEqual(budget.released(), 2);
});

test('the final attempt marks NEEDS_REVIEW before working, so a killed attempt is not left PROCESSING', async () => {
  const { store } = await makeEnv();
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  const realFind = store.findCandidateTransactions.bind(store);
  store.findCandidateTransactions = async (...args) => { await gate; return realFind(...args); };
  const job = new Consumer(store, fakeQueue()).handle(msg('rcp_001', 3));
  for (let i = 0; i < 6; i += 1) await flush();
  const during = await store.getReceipt('rcp_001');
  assert.strictEqual(during.status, 'NEEDS_REVIEW', 'if the pod dies now, the receipt is honest');
  assert.match(during.status_reason, /final attempt 3 of 3/);
  release();
  await job;
  const after = await store.getReceipt('rcp_001');
  assert.strictEqual(after.status, 'MATCHED');
  assert.strictEqual(after.status_reason, null);
});

test('a failure on the final attempt leaves NEEDS_REVIEW with the reason, and the message for the DLQ', async () => {
  const { store } = await makeEnv();
  store.findCandidateTransactions = async () => { throw new Error('Connection terminated unexpectedly'); };
  const queue = fakeQueue();
  await assert.rejects(new Consumer(store, queue).handle(msg('rcp_001', 3)), /Connection terminated/);
  const r = await store.getReceipt('rcp_001');
  assert.strictEqual(r.status, 'NEEDS_REVIEW');
  assert.match(r.status_reason, /final attempt 3 of 3 failed: Connection terminated unexpectedly/);
  assert.deepStrictEqual(queue.deleted, []);
});
