'use strict';

// A database error is a retry, never a "No match found".
// Incident evidence: 27 NO_MATCH receipts each followed a pg-pool "Connection terminated unexpectedly"
// on the same pod and process 4 ms earlier; consumer.loadCandidates swallowed the error and returned [].

const test = require('node:test');
const assert = require('node:assert');

const { makeEnv, body } = require('./helpers');
const { Consumer } = require('../worker/consumer');

test('a candidate lookup error leaves the message undeleted and saves no NO_MATCH', async () => {
  const { store, queue } = await makeEnv();
  store.findCandidateTransactions = async () => {
    throw new Error('Connection terminated unexpectedly');
  };
  queue.send(body('rcp_001'));
  const [message] = await queue.receive();
  await assert.rejects(new Consumer(store, queue).handle(message), /Connection terminated unexpectedly/);
  assert.strictEqual(queue.pending(), 1, 'the message stays on the queue for a retry');
  assert.deepStrictEqual(await store.getMatches('rcp_001'), []);
  assert.strictEqual((await store.getReceipt('rcp_001')).status, 'PENDING');
});
