'use strict';

const test = require('node:test');
const assert = require('node:assert');

const { makeEnv, body } = require('./helpers');
const { Consumer } = require('../worker/consumer');

test('matches a receipt and deletes the message', async () => {
  const { store, queue } = await makeEnv();
  queue.send(body('rcp_001'));
  const [message] = await queue.receive();
  await new Consumer(store, queue).handle(message);
  const matches = await store.getMatches('rcp_001');
  assert.deepStrictEqual(matches.map((m) => m.transaction_id), ['txn_a1']);
  assert.strictEqual((await store.getReceipt('rcp_001')).status, 'MATCHED');
  assert.strictEqual(queue.pending(), 0);
});

test('records NO_MATCH when no transaction fits', async () => {
  const { store, queue } = await makeEnv();
  queue.send(body('rcp_002'));
  const [message] = await queue.receive();
  await new Consumer(store, queue).handle(message);
  assert.strictEqual((await store.getReceipt('rcp_002')).status, 'NO_MATCH');
  assert.strictEqual(queue.pending(), 0);
});

test('an undeleted message comes back after the visibility timeout', async () => {
  const { queue, clock } = await makeEnv();
  queue.send(body('rcp_001'));
  const [first] = await queue.receive();
  assert.deepStrictEqual(await queue.receive(), []);
  clock.advance(301);
  const [again] = await queue.receive();
  assert.strictEqual(again.messageId, first.messageId);
  assert.strictEqual(again.receiveCount, 2);
});
