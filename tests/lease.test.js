'use strict';

// An adaptive visibility lease with a heartbeat.
// Incident evidence: 217 saves took > 300 s (the SQS visibility timeout) and SQS redelivered the message
// to a second worker while the first was still running; changeVisibility existed but was never called.

const test = require('node:test');
const assert = require('node:assert');

const { makeEnv, body } = require('./helpers');
const { Consumer, leaseSeconds } = require('../worker/consumer');
const { InMemoryQueue, ManualClock } = require('../worker/queue');

const flush = () => new Promise((resolve) => setImmediate(resolve));

// Deterministic timers (works on Node 18; no dependency on mock.timers).
function fakeTimers() {
  let now = 0;
  let seq = 0;
  const live = new Map();
  return {
    setInterval(fn, ms) {
      const id = ++seq;
      live.set(id, { fn, ms, next: now + ms });
      return { id, unref() {} };
    },
    clearInterval(handle) {
      if (handle) live.delete(handle.id);
    },
    async advance(ms, onTime) {
      const end = now + ms;
      for (;;) {
        let due = null;
        for (const t of live.values()) if (t.next <= end && (!due || t.next < due.next)) due = t;
        if (!due) break;
        now = due.next;
        if (onTime) onTime(now);
        due.next += due.ms;
        due.fn();
        await flush();
      }
      now = end;
      if (onTime) onTime(now);
    },
    active: () => live.size,
  };
}

async function blockedJob() {
  const { store } = await makeEnv();
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  const realFind = store.findCandidateTransactions.bind(store);
  store.findCandidateTransactions = async (...args) => { await gate; return realFind(...args); };
  const clock = new ManualClock();
  const queue = new InMemoryQueue({ visibilityTimeout: 300, clock });
  queue.send(body('rcp_001'));
  const [message] = await queue.receive();
  return { store, queue, clock, message, release };
}

test('lease length scales with pages, within a floor and a cap', () => {
  assert.strictEqual(leaseSeconds(1), 120);
  assert.strictEqual(leaseSeconds(5), 300);
  assert.strictEqual(leaseSeconds(40), 900);
  assert.strictEqual(leaseSeconds(3, { leaseSecondsPerPage: 10, leaseSafetyFactor: 1, leaseMinSeconds: 5, leaseMaxSeconds: 60 }), 30);
});

test('a long job is not redelivered while it is alive, and the heartbeat stops when it finishes', async () => {
  const { store, queue, clock, message, release } = await blockedJob();
  const start = clock.now();
  const timers = fakeTimers();
  const job = new Consumer(store, queue, undefined, { timers }).handle(message);
  await flush();
  await flush();
  await timers.advance(350000, (ms) => { clock.t = start + ms / 1000; }); // 350 s: past the 300 s queue default
  assert.deepStrictEqual(await queue.receive(), [], 'not visible to a second worker');
  release();
  await job;
  assert.strictEqual(timers.active(), 0, 'heartbeat stopped');
  assert.strictEqual(queue.pending(), 0);
  assert.deepStrictEqual((await store.getMatches('rcp_001')).map((m) => m.transaction_id), ['txn_a1']);
});

test('the heartbeat also stops when the job fails', async () => {
  const { store } = await makeEnv();
  store.findCandidateTransactions = async () => { throw new Error('boom'); };
  const queue = new InMemoryQueue({ clock: new ManualClock() });
  queue.send(body('rcp_001'));
  const [message] = await queue.receive();
  const timers = fakeTimers();
  const extended = [];
  const realChange = queue.changeVisibility.bind(queue);
  queue.changeVisibility = async (h, s) => { extended.push(s); return realChange(h, s); };
  await assert.rejects(new Consumer(store, queue, undefined, { timers }).handle(message), /boom/);
  assert.ok(extended.length >= 1, 'the lease was set at the start');
  assert.strictEqual(timers.active(), 0);
});

test('on shutdown the lease is handed back so another worker can take the message at once', async () => {
  const { store, queue, message } = await blockedJob();
  const timers = fakeTimers();
  const consumer = new Consumer(store, queue, undefined, { timers });
  consumer.handle(message);
  await flush();
  await flush();
  await consumer.close();
  assert.strictEqual(timers.active(), 0);
  const [again] = await queue.receive();
  assert.ok(again, 'message is visible again immediately');
  assert.strictEqual(again.messageId, message.messageId);
});
