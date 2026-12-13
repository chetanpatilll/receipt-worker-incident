'use strict';

// Page-budget admission with aging, shared by all worker processes of a pod.
// Incident evidence: pods were OOMKilled with a median of 21 pages in flight (4 normally), and small
// receipts died next to large ones because a kill takes the whole container.

const test = require('node:test');
const assert = require('node:assert');
const { EventEmitter } = require('node:events');

const { PageBudget } = require('../worker/consumer');
const { attachBudgetCoordinator, IpcPageBudget } = require('../worker/main');

const flush = () => new Promise((resolve) => setImmediate(resolve));
const fakeClock = () => ({ t: 0, now() { return this.t; } });

function track(promise) {
  const state = { permit: null };
  state.done = promise.then((p) => { state.permit = p; return p; });
  return state;
}

test('the page budget is respected', async () => {
  const budget = new PageBudget({ capacity: 10, agingSeconds: 60, clock: fakeClock() });
  const a = await budget.acquire(6);
  await budget.acquire(4);
  const c = track(budget.acquire(3));
  await flush();
  assert.strictEqual(c.permit, null, 'waits: 6 + 4 + 3 > 10');
  assert.strictEqual(budget.inFlight, 10);
  a.release();
  await c.done;
  assert.strictEqual(budget.inFlight, 7);
});

test('small jobs may overtake a waiting large job only until it has aged; then it reserves budget and runs', async () => {
  const clock = fakeClock();
  const budget = new PageBudget({ capacity: 10, agingSeconds: 60, clock });
  const hold = await budget.acquire(8);
  const large = track(budget.acquire(6));
  clock.t = 10;
  const small1 = track(budget.acquire(2));
  await flush();
  assert.ok(small1.permit, 'a small job fits and the large one has not aged yet');
  assert.strictEqual(large.permit, null);
  small1.permit.release();
  clock.t = 61;
  const small2 = track(budget.acquire(1));
  await flush();
  assert.strictEqual(small2.permit, null, 'the aged large job reserves the budget');
  hold.release();
  await large.done;
  await small2.done;
  assert.strictEqual(budget.inFlight, 7);
});

test('a job bigger than the whole budget runs alone', async () => {
  const budget = new PageBudget({ capacity: 10, agingSeconds: 60, clock: fakeClock() });
  const a = await budget.acquire(3);
  const big = track(budget.acquire(25));
  await flush();
  assert.strictEqual(big.permit, null);
  a.release();
  await big.done;
  const small = track(budget.acquire(1));
  await flush();
  assert.strictEqual(small.permit, null, 'nothing runs next to it');
  big.permit.release();
  await small.done;
});

test('worker processes share one pod-wide budget through the primary, and a dead worker frees its pages', async () => {
  const primary = new EventEmitter();
  const budget = new PageBudget({ capacity: 10, agingSeconds: 60, clock: fakeClock() });
  attachBudgetCoordinator(primary, budget);
  function fakeWorker(id) {
    const proc = new EventEmitter();
    const worker = { id, send: (m) => setImmediate(() => proc.emit('message', m)) };
    proc.send = (m) => setImmediate(() => primary.emit('message', worker, m));
    return { worker, proc };
  }
  const w1 = fakeWorker(1);
  const w2 = fakeWorker(2);
  const p1 = await new IpcPageBudget(w1.proc).acquire(8);
  assert.ok(p1);
  assert.strictEqual(budget.inFlight, 8);
  const second = track(new IpcPageBudget(w2.proc).acquire(5));
  await flush();
  await flush();
  assert.strictEqual(second.permit, null, 'the second process waits for the pod budget');
  primary.emit('exit', w1.worker); // process 1 is killed without releasing
  await second.done;
  assert.strictEqual(budget.inFlight, 5);
});
