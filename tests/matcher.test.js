'use strict';

const test = require('node:test');
const assert = require('node:assert');

const { RECEIPTS, TRANSACTIONS } = require('./helpers');
const matcher = require('../worker/matcher');

test('picks the transaction with the same amount, date, and merchant', () => {
  const best = matcher.bestMatch(RECEIPTS[0], TRANSACTIONS);
  assert.strictEqual(best.transactionId, 'txn_a1');
  assert.ok(best.score >= matcher.MIN_SCORE);
});

test('skips transactions that are already matched', () => {
  const best = matcher.bestMatch(RECEIPTS[0], TRANSACTIONS, new Set(['txn_a1']));
  assert.notStrictEqual(best.transactionId, 'txn_a1');
});

test('returns no match below the threshold', () => {
  assert.strictEqual(matcher.bestMatch(RECEIPTS[1], TRANSACTIONS), null);
});
