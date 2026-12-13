'use strict';

const { InMemoryQueue, ManualClock } = require('../worker/queue');
const { Store } = require('../worker/store');
const { setSink } = require('../worker/log');

setSink(() => {});

const TRANSACTIONS = [
  { id: 'txn_a1', corporate_id: 'corp_falcon', card_id: 'card_4417', merchant: 'CAREEM FOOD DUBAI', amount: 84.5, txn_date: '2026-12-02' },
  { id: 'txn_a2', corporate_id: 'corp_falcon', card_id: 'card_4417', merchant: 'CAREEM RIDE', amount: 84.5, txn_date: '2026-12-03' },
  { id: 'txn_a3', corporate_id: 'corp_falcon', card_id: 'card_4417', merchant: 'ENOC 1043 AL QUOZ', amount: 210.0, txn_date: '2026-12-02' },
];

const RECEIPTS = [
  { id: 'rcp_001', corporate_id: 'corp_falcon', card_id: 'card_4417', merchant: 'Careem Food', amount: 84.5, receipt_date: '2026-12-02' },
  { id: 'rcp_002', corporate_id: 'corp_falcon', card_id: 'card_4417', merchant: 'Starbucks', amount: 31.0, receipt_date: '2026-12-04' },
];

async function makeEnv() {
  const store = new Store();
  for (const t of TRANSACTIONS) await store.insertTransaction(t);
  for (const r of RECEIPTS) await store.insertReceipt(r);
  const clock = new ManualClock();
  const queue = new InMemoryQueue({ visibilityTimeout: 300, clock });
  return { store, queue, clock };
}

function body(receiptId) {
  return JSON.stringify({ receipt_id: receiptId, attachment_id: 'att_' + receiptId });
}

module.exports = { TRANSACTIONS, RECEIPTS, makeEnv, body };
