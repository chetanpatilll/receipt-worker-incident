'use strict';

const { getLogger } = require('./log');

const log = getLogger('receipt-worker', { module: 'matcher' });

const AMOUNT_WEIGHT = 0.5;
const DATE_WEIGHT = 0.2;
const MERCHANT_WEIGHT = 0.3;
const DATE_WINDOW_DAYS = 3;
const MIN_SCORE = 0.6;

const NOISE = new Set(['llc', 'fze', 'fzco', 'dubai', 'dxb', 'uae', 'ae', 'abu', 'dhabi', 'co', 'the', 'pos', 'www', 'com']);

function tokens(name) {
  const words = (name || '').toLowerCase().match(/[a-z0-9]+/g) || [];
  return new Set(words.filter((w) => !NOISE.has(w) && w.length > 1));
}

function merchantSimilarity(a, b) {
  const ta = tokens(a);
  const tb = tokens(b);
  if (!ta.size || !tb.size) return 0;
  let both = 0;
  for (const w of ta) if (tb.has(w)) both += 1;
  return both / new Set([...ta, ...tb]).size;
}

function amountScore(receiptAmount, txnAmount) {
  if (receiptAmount == null || !txnAmount) return 0;
  const diff = Math.abs(receiptAmount - txnAmount) / Math.abs(txnAmount);
  if (diff < 0.005) return 1;
  if (diff < 0.02) return 0.5;
  return 0;
}

function dateScore(receiptDate, txnDate) {
  if (!receiptDate || !txnDate) return 0;
  const ms = Math.abs(Date.parse(receiptDate.slice(0, 10)) - Date.parse(txnDate.slice(0, 10)));
  const days = Math.round(ms / 86400000);
  if (days > DATE_WINDOW_DAYS) return 0;
  return 1 - days / (DATE_WINDOW_DAYS + 1);
}

function score(receipt, txn) {
  if ((receipt.currency || 'AED') !== (txn.currency || 'AED')) return 0;
  const s = AMOUNT_WEIGHT * amountScore(receipt.amount, txn.amount)
    + DATE_WEIGHT * dateScore(receipt.receipt_date, txn.txn_date)
    + MERCHANT_WEIGHT * merchantSimilarity(receipt.merchant, txn.merchant);
  return Math.round(s * 10000) / 10000;
}

function rank(receipt, transactions, taken = new Set()) {
  const ranked = [];
  for (const txn of transactions) {
    if (taken.has(txn.id)) {
      log.debug('skip taken transaction', { receipt_id: receipt.id, txn_id: txn.id });
      continue;
    }
    const s = score(receipt, txn);
    log.debug('scored', { receipt_id: receipt.id, txn_id: txn.id, score: s });
    ranked.push({ transactionId: txn.id, score: s });
  }
  ranked.sort((a, b) => b.score - a.score || a.transactionId.localeCompare(b.transactionId));
  return ranked;
}

function bestMatch(receipt, transactions, taken = new Set()) {
  const ranked = rank(receipt, transactions, taken);
  if (ranked.length && ranked[0].score >= MIN_SCORE) return ranked[0];
  return null;
}

module.exports = { MIN_SCORE, score, rank, bestMatch, merchantSimilarity, amountScore, dateScore };
