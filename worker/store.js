'use strict';

/**
 * Store for receipts, card transactions, and receipt matches.
 *
 * Production runs the same queries against Postgres through the db pool. This
 * in-memory version keeps the same tables and the same async interface, and is
 * used by tests and by `node worker/main.js --demo`.
 */

class StoreError extends Error {
  constructor(message) {
    super(message);
    this.name = 'StoreError';
  }
}

const roundTrip = () => new Promise((resolve) => setImmediate(resolve));

function addDays(isoDate, days) {
  const d = new Date(isoDate.slice(0, 10) + 'T00:00:00Z');
  d.setUTCDate(d.getUTCDate() + days);
  return d.toISOString().slice(0, 10);
}

class Store {
  constructor() {
    this.tables = { receipts: new Map(), transactions: new Map(), receipt_matches: [] };
    this.matchSeq = 0;
  }

  async insertReceipt(r) {
    await roundTrip();
    this.tables.receipts.set(r.id, {
      id: r.id, corporate_id: r.corporate_id, card_id: r.card_id, merchant: r.merchant || null,
      amount: r.amount, currency: r.currency || 'AED', receipt_date: r.receipt_date,
      status: r.status || 'PENDING', uploaded_at: r.uploaded_at || null,
      status_reason: null, suggested_transaction_id: null,
    });
  }

  async getReceipt(receiptId) {
    await roundTrip();
    const r = this.tables.receipts.get(receiptId);
    return r ? { ...r } : null;
  }

  /**
   * Sets a receipt's status. Optional: `reason` (shown to support, cleared when omitted),
   * `suggestedTransactionId` (for NEEDS_REVIEW), and `unless` (statuses that must not be overwritten,
   * so a late or failed run can never undo a saved MATCHED). Returns whether the status was written.
   */
  async setReceiptStatus(receiptId, status, { reason = null, suggestedTransactionId = null, unless = null } = {}) {
    await roundTrip();
    const r = this.tables.receipts.get(receiptId);
    if (!r) return false;
    if (unless && unless.includes(r.status)) return false;
    r.status = status;
    r.status_reason = reason;
    r.suggested_transaction_id = suggestedTransactionId;
    return true;
  }

  async insertTransaction(t) {
    await roundTrip();
    this.tables.transactions.set(t.id, {
      id: t.id, corporate_id: t.corporate_id, card_id: t.card_id, merchant: t.merchant || null,
      amount: t.amount, currency: t.currency || 'AED', txn_date: t.txn_date,
    });
  }

  async findCandidateTransactions(cardId, receiptDate, windowDays = 3) {
    await roundTrip();
    const lo = addDays(receiptDate, -windowDays);
    const hi = addDays(receiptDate, windowDays);
    return [...this.tables.transactions.values()]
      .filter((t) => t.card_id === cardId && t.txn_date.slice(0, 10) >= lo && t.txn_date.slice(0, 10) <= hi)
      .sort((a, b) => (a.txn_date + a.id).localeCompare(b.txn_date + b.id))
      .map((t) => ({ ...t }));
  }

  /**
   * Transactions already claimed by a MATCHED row. Pass `excludeReceiptId` so that a re-run of a receipt
   * does not treat its own earlier match as taken by someone else (which made it pick the runner-up).
   */
  async matchedTransactionIds(transactionIds, { excludeReceiptId = null } = {}) {
    await roundTrip();
    const ids = new Set(transactionIds);
    const out = new Set();
    for (const m of this.tables.receipt_matches) {
      if (m.status === 'MATCHED' && ids.has(m.transaction_id) && m.receipt_id !== excludeReceiptId) out.add(m.transaction_id);
    }
    return out;
  }

  /** The receipt's MATCHED row, if it has one. */
  async findMatch(receiptId) {
    await roundTrip();
    const m = this.tables.receipt_matches.find((x) => x.receipt_id === receiptId && x.status === 'MATCHED');
    return m ? { ...m } : null;
  }

  /**
   * Insert-if-absent: at most one MATCHED row per receipt and per transaction, and one NO_MATCH row per
   * receipt (a redelivered no-match receipt does not add a row each time). The check and the insert
   * run in the same tick after the round trip, so two concurrent deliveries cannot both write.
   * Postgres equivalent: unique partial indexes on receipt_matches(receipt_id) and (transaction_id)
   * WHERE status = 'MATCHED', with INSERT ... ON CONFLICT DO NOTHING.
   * Returns { saved: true, id } or { saved: false, reason: 'receipt_matched' | 'transaction_claimed' | 'already_no_match', existing }.
   */
  async saveMatchIfAbsent(receiptId, transactionId, status, { score = null, messageId = null, now = new Date() } = {}) {
    await roundTrip();
    const rows = this.tables.receipt_matches;
    const own = rows.find((m) => m.receipt_id === receiptId && m.status === 'MATCHED');
    if (own) return { saved: false, reason: 'receipt_matched', existing: { ...own } };
    if (status === 'NO_MATCH') {
      const noMatch = rows.find((m) => m.receipt_id === receiptId && m.status === 'NO_MATCH');
      if (noMatch) return { saved: false, reason: 'already_no_match', existing: { ...noMatch } };
    }
    if (status === 'MATCHED') {
      const claimed = rows.find((m) => m.transaction_id === transactionId && m.status === 'MATCHED');
      if (claimed) return { saved: false, reason: 'transaction_claimed', existing: { ...claimed } };
    }
    const row = {
      id: ++this.matchSeq, receipt_id: receiptId, transaction_id: transactionId, status, score,
      message_id: messageId, matched_at: now.toISOString(),
    };
    rows.push(row);
    return { saved: true, id: row.id };
  }

  async saveMatch(receiptId, transactionId, status, { score = null, messageId = null, now = new Date() } = {}) {
    await roundTrip();
    const row = {
      id: ++this.matchSeq, receipt_id: receiptId, transaction_id: transactionId, status, score,
      message_id: messageId, matched_at: now.toISOString(),
    };
    this.tables.receipt_matches.push(row);
    return row.id;
  }

  async getMatches(receiptId) {
    await roundTrip();
    return this.tables.receipt_matches.filter((m) => m.receipt_id === receiptId).map((m) => ({ ...m }));
  }
}

module.exports = { Store, StoreError };
