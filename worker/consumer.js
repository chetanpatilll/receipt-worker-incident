'use strict';

const matcher = require('./matcher');
const { getLogger } = require('./log');

const MATCHED = 'MATCHED';
const NO_MATCH = 'NO_MATCH';
const NEEDS_REVIEW = 'NEEDS_REVIEW';

/**
 * Tunables, with safe defaults. Each can be set by its env var or per instance via `options.config`.
 * AUTO_MATCH_MIN is calibrated for THIS matcher: over the 17,095 prod-saved pairs, correct matches never
 * scored below 0.70 and only 1/465 wrong ones reached 0.70. Prod's scorer differs (correct >= 0.91,
 * wrong <= 0.71), so prod should set AUTO_MATCH_MIN=0.8.
 */
const DEFAULTS = Object.freeze({
  autoMatchMin: 0.7, // AUTO_MATCH_MIN: below this the best match is only suggested (NEEDS_REVIEW)
  maxReceiveCount: 3, // MAX_RECEIVE_COUNT: must equal the queue's redrive maxReceiveCount
  leaseSecondsPerPage: 30, // LEASE_SECONDS_PER_PAGE
  leaseSafetyFactor: 2, // LEASE_SAFETY_FACTOR
  leaseMinSeconds: 120, // LEASE_MIN_SECONDS: a dead worker's message is back within ~2 min
  leaseMaxSeconds: 900, // LEASE_MAX_SECONDS
  leaseHeartbeatSeconds: 60, // LEASE_HEARTBEAT_SECONDS (never more than a third of the lease)
  pageBudget: 12, // POD_PAGE_BUDGET: pages in flight per pod (kills happened at a median of 21)
  admissionAgingSeconds: 60, // ADMISSION_AGING_SECONDS: after this wait a large job reserves the budget
});

const ENV_NAMES = {
  autoMatchMin: 'AUTO_MATCH_MIN',
  maxReceiveCount: 'MAX_RECEIVE_COUNT',
  leaseSecondsPerPage: 'LEASE_SECONDS_PER_PAGE',
  leaseSafetyFactor: 'LEASE_SAFETY_FACTOR',
  leaseMinSeconds: 'LEASE_MIN_SECONDS',
  leaseMaxSeconds: 'LEASE_MAX_SECONDS',
  leaseHeartbeatSeconds: 'LEASE_HEARTBEAT_SECONDS',
  pageBudget: 'POD_PAGE_BUDGET',
  admissionAgingSeconds: 'ADMISSION_AGING_SECONDS',
};

function loadConfig(overrides = {}, env = process.env) {
  const cfg = { ...DEFAULTS };
  for (const [key, name] of Object.entries(ENV_NAMES)) {
    const raw = env[name];
    if (raw !== undefined && String(raw).trim() !== '' && Number.isFinite(Number(raw))) cfg[key] = Number(raw);
  }
  for (const [key, value] of Object.entries(overrides || {})) if (value !== undefined) cfg[key] = value;
  return cfg;
}

const toResult = (row) => (row ? { transactionId: row.transaction_id, score: row.score == null ? null : Number(row.score) } : null);

/**
 * Admission by pages in flight, not by process count: pods were OOMKilled with a median of 21 pages in
 * flight (4 normally), and a kill takes every receipt on the pod with it. FIFO, but a smaller job may
 * overtake a waiting larger one only until that one has waited `agingSeconds`; then it reserves the
 * budget so small jobs cannot starve it. A job of `capacity` pages or more, or an `exclusive` one, runs alone.
 */
class PageBudget {
  constructor({ capacity = DEFAULTS.pageBudget, agingSeconds = DEFAULTS.admissionAgingSeconds, clock = { now: () => Date.now() / 1000 } } = {}) {
    this.capacity = Math.max(1, Number(capacity) || 1);
    this.agingSeconds = agingSeconds;
    this.clock = clock;
    this.inFlight = 0;
    this.waiting = [];
  }

  acquire(pages = 1, { exclusive = false } = {}) {
    return new Promise((resolve) => {
      this.waiting.push({ pages: Math.max(1, Number(pages) || 1), exclusive: Boolean(exclusive), since: this.clock.now(), resolve });
      this.admit();
    });
  }

  runsAlone(w) {
    return w.exclusive || w.pages >= this.capacity;
  }

  fits(w) {
    return this.runsAlone(w) ? this.inFlight === 0 : this.inFlight + w.pages <= this.capacity;
  }

  admit() {
    let i = 0;
    while (i < this.waiting.length) {
      const w = this.waiting[i];
      if (this.fits(w)) {
        this.waiting.splice(i, 1);
        const cost = this.runsAlone(w) ? this.capacity : w.pages;
        this.inFlight += cost;
        let released = false;
        w.resolve({
          pages: cost,
          release: () => {
            if (released) return;
            released = true;
            this.inFlight -= cost;
            this.admit();
          },
        });
        i = 0;
      } else if (this.clock.now() - w.since >= this.agingSeconds) {
        break; // aged: it reserves the budget, nobody behind it may overtake
      } else {
        i += 1;
      }
    }
  }
}

const realTimers = {
  setInterval: (fn, ms) => setInterval(fn, ms),
  clearInterval: (handle) => clearInterval(handle),
};

/** Visibility lease for a job of `pages` pages: pages x seconds-per-page x safety factor, within [min, max]. */
function leaseSeconds(pages, cfg = DEFAULTS) {
  const c = { ...DEFAULTS, ...cfg };
  const raw = Math.max(1, Number(pages) || 1) * c.leaseSecondsPerPage * c.leaseSafetyFactor;
  return Math.round(Math.min(c.leaseMaxSeconds, Math.max(c.leaseMinSeconds, raw)));
}

/**
 * Keeps a message invisible to other workers while this worker is alive and working on it.
 * The fixed 300 s queue timeout let SQS hand a still-running job to a second worker (217 saves took
 * longer than that). A heartbeat re-extends the lease; if the worker dies, the message is back within
 * one lease instead of being processed twice.
 */
class VisibilityLease {
  constructor(queue, receiptHandle, seconds, { heartbeatSeconds = DEFAULTS.leaseHeartbeatSeconds, timers = realTimers, log, fields = {} } = {}) {
    this.queue = queue;
    this.receiptHandle = receiptHandle;
    this.seconds = seconds;
    this.heartbeatSeconds = heartbeatSeconds;
    this.timers = timers;
    this.log = log;
    this.fields = fields;
    this.interval = null;
    this.stopped = false;
    this.extensions = 0;
  }

  get supported() {
    return Boolean(this.queue) && typeof this.queue.changeVisibility === 'function';
  }

  async start() {
    if (!this.supported) return this;
    await this.extend();
    if (!this.stopped) {
      const everyMs = Math.max(1, Math.min(this.heartbeatSeconds, this.seconds / 3)) * 1000;
      this.interval = this.timers.setInterval(() => { this.extend(); }, everyMs);
      if (this.interval && typeof this.interval.unref === 'function') this.interval.unref();
    }
    return this;
  }

  async extend() {
    if (this.stopped || !this.supported) return;
    try {
      await this.queue.changeVisibility(this.receiptHandle, this.seconds);
      this.extensions += 1;
    } catch (err) {
      if (this.log) this.log.warn('lease extend failed', { ...this.fields, error: err && err.message });
    }
  }

  stop() {
    this.stopped = true;
    if (this.interval) {
      this.timers.clearInterval(this.interval);
      this.interval = null;
    }
  }

  /** On shutdown: stop, and make the message visible again at once so another worker takes it. */
  async release() {
    this.stop();
    if (!this.supported) return;
    try {
      await this.queue.changeVisibility(this.receiptHandle, 0);
    } catch (err) {
      if (this.log) this.log.warn('lease release failed', { ...this.fields, error: err && err.message });
    }
  }
}

class Consumer {
  /**
   * @param options optional: { config, timers, pageBudget }. Omitting it keeps the old call signature.
   */
  constructor(store, queue, log, options = {}) {
    this.store = store;
    this.queue = queue;
    this.log = log || getLogger('receipt-worker');
    this.config = loadConfig(options.config);
    this.timers = options.timers || realTimers;
    this.pageBudget = options.pageBudget || null; // { acquire(pages, { exclusive }) -> Promise<{ release() }> }
    this.leases = new Set();
  }

  async handle(message) {
    const started = Date.now();
    const body = JSON.parse(message.body);
    const receiptId = body.receipt_id;
    const pages = Math.max(1, Number(body.pages) || 1);
    const fields = { receipt_id: receiptId, message_id: message.messageId, attempt: message.receiveCount };
    this.log.info('message received', { ...fields, corporate_id: body.corporate_id });
    this.log.info('processing started', { ...fields, pages: body.pages || 1 });

    const lease = new VisibilityLease(this.queue, message.receiptHandle, leaseSeconds(pages, this.config), {
      heartbeatSeconds: this.config.leaseHeartbeatSeconds, timers: this.timers, log: this.log, fields,
    });
    this.leases.add(lease);
    const attempt = Number(message.receiveCount) || 1;
    const max = this.config.maxReceiveCount;
    const finalAttempt = max > 1 && attempt >= max; // after this one, SQS dead-letters the message
    const degraded = max > 1 && attempt >= max - 1; // previous attempts died: run alone on the pod
    let permit = null;
    try {
      await lease.start();

      const receipt = await this.store.getReceipt(receiptId);
      if (!receipt) {
        this.log.warn('receipt not found', fields);
        await this.queue.delete(message.receiptHandle);
        return null;
      }

      // Idempotency: SQS delivers at least once (redeliveries, one message per attachment), so a receipt
      // that already has a match is done. Ack the message and keep the existing match.
      const existing = await this.existingMatch(receiptId);
      if (existing) {
        this.log.info('already matched', { ...fields, txn_id: existing.transaction_id });
        await this.ack(message, fields);
        return toResult(existing);
      }

      // An OOM kill runs no code, so "mark it failed if the last attempt fails" can only work if the status
      // is written BEFORE the last attempt starts. Success overwrites it; a kill leaves an honest status.
      if (finalAttempt) {
        await this.markNeedsReview(receiptId, `final attempt ${attempt} of ${max} in progress`, fields);
      }
      if (degraded) this.log.warn('degraded mode', { ...fields, pages });
      if (this.pageBudget) permit = await this.pageBudget.acquire(pages, { exclusive: degraded });

      const result = await this.match(receipt, message, fields, started);
      await this.ack(message, fields); // delete only after the outcome is saved
      return result;
    } catch (err) {
      if (finalAttempt) {
        await this.markNeedsReview(receiptId, `final attempt ${attempt} of ${max} failed: ${err && err.message}`, fields)
          .catch(() => {}); // best effort: the original error matters more
      }
      throw err; // not deleted: SQS retries, then dead-letters after the final attempt
    } finally {
      lease.stop();
      this.leases.delete(lease);
      if (permit) permit.release();
    }
  }

  /** Graceful shutdown: stop every heartbeat and hand in-flight messages straight back to the queue. */
  async close() {
    const leases = [...this.leases];
    this.leases.clear();
    await Promise.all(leases.map((l) => l.release()));
  }

  async match(receipt, message, fields, started) {
    const receiptId = receipt.id;
    const candidates = await this.loadCandidates(receipt);
    // Only transactions claimed by OTHER receipts are taken; this receipt's own match is not.
    const taken = await this.store.matchedTransactionIds(candidates.map((t) => t.id), { excludeReceiptId: receiptId });
    const best = matcher.bestMatch(receipt, candidates, taken);

    if (!best) {
      const res = await this.saveIfAbsent(receiptId, null, NO_MATCH, { messageId: message.messageId });
      if (!res.saved && res.reason !== 'already_no_match') return this.refused(res, fields);
      // Already recorded as no-match: keep the one row, but still set the status (a final attempt may
      // have marked the receipt NEEDS_REVIEW before it started).
      await this.store.setReceiptStatus(receiptId, NO_MATCH, { unless: [MATCHED] });
      this.log.info('no match found', {
        receipt_id: receiptId, candidates: candidates.length, attempt: message.receiveCount, duration_ms: Date.now() - started,
      });
      return null;
    }

    // Confidence gate: only a clear winner is matched automatically. A close call is suggested to a
    // person and does not claim the transaction, so it cannot push another receipt onto a wrong one.
    if (best.score < this.config.autoMatchMin) {
      await this.markNeedsReview(receiptId, `low confidence: best ${best.transactionId} scored ${best.score.toFixed(2)} < ${this.config.autoMatchMin}`,
        fields, { suggestedTransactionId: best.transactionId, unless: [MATCHED] });
      return null;
    }

    const res = await this.saveIfAbsent(receiptId, best.transactionId, MATCHED, { score: best.score, messageId: message.messageId });
    if (!res.saved && res.reason === 'transaction_claimed') {
      // Another receipt won this transaction a moment ago. Taking the runner-up is how wrong matches
      // spread in the incident, so hand it to a person instead.
      this.log.warn('transaction already claimed', { ...fields, txn_id: best.transactionId, claimed_by: res.existing.receipt_id });
      await this.markNeedsReview(receiptId, `transaction ${best.transactionId} already claimed by ${res.existing.receipt_id}`, fields,
        { suggestedTransactionId: best.transactionId, unless: [MATCHED] });
      return null;
    }
    if (!res.saved) return this.refused(res, fields);

    await this.store.setReceiptStatus(receiptId, MATCHED);
    this.log.info('match saved', {
      receipt_id: receiptId, txn_id: best.transactionId, score: best.score.toFixed(2),
      attempt: message.receiveCount, duration_ms: Date.now() - started,
    });
    return best;
  }

  /** A concurrent delivery saved this receipt first: keep its match, save nothing. */
  refused(res, fields) {
    this.log.info('duplicate save refused', { ...fields, txn_id: res.existing.transaction_id });
    return toResult(res.existing);
  }

  async markNeedsReview(receiptId, reason, fields, { suggestedTransactionId = null, unless = [MATCHED, NO_MATCH] } = {}) {
    await this.store.setReceiptStatus(receiptId, NEEDS_REVIEW, { reason, suggestedTransactionId, unless });
    this.log.warn('needs review', { ...fields, reason });
  }

  async ack(message, fields) {
    await this.queue.delete(message.receiptHandle);
    this.log.info('message acked', fields);
  }

  /** The receipt's saved match, using the store's lookup if it has one (older stores: scan its rows). */
  async existingMatch(receiptId) {
    if (typeof this.store.findMatch === 'function') return this.store.findMatch(receiptId);
    if (typeof this.store.getMatches === 'function') {
      return (await this.store.getMatches(receiptId)).find((m) => m.status === MATCHED) || null;
    }
    return null;
  }

  /** Insert-if-absent; falls back to check-then-save for stores without saveMatchIfAbsent. */
  async saveIfAbsent(receiptId, transactionId, status, opts) {
    if (typeof this.store.saveMatchIfAbsent === 'function') {
      return this.store.saveMatchIfAbsent(receiptId, transactionId, status, opts);
    }
    const existing = await this.existingMatch(receiptId);
    if (existing) return { saved: false, reason: 'receipt_matched', existing };
    if (status === NO_MATCH && typeof this.store.getMatches === 'function') {
      const noMatch = (await this.store.getMatches(receiptId)).find((m) => m.status === NO_MATCH);
      if (noMatch) return { saved: false, reason: 'already_no_match', existing: noMatch };
    }
    return { saved: true, id: await this.store.saveMatch(receiptId, transactionId, status, opts) };
  }

  /**
   * A failed lookup is NOT "no candidates". Swallowing it here saved 27 false NO_MATCH results in the
   * incident. Rethrow, so nothing is saved, the message is not deleted, and SQS retries it.
   */
  async loadCandidates(receipt) {
    try {
      return await this.store.findCandidateTransactions(receipt.card_id, receipt.receipt_date);
    } catch (err) {
      this.log.error('candidate lookup failed', { receipt_id: receipt.id, error: err && err.message });
      throw err;
    }
  }
}

module.exports = { Consumer, MATCHED, NO_MATCH, NEEDS_REVIEW, DEFAULTS, loadConfig, leaseSeconds, VisibilityLease, PageBudget };
