'use strict';

/**
 * receipt-worker entry point.
 *
 *   node worker/main.js            consume the SQS queue named by QUEUE_URL
 *   node worker/main.js --demo     short local run on an in-memory queue
 */

const cluster = require('node:cluster');
const fs = require('node:fs');
const os = require('node:os');

const { getLogger } = require('./log');
const { Consumer, PageBudget, loadConfig } = require('./consumer');
const { InMemoryQueue, SqsQueue } = require('./queue');
const { Store } = require('./store');

const log = getLogger('receipt-worker', { pod: process.env.HOSTNAME || os.hostname() });

function version() {
  try {
    return process.env.APP_VERSION || require('../package.json').version;
  } catch {
    return 'dev';
  }
}

function cpuCount() {
  return os.availableParallelism?.() ?? os.cpus().length;
}

const DEFAULT_MEMORY_BUDGET_MB = 512; // per worker process; 2 GiB pod -> at most 4

function readFirst(readFile, paths) {
  for (const p of paths) {
    try {
      return String(readFile(p, 'utf8')).trim();
    } catch {
      // not this cgroup version, or not in a container
    }
  }
  return null;
}

/** CPUs the container may use (cgroup v2 cpu.max, else v1 cfs quota/period), or null if unlimited/unknown. */
function cgroupCpuLimit(readFile) {
  const v2 = readFirst(readFile, ['/sys/fs/cgroup/cpu.max']);
  if (v2) {
    const [quota, period] = v2.split(/\s+/);
    if (quota === 'max') return null;
    const cpus = Number(quota) / Number(period);
    return Number.isFinite(cpus) && cpus > 0 ? cpus : null;
  }
  const quota = Number(readFirst(readFile, ['/sys/fs/cgroup/cpu/cpu.cfs_quota_us', '/sys/fs/cgroup/cpu,cpuacct/cpu.cfs_quota_us']));
  const period = Number(readFirst(readFile, ['/sys/fs/cgroup/cpu/cpu.cfs_period_us', '/sys/fs/cgroup/cpu,cpuacct/cpu.cfs_period_us']));
  return quota > 0 && period > 0 ? quota / period : null;
}

/** Container memory limit in bytes (cgroup v2 memory.max, else v1), or null if unlimited/unknown. */
function cgroupMemoryLimit(readFile) {
  const raw = readFirst(readFile, ['/sys/fs/cgroup/memory.max', '/sys/fs/cgroup/memory/memory.limit_in_bytes']);
  if (!raw || raw === 'max') return null;
  const bytes = Number(raw);
  return Number.isFinite(bytes) && bytes > 0 && bytes < 2 ** 60 ? bytes : null; // v1 reports ~2^63 for "no limit"
}

/**
 * Worker processes for this pod. The incident ran one process per NODE CPU (8) inside a 2-CPU / 2 GiB pod.
 * Order: WORKER_PROCESSES override; else min(host CPUs, cgroup CPU limit, memory limit / per-process budget);
 * missing cgroup files fall back to the host CPU count. Never below 1. All inputs are injectable for tests.
 */
function workerCount({ env = process.env, readFile = fs.readFileSync, hostCpus, memoryBudgetMb } = {}) {
  const override = Number.parseInt(env.WORKER_PROCESSES, 10);
  if (Number.isInteger(override) && override > 0 && String(override) === String(env.WORKER_PROCESSES).trim()) return override;
  let n = hostCpus ?? (os.availableParallelism?.() ?? os.cpus().length);
  const cpus = cgroupCpuLimit(readFile);
  if (cpus) n = Math.min(n, Math.max(1, Math.floor(cpus)));
  const memory = cgroupMemoryLimit(readFile);
  const budgetMb = memoryBudgetMb ?? (Number(env.WORKER_MEMORY_BUDGET_MB) || DEFAULT_MEMORY_BUDGET_MB);
  if (memory && budgetMb > 0) n = Math.min(n, Math.max(1, Math.floor(memory / (budgetMb * 1024 * 1024))));
  return Math.max(1, n);
}

function sqsQueue() {
  // @aws-sdk/client-sqs and ./db are provided by the production image.
  const sqs = require('@aws-sdk/client-sqs');
  const client = new sqs.SQSClient({ region: process.env.AWS_REGION || 'me-central-1' });
  return new SqsQueue(client, sqs, process.env.QUEUE_URL);
}

// --- pod-wide page budget ------------------------------------------------------
// Worker processes are separate, so the budget lives in the cluster primary and workers ask for pages
// over IPC. A worker that dies (or is killed) has its pages returned, so the budget can never leak.

function attachBudgetCoordinator(primary, budget) {
  const held = new Map(); // worker id -> Map(request id -> permit)
  const exited = new Set();
  const permitsOf = (worker) => {
    if (!held.has(worker.id)) held.set(worker.id, new Map());
    return held.get(worker.id);
  };
  primary.on('message', (worker, msg) => {
    if (!msg || typeof msg !== 'object') return;
    if (msg.type === 'budget:acquire') {
      budget.acquire(msg.pages, { exclusive: Boolean(msg.exclusive) }).then((permit) => {
        if (exited.has(worker.id)) return permit.release();
        permitsOf(worker).set(msg.id, permit);
        try {
          worker.send({ type: 'budget:grant', id: msg.id });
        } catch {
          permit.release();
          permitsOf(worker).delete(msg.id);
        }
        return undefined;
      });
    } else if (msg.type === 'budget:release') {
      const permit = permitsOf(worker).get(msg.id);
      if (permit) {
        permit.release();
        permitsOf(worker).delete(msg.id);
      }
    }
  });
  primary.on('exit', (worker) => {
    exited.add(worker.id);
    for (const permit of (held.get(worker.id) || new Map()).values()) permit.release();
    held.delete(worker.id);
  });
  return budget;
}

/** Worker-side view of the primary's budget. Without an IPC channel it admits at once (never deadlocks). */
class IpcPageBudget {
  constructor(proc = process) {
    this.proc = proc;
    this.seq = 0;
    this.pending = new Map();
    if (typeof proc.on === 'function') {
      proc.on('message', (msg) => {
        if (msg && msg.type === 'budget:grant' && this.pending.has(msg.id)) {
          const grant = this.pending.get(msg.id);
          this.pending.delete(msg.id);
          grant();
        }
      });
    }
  }

  acquire(pages = 1, { exclusive = false } = {}) {
    const noop = { release() {} };
    if (typeof this.proc.send !== 'function') return Promise.resolve(noop);
    const id = ++this.seq;
    return new Promise((resolve) => {
      let released = false;
      const permit = {
        release: () => {
          if (released) return;
          released = true;
          try {
            this.proc.send({ type: 'budget:release', id });
          } catch {
            // primary gone: the pod is restarting anyway
          }
        },
      };
      this.pending.set(id, () => resolve(permit));
      try {
        this.proc.send({ type: 'budget:acquire', id, pages, exclusive });
      } catch {
        this.pending.delete(id);
        resolve(noop);
      }
    });
  }
}

async function workerLoop(workerId) {
  const wlog = log.child({ proc: workerId });
  const { PgStore } = require('./db');
  const store = new PgStore(process.env.DATABASE_URL);
  const queue = sqsQueue();
  const consumer = new Consumer(store, queue, wlog, { pageBudget: new IpcPageBudget(process) });
  let stopping = false;
  process.on('SIGTERM', () => {
    stopping = true;
    wlog.info('shutting down', {});
    consumer.close().finally(() => process.exit(0)); // in-flight messages go straight back to the queue
  });
  wlog.info('connected to queue', { queue_url: process.env.QUEUE_URL });
  while (!stopping) {
    for (const message of await queue.receive(1)) {
      try {
        await consumer.handle(message);
      } catch (err) {
        wlog.error('message failed', { message_id: message.messageId, attempt: message.receiveCount }, err);
      }
    }
  }
}

function run() {
  if (cluster.isPrimary) {
    const processes = workerCount();
    const cfg = loadConfig();
    log.info('worker starting', { version: version(), processes, cpus: cpuCount(), page_budget: cfg.pageBudget });
    attachBudgetCoordinator(cluster, new PageBudget({ capacity: cfg.pageBudget, agingSeconds: cfg.admissionAgingSeconds }));
    let shuttingDown = false;
    for (let i = 0; i < processes; i++) cluster.fork({ WORKER_ID: String(i) });
    cluster.on('exit', (worker, code, signal) => {
      log.warn('worker exited', { pid: worker.process.pid, code, signal });
      if (!shuttingDown) cluster.fork({ WORKER_ID: 'respawn' });
    });
    process.on('SIGTERM', () => {
      shuttingDown = true;
      for (const w of Object.values(cluster.workers || {})) if (w) w.process.kill('SIGTERM');
    });
  } else {
    workerLoop(process.env.WORKER_ID).catch((err) => {
      log.error('worker crashed', {}, err);
      process.exit(1);
    });
  }
}

// --- local demo -------------------------------------------------------------

const DEMO_TRANSACTIONS = [
  ['txn_9f21a0', 'card_4417', 'CAREEM FOOD DUBAI', 84.5, '2026-12-02'],
  ['txn_9f21a1', 'card_4417', 'CAREEM RIDE', 84.5, '2026-12-03'],
  ['txn_9f21a2', 'card_4417', 'ENOC 1043 AL QUOZ', 210.0, '2026-12-02'],
  ['txn_9f21a3', 'card_5203', 'AMAZON.AE', 349.0, '2026-12-01'],
  ['txn_9f21a4', 'card_5203', 'NOON.COM', 129.99, '2026-12-02'],
  ['txn_9f21a5', 'card_6610', 'EMIRATES 1762339120', 2875.0, '2026-12-01'],
  ['txn_9f21a6', 'card_6610', 'MARRIOTT DOWNTOWN DUBAI', 1260.0, '2026-12-03'],
];

const DEMO_RECEIPTS = [
  ['rcp_7c1e01', 'card_4417', 'Careem Food', 84.5, '2026-12-02'],
  ['rcp_7c1e02', 'card_4417', 'ENOC Al Quoz', 210.0, '2026-12-02'],
  ['rcp_7c1e03', 'card_5203', 'Amazon.ae', 349.0, '2026-12-01'],
  ['rcp_7c1e04', 'card_5203', 'noon', 129.99, '2026-12-02'],
  ['rcp_7c1e05', 'card_6610', 'Emirates', 2875.0, '2026-12-01'],
  ['rcp_7c1e06', 'card_6610', 'Marriott Downtown', 1260.0, '2026-12-04'],
  ['rcp_7c1e07', 'card_6610', 'Starbucks', 31.0, '2026-12-04'],
];

function seededRandom(seed) {
  let s = seed >>> 0;
  return () => {
    s = (s * 1664525 + 1013904223) >>> 0;
    return s / 4294967296;
  };
}

async function runDemo(seed = 7) {
  const rand = seededRandom(seed);
  const store = new Store();
  for (const [id, card, merchant, amount, day] of DEMO_TRANSACTIONS) {
    await store.insertTransaction({ id, corporate_id: 'corp_falcon', card_id: card, merchant, amount, txn_date: day });
  }
  for (const [id, card, merchant, amount, day] of DEMO_RECEIPTS) {
    await store.insertReceipt({
      id, corporate_id: 'corp_falcon', card_id: card, merchant, amount, receipt_date: day, uploaded_at: day + 'T09:00:00Z',
    });
  }
  const queue = new InMemoryQueue({ visibilityTimeout: 300 });
  for (const [id] of DEMO_RECEIPTS) queue.send(JSON.stringify({ receipt_id: id, corporate_id: 'corp_falcon', attachment_id: 'att_' + id.slice(4), pages: 1 }));

  const processes = workerCount();
  log.info('worker starting', { version: version(), processes, cpus: cpuCount() });

  const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
  const cfg = loadConfig();
  const pageBudget = new PageBudget({ capacity: cfg.pageBudget, agingSeconds: cfg.admissionAgingSeconds });
  const demoWorker = async (workerId) => {
    const consumer = new Consumer(store, queue, log.child({ proc: workerId }), { pageBudget });
    while (queue.pending()) {
      for (const message of await queue.receive(1)) {
        await sleep(50 + rand() * 350);
        try {
          await consumer.handle(message);
        } catch (err) {
          log.error('message failed', { message_id: message.messageId }, err);
        }
      }
      await sleep(10);
    }
  };
  await Promise.all(Array.from({ length: processes }, (_, i) => demoWorker(i)));

  for (const [id] of DEMO_RECEIPTS) {
    for (const m of await store.getMatches(id)) {
      console.log(`${id} -> ${m.transaction_id} (${m.status}, score=${m.score})`);
    }
  }
}

function main(argv = process.argv.slice(2)) {
  if (argv.includes('--demo')) {
    return runDemo().catch((err) => {
      console.error(err);
      process.exitCode = 1;
    });
  }
  return run();
}

if (require.main === module) main();

module.exports = { workerCount, runDemo, main, attachBudgetCoordinator, IpcPageBudget };
