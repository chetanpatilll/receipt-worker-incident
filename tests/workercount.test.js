'use strict';

// Size the worker pool from the pod, not the node.
// Incident evidence: every prod start logged processes=8 cpus=8 in a pod limited to 2 CPU / 2Gi.

const test = require('node:test');
const assert = require('node:assert');
const os = require('node:os');

const { workerCount } = require('../worker/main');

const GiB = 1024 ** 3;

function onHostWith(cpus, fn) {
  const original = os.availableParallelism;
  os.availableParallelism = () => cpus;
  try {
    return fn();
  } finally {
    os.availableParallelism = original;
  }
}

function fakeFiles(files) {
  return (path) => {
    if (Object.prototype.hasOwnProperty.call(files, path)) return files[path];
    const err = new Error(`ENOENT: no such file or directory, open '${path}'`);
    err.code = 'ENOENT';
    throw err;
  };
}

test('cgroup v2 cpu.max "200000 100000" on an 8-CPU host gives 2 processes', () => {
  const n = onHostWith(8, () => workerCount({
    env: {},
    readFile: fakeFiles({ '/sys/fs/cgroup/cpu.max': '200000 100000\n', '/sys/fs/cgroup/memory.max': 'max\n' }),
  }));
  assert.strictEqual(n, 2);
});

test('cgroup v1 cfs quota/period also gives 2 processes', () => {
  const n = onHostWith(8, () => workerCount({
    env: {},
    readFile: fakeFiles({ '/sys/fs/cgroup/cpu/cpu.cfs_quota_us': '200000\n', '/sys/fs/cgroup/cpu/cpu.cfs_period_us': '100000\n' }),
  }));
  assert.strictEqual(n, 2);
});

test('the memory limit caps the pool: 1 GiB / 512 MB per process gives 2, even with no CPU limit', () => {
  const n = onHostWith(8, () => workerCount({
    env: { WORKER_MEMORY_BUDGET_MB: '512' },
    readFile: fakeFiles({ '/sys/fs/cgroup/cpu.max': 'max 100000\n', '/sys/fs/cgroup/memory.max': `${GiB}\n` }),
  }));
  assert.strictEqual(n, 2);
});

test('the incident pod (2 CPU, 2Gi) gets 2 processes, not 8', () => {
  const n = onHostWith(8, () => workerCount({
    env: {},
    readFile: fakeFiles({ '/sys/fs/cgroup/cpu.max': '200000 100000\n', '/sys/fs/cgroup/memory.max': `${2 * GiB}\n` }),
  }));
  assert.strictEqual(n, 2);
});

test('WORKER_PROCESSES overrides the detection; an invalid value is ignored', () => {
  const files = fakeFiles({ '/sys/fs/cgroup/cpu.max': '200000 100000\n' });
  assert.strictEqual(onHostWith(8, () => workerCount({ env: { WORKER_PROCESSES: '3' }, readFile: files })), 3);
  assert.strictEqual(onHostWith(8, () => workerCount({ env: { WORKER_PROCESSES: 'abc' }, readFile: files })), 2);
});

test('missing cgroup files fall back to the host CPU count', () => {
  const n = onHostWith(8, () => workerCount({ env: {}, readFile: fakeFiles({}), hostCpus: 6 }));
  assert.strictEqual(n, 6);
});
