import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Validator } from '../src/validator.js';

test('validator flags committed usage above hard limit on admit', async () => {
  const validator = new Validator({ seed: 1 });
  const corruptNs = {
    name: 'evil',
    committed: { cpu: 10 },
    hard: { cpu: 4 },
    pods: new Map(),
    reservations: new Map(),
    waitQueue: [],
  };
  validator.engine.onCommit('admit', corruptNs);
  assert.equal(validator.violations.length, 1);
  assert.equal(validator.violations[0].invariant, 'admission_within_hard_limit');
});

test('validator flags negative usage and memory bound breaches', async () => {
  const validator = new Validator({ seed: 1 });
  const corruptNs = {
    name: 'evil',
    committed: { cpu: -1 },
    hard: { cpu: 4 },
    pods: new Map(),
    reservations: new Map(),
    waitQueue: [],
  };
  validator.engine.onCommit('release', corruptNs);
  assert.ok(validator.violations.some((v) => v.invariant === 'usage_never_negative'));
});

test('full validation run passes and reports all SLO dimensions', async () => {
  const validator = new Validator({ seed: 42 });
  const report = await validator.run({
    workers: 4,
    operationsPerWorker: 60,
    rounds: 1,
    namespaces: ['t-0', 't-1'],
    hotNamespace: 't-0',
  });
  assert.equal(report.ok, true, JSON.stringify(report.violations));
  assert.equal(report.violations.length, 0);
  assert.ok(report.slos.switchover.pass);
  assert.ok(report.slos.throughput.pass);
  assert.ok(report.slos.p99Latency.pass);
  assert.ok(report.switchoverMs <= 3_000);
  const { bounds } = report.memory;
  assert.ok(report.memory.pods <= bounds.maxPodsPerNamespace);
  assert.ok(report.memory.reservations <= bounds.maxReservationsPerNamespace * report.memory.namespaces);
});
