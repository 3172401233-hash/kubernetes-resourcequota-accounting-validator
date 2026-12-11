import { test } from 'node:test';
import assert from 'node:assert/strict';
import { QuotaEngine, QuotaError } from '../src/engine.js';

const HARD = { cpu: 4, memory: 4, pods: 10 };

async function makeEngine(options = {}) {
  const engine = new QuotaEngine(options);
  await engine.updatePolicy('ns', { hard: HARD });
  return engine;
}

test('admits pods within hard limit and rejects beyond it', async () => {
  const engine = await makeEngine();
  for (let i = 0; i < 4; i += 1) {
    const r = await engine.createPod({ namespace: 'ns', uid: `p${i}`, request: { cpu: 1, memory: 1 } });
    assert.equal(r.status, 'admitted');
  }
  const rejected = await engine.createPod({ namespace: 'ns', uid: 'p4', request: { cpu: 1, memory: 1 } });
  assert.equal(rejected.status, 'rejected');
  assert.equal(rejected.reason, 'exceeded');
  const snap = await engine.snapshot('ns');
  assert.equal(snap.committed.cpu, 4);
  assert.equal(engine.podRecord('ns', 'p4'), null);
});

test('exactly-once: replayed idempotency key never double-counts', async () => {
  const engine = await makeEngine();
  const first = await engine.createPod({ namespace: 'ns', uid: 'p0', request: { cpu: 2, memory: 1 }, idempotencyKey: 'k0' });
  assert.equal(first.status, 'admitted');
  const replay = await engine.createPod({ namespace: 'ns', uid: 'p0', request: { cpu: 2, memory: 1 }, idempotencyKey: 'k0' });
  assert.equal(replay.status, 'admitted');
  assert.equal(replay.idempotentReplay, true);
  const snap = await engine.snapshot('ns');
  assert.equal(snap.committed.cpu, 2);
  assert.equal(snap.pods, 1);
});

test('persist failure rolls back cleanly and leaves no ghost usage', async () => {
  let failNext = true;
  const engine = await makeEngine({
    persistHook: () => {
      if (failNext) {
        failNext = false;
        throw new Error('boom');
      }
    },
  });
  const failed = await engine.createPod({ namespace: 'ns', uid: 'p0', request: { cpu: 1, memory: 1 }, idempotencyKey: 'k0' });
  assert.equal(failed.status, 'failed');
  const snap = await engine.snapshot('ns');
  assert.equal(snap.committed.cpu ?? 0, 0);
  assert.equal(engine.podRecord('ns', 'p0'), null);
  const replay = await engine.createPod({ namespace: 'ns', uid: 'p0', request: { cpu: 1, memory: 1 }, idempotencyKey: 'k0' });
  assert.equal(replay.status, 'failed');
  const retry = await engine.createPod({ namespace: 'ns', uid: 'p0', request: { cpu: 1, memory: 1 }, idempotencyKey: 'k1' });
  assert.equal(retry.status, 'admitted');
  const after = await engine.snapshot('ns');
  assert.equal(after.committed.cpu, 1);
});

test('terminating pods retain usage until deletion; sweeper bounds occupation', async () => {
  let now = 1_000;
  const engine = await makeEngine({ now: () => now, limits: { terminatingTtlMs: 100 } });
  await engine.createPod({ namespace: 'ns', uid: 'p0', request: { cpu: 4, memory: 1 } });
  await engine.terminatePod('ns', 'p0', { gracePeriodMs: 50 });
  let snap = await engine.snapshot('ns');
  assert.equal(snap.committed.cpu, 4, 'usage retained while terminating');
  const blocked = await engine.createPod({ namespace: 'ns', uid: 'p1', request: { cpu: 1, memory: 1 } });
  assert.equal(blocked.status, 'rejected', 'no early release while terminating');
  now += 50 + 100 + 1;
  await engine.sweep('ns');
  snap = await engine.snapshot('ns');
  assert.equal(snap.committed.cpu, 0, 'sweeper force-releases stuck terminating pods');
  const admitted = await engine.createPod({ namespace: 'ns', uid: 'p1', request: { cpu: 1, memory: 1 } });
  assert.equal(admitted.status, 'admitted');
});

test('delete releases usage exactly once', async () => {
  const engine = await makeEngine();
  await engine.createPod({ namespace: 'ns', uid: 'p0', request: { cpu: 2, memory: 1 } });
  await engine.deletePod('ns', 'p0');
  const again = await engine.deletePod('ns', 'p0');
  assert.equal(again.status, 'not_found');
  const snap = await engine.snapshot('ns');
  assert.equal(snap.committed.cpu, 0);
});

test('policy updates are compare-and-swap with a single explainable result', async () => {
  const engine = await makeEngine();
  const conflict = await engine.updatePolicy('ns', { hard: { cpu: 8 }, expectedVersion: 99 });
  assert.equal(conflict.applied, false);
  assert.equal(conflict.conflict, true);
  assert.equal(conflict.currentVersion, 1);
  const [a, b] = await Promise.all([
    engine.updatePolicy('ns', { hard: { cpu: 8 }, expectedVersion: 1 }),
    engine.updatePolicy('ns', { hard: { cpu: 16 }, expectedVersion: 1 }),
  ]);
  const applied = [a, b].filter((r) => r.applied);
  const conflicts = [a, b].filter((r) => !r.applied && r.conflict);
  assert.equal(applied.length, 1, 'exactly one racing update applies');
  assert.equal(conflicts.length, 1);
  assert.equal(applied[0].version, 2);
  const snap = await engine.snapshot('ns');
  assert.equal(snap.version, 2);
});

test('limit range defaults apply once and max is enforced', async () => {
  const engine = new QuotaEngine();
  await engine.updatePolicy('ns', {
    hard: HARD,
    limitRange: { defaultRequest: { cpu: 1, memory: 2 }, max: { cpu: 3, memory: 3 } },
  });
  const ok = await engine.createPod({ namespace: 'ns', uid: 'p0', request: {} });
  assert.equal(ok.status, 'admitted');
  assert.deepEqual({ ...ok.request }, { cpu: 1, memory: 2, pods: 1 });
  await assert.rejects(
    engine.createPod({ namespace: 'ns', uid: 'p1', request: { cpu: 4 } }),
    (err) => err instanceof QuotaError && err.code === 'limit_range',
  );
});

test('wait queue admits after release and enforces its bound', async () => {
  const engine = await makeEngine({ limits: { maxWaitQueuePerNamespace: 1 } });
  await engine.createPod({ namespace: 'ns', uid: 'full', request: { cpu: 4, memory: 4 } });
  const queued = engine.createPod({ namespace: 'ns', uid: 'q0', request: { cpu: 1, memory: 1 }, wait: true });
  const overflow = await engine.createPod({ namespace: 'ns', uid: 'q1', request: { cpu: 1, memory: 1 }, wait: true });
  assert.equal(overflow.status, 'rejected');
  assert.equal(overflow.reason, 'wait_queue_full');
  await engine.deletePod('ns', 'full');
  const admitted = await queued;
  assert.equal(admitted.status, 'admitted');
  const snap = await engine.snapshot('ns');
  assert.equal(snap.queued, 0);
});

test('memory bounds are enforced for pods, namespaces and reservations', async () => {
  const engine = new QuotaEngine({
    limits: { maxNamespaces: 1, maxPodsPerNamespace: 2, maxReservationsPerNamespace: 3 },
  });
  await engine.updatePolicy('ns', { hard: { cpu: 100, pods: 100 } });
  await engine.createPod({ namespace: 'ns', uid: 'a', request: { cpu: 1 } });
  await engine.createPod({ namespace: 'ns', uid: 'b', request: { cpu: 1 } });
  await assert.rejects(
    engine.createPod({ namespace: 'ns', uid: 'c', request: { cpu: 1 } }),
    (err) => err instanceof QuotaError && err.code === 'capacity',
  );
  await assert.rejects(
    engine.createPod({ namespace: 'other', uid: 'x', request: { cpu: 1 } }),
    (err) => err instanceof QuotaError && err.code === 'capacity',
  );
});

test('reservation records expire via sweeper', async () => {
  let now = 0;
  const engine = await makeEngine({ now: () => now, limits: { reservationTtlMs: 10 } });
  await engine.createPod({ namespace: 'ns', uid: 'p0', request: { cpu: 1 }, idempotencyKey: 'k0' });
  now += 11;
  const { expiredReservations } = await engine.sweep('ns');
  assert.equal(expiredReservations, 1);
});

test('committed usage always equals the sum of live pods under concurrency', async () => {
  const engine = await makeEngine();
  const ops = [];
  for (let i = 0; i < 200; i += 1) {
    const uid = `p${i}`;
    ops.push((async () => {
      const r = await engine.createPod({ namespace: 'ns', uid, request: { cpu: 1, memory: 1 } });
      if (r.status === 'admitted' && i % 2 === 0) await engine.deletePod('ns', uid);
    })());
  }
  await Promise.all(ops);
  const ns = engine.namespaces.get('ns');
  let expected = 0;
  for (const pod of ns.pods.values()) expected += pod.request.cpu;
  const snap = await engine.snapshot('ns');
  assert.equal(snap.committed.cpu, expected);
  assert.ok(expected <= HARD.cpu);
});
