// Invariant + performance validator. Drives a concurrent workload of
// simulated API servers and quota controllers against one QuotaEngine,
// injects stale caches, retried creates, persist failures and racing policy
// updates, then asserts the accounting guarantees and SLOs.

import { QuotaEngine } from './engine.js';
import { Cluster, seededRng } from './cluster.js';
import { cloneVector, addInto, fitsWithin } from './resources.js';

export const SLOS = {
  switchoverMs: 3_000, // policy update visible to all controllers
  throughputFloorRatio: 0.8, // chaos throughput >= 80% of baseline
  p99LatencyHeadroom: 1.15, // chaos P99 <= baseline P99 * 1.15
};

export class InvariantViolation extends Error {
  constructor(invariant, details) {
    super(`invariant violated: ${invariant} (${JSON.stringify(details)})`);
    this.invariant = invariant;
    this.details = details;
  }
}

function percentile(sorted, p) {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return sorted[idx];
}

export class Validator {
  constructor({ seed = 42, engineOptions = {}, slos = SLOS } = {}) {
    this.rng = seededRng(seed);
    this.slos = slos;
    this.violations = [];
    this.commitLog = [];
    this.failPersistFraction = 0;
    this.engine = new QuotaEngine({
      ...engineOptions,
      persistHook: (op) => {
        if (this.rng() < this.failPersistFraction) {
          throw new Error('injected quota persist failure');
        }
      },
      onCommit: (event, ns) => this.#checkCommit(event, ns),
    });
    this.cluster = new Cluster(this.engine, { apiServers: 3, controllers: 2, rng: this.rng });
  }

  // Continuous invariants, evaluated on every committed mutation.
  #checkCommit(event, ns) {
    for (const [resource, value] of Object.entries(ns.committed)) {
      if (value < 0) {
        this.violations.push(new InvariantViolation('usage_never_negative', {
          event, namespace: ns.name, resource, value,
        }));
      }
    }
    if (event === 'admit' && !fitsWithin(ns.committed, ns.hard)) {
      this.violations.push(new InvariantViolation('admission_within_hard_limit', {
        namespace: ns.name, committed: cloneVector(ns.committed), hard: cloneVector(ns.hard),
      }));
    }
    if (ns.pods.size > this.engine.limits.maxPodsPerNamespace
        || ns.reservations.size > this.engine.limits.maxReservationsPerNamespace
        || ns.waitQueue.length > this.engine.limits.maxWaitQueuePerNamespace) {
      this.violations.push(new InvariantViolation('memory_bounds_enforced', {
        namespace: ns.name,
        pods: ns.pods.size,
        reservations: ns.reservations.size,
        queued: ns.waitQueue.length,
      }));
    }
    this.commitLog.push(event);
  }

  // Structural invariant, evaluated on quiesced state: committed usage must
  // equal the exact sum of live pod requests (no ghosts, no leaks), and each
  // pod uid must be counted exactly once.
  async #checkMaterialization(namespace) {
    const ns = this.engine.namespaces.get(namespace);
    const snap = await this.engine.snapshot(namespace);
    const expected = {};
    for (const pod of ns.pods.values()) addInto(expected, pod.request);
    for (const key of new Set([...Object.keys(expected), ...Object.keys(snap.committed)])) {
      if ((expected[key] ?? 0) !== (snap.committed[key] ?? 0)) {
        this.violations.push(new InvariantViolation('committed_equals_live_pod_sum', {
          namespace, resource: key, committed: snap.committed[key], liveSum: expected[key] ?? 0,
        }));
      }
    }
  }

  async #timed(fn, latencies) {
    const start = performance.now();
    const result = await fn();
    latencies.push(performance.now() - start);
    return result;
  }

  // Time one engine operation and count it towards throughput.
  async #op(fn, latencies) {
    this.engineOps += 1;
    return this.#timed(fn, latencies);
  }

  // Mixed create / terminate-delete / rebuild workload. The SAME workload
  // shape is used for the baseline phase (huge quota, no injected failures,
  // no update storm) and the chaos phase (tight quota, 5% persist failures,
  // racing policy updates), so the SLO ratio isolates the cost of the
  // consistency machinery rather than harness differences.
  async #runWorkload({
    namespaces, workers, operationsPerWorker, hotNamespace, round = 0,
    hard = { cpu: 120, memory: 120, pods: 500 },
    failPersistFraction = 0,
    withUpdateStorm = false,
    tag,
  }) {
    const latencies = [];
    const stats = { admitted: 0, rejected: 0, failed: 0, replays: 0, released: 0 };
    // Client-side view of live pods per namespace, with O(1) random pick
    // and removal so harness bookkeeping never distorts engine timing.
    const livePods = new Map();
    for (const ns of namespaces) livePods.set(ns, { uids: [], index: new Map() });
    const trackAdd = (ns, uid) => {
      const view = livePods.get(ns);
      view.index.set(uid, view.uids.length);
      view.uids.push(uid);
    };
    const trackRemove = (ns, uid) => {
      const view = livePods.get(ns);
      const idx = view.index.get(uid);
      if (idx === undefined) return;
      const last = view.uids.pop();
      if (last !== uid) {
        view.uids[idx] = last;
        view.index.set(last, idx);
      }
      view.index.delete(uid);
    };

    for (const ns of namespaces) {
      await this.cluster.randomController().updatePolicy(ns, {
        hard,
        limitRange: { defaultRequest: { cpu: 1, memory: 1 }, max: { cpu: 8, memory: 8 } },
      });
    }

    this.failPersistFraction = failPersistFraction;
    const updateStorm = withUpdateStorm ? this.#policyUpdateStorm(hotNamespace) : Promise.resolve();
    this.engineOps = 0;
    const start = performance.now();

    await Promise.all(Array.from({ length: workers }, async (_, workerId) => {
      for (let op = 0; op < operationsPerWorker; op += 1) {
        const ns = namespaces[Math.floor(this.rng() * namespaces.length)];
        const server = this.cluster.randomApiServer();
        const roll = this.rng();
        const view = livePods.get(ns);

        if (roll < 0.6 || view.uids.length === 0) {
          const uid = `${tag}-r${round}-w${workerId}-op${op}`;
          const key = `key-${uid}`;
          const result = await this.#op(
            () => server.createPod({ namespace: ns, uid, request: { cpu: 1, memory: 1 }, idempotencyKey: key }),
            latencies,
          );
          if (result.status === 'admitted') {
            stats.admitted += 1;
            trackAdd(ns, uid);
            if (this.rng() < 0.2) {
              // Retry with the same idempotency key: must replay, never double-count.
              const replay = await this.#op(
                () => server.createPod({ namespace: ns, uid, request: { cpu: 1, memory: 1 }, idempotencyKey: key }),
                latencies,
              );
              if (replay.status !== 'admitted' || !replay.idempotentReplay) {
                this.violations.push(new InvariantViolation('exactly_once_replay', { namespace: ns, uid, replay }));
              }
              stats.replays += 1;
            }
          } else if (result.status === 'rejected') {
            stats.rejected += 1;
            if (this.engine.podRecord(ns, uid) !== null) {
              this.violations.push(new InvariantViolation('no_ghost_after_rejection', { namespace: ns, uid }));
            }
          } else if (result.status === 'failed') {
            stats.failed += 1;
            if (this.engine.podRecord(ns, uid) !== null) {
              this.violations.push(new InvariantViolation('no_ghost_after_failure', { namespace: ns, uid }));
            }
          }
        } else if (roll < 0.85) {
          const uid = view.uids[Math.floor(this.rng() * view.uids.length)];
          try {
            await this.#op(() => server.terminatePod(ns, uid, { gracePeriodMs: 50 }), latencies);
          } catch (err) {
            if (err.code !== 'not_found') throw err;
          }
          const record = this.engine.podRecord(ns, uid);
          if (record !== null && record.phase !== 'terminating') {
            this.violations.push(new InvariantViolation('terminating_pod_retained', { namespace: ns, uid }));
          }
          await this.#op(() => server.deletePod(ns, uid), latencies);
          trackRemove(ns, uid);
          stats.released += 1;
        } else {
          // Scale-down / rebuild: terminate, then recreate a replacement.
          const uid = view.uids[Math.floor(this.rng() * view.uids.length)];
          try {
            await this.#op(() => server.terminatePod(ns, uid, { gracePeriodMs: 50 }), latencies);
          } catch (err) {
            if (err.code !== 'not_found') throw err;
          }
          await this.#op(() => server.deletePod(ns, uid), latencies);
          trackRemove(ns, uid);
          const replacement = `${tag}-r${round}-w${workerId}-op${op}-r`;
          const result = await this.#op(
            () => server.createPod({ namespace: ns, uid: replacement, request: { cpu: 1, memory: 1 } }),
            latencies,
          );
          if (result.status === 'admitted') trackAdd(ns, replacement);
        }
      }
    }));

    const elapsedMs = performance.now() - start;
    this.failPersistFraction = 0;
    await updateStorm;
    await this.engine.sweep();

    // Quiesce: delete everything still live, then verify materialization.
    for (const [ns, view] of livePods) {
      for (const uid of view.uids) await this.engine.deletePod(ns, uid);
    }
    for (const ns of namespaces) await this.#checkMaterialization(ns);

    latencies.sort((a, b) => a - b);
    return {
      throughputPerSec: (this.engineOps / elapsedMs) * 1000,
      p99Ms: percentile(latencies, 99),
      stats,
    };
  }

  // Race quota + limitrange updates from both controllers against a hot
  // namespace; every applied result must carry a strictly increasing version.
  async #policyUpdateStorm(namespace) {
    const seenVersions = new Set();
    const updates = [];
    for (let i = 0; i < 12; i += 1) {
      const controller = this.cluster.controllers[i % this.cluster.controllers.length];
      updates.push((async () => {
        const result = await controller.updatePolicy(namespace, {
          hard: { cpu: 300 + i * 10, memory: 300 + i * 10, pods: 500 },
          limitRange: { defaultRequest: { cpu: 1, memory: 1 }, max: { cpu: 8, memory: 8 } },
        });
        if (result.applied) {
          if (seenVersions.has(result.version)) {
            this.violations.push(new InvariantViolation('single_explainable_policy_result', {
              namespace, version: result.version,
            }));
          }
          seenVersions.add(result.version);
        }
        return result;
      })());
    }
    return Promise.all(updates);
  }

  // Switchover: a policy update must become visible to every controller
  // within the SLO window.
  async #measureSwitchover(namespace) {
    const target = await this.engine.updatePolicy(namespace, {
      hard: { cpu: 999, memory: 999, pods: 999 },
    });
    const start = performance.now();
    await Promise.all(this.cluster.controllers.map(async (controller) => {
      let snap = await controller.syncNamespace(namespace);
      while (snap.version < target.version) {
        if (performance.now() - start > this.slos.switchoverMs) break;
        await new Promise((resolve) => setTimeout(resolve, 5));
        snap = await controller.syncNamespace(namespace);
      }
    }));
    return performance.now() - start;
  }

  async run(options = {}) {
    const config = {
      namespaces: ['ns-0', 'ns-1', 'ns-2', 'ns-3'],
      workers: 8,
      operationsPerWorker: 400,
      hotNamespace: 'ns-0',
      calmNamespace: 'ns-calm',
      rounds: 5,
      ...options,
    };

    // Sub-millisecond engine operations are sensitive to event-loop noise,
    // so each SLO is evaluated on the median across several rounds.
    const rounds = [];
    for (let round = 0; round < config.rounds; round += 1) {
      rounds.push(await this.#measureRound(config, round));
    }
    const medianOf = (values) => {
      const sorted = [...values].sort((a, b) => a - b);
      return sorted[Math.floor(sorted.length / 2)];
    };
    const throughputRatio = medianOf(rounds.map((r) => r.chaos.throughputPerSec / r.baseline.throughputPerSec));
    const p99Ratio = medianOf(rounds.map((r) => (r.baseline.p99Ms > 0 ? r.chaos.p99Ms / r.baseline.p99Ms : 1)));
    const baseline = rounds[rounds.length - 1].baseline;
    const chaos = rounds[rounds.length - 1].chaos;

    const switchoverMs = await this.#measureSwitchover(config.hotNamespace);

    const sloResults = {
      switchover: { valueMs: switchoverMs, sloMs: this.slos.switchoverMs, pass: switchoverMs <= this.slos.switchoverMs },
      throughput: { ratio: throughputRatio, sloRatio: this.slos.throughputFloorRatio, pass: throughputRatio >= this.slos.throughputFloorRatio },
      p99Latency: { ratio: p99Ratio, sloRatio: this.slos.p99LatencyHeadroom, pass: p99Ratio <= this.slos.p99LatencyHeadroom },
    };

    return {
      ok: this.violations.length === 0 && Object.values(sloResults).every((s) => s.pass),
      violations: this.violations.map((v) => ({ invariant: v.invariant, details: v.details })),
      baseline,
      chaos,
      rounds: rounds.map((r) => ({
        baselineOps: Math.round(r.baseline.throughputPerSec),
        chaosOps: Math.round(r.chaos.throughputPerSec),
        throughputRatio: r.chaos.throughputPerSec / r.baseline.throughputPerSec,
        p99Ratio: r.baseline.p99Ms > 0 ? r.chaos.p99Ms / r.baseline.p99Ms : 1,
      })),
      switchoverMs,
      slos: sloResults,
      memory: this.engine.memoryUsage(),
    };
  }

  async #measureRound(config, round) {
    const baseline = await this.#runWorkload({
      namespaces: config.namespaces.map((ns) => `base-${ns}`),
      workers: config.workers,
      operationsPerWorker: config.operationsPerWorker,
      hotNamespace: `base-${config.hotNamespace}`,
      round,
      hard: { cpu: 1_000_000_000, memory: 1_000_000_000, pods: 1_000_000_000 },
      failPersistFraction: 0,
      withUpdateStorm: false,
      tag: 'base',
    });

    // Unaffected namespace keeps creating normally during the chaos run.
    await this.engine.updatePolicy(config.calmNamespace, { hard: { cpu: 10_000, memory: 10_000, pods: 10_000 } });
    const calmResults = [];
    const calmTraffic = (async () => {
      for (let i = 0; i < 200; i += 1) {
        const result = await this.engine.createPod({
          namespace: config.calmNamespace,
          uid: `calm-${round}-${i}`,
          request: { cpu: 1, memory: 1 },
        });
        calmResults.push(result.status);
        await new Promise((resolve) => setImmediate(resolve));
      }
    })();

    const chaos = await this.#runWorkload({
      namespaces: config.namespaces,
      workers: config.workers,
      operationsPerWorker: config.operationsPerWorker,
      hotNamespace: config.hotNamespace,
      round,
      hard: { cpu: 120, memory: 120, pods: 500 },
      failPersistFraction: 0.05,
      withUpdateStorm: true,
      tag: 'chaos',
    });
    await calmTraffic;

    const calmAdmitted = calmResults.filter((s) => s === 'admitted').length;
    if (calmAdmitted !== calmResults.length) {
      this.violations.push(new InvariantViolation('unaffected_namespace_unaffected', {
        namespace: config.calmNamespace, admitted: calmAdmitted, total: calmResults.length,
      }));
    }
    return { baseline, chaos };
  }
}
