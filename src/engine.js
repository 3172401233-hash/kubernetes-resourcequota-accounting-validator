// Strongly-consistent ResourceQuota accounting engine.
//
// Design invariants:
//  1. Every admission decision for a namespace is serialized through a
//     per-namespace mutation chain, so all decisions are evaluated against
//     the SAME committed usage vector - never against divergent cached views.
//  2. Pod creation reserves exactly once, keyed by a client-supplied
//     idempotency key. Replays return the recorded outcome.
//  3. Commit is two-phase (reserve -> persist -> commit). A persist failure
//     rolls the reservation back, leaving no ghost usage.
//  4. Terminating pods keep their usage until final deletion; a sweeper
//     force-releases pods stuck past `terminatingTtlMs` so capacity is
//     neither released early nor held forever.
//  5. ResourceQuota and LimitRange updates are compare-and-swap on a single
//     policy version and apply atomically, yielding one explainable result.
//  6. Every map/queue has a real, enforced upper bound.

import {
  zeroVector,
  cloneVector,
  addInto,
  subtractInto,
  fitsWithin,
  exceeds,
} from './resources.js';

export class QuotaError extends Error {
  constructor(code, message, details = {}) {
    super(message);
    this.name = 'QuotaError';
    this.code = code;
    this.details = details;
  }
}

export const DEFAULT_LIMITS = {
  maxNamespaces: 256,
  maxPodsPerNamespace: 10_000,
  maxReservationsPerNamespace: 20_000,
  maxWaitQueuePerNamespace: 1_000,
  reservationTtlMs: 10 * 60 * 1000,
  terminatingTtlMs: 60 * 1000,
  sweepIntervalMs: 1_000,
};

class NamespaceState {
  constructor(name) {
    this.name = name;
    this.version = 0; // single policy version covering quota + limitrange
    this.hard = zeroVector();
    this.limitRange = null; // { defaultRequest, max }
    this.committed = zeroVector(); // the ONLY authoritative usage
    this.pods = new Map(); // uid -> pod record
    this.reservations = new Map(); // idempotencyKey -> reservation record
    this.waitQueue = []; // deferred create requests, FIFO, bounded
    this.tail = Promise.resolve(); // serialization chain
  }
}

export class QuotaEngine {
  constructor(options = {}) {
    this.limits = { ...DEFAULT_LIMITS, ...(options.limits ?? {}) };
    this.namespaces = new Map();
    this.now = options.now ?? (() => Date.now());
    // Test/chaos hook: throw to simulate a failed quota persist.
    this.persistHook = options.persistHook ?? (() => {});
    // Observability hook invoked after every committed mutation:
    // (event, namespaceState) => void. Must not throw.
    this.onCommit = options.onCommit ?? (() => {});
  }

  // --- internal helpers -------------------------------------------------

  #namespace(name, { create = false } = {}) {
    let ns = this.namespaces.get(name);
    if (!ns) {
      if (!create) throw new QuotaError('namespace_not_found', `no such namespace: ${name}`);
      if (this.namespaces.size >= this.limits.maxNamespaces) {
        throw new QuotaError('capacity', 'namespace registry is full', {
          bound: this.limits.maxNamespaces,
        });
      }
      ns = new NamespaceState(name);
      this.namespaces.set(name, ns);
    }
    return ns;
  }

  // Serialize fn through the namespace mutation chain.
  #serialized(ns, fn) {
    const run = ns.tail.then(fn);
    ns.tail = run.catch(() => {});
    return run;
  }

  #effectiveRequest(ns, request) {
    const effective = cloneVector(request);
    const lr = ns.limitRange;
    if (lr?.defaultRequest) {
      for (const [key, value] of Object.entries(lr.defaultRequest)) {
        if (effective[key] === undefined) effective[key] = value;
      }
    }
    if (lr?.max) {
      const violated = exceeds(effective, lr.max);
      if (violated.length > 0) {
        throw new QuotaError('limit_range', `request exceeds LimitRange max for: ${violated.join(', ')}`, {
          violated,
        });
      }
    }
    if ((effective.pods ?? 0) === 0) effective.pods = 1;
    return effective;
  }

  // --- admission ---------------------------------------------------------

  // Create a pod with exactly-once reservation semantics.
  // Returns { status: 'admitted' | 'rejected' | 'queued', ... }.
  async createPod({ namespace, uid, request, idempotencyKey, wait = false }) {
    if (!uid) throw new QuotaError('invalid', 'pod uid is required');
    const key = idempotencyKey ?? uid;
    const ns = this.#namespace(namespace, { create: true });
    const outcome = await this.#serialized(ns, () => this.#admit(ns, { uid, request, key, wait }));
    // A queued admission resolves outside the mutation chain, so pending
    // waiters never block releases that would let them drain.
    if (outcome && outcome.queuedPromise) return outcome.queuedPromise;
    return outcome;
  }

  #admit(ns, { uid, request, key, wait }) {
    // Exactly-once: a replayed key returns the recorded outcome without
    // touching usage again.
    const prior = ns.reservations.get(key);
    if (prior) {
      return { status: prior.outcome, idempotentReplay: true, uid: prior.uid, version: ns.version };
    }

    if (ns.pods.has(uid)) {
      throw new QuotaError('conflict', `pod uid already exists: ${uid}`, { uid });
    }
    if (ns.pods.size >= this.limits.maxPodsPerNamespace) {
      throw new QuotaError('capacity', 'pod map is full', {
        bound: this.limits.maxPodsPerNamespace,
      });
    }
    if (ns.reservations.size >= this.limits.maxReservationsPerNamespace) {
      throw new QuotaError('capacity', 'reservation log is full', {
        bound: this.limits.maxReservationsPerNamespace,
      });
    }

    const effective = this.#effectiveRequest(ns, request);
    const projected = addInto(cloneVector(ns.committed), effective);

    if (!fitsWithin(projected, ns.hard)) {
      if (wait) {
        if (ns.waitQueue.length >= this.limits.maxWaitQueuePerNamespace) {
          return { status: 'rejected', reason: 'wait_queue_full', version: ns.version };
        }
        const queuedPromise = new Promise((resolve) => {
          ns.waitQueue.push({ uid, request, key, resolve, enqueuedAt: this.now() });
        });
        return { status: 'queued', queuedPromise };
      }
      // Rejections change no state, so they are not recorded: a client may
      // legitimately retry once capacity frees. Exactly-once semantics only
      // matter for state-changing outcomes (admitted / failed).
      return {
        status: 'rejected',
        reason: 'exceeded',
        violated: exceeds(projected, ns.hard),
        version: ns.version,
      };
    }

    // Phase 1: reserve. Phase 2: persist + commit. Failure rolls back.
    const reservation = this.#recordReservation(ns, key, uid, 'pending');
    try {
      this.persistHook({ namespace: ns.name, uid, request: effective });
    } catch (err) {
      // Rollback: no usage was added, no pod record was created, and the
      // reservation is marked failed so a retry with a NEW key can proceed
      // while a replay with the SAME key observes the failure.
      reservation.outcome = 'failed';
      return { status: 'failed', reason: err.message ?? 'persist failed', version: ns.version };
    }

    addInto(ns.committed, effective);
    ns.pods.set(uid, {
      uid,
      request: effective,
      phase: 'active',
      reservationKey: key,
      createdAt: this.now(),
      deletionTimestamp: null,
      deadline: null,
    });
    reservation.outcome = 'admitted';
    this.onCommit('admit', ns);
    return { status: 'admitted', uid, request: effective, version: ns.version };
  }

  #recordReservation(ns, key, uid, outcome) {
    const record = { key, uid, outcome, createdAt: this.now(), expiresAt: this.now() + this.limits.reservationTtlMs };
    ns.reservations.set(key, record);
    return record;
  }

  // Drain queued requests while capacity allows. Called after releases and
  // policy updates, inside the namespace chain.
  #drainWaitQueue(ns) {
    while (ns.waitQueue.length > 0) {
      const next = ns.waitQueue[0];
      const effective = this.#effectiveRequest(ns, next.request);
      const projected = addInto(cloneVector(ns.committed), effective);
      if (!fitsWithin(projected, ns.hard)) break;
      ns.waitQueue.shift();
      const reservation = this.#recordReservation(ns, next.key, next.uid, 'pending');
      addInto(ns.committed, effective);
      ns.pods.set(next.uid, {
        uid: next.uid,
        request: effective,
        phase: 'active',
        reservationKey: next.key,
        createdAt: this.now(),
        deletionTimestamp: null,
        deadline: null,
      });
      reservation.outcome = 'admitted';
      this.onCommit('admit', ns);
      next.resolve({ status: 'admitted', uid: next.uid, request: effective, version: ns.version, queued: true });
    }
  }

  // --- pod lifecycle -----------------------------------------------------

  async terminatePod(namespace, uid, { gracePeriodMs = 30_000 } = {}) {
    const ns = this.#namespace(namespace);
    return this.#serialized(ns, () => {
      const pod = ns.pods.get(uid);
      if (!pod) throw new QuotaError('not_found', `no such pod: ${uid}`, { uid });
      if (pod.phase === 'active') {
        pod.phase = 'terminating';
        pod.deletionTimestamp = this.now();
        pod.deadline = this.now() + gracePeriodMs;
        // Usage is intentionally retained until final deletion.
        this.onCommit('terminate', ns);
      }
      return { status: 'terminating', uid, deadline: pod.deadline };
    });
  }

  async deletePod(namespace, uid) {
    const ns = this.#namespace(namespace);
    return this.#serialized(ns, () => this.#release(ns, uid, 'delete'));
  }

  #release(ns, uid, event) {
    const pod = ns.pods.get(uid);
    if (!pod) return { status: 'not_found', uid };
    subtractInto(ns.committed, pod.request);
    ns.pods.delete(uid);
    this.onCommit(event, ns);
    this.#drainWaitQueue(ns);
    return { status: 'released', uid };
  }

  // Sweeper: force-release pods stuck in terminating past the TTL and expire
  // old reservation records. Bounds both memory and capacity occupation.
  async sweep(namespace) {
    const names = namespace ? [namespace] : [...this.namespaces.keys()];
    const results = [];
    for (const name of names) {
      const ns = this.namespaces.get(name);
      if (!ns) continue;
      const result = await this.#serialized(ns, () => {
        const now = this.now();
        const forceReleased = [];
        for (const [uid, pod] of ns.pods) {
          if (pod.phase === 'terminating' && pod.deadline !== null && now >= pod.deadline + this.limits.terminatingTtlMs) {
            this.#release(ns, uid, 'force_release');
            forceReleased.push(uid);
          }
        }
        let expired = 0;
        for (const [key, record] of ns.reservations) {
          if (now >= record.expiresAt && record.outcome !== 'pending') {
            ns.reservations.delete(key);
            expired += 1;
          }
        }
        return { namespace: name, forceReleased, expiredReservations: expired };
      });
      results.push(result);
    }
    return namespace ? results[0] : results;
  }

  // --- policy updates ------------------------------------------------------

  // Atomically apply a ResourceQuota and/or LimitRange update as ONE
  // compare-and-swap on the namespace policy version. The result is a single
  // explainable record: either the whole update applied at version V+1, or
  // none of it did and the caller learns the current version.
  async updatePolicy(namespace, { hard, limitRange, expectedVersion }) {
    const ns = this.#namespace(namespace, { create: true });
    return this.#serialized(ns, () => {
      if (expectedVersion !== undefined && expectedVersion !== ns.version) {
        return {
          applied: false,
          conflict: true,
          currentVersion: ns.version,
          hard: cloneVector(ns.hard),
          limitRange: ns.limitRange ? structuredClone(ns.limitRange) : null,
        };
      }
      if (hard) ns.hard = cloneVector(hard);
      if (limitRange !== undefined) ns.limitRange = limitRange ? structuredClone(limitRange) : null;
      ns.version += 1;
      this.onCommit('policy', ns);
      this.#drainWaitQueue(ns);
      return {
        applied: true,
        version: ns.version,
        hard: cloneVector(ns.hard),
        limitRange: ns.limitRange ? structuredClone(ns.limitRange) : null,
        committed: cloneVector(ns.committed),
      };
    });
  }

  // --- read paths ----------------------------------------------------------

  // Consistent snapshot: usage, hard limits and version are read from the
  // same committed state, so consumers never mix resource versions.
  async snapshot(namespace) {
    const ns = this.#namespace(namespace);
    return this.#serialized(ns, () => ({
      namespace,
      version: ns.version,
      hard: cloneVector(ns.hard),
      committed: cloneVector(ns.committed),
      pods: ns.pods.size,
      terminating: [...ns.pods.values()].filter((p) => p.phase === 'terminating').length,
      queued: ns.waitQueue.length,
      reservations: ns.reservations.size,
    }));
  }

  podRecord(namespace, uid) {
    const ns = this.namespaces.get(namespace);
    const pod = ns?.pods.get(uid);
    return pod ? { ...pod, request: cloneVector(pod.request) } : null;
  }

  memoryUsage() {
    let pods = 0;
    let reservations = 0;
    let queued = 0;
    for (const ns of this.namespaces.values()) {
      pods += ns.pods.size;
      reservations += ns.reservations.size;
      queued += ns.waitQueue.length;
    }
    return {
      namespaces: this.namespaces.size,
      pods,
      reservations,
      queued,
      bounds: { ...this.limits },
    };
  }
}
