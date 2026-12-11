// Simulated control plane: multiple API servers and quota controllers, each
// holding its own (possibly stale) cached view of quota usage, all sharing
// one authoritative QuotaEngine. Every admission decision is serialized by
// the engine against committed state, so divergent cached resource versions
// can never cause double-counting or ghost usage.
export class CacheView {
  constructor() {
    this.version = -1;
    this.hard = {};
    this.committed = {};
    this.refreshedAt = 0;
  }
}

export class ApiServer {
  constructor(id, engine, { rng = Math.random } = {}) {
    this.id = id;
    this.engine = engine;
    this.cache = new Map();
    this.rng = rng;
  }

  async refresh(namespace) {
    const snap = await this.engine.snapshot(namespace);
    const view = new CacheView();
    view.version = snap.version;
    view.hard = snap.hard;
    view.committed = snap.committed;
    view.refreshedAt = Date.now();
    this.cache.set(namespace, view);
    return view;
  }

  async createPod(spec) {
    return this.engine.createPod(spec);
  }

  async terminatePod(namespace, uid, opts) {
    return this.engine.terminatePod(namespace, uid, opts);
  }

  async deletePod(namespace, uid) {
    return this.engine.deletePod(namespace, uid);
  }
}

export class QuotaController {
  constructor(id, engine, { rng = Math.random } = {}) {
    this.id = id;
    this.engine = engine;
    this.cache = new Map();
    this.rng = rng;
    this.observedVersions = new Map();
  }

  async syncNamespace(namespace) {
    const snap = await this.engine.snapshot(namespace);
    this.cache.set(namespace, snap);
    this.observedVersions.set(namespace, snap.version);
    return snap;
  }

  // Controllers update policy via compare-and-swap on the version they last
  // observed. Concurrent updates from different controllers converge to a
  // single applied result; losers receive the conflict and may re-read.
  async updatePolicy(namespace, update, { retries = 3 } = {}) {
    for (let attempt = 0; attempt <= retries; attempt += 1) {
      const expectedVersion = this.observedVersions.get(namespace);
      const result = await this.engine.updatePolicy(namespace, { ...update, expectedVersion });
      if (result.applied) {
        this.observedVersions.set(namespace, result.version);
        return result;
      }
      if (!result.conflict) return result;
      const snap = await this.syncNamespace(namespace);
      if (attempt === retries) return { applied: false, conflict: true, currentVersion: snap.version };
    }
    return { applied: false, conflict: true };
  }
}

export class Cluster {
  constructor(engine, { apiServers = 3, controllers = 2, rng = Math.random } = {}) {
    this.engine = engine;
    this.apiServers = Array.from({ length: apiServers }, (_, i) => new ApiServer(`apiserver-${i}`, engine, { rng }));
    this.controllers = Array.from({ length: controllers }, (_, i) => new QuotaController(`quota-controller-${i}`, engine, { rng }));
    this.rng = rng;
  }

  randomApiServer() {
    return this.apiServers[Math.floor(this.rng() * this.apiServers.length)];
  }

  randomController() {
    return this.controllers[Math.floor(this.rng() * this.controllers.length)];
  }
}

// Deterministic PRNG (mulberry32) so validation runs are reproducible.
export function seededRng(seed) {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = state;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
