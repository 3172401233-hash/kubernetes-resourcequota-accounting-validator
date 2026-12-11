# kubernetes-resourcequota-accounting-validator

A strongly-consistent ResourceQuota accounting engine plus an invariant and
performance validator for the failure modes that appear when multiple API
servers and quota controllers concurrently handle pod creation, scale-down
and replica rebuilds: divergent cached resource versions, double-counted
pods, ghost usage after failed updates, and terminating pods releasing
capacity too early (or never).

## Design

`src/engine.js` - authoritative accounting engine:

- **One committed usage vector per namespace.** Every admission decision is
  serialized through a per-namespace mutation chain, so all API servers and
  controllers - regardless of how stale their caches are - reserve against
  the same committed state.
- **Exactly-once reservation.** Creates carry an idempotency key; replays
  return the recorded outcome and never double-count. Commit is two-phase
  (reserve -> persist -> commit); a persist failure rolls back, leaving no
  ghost usage. Rejections change no state and are not recorded, so clients
  may retry once capacity frees.
- **Terminating pods keep their usage** until final deletion; a sweeper
  force-releases pods stuck past `terminatingTtlMs`, so capacity is neither
  released early nor held forever.
- **Single explainable policy result.** ResourceQuota and LimitRange updates
  apply atomically as one compare-and-swap on the namespace policy version.
  Racing updates converge: exactly one applies at version V+1, losers get a
  conflict with the current version.
- **Real memory bounds** on namespaces, pods, reservation records and the
  wait queue, all enforced at admission (`src/engine.js` `DEFAULT_LIMITS`).

`src/cluster.js` - simulated control plane: multiple API servers and quota
controllers with independent, possibly stale cached views, plus a seeded PRNG
for reproducible runs.

`src/validator.js` - drives a concurrent chaos workload (creates, idempotent
retries, terminate/delete, scale-down/rebuild, 5% injected persist failures,
quota+limitrange update storms) and asserts:

- usage never negative; every admission fits within the hard limit;
- committed usage exactly equals the sum of live pod requests (no ghosts,
  no leaks, no double-count);
- exactly-once replay, terminating-pod retention, bounded memory;
- unaffected namespaces keep admitting normally;
- SLOs: policy switchover <= 3s, chaos throughput >= 80% of baseline,
  P99 latency increase <= 15% (median over rounds).

## Usage

```sh
npm test           # unit + validator tests
npm run validate   # full invariant + SLO validation, exit 0 on pass
SEED=1234 npm run validate   # reproducible with a chosen seed
```
