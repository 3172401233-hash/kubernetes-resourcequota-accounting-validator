// Resource vector arithmetic. A usage/limit vector maps resource names
// (e.g. "cpu", "memory", "pods") to non-negative numbers.

export function zeroVector() {
  return Object.create(null);
}

export function cloneVector(vec) {
  return Object.assign(zeroVector(), vec);
}

export function addInto(target, delta) {
  for (const [key, value] of Object.entries(delta)) {
    target[key] = (target[key] ?? 0) + value;
  }
  return target;
}

export function subtractInto(target, delta) {
  for (const [key, value] of Object.entries(delta)) {
    target[key] = (target[key] ?? 0) - value;
  }
  return target;
}

// Returns true when every resource in `usage` is <= the corresponding
// resource in `hard`. Resources absent from `hard` are unconstrained.
export function fitsWithin(usage, hard) {
  for (const [key, limit] of Object.entries(hard)) {
    if ((usage[key] ?? 0) > limit) return false;
  }
  return true;
}

export function exceeds(usage, hard) {
  const violated = [];
  for (const [key, limit] of Object.entries(hard)) {
    if ((usage[key] ?? 0) > limit) violated.push(key);
  }
  return violated;
}
