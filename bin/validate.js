#!/usr/bin/env node
// Runs the full invariant + performance validation and prints a report.
// Exit code 0 = all invariants held and all SLOs met.
import { Validator } from '../src/validator.js';
const seed = Number(process.env.SEED ?? 42);
const validator = new Validator({ seed });
const report = await validator.run();
const fmt = (n, digits = 2) => Number(n).toFixed(digits);
console.log('=== ResourceQuota accounting validation ===');
console.log(`seed: ${seed}`);
console.log('');
console.log('Invariants:');
if (report.violations.length === 0) {
  console.log('  PASS  no invariant violations; chaos stats:', JSON.stringify(report.chaos.stats));
} else {
  for (const v of report.violations) {
    console.log(`  FAIL  ${v.invariant}: ${JSON.stringify(v.details)}`);
  }
}
console.log('');
console.log('Performance SLOs:');
console.log(`  baseline:    ${fmt(report.baseline.throughputPerSec, 0)} ops/s, P99 ${fmt(report.baseline.p99Ms, 3)} ms`);
console.log(`  chaos:       ${fmt(report.chaos.throughputPerSec, 0)} ops/s, P99 ${fmt(report.chaos.p99Ms, 3)} ms`);
console.log(`  switchover:  ${fmt(report.switchoverMs, 1)} ms (SLO <= ${report.slos.switchover.sloMs} ms)  ${report.slos.switchover.pass ? 'PASS' : 'FAIL'}`);
console.log(`  throughput:  ${fmt(report.slos.throughput.ratio * 100, 1)}% of baseline (SLO >= 80%)  ${report.slos.throughput.pass ? 'PASS' : 'FAIL'}`);
console.log(`  P99 latency: ${fmt(report.slos.p99Latency.ratio * 100, 1)}% of baseline (SLO <= 115%)  ${report.slos.p99Latency.pass ? 'PASS' : 'FAIL'}`);
console.log('');
console.log('Memory (all bounded):');
console.log(`  namespaces=${report.memory.namespaces} pods=${report.memory.pods} reservations=${report.memory.reservations} queued=${report.memory.queued}`);
console.log(`  bounds=${JSON.stringify(report.memory.bounds)}`);
console.log('');
console.log(report.ok ? 'RESULT: PASS' : 'RESULT: FAIL');
process.exit(report.ok ? 0 : 1);
