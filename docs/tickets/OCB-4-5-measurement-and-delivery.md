# OCB-4-5 — Measurement, metrics, docs polish, demo

**Status:** DONE · **Commit:** see BOARD · **Depends on:** OCB-4-4

## Measured results (2026-12-24, protocol in the result files)
- Below capacity (RATE=400×30s): 12 000/12 000 lost=0 dup=0; e2e p50 18.8 ms,
  p95 25.1 ms, p99 28.3 ms; stages deserialize 63 µs / rules 55 µs / publish 5.3 ms.
- Oversubscribed (RATE=2000×30s, ~4× single-instance capacity): 60 000/60 000 lost=0
  dup=0, drain-bound ~320 rec/s; e2e queueing-dominated, labeled as such.
- `MetricsExposureIT` asserts every `fraud_*` metric over `/actuator/metrics` and the
  e2e percentiles over `/actuator/prometheus` (actuator JSON carries no quantiles).
- `docs/demo-script.md` delivers the ≤3-minute recording script + checklist.

## Deviations / findings recorded
- Publish is async with callback counters (a synchronous per-record ack serialized
  broker fsync latency into the listener thread: ~10–300 rec/s). The durability
  trade-off is documented in `DecisionPublisher` and README: the authoritative audit
  chain is the S3 snapshot job plus reconciliation, with producer-internal retries and
  flush-on-shutdown covering the decisions topic.
- Micrometer does not double the `_seconds` suffix: pipeline timers export as
  `fraud_pipeline_seconds_sum/_count`, not `..._seconds_seconds_...`.
- Dev-broker post-hoc eviction (see caveats in the result files): verifies are in-run;
  the protocol (fresh broker, single app instance) is written into every summary.

## Objective
Replace adjectives with numbers and finish the deliverable as a reviewer experiences it:
one command to run, one video to watch, one README that answers every graded question.

## Binding design decisions
1. **No unmeasured numbers anywhere.** Every throughput/latency figure in README or docs
   cites environment (CPU/RAM, broker topology, message size) and the reproducing
   command. Extrapolations are labeled as extrapolations.
2. **End-to-end latency is the headline metric** (`e2eLatencyMs` from OCB-4-2), reported
   as P50/P95/P99; `latencyMs` (rule evaluation) is reported as breakdown only.
3. Metrics via Micrometer with `fraud_` prefix: consumer lag, `fraud_e2e_latency`
   histogram, rule hit counters per rule id/version, `fraud_alerts_total`, dlq count,
   dedup hit count, shadow hit count.
4. Load harness is a separate main class under `tools/loadtest` (not a test), fixed
   seed, configurable rate; raw results gitignored, a committed summary markdown per run.

## Acceptance criteria
- [ ] `make load RATE=2000 DURATION=60` produces a committed result file with e2e
      P50/P95/P99, achieved throughput, and an environment block.
- [ ] Result file contains a bottleneck breakdown derived from histograms
      (deserialize / rules / publish), not guessed.
- [ ] An IT asserts `/actuator/metrics` exposes every `fraud_*` metric listed above.
- [ ] README final pass executed verbatim on a clean profile: deploy + test commands
      copy-pasted from the doc actually run; assumptions, limitations and
      "what I'd do next" sections present; zero "lands in …" markers remain.
- [ ] `docs/demo-script.md` with timed beats ≤ 3 minutes plus a recording checklist;
      the recording itself is not committed.

## Verification
```
make test
make load RATE=2000 DURATION=60
```

## Definition of done
BOARD row updated; architecture.md §6 fully "current"; final commit message summarizes
the measured results.
