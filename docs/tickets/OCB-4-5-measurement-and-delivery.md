# OCB-4-5 — Measurement, metrics, docs polish, demo

**Status:** TODO · **Commit:** — · **Depends on:** OCB-4-4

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
