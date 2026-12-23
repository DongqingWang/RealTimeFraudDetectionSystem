# OCB-4-4 — Measurement, metrics, docs polish, demo

**Status:** TODO · **Commit:** — · **Depends on:** OCB-4-3

## Objective
Replace adjectives with numbers and finish the deliverable as a reviewer experiences it:
one command to run, one video to watch, one README that answers every graded question.

## Binding design decisions
1. **No unmeasured numbers anywhere.** Every throughput/latency figure in README or docs
   must cite environment (CPU/RAM, broker topology, message size) and the command that
   reproduces it. Extrapolations are labeled as extrapolations.
2. Metrics via Micrometer (already on classpath via actuator): consumer lag, decision
   latency histogram, rule hit counters per rule id/version, dlq count, dedup hit count,
   shadow hit count. Names follow `fraud_*` prefix.
3. Load harness is a separate main class under `tools/loadtest` (not a test), publishing
   a configurable rate with fixed seed; results written to `tools/loadtest/results/`
   (gitignored) and a committed summary markdown per run.

## Acceptance criteria
- [ ] `make load RATE=2000 DURATION=60` produces a committed result file with
      P50/P95/P99 decision latency and achieved throughput, plus environment block.
- [ ] Bottleneck analysis paragraph in the result file (where the time goes:
      deserialize / rules / publish), derived from the latency histogram, not guessed.
- [ ] `/actuator/metrics` exposes all `fraud_*` metrics listed above (asserted by a test
      hitting the endpoint in an IT).
- [ ] README final pass: deploy + test instructions complete and executed verbatim on a
      clean machine profile (document the exact commands used); assumptions, limitations
      and "what I'd do next" sections present.
- [ ] Demo recording script (`docs/demo-script.md`) with timed beats ≤ 3 minutes;
      recording checklist; video itself not committed (link or local path).

## Verification
```
make test
make load RATE=2000 DURATION=60
```

## Definition of done
BOARD row updated; architecture.md §6 fully "current"; README contains zero
"lands in …" markers; final commit message summarizes measured results.
