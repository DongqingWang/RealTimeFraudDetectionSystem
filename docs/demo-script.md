# Demo script — 3 minutes, one broker, one terminal pair

Audience: a reviewer who will not read the code first. Every beat is a command plus one
sentence of narration. Total ≈ 2:40 with pauses.

## Setup (before recording)
```bash
make up                      # Redpanda + LocalStack on the host
make test                    # optional on camera: 18 unit + ITs green in ~40s
```
Start the app in terminal A (visible): `make run`.
Terminal B is the "operator" terminal.

## Beats

| # | t | Terminal | Command / action | Narration (one line) |
|---|---|---|---|---|
| 1 | 0:00 | A | app boot logs | "One Spring Boot service, Java 21, Boot 4; readiness gates on consumer lag, liveness never touches the broker." |
| 2 | 0:20 | B | `make gen ARGS="stream --count 2000 --rate 500 --threads 2 --seed 42 --out target/demo"` | "Two thousand synthetic transactions, seeded so the demo is reproducible; ~10% over threshold, ~5% watchlisted." |
| 3 | 0:40 | A | watch decision logs | "Every decision is self-explaining: matched rules with versions and evidence, executed vs pruned nodes." |
| 4 | 1:00 | B | `make verify-data ARGS="--manifest target/demo --expect-dedup true"` | "The harness diffs a BitSet manifest against the decisions topic: lost=0, dup=0 — that is how every chaos run asserts too." |
| 5 | 1:20 | B | replay the same manifest stream again (same seed, new out dir) | "Replaying the same txnIds: dedup suppresses them — one decision per transaction, ever." |
| 6 | 1:45 | B | `curl -s localhost:8080/actuator/health/readiness \| jq` | "Readiness is lag- and freshness-gated; kill the broker and watch it flip NotReady while liveness stays up." |
| 7 | 2:05 | B | edit `rules.yaml` threshold, wait ≤30s, resend one over-threshold txn | "Rules are external YAML: the change takes effect on the next reload, no restart, and the decision cites the new rule-set version." |
| 8 | 2:30 | B | `make verify-cloud` (if LocalStack up) | "Same pipeline against AWS-shaped services on LocalStack: SQS ingest, write-once S3 audit snapshots, CloudWatch Logs." |
| 9 | 2:50 | — | close on README | "Everything you just saw is one `make` target away; the tickets folder explains every trade-off." |

## Recording checklist
- [ ] Terminals at readable font; log scrollback cleared before beat 3.
- [ ] `jq` installed for beat 6 (or use `python3 -m json.tool`).
- [ ] Rule file open in an editor for beat 7 (change one number, save).
- [ ] No real card data anywhere on screen (synthetic tokens only).
- [ ] Capture at 1080p; cut pauses between beats; keep total ≤ 3:00.
- [ ] End frame: repo URL + commit sha of the recording.
