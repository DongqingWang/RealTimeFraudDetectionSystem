# Board — OCB-4 Real-Time Fraud Detection System

Tracking for the staged delivery. Each ticket file is a self-contained work order for a
coding agent: objective, binding design decisions, acceptance criteria, verification.

| Ticket | Scope | Status | Commit | Verified by |
|---|---|---|---|---|
| [OCB-4-1](OCB-4-1-walking-skeleton.md) | Walking skeleton: ingest → rules → decisions | **DONE** | `ee4f0bb` | `mvn verify` (7 unit + 1 EmbeddedKafka IT) |
| [OCB-4-2](OCB-4-2-message-semantics.md) | Dedup, retry+DLQ, watermark & corrections, watchlist reload + shadow, **alerting, e2e latency, logging IT** | **DONE** | `2eb472d` | `mvn clean verify` (18 unit + 6 IT) |
| [OCB-4-3](OCB-4-3-infra-and-resilience.md) | kind manifests, probe semantics, visible HPA + KEDA, PDB/netpol, chaos assertions | **DONE** | `19726c4` | probe-semantics / chaos-restart / chaos-node / **chaos-network** all PASS (lost=0 dup=0; recovery 11s) |
| [OCB-4-8](OCB-4-8-publish-stall-after-broker-recreation.md) | Recovery after broker recreation: measured 8s, SLO-guarded; observer artifacts root-caused | **DONE** | `3384721` | recovery-slo 8s ≤ SLO 120s; chaos-network PASS |
| [OCB-4-4](OCB-4-4-cloud-services-surface.md) | LocalStack surface: **SQS ingest adapter**, S3 audit sink, CW Logs shipper, cloud appendix | **DONE** | `1739eb3` | SqsIngestIT 3/3 + verify-cloud PASS (queue / 115 write-once objects / 462 CW events) |
| [OCB-4-5](OCB-4-5-measurement-and-delivery.md) | Load test (e2e latency headline), metrics, docs polish, demo | **DONE** | `3a2f3ab` | two measured load runs lost=0; MetricsExposureIT; demo script |
| [OCB-4-6](OCB-4-6-data-factory.md) | Synthetic data factory & load/chaos harness (bitset manifests, Zipfian hot accounts, class mixes) | **DONE** | `da27eef` | `mvn verify` (14 unit + 2 IT incl. DataGenStreamIT) + 1M-record measurement |
| [OCB-4-7](OCB-4-7-rule-dag-external-config.md) | Declarative rule DAG + external hot-reloadable config (parallel waves, prune, shadow) | **DONE** | `ab5d738` | `mvn clean verify` (17 unit + 2 IT) |
| [OCB-4-9](OCB-4-9-sync-decision-api.md) | Sync decision API: inline POST /api/v1/decisions over the same engine/dedup/audit chain; admission shedding; decision-api role split (listener off, lag readiness UP, CPU HPA) | **DONE** | see git log | DecisionApiIT 6/6 + DecisionApiRoleIT; live curl on the audit cluster (BLOCK score 90, e2e 4ms, idempotent replay); both HPAs' targets visible |

**All tickets closed** (4-1…4-9); repo is delivery-complete (OCB-4-9 is a post-audit
feature extension requested by the owner, not part of the original spec). Dependency history: 4-8 was
opened from 4-3's chaos-network finding; 4-5's load reports consume the 4-6 harness; 4-4
consumes LocalStack. Remaining work is optional polish (OCB-4-8 lists tuning candidates
only if some future environment breaches the SLO).

**Pre-submission audit (2026-12-24/25)** — every host command in README re-run verbatim on a
clean clone and this tree: `mvn clean verify` green (18 unit + 9 IT, 3 skipped) with a tooling-free jar (0 datagen/
demo/loadtest entries, asserted after `clean`); 1M file gen; 200k stream + verify lost=0;
`make demo` 20/20 decisions (16 APPROVE / 3 REVIEW / 1 BLOCK). Fresh kind cluster chain:
deploy-kind → deploy-cloud → probe-semantics PASS → chaos-restart PASS (recovery 6s,
10000/10000 lost=0) → verify-cloud PASS (queue / 16 write-once objects / 184 CW events) →
recovery-slo PASS (15s ≤ SLO 120s; the 8s in OCB-4-8 is that run's measurement) →
chaos-network PASS (2000/2000 + 500/500 lost=0 dup=0) → chaos-node PASS on rerun
(10000/10000 lost=0 dup=0, reschedule 66s vs 11s original — the drained node also
hosted LocalStack + the decision-api role; both numbers measured). Post-OCB-4-9
from-scratch rerun: `kind delete` + `make deploy-kind` brings up both roles
(2+2 pods), sync API returns 200 BLOCK score 90 via port-forward, 2000/2000
stream lost=0 dup=0, both HPA targets live (api 4%/70%, detector 13%/70%). KEDA re-install blocked by ghcr
blob-CDN unreachability at audit time (baseline HPA + vendored metrics-server used
instead; KEDA path unchanged in git). Fixes the audit forced:
datagen/verify broker defaults 9092→19092 (9092 is the in-cluster listener, unreachable
from the host); `install-keda` now drops the baseline HPA first (KEDA webhook rejects
HPA+ScaledObject coexistence); `deploy-cloud` pre-loads LocalStack/awscli images into the
kind nodes (`deploy/kind/load-cloud-images.sh`); `make demo` reworked — Boot 4's
`spring-boot.run.useTestClasspath` silently failed to load the test-scope demo bean, so
`SyntheticSource`/`DemoSourceIT` were deleted and demo now orchestrates the packaged jar
plus the datagen tool (jar-cleanliness assertion unchanged); `recovery-slo` added to the
Makefile's documented targets; kind's missing metrics-server vendored as
`k8s/65-metrics-server.yaml` (without it the HPA CPU target reads `<unknown>` forever).

## Rules of the board

1. One ticket = one commit. Commit message references the ticket id.
2. A ticket is DONE only when its verification commands pass and the commit sha is
   recorded here and in `docs/architecture.md` ("as of").
3. Binding design decisions inside a ticket are not open for re-litigation by the
   implementing agent; deviations must be written back into the ticket with a reason.
4. Nothing may claim an unmeasured number (throughput, latency) in any doc.
5. Every requirement line of the assignment spec maps to at least one acceptance
   criterion somewhere on this board (gap review 2026-12-23: alerting, logging IT,
   HPA visibility, SQS literal compliance, e2e latency, cloud logging pipeline).
