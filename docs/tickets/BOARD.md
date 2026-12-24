# Board — OCB-4 Real-Time Fraud Detection System

Tracking for the staged delivery. Each ticket file is a self-contained work order for a
coding agent: objective, binding design decisions, acceptance criteria, verification.

| Ticket | Scope | Status | Commit | Verified by |
|---|---|---|---|---|
| [OCB-4-1](OCB-4-1-walking-skeleton.md) | Walking skeleton: ingest → rules → decisions | **DONE** | `ee4f0bb` | `mvn verify` (7 unit + 1 EmbeddedKafka IT) |
| [OCB-4-2](OCB-4-2-message-semantics.md) | Dedup, retry+DLQ, watermark & corrections, watchlist reload + shadow, **alerting, e2e latency, logging IT** | **DONE** | `2eb472d` | `mvn clean verify` (18 unit + 6 IT) |
| [OCB-4-3](OCB-4-3-infra-and-resilience.md) | kind manifests, probe semantics, visible HPA + KEDA, PDB/netpol, chaos assertions | **DONE** | `19726c4` | probe-semantics / chaos-restart / chaos-node / **chaos-network** all PASS (lost=0 dup=0; recovery 11s) |
| [OCB-4-8](OCB-4-8-publish-stall-after-broker-recreation.md) | Recovery after broker recreation: measured 8s, SLO-guarded; observer artifacts root-caused | **DONE** | see commit | recovery-slo 8s ≤ SLO 120s; chaos-network PASS |
| [OCB-4-4](OCB-4-4-cloud-services-surface.md) | LocalStack surface: **SQS ingest adapter**, S3 audit sink, CW Logs shipper, cloud appendix | **DONE** | `1739eb3` | SqsIngestIT 3/3 + verify-cloud PASS (queue / 115 write-once objects / 462 CW events) |
| [OCB-4-5](OCB-4-5-measurement-and-delivery.md) | Load test (e2e latency headline), metrics, docs polish, demo | **DONE** | `3a2f3ab` | two measured load runs lost=0; MetricsExposureIT; demo script |
| [OCB-4-6](OCB-4-6-data-factory.md) | Synthetic data factory & load/chaos harness (bitset manifests, Zipfian hot accounts, class mixes) | **DONE** | `da27eef` | `mvn verify` (14 unit + 2 IT incl. DataGenStreamIT) + 1M-record measurement |
| [OCB-4-7](OCB-4-7-rule-dag-external-config.md) | Declarative rule DAG + external hot-reloadable config (parallel waves, prune, shadow) | **DONE** | `ab5d738` | `mvn clean verify` (17 unit + 2 IT) |

**All tickets closed** (4-1…4-8). Repo is delivery-complete; remaining work is optional polish (OCB-4-8 lists tuning candidates only if some future environment breaches the SLO). 4-8 open (found by 4-3's
chaos-network; owns the post-broker-recreation publish stall). 4-5 load reports consume
the 4-6 harness; 4-4 consumes LocalStack.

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
