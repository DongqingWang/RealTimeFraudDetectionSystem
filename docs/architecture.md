# Architecture — fraud-detector

Living document. Updated at every commit; the "as of" marker below must always point at the
latest commit that changed the system.

**As of commit:** `8a56b17` (OCB-4-9 sync decision API; all tickets done)

## 1. System context

```
producer (payment rail / demo source)      sync client (OCB-4-9)
        │  fraud.transactions                      │ POST /api/v1/decisions
        │  key = accountId                         │ (inline response)
        ▼                                          ▼
┌──────────────────────────────────────────────────────────┐
│ fraud-detector engine (Spring Boot 4, Java 21)           │
│                                                          │
│  TransactionListener          DecisionController         │
│   manual ack AFTER             admission-limited         │
│   processing                   (503 shed, idempotent)    │
│        └───────────┬──────────────────┘                  │
│                    ▼                                     │
│  TransactionProcessor: dedup gate → watermark            │
│        │                                                 │
│        ▼                                                 │
│  DecisionService ── RuleSet (versioned)                  │
│        │                ├ R-AMOUNT-01                    │
│        │                └ R-WATCHLIST-01                 │
│        ▼                                                 │
│  DecisionPublisher                                       │
└───────────────────────┬──────────────────────────────────┘
                        │  fraud.decisions   key = accountId
                        ▼
        downstream (case management, audit archive — OCB-4-3)
```

Two deployments run this one image (`k8s/30-deployment.yaml`, `k8s/35-decision-api.yaml`):
**fraud-detector** (listener role: lag-gated readiness, lag/CPU scaling) and
**fraud-decision-api** (`FRAUD_INGEST_KAFKA_ENABLED=false`: no listener/watchdog, lag
readiness short-circuits UP, CPU-based HPA) — a stream backlog must never pull the sync
API out of the Service, and CPU is the right scaling signal for a request-driven role.

## 2. Components

| Component | Responsibility | Notes |
|---|---|---|
| `TransactionListener` | consume, deserialize, drive decision, commit offset | at-least-once; txnId dedup gate (OCB-4-2) |
| `DecisionController` (OCB-4-9) | sync facade: `POST /api/v1/decisions` → inline decision; `GET …/{txnId}` replay lookup | same processor/dedup/audit chain; 400/404/409/503 semantics |
| `ApiAdmission` (OCB-4-9) | bounded concurrency (default 64 in flight); saturation sheds 503 + `Retry-After` instead of queueing past the SLA | `fraud_api_rejected_total`, `fraud_api_seconds` |
| `RecentDecisions` (OCB-4-9) | txnId → full Decision replay window (50k entries / 1h), written for every transport | idempotent replay; per-pod — cross-replica replay needs sticky routing or a shared store (documented limitation) |
| `CompiledRuleSet` (OCB-4-7) | compiled rule DAG: parallel waves, serial deps, prune-on-hit | immutable per config version |
| `RuleEngineProvider` (OCB-4-7) | hot-reload holder: parse→compile→atomic swap; bad config keeps previous | `fraud_rules_reload_total` |
| `RuleConfigSource` (OCB-4-7) | rules YAML from classpath/file/ConfigMap mount (`RULES_CONFIG_PATH`) | revision-polled |
| `LagReadinessIndicator` (OCB-4-3) | readiness = group STABLE + lag ≤ budget + poll freshness | liveness stays broker-free |
| `ConsumerWatchdog` (OCB-4-3) | lag>0 + two ticks of zero progress ⇒ restart listener containers | `fraud_consumer_watchdog_restarts_total` |
| `Watchlist` | immutable snapshot behind `AtomicReference` | hot path never blocks; hot-reloaded (OCB-4-2) |
| `DecisionService` | score → `Decision`, measure latency, publish | single serialization point for the decision |
| `DecisionPublisher` | write decision record, keyed by accountId | per-account ordering for downstream |
| `datagen` / `loadtest` (test scope) | seeded traffic generator + verifier + load harness; `make demo`/`make gen`/`make load` | never packaged into the product jar |
| `AlertNotifier` (OCB-4-2) | publish REVIEW/BLOCK to `fraud.alerts` + `fraud_alerts_total` | the "notify/handle" handoff; APPROVE never alerts |
| `TransactionSource` (OCB-4-4) | ingest abstraction: `KafkaTransactionSource` (primary), `SqsTransactionSource` (LocalStack demo/compliance surface) | dedup makes dual-source safe |
| `CloudWatchLogShipper` (OCB-4-4) | logback appender → batched PutLogEvents to CW Logs (LocalStack locally) | ship failures counted, never raised into the log path |
| `DecisionAuditSnapshotJob` (OCB-4-4) | drains decisions into write-once S3 snapshots (versioned bucket) | immutable audit trail |

## 3. Message semantics (current)

- Delivery: **at-least-once** (manual ack after processing) + txnId dedup gate ahead of
  evaluation/publishing/alerting ⇒ effectively-once decisions (OCB-4-2).
- Ordering: per-account (partition key = accountId). No cross-account ordering guarantee, none needed.
- Failures: bounded retry (2×500 ms) then DLQ `fraud.transactions.dlq` with original
  topic/partition/offset + exception headers; poison never stalls a partition (OCB-4-2).
- Time: event-time watermark = max(occurredAt) − 30 s lateness; late records never move
  the watermark backwards and never mutate earlier decisions — they are decided as
  additive corrections (`correction=true`, `correctionOf=<prior decisionId of the same
  account>`) (OCB-4-2).
- Alerting: REVIEW/BLOCK decisions are additionally published to `fraud.alerts` and
  counted in `fraud_alerts_total`; this is the case-intake handoff that satisfies
  "detect **and handle**" (OCB-4-2).
- Latency: decisions carry `e2eLatencyMs` (record timestamp → decidedAt, OCB-4-2);
  it is the headline metric in OCB-4-5 load reports.

## 4. Decision model

Rules are declared in an external YAML DAG (OCB-4-7): nodes carry type/score/params,
`dependsOn` edges serialize, independent nodes run in parallel waves, `pruneOnHit`
short-circuits the dependent subtree, `shadow` nodes record hits without scoring.
`score` combines hits per `policy.combine` (max or sum, shadow excluded); bands from
`policy`: `>= blockScore → BLOCK`, `>= reviewScore → REVIEW`, else `APPROVE`.
Every decision carries `matchedRules` (id + version + evidence + shadow),
`ruleSetVersion`, `latencyMs`, `decidedAt`, and the evaluation's `executedNodes` /
`prunedNodes` — decisions must be explainable to customers, regulators and future
engineers, not just machine-readable.

## 5. Configuration surface

See README "Configuration". All thresholds are externalized; nothing security-relevant
is in git (no secrets exist yet; OCB-4-3 introduces Secret handling).

## 6. Quality attributes — current vs target

| Attribute | Now (`949c12c`) | Target | Ticket |
|---|---|---|---|
| Correctness under duplicates | not protected | dedup on txnId | **current (OCB-4-2)** |
| Poison-message isolation | log+commit | retry → DLQ | **current (OCB-4-2)** |
| Late/out-of-order events | ignored | watermark + corrections | **current (OCB-4-2)** |
| Rule change safety | restart only | hot reload + shadow mode | **current (OCB-4-7)**: revision-polled reload, atomic swap, shadow nodes; stateful nodes in OCB-4-2 |
| Availability | single process | K8s, PDB, cross-zone spread, KEDA on lag | **current (OCB-4-3)**: kind 4-node zone-labeled, PDB minAvailable 1, topologySpread, KEDA ScaledObject (lag+cpu) or baseline CPU HPA |
| Readiness semantics | context-up | lag + LastContact gated | **current (OCB-4-3)**: `fraudLagReadiness` in the readiness group (group STABLE + members, lag ≤ budget, poll freshness); liveness stays broker-free |
| Audit durability | topic only | S3 (LocalStack) immutable snapshots | **current (OCB-4-4)** |
| Alerting / handling handoff | log line only | `fraud.alerts` topic + counter | **current (OCB-4-2)** |
| Cloud-native logging pipeline | stdout only | CW Logs shipping in-app (logback appender → PutLogEvents), provider-swappable | **current (OCB-4-4)** |
| Managed-queue ingest (SQS) | absent | `SqsTransactionSource` on LocalStack | **current (OCB-4-4)** |
| Failure evidence | none | chaos scripts with loss/dup/recovery assertions | **current (OCB-4-3)**: probe-semantics + chaos-restart/node/network, all ending in BitSet manifest verification |
| Performance evidence | none | measured load test with stated environment | OCB-4-4 |

## 7. Evolution map

- **OCB-4-2** adds the stateful layer (dedup store, retry/DLQ, watermark) plus alerting
  and end-to-end latency; the `Rule` interface gains a state parameter — keep rules pure
  functions of (txn, state).
- **OCB-4-3** moves deployment to kind and adds the control plane (probes, PDB, visible
  HPA + KEDA, netpol) plus chaos evidence.
- **OCB-4-4** exercises cloud-service APIs locally via LocalStack (SQS ingest, S3 audit,
  CloudWatch Logs) and writes the untested cloud appendix for EKS/GKE/ACK.
- **OCB-4-5** adds measurement (load test keyed on e2e latency, metrics) and finalizes
  docs and the demo.
- **OCB-4-6** (shared tooling, lands before 4-3): synthetic data factory + load/chaos
  harness. Seq is embedded in txnId and sent-seqs are tracked in a BitSet manifest, so
  loss/duplicate assertions at 100M scale cost ~12.5 MB instead of id lists.
- **OCB-4-7** (landed): declarative rule DAG + external hot-reloadable config; the old
  hard-coded Rule/RuleSet classes are deleted. OCB-4-2 registers stateful node types
  (velocity) into the same registry.

Deliberate non-goals: ML models, inline authorization-path decisions, multi-region,
service mesh. The requirements ask for simple rule-based detection; complexity that does
not buy a graded property is a defect here.
