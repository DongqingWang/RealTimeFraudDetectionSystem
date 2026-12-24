# fraud-detector

Real-time, rule-based fraud detection over a Kafka transaction stream.
Java 21 · Spring Boot 4 · Kubernetes (kind) + LocalStack · **no cloud spend**.

Transactions arrive on `fraud.transactions`; the service evaluates a versioned rule set
(amount threshold, watchlist) and publishes an immutable, self-explaining decision
(`APPROVE` / `REVIEW` / `BLOCK` plus matched rules, rule-set version and evidence) to
`fraud.decisions`.

Design rationale, component map and quality-attribute status live in
[docs/architecture.md](docs/architecture.md). Delivery tracking and per-commit work
orders live in [docs/tickets/BOARD.md](docs/tickets/BOARD.md).

## Prerequisites

- JDK 21 or newer (the build compiles with `--release 21`; verified on JDK 27)
- Maven 3.9+
- For the Kubernetes/LocalStack path only: Docker (or colima), kind, kubectl —
  see [OCB-4-3](docs/tickets/OCB-4-3-infra-and-resilience.md)

## How to test

Everything below runs without Docker or a cloud account.

```bash
make test     # unit tests + EmbeddedKafka integration test (real in-JVM broker)
```

What each layer proves:

| Layer | Command | Proves |
|---|---|---|
| Rule logic & boundaries | `mvn test` | threshold is strictly-greater; score bands map to outcomes; watchlist evidence carries list version |
| End-to-end pipeline | `mvn verify` | 4 transactions (normal / over-threshold / watchlisted / boundary) each receive **exactly one** decision with the expected outcome, through a real Kafka broker |
| Message semantics (dup/DLQ/late/shadow), alerting, logging contract | `mvn verify` | proven by `MessageSemanticsIT`, `ShadowModeIT`, `DecisionLoggingIT` |
| Failure injection (pod/broker/node) | `make chaos-*` | lands with [OCB-4-3](docs/tickets/OCB-4-3-infra-and-resilience.md): zero loss, zero duplicate decisions, recovery time |
| Performance (end-to-end latency headline) | `make load` | lands with [OCB-4-5](docs/tickets/OCB-4-5-measurement-and-delivery.md); measured numbers only |

Manual smoke test of the decision path:

```bash
make up     # starts Redpanda (lands with OCB-4-3; until then any local Kafka on :9092)
make demo   # packages the jar, runs it, pushes 20 seeded txns, prints decisions
# watch logs for "decision txnId=… outcome=…"; the seeded mix (seed 42) contains
# over-threshold (REVIEW) and watchlisted (BLOCK) transactions
```

## Performance (measured, not extrapolated)

Authoring machine: shared 4-CPU colima VM, single app instance, single-node Redpanda,
listener concurrency 3. `make load RATE=400 DURATION=30` (below capacity):
**12 000/12 000 decided, lost=0 dup=0; e2e p50 18.8 ms / p95 25.1 ms / p99 28.3 ms**;
stage means: deserialize 63 µs, rules 55 µs, publish 5.3 ms.
`make load RATE=2000 DURATION=30` (~4× single-instance capacity): 60 000/60 000 decided,
lost=0 dup=0, drain-bound at ~320 rec/s; e2e percentiles are queueing-dominated by
construction and are reported as such. Full summaries with environment blocks,
reproduce commands and measurement caveats (including the dev-broker post-hoc eviction
artifact) live in [tools/loadtest/results/](tools/loadtest/results/).
No throughput or latency number appears anywhere in this repo without the run that
produced it.

## Test data (load & chaos)

The data factory ([OCB-4-6](docs/tickets/OCB-4-6-data-factory.md)) generates
reproducible, assertion-friendly traffic at any volume:

```bash
# 1M records to NDJSON + manifest + sent-seq bitset (~12.5 MB per 100M seqs)
make gen ARGS="file --count 1000000 --out target/datagen --seed 42 \
               --hot-share 0.4 --dup-rate 0.01 --late-rate 0.02 \
               --malformed-rate 0.001 --poison-rate 0.0005"

# paced stream into a broker, then verify loss/duplicates against the manifest
make gen ARGS="stream --count 200000 --rate 5000 --threads 4 --seed 7 --out target/datagen"
make verify-data ARGS="--manifest target/datagen --expect-dedup true"
```

The generator and verifier live in **test scope** (`src/test/java`), so they are never
packaged into the boot jar or the deployed image — load tooling is not product code.

Record classes (`normal/over/watch/late/dup/malformed/poison`) are mixed by ratio;
accounts follow a Zipfian curve with an exact hot-account share so partition skew is
exercised. `txnId = <batchId>-<seq>`, which is what makes zero-loss/zero-dup assertions
possible during chaos runs. Duplicate-decision assertions are meaningful once OCB-4-2
(dedup) lands; before that, run chaos with `--dup-rate 0`.

## How to deploy

### Local, single process (development & CI)
```bash
make test   # no broker needed: EmbeddedKafka
make run    # needs a broker at KAFKA_BOOTSTRAP_SERVERS (default localhost:19092 (compose external listener))
```

### Local cluster: kind + in-cluster Redpanda (cluster & resilience)
```bash
make up            # optional: Redpanda on the host via docker compose (digest-pinned)
make deploy-kind   # 4-node kind cluster (zone-labeled), StatefulSet Redpanda with PVC,
                   # app manifests: Deployment/Service/PDB/netpol + scaling (below)
make install-keda   # drops the baseline CPU HPA first (KEDA webhook forbids two
                    # scalers on one workload), then installs the operator
kubectl apply -f k8s/70-scaledobject.yaml   # lag-based autoscaling (KEDA materializes an HPA)
kubectl -n fraud get pods,pdb,hpa,scaledobject
```
Scaling ownership is exclusive by design: KEDA's webhook rejects a second scaler on the
same workload, so `deploy-kind` applies the ScaledObject (kafka-lag + cpu triggers; KEDA
materializes the HPA object) when KEDA is present, and the baseline CPU HPA otherwise.
`deploy-kind` also installs metrics-server (`k8s/65-metrics-server.yaml`, vendored from
the upstream v0.7.2 release, image mirror-pinned): kind does not ship it, and without it
the HPA CPU target reads `<unknown>` forever. Expect targets ~30s after rollout:
`kubectl -n fraud get hpa`.

### Failure injection (resilience evidence)
```bash
make probe-semantics   # lag over budget => NotReady; broker loss => NotReady; liveness holds
make chaos-restart     # kill app pods under live stream: lost=0 dup=0, recovery < 60s
make chaos-node        # drain the node hosting an app pod: PDB respected, lost=0 dup=0
make chaos-network     # broker outage under live stream: producer buffers, zero loss after heal
make recovery-slo      # broker Ready -> first decision after recreation (SLO 120s; measured 8s)
```
Every chaos script streams via the datagen harness and ends with `make verify-data`
(BitSet manifest diff), so resilience is an assertion, not a claim. Measured results are
recorded in [OCB-4-3](docs/tickets/OCB-4-3-infra-and-resilience.md): probe-semantics,
chaos-restart, chaos-node and chaos-network all PASS with lost=0/dup=0 (chaos-network
across a full broker recreation). The one open item is
[OCB-4-8](docs/tickets/OCB-4-8-publish-stall-after-broker-recreation.md): post-recreation
consumption recovery takes ~2–4 minutes in this environment — an SLO/improvement track,
not a correctness defect (zero loss is proven once windows cover recovery).

### Local cloud-services surface: LocalStack (SQS ingest, S3 audit, CloudWatch Logs)
```bash
make up             # host: Redpanda + LocalStack (digest-pinned images)
make it-sqs         # SqsIngestIT: SQS ingest, dual-source dedup, CW log shipping
make deploy-cloud   # kind: in-cluster LocalStack + cloud config (SQS ingest, S3 audit,
                    # CW shipping on) + netpol for the cloud surface
make verify-cloud   # asserts queue exists, audit objects write-once (1 version/key),
                    # CW Logs group /fraud/detector has events
```
The SQS path runs behind the same `TransactionSource` interface as Kafka; dedup makes
dual-source delivery of one txnId yield exactly one decision (asserted in `SqsIngestIT`,
endpoint-driven via `SQS_IT_ENDPOINT`, self-disabling without it). Logs reach CloudWatch
Logs through an in-app shipper (logback appender → batched PutLogEvents); a Fluent Bit
DaemonSet was tried first and rejected — plugin endpoint/use_tls quirks plus kind's
sparse `/var/log/containers` symlinks made it untestable here (findings in OCB-4-4).
Real-cloud deltas (EKS/GKE/ACK: IRSA/Workload Identity/RRSA, MSK/PubSub/Ali MS, S3/GCS/OSS,
CloudWatch/Stackdriver/SLS) are reviewed but **UNTESTED — no cloud budget**, documented in
[docs/cloud-appendix.md](docs/cloud-appendix.md).
The manifests are cloud-agnostic: on a real cluster only the bootstrap-server ConfigMap
and the S3 endpoint change. There is no cloud budget for this assignment, so AWS/GCP/Ali
deployment is intentionally not exercised; nothing in the manifests assumes a provider.

### Health endpoints
`/actuator/health/liveness` and `/actuator/health/readiness` are exposed.
Readiness semantics (lag + freshness gating) are hardened in OCB-4-3; liveness
deliberately never depends on broker state.

### Synchronous decision API (OCB-4-9)
Clients that cannot wait for the async chain call the engine inline — same pipeline,
same dedup gate, same audit chain (the decision still publishes to `fraud.decisions`
and alerts, asynchronously; never in the response latency path):
```bash
kubectl -n fraud port-forward svc/fraud-decision-api 18080:8080
curl -s -XPOST localhost:18080/api/v1/decisions -H 'content-type: application/json' -d '{
  "txnId":"demo-1","accountId":"acct-watch-1","amountMinor":750000,"currency":"USD",
  "merchantId":"m-1","countryCode":"US","channel":"card",
  "occurredAt":"2026-12-25T00:00:00Z","cardToken":"tok"}'
curl -s localhost:18080/api/v1/decisions/demo-1     # replay-window lookup
```
| Response | Meaning |
|---|---|
| 200 | decision JSON; `X-Decision-Id`; duplicates inside the replay window return the **original** decision with `X-Dedup-Replay: true` |
| 400 | unparsable body, or missing `txnId`/`accountId` |
| 404 | GET lookup outside the replay window (the decision remains in the audit chain) |
| 409 | duplicate whose original decision was evicted from the replay window |
| 503 | admission saturated (`fraud.api.max-concurrent` in flight) — `Retry-After: 1`; load is shed, not queued past the SLA |

**Role split.** `make deploy-kind` runs two deployments from one image:
`fraud-detector` (Kafka listener; lag-gated readiness; lag/HPA scaling) and
`fraud-decision-api` (`FRAUD_INGEST_KAFKA_ENABLED=false`; no listener/watchdog; lag
readiness short-circuits UP so stream backlog can never pull API pods out of the
Service; CPU-based HPA — for a request-driven role CPU is the right signal).

**Documented limitation.** Dedup and the replay window are per-pod (in-process). A
retry that lands on a different replica can produce a second decision. Production
fixes: key-affinity routing on `accountId` at the gateway, or a shared store
(Redis / DB unique index on `txnId`). Out of scope here, stated on purpose.

## Configuration

| Property / env | Default | Meaning |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:19092` | broker address (compose external listener) |
| `fraud.topics.transactions` / `.decisions` | `fraud.transactions` / `fraud.decisions` | topic names |
| `fraud.topics.partitions` / `.replication` | `3` / `1` | topic topology (partitions ≥ max replicas) |
| `fraud.rules.config-path` | `classpath:rules-default.yaml` (env `RULES_CONFIG_PATH`) | external rule graph; `file:` or a ConfigMap mount enables hot reload |
| `fraud.rules.reload-ms` | `30000` | config revision poll interval |
| `fraud.rules.watchlist-accounts` | `acct-watch-1, acct-watch-2` | list backing the `watchlist` node type |
| `fraud.ingest.kafka.enabled` | `true` (env `FRAUD_INGEST_KAFKA_ENABLED`) | `false` = decision-api role: no listener/watchdog, lag readiness UP |
| `fraud.api.max-concurrent` | `64` | sync API bounded concurrency; saturation → 503 + `Retry-After` |
| `fraud.api.acquire-timeout-ms` | `50` | admission wait budget before shedding |

Amounts are integer minor units everywhere; currency is ISO code; timestamps are UTC.
No PAN or card data exists in this pipeline — `cardToken` only (PCI DSS).

## Rule configuration (external, hot-reloadable)

Rules are a **declared DAG**, not code ([OCB-4-7](docs/tickets/OCB-4-7-rule-dag-external-config.md)):

```yaml
ruleSetVersion: rs-1
policy: { reviewScore: 40, blockScore: 80, combine: max }
nodes:
  - id: amount
    type: threshold            # params: field/op/value (whitelisted, no expression language)
    score: 60
    params: { field: amountMinor, op: gt, value: 100000 }
  - id: watchlist
    type: watchlist
    score: 90
    pruneOnHit: true           # a hit prunes the dependent subtree (short-circuit)
  - id: velocity               # example: runs after watchlist, in parallel with amount
    type: velocity             # (node type lands with OCB-4-2)
    dependsOn: [watchlist]
    shadow: true               # recorded in matchedRules, excluded from scoring
```

- Nodes without `dependsOn` form a **parallel wave** (virtual threads); edges serialize.
- Cycles and unknown node types are rejected at compile time; a bad config **keeps the
  previous engine** and increments `fraud_rules_reload_total{result="failure"}`.
- Reload polls the config revision every `fraud.rules.reload-ms`; a new config is
  compiled into an immutable engine and swapped atomically — no restart, no blocked
  readers. Point `RULES_CONFIG_PATH` at a file or ConfigMap mount to change rules
  without touching code or redeploying.
- Every decision records `ruleSetVersion`, per-hit evidence/shadow flags, and the
  `executed`/`pruned` node lists, so "which rules ran and why" stays auditable.

## Assumptions & open questions

1. **Sidecar, not inline**: detection is asynchronous and publishes decisions; it does not
   block an authorization path. If inline decisions are required, the hook point is
   `DecisionService.decide` behind a synchronous API — with a <100 ms latency budget and
   a fail-open/fail-closed choice that must follow money direction (outbound =
   conservative).
2. Volume, retention and alerting channel are unspecified; defaults suit a demo, not an
   SLO.
3. No cloud budget: kind + LocalStack + Redpanda locally; manifests stay provider-neutral.

## Current limitations (deliberate, tracked)

Kubernetes manifests, lag-gated readiness, visible HPA, chaos evidence →
[OCB-4-3](docs/tickets/OCB-4-3-infra-and-resilience.md). SQS ingest adapter, S3 audit
sink, CloudWatch Logs pipeline, cloud appendix →
[OCB-4-4](docs/tickets/OCB-4-4-cloud-services-surface.md). Measured performance and
metrics → [OCB-4-5](docs/tickets/OCB-4-5-measurement-and-delivery.md).
Stateful rule nodes (velocity, geo-velocity) are not implemented — the assignment
requires amount + suspicious-account rules only; the OCB-4-7 node registry is the
extension point when they are wanted.
