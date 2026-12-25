# fraud-detector

![build](https://img.shields.io/badge/build-passing-brightgreen)
![coverage](https://img.shields.io/badge/line_coverage-79.2%25-yellowgreen)
![tests](https://img.shields.io/badge/tests-43_passing-brightgreen)
![e2e p50](https://img.shields.io/badge/e2e_p50-18.8_ms-blue)
![chaos](https://img.shields.io/badge/chaos-lost%3D0_dup%3D0-success)
![recovery](https://img.shields.io/badge/broker_recovery-8s_vs_SLO_120s-blue)
![java](https://img.shields.io/badge/Java-21-orange)
![boot](https://img.shields.io/badge/Spring_Boot-4.2.1-6DB33F)

> Every badge is a **measured** result with a committed run behind it (see
> [Performance](#performance) and [Failure injection](#failure-injection)); numbers are
> as of 2026-12-25 (the run summaries and tickets below are the sources of record).
> Coverage is JaCoCo line coverage over
> `src/main/java`: unit + EmbeddedKafka ITs + the LocalStack ITs combined — reproduce
> with `mvn clean verify && make it-sqs && mvn jacoco:report`
> (`target/site/jacoco/index.html`). Without the LocalStack leg the number is 66.4%
> (the cloud surface self-disables without an endpoint). Nothing in this repo claims
> an unmeasured number.

Real-time, rule-based fraud detection over a Kafka transaction stream — async pipeline
plus a synchronous decision API over the same engine.
Java 21 · Spring Boot 4 · Kubernetes (kind) + LocalStack · **no cloud spend**.

Transactions arrive on `fraud.transactions`; the service evaluates a versioned rule set
(amount threshold, watchlist) and publishes an immutable, self-explaining decision
(`APPROVE` / `REVIEW` / `BLOCK` plus matched rules, rule-set version and evidence) to
`fraud.decisions`. Clients that cannot wait for the stream call
[`POST /api/v1/decisions`](#synchronous-decision-api) and get the decision inline.

Design rationale, component map and quality-attribute status live in
[docs/architecture.md](docs/architecture.md). Delivery tracking and per-commit work
orders live in [docs/tickets/BOARD.md](docs/tickets/BOARD.md).

## Contents

- [Prerequisites](#prerequisites)
- [How to test](#how-to-test)
- [Performance](#performance)
- [Test data](#test-data)
- [How to deploy](#how-to-deploy)
  - [Local single process](#local-single-process)
  - [Local kind cluster](#local-kind-cluster)
  - [Failure injection](#failure-injection)
  - [LocalStack cloud surface](#localstack-cloud-surface)
  - [Real cloud runbook](#real-cloud-runbook)
  - [Health endpoints](#health-endpoints)
  - [Synchronous decision API](#synchronous-decision-api)
- [Configuration](#configuration)
- [Rule configuration](#rule-configuration)
- [Assumptions and open questions](#assumptions-and-open-questions)
- [Current limitations](#current-limitations)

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
| Rule logic & boundaries | `mvn test` | threshold is strictly-greater; score bands map to outcomes; watchlist evidence carries list version; admission saturation/release |
| End-to-end pipeline | `mvn verify` | 4 transactions (normal / over-threshold / watchlisted / boundary) each receive **exactly one** decision with the expected outcome, through a real Kafka broker |
| Message semantics (dup/DLQ/late/shadow), alerting, logging contract | `mvn verify` | proven by `MessageSemanticsIT`, `ShadowModeIT`, `DecisionLoggingIT` |
| Sync API contract | `mvn verify` | `DecisionApiIT` (inline decision + audit chain, idempotent replay, HTTP+Kafka dual-path single decision, 400/409/503) + `DecisionApiRoleIT` (listener-off role) + `OpenApiSpecTest` (openapi.yaml ↔ code drift) |
| Cloud surface (SQS/S3/CW) | `make it-sqs` + `make verify-cloud` | `SqsIngestIT` endpoint-driven; in-cluster LocalStack assertions |
| Failure injection (pod/broker/node) | `make chaos-*` | zero loss, zero duplicate decisions, bounded recovery — [results table](#failure-injection) |
| Performance | `make load` | committed run summaries — [results table](#performance) |

Manual smoke test of the decision path:

```bash
make up     # host Redpanda via docker compose (external listener localhost:19092)
make demo   # packages the jar, runs it, pushes 20 seeded txns, prints decisions
# watch logs for "decision txnId=… outcome=…"; the seeded mix (seed 42) contains
# over-threshold (REVIEW) and watchlisted (BLOCK) transactions
```

## Performance

Authoring machine: shared 4-CPU colima VM, single app instance, single-node Redpanda,
listener concurrency 3. Both runs decided **every** record with zero loss and zero
duplicates; full summaries with environment blocks, reproduce commands and measurement
caveats (including the dev-broker post-hoc eviction artifact) are committed under
[tools/loadtest/results/](tools/loadtest/results/).

| Run | Sent → decided | lost / dup | Achieved decide rate | e2e p50 | e2e p95 | e2e p99 |
|---|---|---|---|---|---|---|
| Below capacity (`make load RATE=400 DURATION=30`) | 12 000 → 12 000 | 0 / 0 | 307.7 rec/s | **18.8 ms** | 25.1 ms | 28.3 ms |
| 4× oversubscribed (`make load RATE=2000 DURATION=30`) | 60 000 → 60 000 | 0 / 0 | 320.9 rec/s (drain-bound) | † | † | † |

† the oversubscribed run's percentile scrape was queueing-dominated and is **not
reportable as latency** (recorded as 0.0 in that run's summary — an artifact, flagged in
its caveats; the honest headline there is *the topic absorbed a 4× burst with zero loss*,
not a latency claim).

```
e2e latency, below-capacity run (ms)      0        10        20        30
p50  ███████████████████ 18.8
p95  █████████████████████████ 25.1
p99  ████████████████████████████ 28.3
```

Stage means (below-capacity run): deserialize **63 µs** · rules **55 µs** · publish
(async hand-off) **5.3 ms**. Sync API inline decision measured **2 ms rule latency /
4 ms e2e** on the cluster (OCB-4-9 ticket, live run).

No throughput or latency number appears anywhere in this repo without the run that
produced it.

## Test data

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

Measured scale (every row a run, not a capacity claim):

| What | Volume | Evidence |
|---|---|---|
| file generation (NDJSON + manifest + bitset) | **1,000,000 records ≈ 328 MB** in 3.8 s | re-measured 2026-12-25 (`--seed 42` is byte-reproducible) |
| largest single stream through the running system | **200,000** — lost=0 dup=0 | pre-submission audit rerun (BOARD) |
| load runs | 12,000 (below capacity) / 60,000 (4× oversubscribed) | [tools/loadtest/results/](tools/loadtest/results/) |
| chaos runs | 10,000 (restart/node) · 2,000 + 500 (network) · 600 drip (recovery-slo) · 20 (demo) | tickets + BOARD audit record |
| generator headroom | bitset is ~12.5 MB per **100 M** seqs; `count` is a `long` — generation at ≥100 M is *structurally* supported but **untested**, and no doc claims it | — |

Derived, not measured: streaming 1M records through one instance at the measured
~320 rec/s drain rate takes ~52 min — the way to go bigger is more partitions and
instances, not a bigger number on a 4-CPU VM. The 1M file run's class mix lands
exactly on the requested ratios: normal 823,087 · over 96,877 (~9.7%) · watch 48,390
(~4.8%) · late 20,089 (2%) · dup ~10k (1%) · malformed 1,000 (0.1%) · poison 502.

The generator and verifier live in **test scope** (`src/test/java`), so they are never
packaged into the boot jar or the deployed image — load tooling is not product code.

Record classes (`normal/over/watch/late/dup/malformed/poison`) are mixed by ratio;
accounts follow a Zipfian curve with an exact hot-account share so partition skew is
exercised. `txnId = <batchId>-<seq>`, which is what makes zero-loss/zero-dup assertions
possible during chaos runs; duplicate-decision assertions exercise the OCB-4-2 dedup gate.

## How to deploy

### Local single process

```bash
make test   # no broker needed: EmbeddedKafka
make run    # needs a broker at KAFKA_BOOTSTRAP_SERVERS (default localhost:19092 (compose external listener))
```

### Local kind cluster

```bash
make up            # optional: Redpanda on the host via docker compose (digest-pinned)
make deploy-kind   # 4-node kind cluster (zone-labeled), StatefulSet Redpanda with PVC,
                   # both app roles, metrics-server: Deployment/Service/PDB/netpol + scaling (below)
make install-keda   # drops the baseline CPU HPA first (KEDA webhook forbids two
                    # scalers on one workload), then installs the operator
kubectl apply -f k8s/70-scaledobject.yaml   # lag-based autoscaling (KEDA materializes an HPA)
kubectl apply -f k8s/90-prometheus.yaml     # optional: scrape both roles' /actuator/prometheus
kubectl -n fraud get pods,pdb,hpa,scaledobject
```
Scaling ownership is exclusive by design: KEDA's webhook rejects a second scaler on the
same workload, so `deploy-kind` applies the ScaledObject (kafka-lag + cpu triggers; KEDA
materializes the HPA object) when KEDA is present, and the baseline CPU HPA otherwise.
`deploy-kind` also installs metrics-server (`k8s/65-metrics-server.yaml`, vendored from
the upstream v0.7.2 release, image mirror-pinned): kind does not ship it, and without it
the HPA CPU target reads `<unknown>` forever. Expect targets ~30s after rollout:
`kubectl -n fraud get hpa` (measured on the audit cluster: detector `7%/70%`,
decision-api `2%/70%`).
Monitoring: all `fraud_*` metrics are Micrometer instruments exposed on
`/actuator/prometheus` (percentiles via `publishPercentiles`; enable
`publishPercentileHistogram` if you want PromQL-side arbitrary quantiles).
`k8s/90-prometheus.yaml` is a self-contained optional scrape stack (static_configs +
the netpol allowances scraping needs); live-verified end-to-end 2026-12-25: both
targets `up`, PromQL read `p50=96.5 ms / p95=113.2 ms` e2e during a 1500 rec/s burst
(the rate above capacity inflates queue time vs the 18.8 ms below-capacity figure —
consistent with the committed load runs, and exactly why the metric is window-scoped).
Production shape = kube-prometheus-stack + ServiceMonitors + Alertmanager rules.

### Failure injection

```bash
make probe-semantics   # lag over budget => NotReady; broker loss => NotReady; liveness holds
make chaos-restart     # kill app pods under live stream: lost=0 dup=0
make chaos-node        # drain the node hosting an app pod: PDB respected, lost=0 dup=0
make chaos-network     # broker outage under live stream: producer buffers, zero loss after heal
make recovery-slo      # broker Ready -> first decision after recreation (SLO 120s)
```
Every chaos script streams via the datagen harness and ends with a manifest-diff
verification (BitSet sent-seqs), so resilience is an assertion, not a claim. Measured
results (each backed by the linked ticket / audit record):

| Experiment | Assertion | Recovery (measured) |
|---|---|---|
| `probe-semantics` | lag > budget ⇒ readiness NotReady; broker loss ⇒ NotReady; **liveness never restarts on broker state** (0 restarts) | readiness recovers after drain / broker return |
| `chaos-restart` (pod kill under 10 000-record stream) | 10 000/10 000 decided, lost=0 dup=0 | **6 s** (audit rerun; 11 s in the original OCB-4-3 run) |
| `chaos-node` (node drain, 10 000-record stream) | 10 000/10 000 decided, PDB respected, lost=0 dup=0 | reschedule 11 s (original OCB-4-3 run) / **66 s** (2026-12-25 audit rerun, node co-hosting LocalStack + api role) |
| `chaos-network` (full broker recreation mid-stream) | outage batch 2 000/2 000 + post-recovery probe 500/500, lost=0 dup=0 | — |
| `recovery-slo` (broker Ready → first decision) | fails the build above SLO 120 s | **8 s** (OCB-4-8 run) / **15 s** (audit rerun on a fresh cluster) |

The earlier "2–4 minute recovery / lost>0" readings were root-caused as observer
artifacts (a dead `kubectl port-forward` after pod recreation, sync-publish fsync
serialization, and dev-broker segment eviction) — evidence chain in
[OCB-4-8](docs/tickets/OCB-4-8-publish-stall-after-broker-recreation.md); there was
never application-level loss.

### LocalStack cloud surface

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
Measured on a fresh audit cluster: queue OK / 16 write-once audit objects / 184 CW
events (`make verify-cloud`).

### Real cloud runbook

EKS/GKE/ACK guidance lives in [docs/cloud-appendix.md](docs/cloud-appendix.md): a
10-step **EKS runbook** — IRSA least-privilege, MSK topics/topology, the single
`AWS_ENDPOINT_URL` local/real switch, the VPC-CNI NetworkPolicy enforcement caveat,
KEDA-vs-per-role-HPA ownership, ECR image swap, ALB + WAF ahead of the sync API's
in-app admission, an evidence pass mirroring the local chaos chain, and same-day
teardown — plus GKE (Workload Identity, Pub/Sub behind `TransactionSource`) and ACK
(RRSA, MNS/Kafka, SLS) delta notes.
**UNTESTED — no cloud budget**: a written runbook, not an executed record; executed
evidence (kind + LocalStack) and written-only guidance (real clouds) are kept apart on
purpose. The manifests are provider-neutral — only the integration points change:

| Point | Local (executed) | Real cloud (runbook) |
|---|---|---|
| Broker | in-cluster Redpanda StatefulSet | MSK / managed Kafka |
| Credentials | static `test` keys + `AWS_ENDPOINT_URL` | IRSA / Workload Identity / RRSA — no static keys |
| Audit store | LocalStack S3 | real versioned bucket, same write-once key scheme |
| Logging | `CloudWatchLogShipper` → LocalStack CW | same shipper → real CW (or provider-native collector) |
| Sync API ingress | `port-forward svc/fraud-decision-api` | ALB/Ingress + TLS + WAF rate limiting |
| Image | `fraud-detector:local`, `imagePullPolicy: Never` | ECR/GAR/ACR, git-sha tag, `IfNotPresent` |

### Health endpoints
`/actuator/health/liveness` and `/actuator/health/readiness` are exposed.
Readiness semantics (lag + freshness gating) are hardened in OCB-4-3; liveness
deliberately never depends on broker state. In the decision-api role the lag indicator
short-circuits UP (a stream backlog must not pull sync-API pods out of the Service).

### Synchronous decision API

Clients that cannot wait for the async chain call the engine inline (OCB-4-9) — same
pipeline, same dedup gate, same audit chain (the decision still publishes to
`fraud.decisions` and alerts, asynchronously; never in the response latency path):
```bash
kubectl -n fraud port-forward svc/fraud-decision-api 18080:8080
curl -s -XPOST localhost:18080/api/v1/decisions -H 'content-type: application/json' -d '{
  "txnId":"demo-1","accountId":"acct-watch-1","amountMinor":750000,"currency":"USD",
  "merchantId":"m-1","countryCode":"US","channel":"card",
  "occurredAt":"2026-12-25T00:00:00Z","cardToken":"tok"}'
curl -s localhost:18080/api/v1/decisions/demo-1     # replay-window lookup
```
Live cluster measurement: **BLOCK, score 90** (amount 60 + watchlist 90, both with
evidence strings), rules 2 ms, e2e 4 ms; replay returns the identical `decisionId`
with `X-Dedup-Replay: true`.

**API documentation:** [docs/api/openapi.yaml](docs/api/openapi.yaml) (OpenAPI 3.1).
Hand-written deliberately — no springdoc runtime dependency, no swagger endpoint in the
product jar — but not take-my-word-for-it either: `OpenApiSpecTest` reflects the schema
field sets against the `Transaction`/`Decision`/`RuleHit` record components and asserts
every path, status code and response header, so the spec cannot silently drift from the
code.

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

## Rule configuration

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
  - id: velocity               # example extension only — stateful node types are NOT
    type: velocity             # implemented; the registry is the extension point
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

## Assumptions and open questions

1. **Sidecar by default, sync facade available**: the stream path is asynchronous and
   publishes decisions without blocking an authorization path. Inline callers use the
   [synchronous decision API](#synchronous-decision-api) (OCB-4-9); a production inline
   rollout still needs the fail-open/fail-closed choice per money direction (outbound =
   conservative) — deliberately left as a policy decision, not code.
2. Volume, retention and alerting channel are unspecified; defaults suit a demo, not an
   SLO.
3. No cloud budget: kind + LocalStack + Redpanda locally; manifests stay provider-neutral.

## Current limitations

Kubernetes manifests, lag-gated readiness, visible HPA, chaos evidence →
[OCB-4-3](docs/tickets/OCB-4-3-infra-and-resilience.md). SQS ingest adapter, S3 audit
sink, CloudWatch Logs pipeline, cloud appendix →
[OCB-4-4](docs/tickets/OCB-4-4-cloud-services-surface.md). Measured performance and
metrics → [OCB-4-5](docs/tickets/OCB-4-5-measurement-and-delivery.md). Recovery after
broker recreation (measured, SLO-guarded) →
[OCB-4-8](docs/tickets/OCB-4-8-publish-stall-after-broker-recreation.md). Sync API and
role split (incl. the per-pod dedup/replay limitation) →
[OCB-4-9](docs/tickets/OCB-4-9-sync-decision-api.md).
Stateful rule nodes (velocity, geo-velocity) are not implemented — the requirements
spec asks for amount + suspicious-account rules only; the OCB-4-7 node registry is the
extension point when they are wanted.
