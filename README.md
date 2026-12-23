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
| Message semantics (dup/DLQ/late/shadow), alerting, logging contract | `mvn verify` | lands with [OCB-4-2](docs/tickets/OCB-4-2-message-semantics.md) |
| Failure injection (pod/broker/node) | `make chaos-*` | lands with [OCB-4-3](docs/tickets/OCB-4-3-infra-and-resilience.md): zero loss, zero duplicate decisions, recovery time |
| Performance (end-to-end latency headline) | `make load` | lands with [OCB-4-5](docs/tickets/OCB-4-5-measurement-and-delivery.md); measured numbers only |

Manual smoke test of the decision path:

```bash
make up     # starts Redpanda (lands with OCB-4-3; until then any local Kafka on :9092)
make demo   # runs the service and publishes 20 synthetic transactions through it
# watch logs for "decision txnId=… outcome=…"; every 5th txn is over threshold (REVIEW),
# every 7th uses a watchlisted account (BLOCK)
```

## How to deploy

### Local, single process (development & CI)
```bash
make test   # no broker needed: EmbeddedKafka
make run    # needs a broker at KAFKA_BOOTSTRAP_SERVERS (default localhost:9092)
```

### Local cluster: kind + Redpanda (cluster & resilience)
Lands with [OCB-4-3](docs/tickets/OCB-4-3-infra-and-resilience.md):
```bash
make up            # Redpanda via docker compose
make deploy-kind   # kind cluster + manifests (Deployment, Service, PDB, netpol, HPA + KEDA)
kubectl -n fraud get pods,pdb,hpa,scaledobject
```

### Local cloud-services surface: LocalStack (SQS ingest, S3 audit, CloudWatch Logs)
Lands with [OCB-4-4](docs/tickets/OCB-4-4-cloud-services-surface.md); the same manifests
then run against real AWS/GCP/Ali clouds with the one-line swaps documented in
`docs/cloud-appendix.md` (untested, no budget).
The manifests are cloud-agnostic: on a real cluster only the bootstrap-server ConfigMap
and the S3 endpoint change. There is no cloud budget for this assignment, so AWS/GCP/Ali
deployment is intentionally not exercised; nothing in the manifests assumes a provider.

### Health endpoints
`/actuator/health/liveness` and `/actuator/health/readiness` are exposed.
Readiness semantics (lag + freshness gating) are hardened in OCB-4-3; liveness
deliberately never depends on broker state.

## Configuration

| Property / env | Default | Meaning |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | broker address |
| `fraud.topics.transactions` / `.decisions` | `fraud.transactions` / `fraud.decisions` | topic names |
| `fraud.topics.partitions` / `.replication` | `3` / `1` | topic topology (partitions ≥ max replicas) |
| `fraud.rules.amount-threshold-minor` | `100000` | amount rule threshold, minor units |
| `fraud.rules.review-score` / `.block-score` | `40` / `80` | score bands → REVIEW / BLOCK |
| `fraud.rules.watchlist-accounts` | `acct-watch-1, acct-watch-2` | static list (hot reload in OCB-4-2) |
| `fraud.rules.rule-set-version` | `rs-1` | stamped into every decision for auditability |
| `fraud.demo.source.enabled` / `.count` | `false` / `20` | synthetic traffic for demos |

Amounts are integer minor units everywhere; currency is ISO code; timestamps are UTC.
No PAN or card data exists in this pipeline — `cardToken` only (PCI DSS).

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

Dedup, retry/DLQ, event-time corrections, watchlist hot-reload, alerting and the
logging contract → [OCB-4-2](docs/tickets/OCB-4-2-message-semantics.md).
Kubernetes manifests, lag-gated readiness, visible HPA, chaos evidence →
[OCB-4-3](docs/tickets/OCB-4-3-infra-and-resilience.md). SQS ingest adapter, S3 audit
sink, CloudWatch Logs pipeline, cloud appendix →
[OCB-4-4](docs/tickets/OCB-4-4-cloud-services-surface.md). Measured performance and
metrics → [OCB-4-5](docs/tickets/OCB-4-5-measurement-and-delivery.md).
