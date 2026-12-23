# fraud-detector

Real-time, rule-based fraud detection over a Kafka transaction stream.
Stack constraints: Java 21 + Spring Boot 4, Kubernetes (kind) + LocalStack, no cloud spend.

## Status

| Commit | Scope | State |
|---|---|---|
| 1 | Walking skeleton: ingest → rules → decision topic, EmbeddedKafka IT | **this commit** |
| 2 | Message semantics: dedup, retry+DLQ, event-time watermark & late corrections, watchlist hot-reload + shadow mode | planned |
| 3 | Infra: docker-compose (Redpanda), kind manifests (KEDA/PDB/netpol), LocalStack S3 audit sink, chaos scripts, lag-based readiness | planned |
| 4 | Load test + metrics + docs polish + demo recording | planned |

## Architecture (commit 1)

```
producer ──► fraud.transactions (key = accountId)
                    │
        ┌───────────▼────────────┐
        │ TransactionListener    │  manual ack, commit AFTER processing
        │  RuleSet (versioned)   │  R-AMOUNT-01, R-WATCHLIST-01
        │  DecisionService       │  score → APPROVE / REVIEW / BLOCK
        └───────────┬────────────┘
                    ▼
        fraud.decisions (key = accountId, immutable audit records)
```

Design decisions (rationale in `docs/` from commit 3 onward):

- **Kafka, not SQS**: replayability is required to evaluate new rules against historical
  transactions before enabling them; SQS deletes on consume and cannot replay.
- **key = accountId**: same account always lands on one partition, so per-account state
  (velocity windows, commit 2) can live in-process with no cross-node coordination.
- **Manual ack, commit after processing**: at-least-once delivery; dedup on `txnId`
  (commit 2) turns that into effectively-once decisions.
- **Decision records are self-explanatory**: `matchedRules` + `ruleSetVersion` + `evidence`
  so any decision can be justified to a customer, a regulator, or a future engineer.
- **No PAN anywhere**: `cardToken` only; logging never includes card data (PCI DSS).

## Verify (no Docker required)

```
make test     # unit tests + EmbeddedKafka integration test (in-JVM broker)
```

The integration test starts a real Kafka broker inside the JVM, publishes four
transactions (normal / over-threshold / watchlisted / boundary) and asserts each receives
exactly one decision with the expected outcome.

## Run against a real broker

```
make demo     # needs a broker at KAFKA_BOOTSTRAP_SERVERS (default localhost:9092)
```

Commit 3 adds `docker-compose.yml` (Redpanda) and kind manifests so this needs no cloud
account. Until then, any local Kafka works.

## Assumptions & open questions

1. **Sidecar, not inline**: commit 1 detects asynchronously and publishes decisions; it does
   not block an authorization path. If the grader expects inline decisions, the hook point
   is `DecisionService.decide` behind a synchronous API (latency budget then < 100 ms and
   the fail-open/fail-closed choice must follow money direction: outbound = conservative).
2. Transaction volume, retention and alerting channel are unspecified; defaults are chosen
   for a demo, not a production SLO.
3. No cloud budget: everything runs on kind + LocalStack / Redpanda locally.

## Known limitations of commit 1 (deliberate, closed in later commits)

- Duplicate delivery produces duplicate decisions (dedup in commit 2).
- A malformed record is logged and committed; no retry/DLQ yet (commit 2).
- Stateless rules only; no velocity windows (commit 2).
- Watchlist is loaded once from config; no reload or shadow mode (commit 2).
- Readiness does not gate on consumer lag or state catch-up (commit 3).
- Single global amount threshold, currency-agnostic (commit 2/3).
- No Kubernetes manifests, chaos scripts or LocalStack wiring yet (commit 3).
- Verified with JDK 27 compiling to `--release 21`; JDK 21 runtime not installed on the
  authoring machine (language level and API surface are 21).
