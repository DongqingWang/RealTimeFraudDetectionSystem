# Architecture — fraud-detector

Living document. Updated at every commit; the "as of" marker below must always point at the
latest commit that changed the system.

**As of commit:** `ee4f0bb` (OCB-4-1)

## 1. System context

```
producer (payment rail / demo source)
        │  fraud.transactions   key = accountId
        ▼
┌───────────────────────────────────────────────┐
│ fraud-detector (Spring Boot 4, Java 21)       │
│                                               │
│  TransactionListener   manual ack, commit     │
│        │               AFTER processing       │
│        ▼                                      │
│  DecisionService ── RuleSet (versioned)       │
│        │                ├ R-AMOUNT-01         │
│        │                └ R-WATCHLIST-01      │
│        ▼                                      │
│  DecisionPublisher                            │
└───────────────────────┬───────────────────────┘
                        │  fraud.decisions   key = accountId
                        ▼
        downstream (case management, audit archive — OCB-4-3)
```

## 2. Components

| Component | Responsibility | Notes |
|---|---|---|
| `TransactionListener` | consume, deserialize, drive decision, commit offset | at-least-once; dedup lands in OCB-4-2 |
| `RuleSet` | evaluate all rules, aggregate score → outcome | versioned via `fraud.rules.rule-set-version` |
| `Watchlist` | immutable snapshot behind `AtomicReference` | hot path never blocks; reload in OCB-4-2 |
| `DecisionService` | score → `Decision`, measure latency, publish | single serialization point for the decision |
| `DecisionPublisher` | write decision record, keyed by accountId | per-account ordering for downstream |
| `SyntheticSource` | demo/verification traffic, gated by property | disabled by default |

## 3. Message semantics (current)

- Delivery: **at-least-once** (manual ack after processing). Effectively-once decisions require
  the txnId dedup of OCB-4-2.
- Ordering: per-account (partition key = accountId). No cross-account ordering guarantee, none needed.
- Failures: malformed record is logged and committed (head-of-line protection); bounded retry +
  DLQ in OCB-4-2.
- Time: processing-time only. Event-time watermark + late corrections in OCB-4-2.

## 4. Decision model

`score = max(rule hit scores)`; bands from config: `>= block-score → BLOCK`,
`>= review-score → REVIEW`, else `APPROVE`.
Every decision carries `matchedRules` (id + version + evidence), `ruleSetVersion`,
`latencyMs`, `decidedAt` — decisions must be explainable to customers, regulators and
future engineers, not just machine-readable.

## 5. Configuration surface

See README "Configuration". All thresholds are externalized; nothing security-relevant
is in git (no secrets exist yet; OCB-4-3 introduces Secret handling).

## 6. Quality attributes — current vs target

| Attribute | Now (`ee4f0bb`) | Target | Ticket |
|---|---|---|---|
| Correctness under duplicates | not protected | dedup on txnId | OCB-4-2 |
| Poison-message isolation | log+commit | retry → DLQ | OCB-4-2 |
| Late/out-of-order events | ignored | watermark + corrections | OCB-4-2 |
| Rule change safety | restart only | hot reload + shadow mode | OCB-4-2 |
| Availability | single process | K8s, PDB, cross-AZ, KEDA on lag | OCB-4-3 |
| Readiness semantics | context-up | lag + LastContact gated | OCB-4-3 |
| Audit durability | topic only | S3 (LocalStack) archive, immutable | OCB-4-3 |
| Failure evidence | none | chaos scripts with loss/dup/recovery assertions | OCB-4-3 |
| Performance evidence | none | measured load test with stated environment | OCB-4-4 |

## 7. Evolution map

- **OCB-4-2** adds the stateful layer (dedup store, retry/DLQ, watermark) — the `Rule`
  interface gains a state parameter; keep rules pure functions of (txn, state).
- **OCB-4-3** moves deployment to kind + LocalStack and adds the control plane
  (probes, PDB, KEDA, netpol) plus chaos evidence.
- **OCB-4-4** adds measurement (load test, metrics) and finalizes docs.

Deliberate non-goals: ML models, inline authorization-path decisions, multi-region,
service mesh. The assignment asks for simple rule-based detection; complexity that does
not buy a graded property is a defect here.
