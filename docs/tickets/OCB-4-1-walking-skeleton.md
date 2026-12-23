# OCB-4-1 — Walking skeleton

**Status:** DONE · **Commit:** `ee4f0bb` · **Depends on:** —

## Objective
Prove the pipeline end to end with the smallest honest implementation: consume
transactions, apply versioned rules, publish explainable decisions.

## Delivered
- `fraud.transactions` → manual-ack listener → `RuleSet` → `fraud.decisions`
  (immutable records, keyed by accountId).
- Rules: `R-AMOUNT-01` (strictly-above threshold), `R-WATCHLIST-01` (snapshot list).
- Decision records carry `matchedRules` (id/version/evidence), `ruleSetVersion`,
  `latencyMs`, `decidedAt`.
- Actuator health/liveness/readiness probes enabled (plain semantics for now).
- `SyntheticSource` demo traffic, gated by `fraud.demo.source.enabled`.

## Verification (passed)
```
mvn verify
# RuleSetTest: 7/7 (boundary cases included)
# FraudDetectionFlowIT: 1/1 (EmbeddedKafka; 4 txns → exactly one decision each,
#   outcomes APPROVE/REVIEW/BLOCK/APPROVE as specified)
```

## Deviations discovered while implementing (recorded for future tickets)
- Spring Boot 4 split autoconfiguration: Kafka needs `spring-boot-starter-kafka`,
  JSON needs `spring-boot-starter-json`, which brings **Jackson 3**
  (`tools.jackson.databind.ObjectMapper`, unchecked exceptions, java.time built in).
  Annotations remain `com.fasterxml.jackson.annotation`.
- EmbeddedKafka provides a real broker without Docker; keep it as the CI path even
  after Docker-based infra exists (OCB-4-3).

## Handed over as known limits
dedup (OCB-4-2), retry+DLQ (OCB-4-2), watermark/corrections (OCB-4-2), watchlist reload
+ shadow (OCB-4-2), lag-gated readiness + k8s + LocalStack + chaos (OCB-4-3),
measurement (OCB-4-4).
