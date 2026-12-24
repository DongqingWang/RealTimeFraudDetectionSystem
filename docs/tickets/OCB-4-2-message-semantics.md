# OCB-4-2 — Message semantics, alerting, end-to-end latency, logging contract

**Status:** DONE · **Commit:** `2eb472d` · **Depends on:** OCB-4-1 (`ee4f0bb`), OCB-4-7 (engine)

## Objective
Make the pipeline correct under Kafka realities (duplicates, poison, late events,
changing rules) **and** close the assignment's "notify (log, alert)" and
"integration tests verify message queue **and logging**" requirements.

## Binding design decisions (do not re-litigate; record deviations with reasons)
1. **Dedup**: in-memory Caffeine cache keyed by `txnId`, TTL 24h, checked before rule
   evaluation; a duplicate produces **no second decision, no second alert**. Durable
   dedup is out of scope (decision records are the audit trail; restart window accepted
   and listed as a limit).
2. **Retry + DLQ**: `DefaultErrorHandler` with `FixedBackOff` (2 retries, 500ms) and
   `DeadLetterPublishingRecoverer` → `fraud.transactions.dlq` (headers carry original
   topic/partition/offset + exception message). After DLQ publish, commit — never stall.
3. **Event time**: watermark = max(`occurredAt`) − allowed lateness (30s, config).
   A record past its watermark **must not mutate the original decision**; publish a
   **correction decision** with `correctionOf = <original decisionId>`,
   `correction = true`. Append-only; history is never rewritten.
4. **Watchlist reload**: scheduled loader (URI or file, default `classpath:watchlist.csv`),
   version = content-hash prefix. Reload failure keeps the previous snapshot at WARN —
   **never an empty list** (failing open to "nobody is watchlisted" is forbidden).
5. **Shadow mode**: already implemented per-node in OCB-4-7 (`shadow: true` in the rule
   YAML ⇒ hit recorded, not scored). This ticket only uses it for the new stateful
   nodes during their rollout; no property-based shadow list is needed.
6. Stateful rules (velocity) **register into the OCB-4-7 `NodeTypes` registry** and
   receive their state through the node compile/evaluate step (`RuleState`: dedup view
   + watermark). Do not reintroduce a parallel RuleSet abstraction.
7. **Alerting (requirement 1c)**: new `AlertNotifier` interface whose default
   implementation (a) publishes REVIEW/BLOCK decisions to topic `fraud.alerts`
   (key = accountId — this is the case-intake / "handling" handoff) and (b) increments
   Micrometer counter `fraud_alerts_total{outcome,rule}`. APPROVE never alerts.
   Alerting happens **after** the dedup gate, so duplicates cannot double-alert.
   Decisions keep logging at INFO; alerts additionally log at WARN with marker
   `FRAUD_ALERT`.
8. **End-to-end latency (requirement 3a)**: `Decision` gains `e2eLatencyMs` computed from
   the consumer record timestamp (producer-side CreateTime) to `decidedAt`. If the record
   timestamp is absent/zero, fall back to ingest wall clock and set `latencySource`.
   The existing `latencyMs` remains the internal rule-evaluation breakdown.

## Acceptance criteria (each an automated test)
- [ ] Same `txnId` twice → exactly one decision **and exactly one alert**
      (`MessageSemanticsIT.duplicateDeliveryProducesSingleDecisionAndSingleAlert`).
- [ ] Malformed record → on `fraud.transactions.dlq` with failure headers after exactly
      2 retries; next valid record on the partition still decided
      (`MessageSemanticsIT.poisonRecordGoesToDlqWithoutStallingPartition`).
- [ ] Late record → original decision unchanged + correction with `correctionOf`
      (`MessageSemanticsIT.lateEventEmitsCorrectionNotRewrite`).
- [ ] Watchlist change → new version in next decision; loader failure keeps old version
      (`WatchlistReloadTest`).
- [ ] Shadow hit → outcome unchanged, `shadow=true`
      (`MessageSemanticsIT.shadowRulesDoNotAffectOutcome`).
- [ ] **Logging contract (requirement 4b)**: Logback `ListAppender` on the decision logger
      asserts a BLOCK decision emits exactly one WARN `FRAUD_ALERT` event containing
      txnId, outcome and matched rule ids, and an APPROVE emits none
      (`DecisionLoggingIT.fraudulentDecisionEmitsStructuredAlertLog`).
- [ ] `e2eLatencyMs` present and ≥ 0 on every decision in the flow IT.
- [ ] OCB-4-1 tests green, assertions unmodified.

## Verification
```
mvn verify
```

## Definition of done
All acceptance tests green; `docs/architecture.md` §2/§3/§6 updated, "as of" sha set;
BOARD row updated.

## Known traps
- Dedup gate must precede **both** publishing and alerting.
- DLQ and alerts topics must be added to `KafkaTopics`.
- Record timestamp requires producer `CreateTime` (default); if a future producer sets
  LogAppendTime the semantics of `e2eLatencyMs` change — state this in the field javadoc.
- Watermark is single in-process while listener concurrency = 1; raising concurrency
  requires per-partition watermarks (follow-up, not this ticket).

## Deviations recorded at implementation (`2eb472d`)
- **Correction semantics concretized**: `correctionOf` anchors to the latest prior
  decisionId of the same account; the correction record is the late txn's own decision
  (additive). Earlier decisions are never mutated. This preserves the ticket wording
  ("correction with correctionOf=<original decisionId>") where "original" means the
  decision whose account context was incomplete without the late event.
- **Shadow mode** is delivered as the per-node YAML flag from OCB-4-7 (`shadow: true`),
  verified by `ShadowModeIT`; no property-based shadow list exists.
- Dedup uses a reserve/bind split (`DedupGate`) so the gate precedes evaluation,
  publishing and alerting without holding the decisionId before it exists.
