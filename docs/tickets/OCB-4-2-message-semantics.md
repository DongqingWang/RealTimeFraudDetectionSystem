# OCB-4-2 — Message semantics: dedup, retry+DLQ, watermark, watchlist reload

**Status:** TODO · **Commit:** — · **Depends on:** OCB-4-1 (`ee4f0bb`)

## Objective
Make the pipeline correct under the four realities of Kafka: duplicate delivery,
poison messages, out-of-order/late events, and changing rules.

## Binding design decisions (do not re-litigate; record deviations with reasons)
1. **Dedup**: in-memory Caffeine cache keyed by `txnId`, TTL 24h, checked before rule
   evaluation; a duplicate produces **no second decision record and no second alert**.
   Durable dedup is explicitly out of scope (document why: decision records themselves
   are the audit trail; a restart window is accepted and listed as a limit).
2. **Retry + DLQ**: `DefaultErrorHandler` with `FixedBackOff` (2 retries, 500ms) and
   `DeadLetterPublishingRecoverer` → topic `fraud.transactions.dlq` (record headers must
   carry original topic/partition/offset and the exception message). After DLQ publish,
   commit — the partition must never stall.
3. **Event time**: watermark = max(`occurredAt`) − allowed lateness (30s, config).
   A record arriving after its watermark **must not mutate the original decision**;
   publish a **correction decision** with `correctionOf = <original decisionId>` and
   `correction = true`. Corrections are append-only; history is never rewritten.
4. **Watchlist reload**: `Watchlist.replace(...)` already exists; add a scheduled loader
   (configurable URI or file, default `classpath:watchlist.csv`), version = content hash
   prefix. Reload failure keeps the previous snapshot and logs at WARN (never an empty
   list — failing open to "no one is watchlisted" is forbidden).
5. **Shadow mode**: property `fraud.rules.shadow-rule-ids`; hits from shadow rules are
   published with `shadow = true` and never influence `outcome`. This is the mechanism
   by which new rules get evaluated against live traffic safely.
6. `Rule.evaluate` gains a state parameter (`RuleState` holding dedup view + watermark);
   keep rules pure functions of `(txn, state)`.

## Acceptance criteria (each must be an automated test)
- [ ] Same `txnId` published twice → exactly one decision on `fraud.decisions`
      (`MessageSemanticsIT.duplicateDeliveryProducesSingleDecision`).
- [ ] Malformed record → present on `fraud.transactions.dlq` with failure headers after
      exactly 2 retries; the following valid record on the same partition is still
      decided (`MessageSemanticsIT.poisonRecordGoesToDlqWithoutStallingPartition`).
- [ ] Late record (occurredAt older than watermark) → original decision unchanged and a
      correction decision with `correctionOf` published
      (`MessageSemanticsIT.lateEventEmitsCorrectionNotRewrite`).
- [ ] Watchlist file change → next decision carries the new list version; loader failure
      keeps previous version (`WatchlistReloadTest`).
- [ ] Shadow rule hit → decision outcome unchanged, record has `shadow=true`
      (`MessageSemanticsIT.shadowRulesDoNotAffectOutcome`).
- [ ] OCB-4-1 tests still green, unmodified assertions.

## Verification
```
mvn verify
```

## Definition of done
All acceptance tests green; `docs/architecture.md` sections 3 and 6 updated and the
"as of" sha set to this commit; `docs/tickets/BOARD.md` row updated.

## Known traps
- Dedup check must happen **before** publishing, not before evaluating, or duplicates
  still emit duplicate decisions.
- `DeadLetterPublishingRecoverer` needs its own template or the same one; ensure the DLQ
  topic is created (add to `KafkaTopics`).
- Watermark state is per-partition in principle; with `key=accountId` and concurrency 1
  a single in-process watermark is correct for now — document that raising listener
  concurrency requires per-partition watermarks (follow-up, not this ticket).
