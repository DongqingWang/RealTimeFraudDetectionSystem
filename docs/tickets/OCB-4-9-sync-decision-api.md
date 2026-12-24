# OCB-4-9 — Synchronous decision API (facade over the same engine)

**Status:** DONE · **Commit:** see BOARD · **Origin:** user question "client 想同步获得检查结果怎么办" (2026-12-25)

## Objective
Give a client that cannot wait for the async chain an inline decision:
`POST /api/v1/decisions` runs the **same** dedup→rules→publish path as the Kafka
listener and returns the `Decision` JSON in the response, while the decision still
lands on `fraud.decisions` (+ alerts) so the audit chain is identical for both paths.

## Binding design decisions
1. **No second engine.** The controller is a thin adapter over `TransactionProcessor`
   (the transport-independent pipeline). Sync and MQ paths share the in-process
   `DedupGate`, so the same `txnId` arriving over both transports on the same pod
   yields exactly one decision.
2. **Idempotent replay.** New `RecentDecisions` bounded cache (Caffeine, 50k entries,
   1h TTL) written by `TransactionProcessor` for every decision (all transports).
   A duplicate POST returns the original decision with `X-Dedup-Replay: true`;
   if the decision has been evicted, 409 with the txnId (the decision remains
   retrievable from the audit chain). `GET /api/v1/decisions/{txnId}` serves the
   same cache (200/404) for polling clients.
3. **Admission control, not queueing.** `ApiAdmission` = bounded semaphore
   (`fraud.api.max-concurrent`, default 64) with `tryAcquire(fraud.api.acquire-timeout-ms,
   default 50ms)`; saturation → **503 + `Retry-After: 1`** + `fraud_api_rejected_total`.
   Admitted requests are timed into `fraud_api_seconds`. Rationale: the sync contract
   is a latency SLA; queueing past the budget breaks it, so shed load instead.
   No TimeLimiter: the fast path has no I/O (in-memory rules; publish is async), so
   there is nothing external to time out. Add one when enrichment calls arrive.
4. **Boundary validation only.** 400 on unparsable JSON or missing `txnId`/`accountId`;
   no bean-validation framework for two fields.
5. **Role split via `fraud.ingest.kafka.enabled`** (default true):
   - `false` = *decision-api role*: `TransactionListener` and `ConsumerWatchdog` are not
     created (`@ConditionalOnProperty`); `LagReadinessIndicator` stays registered (the
     readiness group names it) but short-circuits UP with detail
     `kafka-listener-disabled`. Rationale: lag-gated readiness would pull API pods out
     of the Service exactly when the stream backlog peaks — wrong signal for a
     request-driven role.
   - New `k8s/35-decision-api.yaml`: Deployment `fraud-decision-api` (same image,
     `FRAUD_INGEST_KAFKA_ENABLED=false`, same probes/securityContext), Service,
     and a **CPU** HPA (min 2 / max 4, 70%) — for a request-driven role CPU finally
     is the right primary signal. Netpol: node-subnet ingress on 8080 (probes +
     port-forward), egress to redpanda (decisions/alerts publish) + DNS.
6. **Documented limitation (not silently accepted).** `DedupGate`/`RecentDecisions` are
   per-pod: a replay that lands on a different replica (no sticky routing) can produce
   a second decision. Production fix = key-affinity routing on `accountId` or a shared
   store (Redis / DB unique index on `txnId`); both are out of scope for this repo and
   stated in README + architecture.
7. **No PAN anywhere** (unchanged); the API accepts the same `Transaction` record,
   `cardToken` only.

## Acceptance (testable)
- [x] `DecisionApiIT` (RANDOM_PORT + EmbeddedKafka):
  - POST over-threshold txn → 200, outcome REVIEW, decision appears on `fraud.decisions`;
  - replay same txnId → 200, identical `decisionId`, `X-Dedup-Replay: true`, and exactly
    one decision for it on the topic;
  - dual path: POST txnId=X, then Kafka-send the same X → exactly one decision for X;
  - malformed body → 400; missing txnId → 400;
  - admission: with `fraud.api.max-concurrent=3`, drain 3 permits → POST returns 503
    with `Retry-After` → release → POST succeeds;
  - GET lookup: known txnId → 200 same decision; unknown → 404.
- [x] `ApiAdmissionTest` (unit): saturation/release semantics + rejected counter.
- [x] `fraud.ingest.kafka.enabled=false` boots without listener/watchdog and readiness
  is UP (asserted in the IT via a second context or property-driven test).
- [x] `mvn clean verify` green; product jar still free of datagen/demo/loadtest entries.
- [x] `make deploy-kind` wired for both roles (manifests applied + rollout verified on
  the live audit cluster; full deploy-kind not re-run end-to-end). `kubectl -n fraud get
  hpa`: `fraud-decision-api-cpu 2%/70% (min2/max4)` + `fraud-detector-cpu 7%/70%` — both
  targets visible (metrics-server).
- [x] README: sync API section (curl example, semantics table 200/400/404/409/503,
  idempotency + cross-pod limitation); architecture: facade row + role split;
  BOARD: row + verification.

## Verification
```
mvn clean verify                     # unit + IT incl. DecisionApiIT
make deploy-kind                     # both roles + HPAs
kubectl -n fraud port-forward svc/fraud-decision-api 18080:8080
curl -s -XPOST localhost:18080/api/v1/decisions -H 'content-type: application/json' \
  -d '{"txnId":"demo-1","accountId":"acct-watch-1","amountMinor":750000,"currency":"USD",
       "merchantId":"m","countryCode":"US","channel":"card","occurredAt":"2026-12-25T00:00:00Z",
       "cardToken":"tok"}'
```

## Measured results (live audit cluster, 2026-12-25)
- POST watchlisted acct @750000 minor → 200 **BLOCK score 90** (amount:cfg 60 +
  watchlist:wl-25574f15 90, evidence strings included), `latencyMs=2 e2eLatencyMs=4`.
- Replay same txnId → 200, **identical decisionId**, `X-Dedup-Replay: true`.
- GET `/api/v1/decisions/live-demo-1` → 200; unknown txnId → 404; malformed body → 400.
- Build: `mvn clean verify` green — 20 unit (+2) / 16 IT runs (+7, 3 skipped);
  jar tooling entries 0; DecisionController/ApiAdmission/RecentDecisions in the jar.
- Crash found and fixed during cluster bring-up: the api role inherited
  `SQS_INGEST_ENABLED=true` from the shared cloud ConfigMap while the new netpol had no
  LocalStack egress → `sqsTransactionSource` init timed out → CrashLoop. Fix (the
  semantically right one): the api role overrides `SQS_INGEST_ENABLED=false` and
  `AUDIT_ENABLED=false` (stream role owns ingestion + S3 audit drain); CW log shipping
  stays on, and 86-netpol-cloud now admits `fraud-decision-api` egress/ingress to
  LocalStack for it.
