# OCB-4-4 — Cloud-services surface on LocalStack: SQS ingest, S3 audit, CloudWatch Logs, cloud appendix

**Status:** TODO · **Commit:** — · **Depends on:** OCB-4-3

## Objective
Close the assignment's literal cloud-service requirements without cloud spend, by
exercising **AWS APIs locally through LocalStack**: an SQS ingest path (the requirement
names SQS/Pub/Sub/Ali MS), an immutable S3 audit sink, and a CloudWatch Logs pipeline.
Also write the untested-but-reviewed cloud appendix for EKS/GKE/ACK.

## Binding design decisions
1. **Ingest abstraction**: introduce `TransactionSource` (start/stop + callback into
   `DecisionService`). The existing Kafka listener becomes `KafkaTransactionSource`
   (primary, justified by replayability). Add `SqsTransactionSource`
   (spring-cloud-aws `@SqsListener`) gated by `fraud.ingest.sqs.enabled=false` default.
   Both sources feed the same pipeline; **dedup from OCB-4-2 makes dual-source safe** —
   the same txnId arriving on both transports yields one decision (assert this).
2. **LocalStack**: added to `docker-compose.yml` (exact tag pinned and pulled).
   Services used: SQS, S3, CloudWatch Logs. `make up` provisions queue + bucket via a
   scripted init (idempotent).
3. **S3 audit sink**: scheduled job snapshots `fraud.decisions` to bucket `fraud-audit`;
   object key = `date/sha256.json`; bucket versioning on; objects written once, never
   updated or deleted by the job. This is the immutable-archive story.
4. **Logging pipeline (requirement 3b)**: Fluent Bit DaemonSet manifest tails container
   stdout → CloudWatch Logs endpoint (LocalStack), log group `/fraud/detector`.
   Structured ECS JSON from the app is the contract; the agent is swappable per provider
   (see cloud appendix).
5. **Cloud appendix** (`docs/cloud-appendix.md`): per-provider deltas, each explicitly
   marked **UNTESTED (no budget)**: EKS (IRSA for secrets/S3, CloudWatch agent or Fluent
   Bit, MSK vs self-hosted Kafka), GKE (Workload Identity, GKE logging agent, Pub/Sub
   variant), ACK (RRSA, SLS Logtail, Ali MS variant). Includes the one-line swaps for
   bootstrap servers, log endpoint and secret source.
6. SQS queue semantics differ from Kafka (no replay, no partition ordering): document
   that the SQS path is a **compliance/demo surface**, and that state which needs
   ordering (watermarks) is only guaranteed on the Kafka path; the SQS path therefore
   runs with `fraud.rules.stateless-only=true` guard or documents the limitation
   explicitly — decide in implementation and record the choice here.

## Acceptance criteria
- [ ] `make up` provisions LocalStack SQS queue + S3 bucket idempotently.
- [ ] `SqsSourceIT` (Testcontainers LocalStack): publish 3 txns to the SQS queue →
      3 decisions on `fraud.decisions` with expected outcomes.
- [ ] Dual-source IT: same txnId on Kafka and SQS → exactly one decision, one alert.
- [ ] After a demo run, `fraud-audit` bucket contains exactly one snapshot object per
      run; re-running never mutates prior objects (assert by listing versions).
- [ ] After `make deploy-kind`, Fluent Bit pods Running and LocalStack CloudWatch Logs
      contains events for group `/fraud/detector` (assert via awscli against LocalStack).
- [ ] `docs/cloud-appendix.md` exists with the three provider sections, each headed
      "UNTESTED — no cloud budget".

## Verification
```
make test
make up && make demo
# then the LocalStack assertions in tools/verify-cloud-surface.sh
```

## Definition of done
README deploy section covers LocalStack services for real; architecture.md gains the
`TransactionSource` abstraction and audit sink in §2, cloud logging row → current in §6;
BOARD updated.

## Known traps
- spring-cloud-aws version must align with Boot 4 — verify against its release notes
  before committing; if incompatible, use the plain AWS SDK v2 `SqsClient` with a
  long-poll loop instead (simpler, fewer moving parts, still satisfies the requirement).
- LocalStack CloudWatch Logs support is partial; if the Fluent Bit output plugin fights
  it, fall back to writing via the `put-log-events` API from a sidecar and record the
  deviation in this ticket.
- SQS visibility timeout must exceed worst processing time or records redeliver —
  dedup absorbs it, but the DLQ/retry story differs from Kafka's; document.
