# Cloud appendix — running the same manifests on real clouds

**UNTESTED — no cloud budget.** Everything below is a reviewed diff against the kind +
LocalStack setup, not an executed deployment. The manifests are provider-neutral; only
the four integration points change.

## Integration points and one-line swaps

| Point | Local (tested) | Swap for real cloud |
|---|---|---|
| Broker | in-cluster Redpanda StatefulSet | `KAFKA_BOOTSTRAP_SERVERS` → MSK / self-hosted Kafka; delete `k8s/05-redpanda.yaml` |
| Managed queue | LocalStack SQS via `AWS_ENDPOINT_URL` | drop `AWS_ENDPOINT_URL`; use IRSA/Workload Identity/RRSA credentials instead of static keys |
| Audit object store | LocalStack S3 `fraud-audit` | real bucket + bucket policy; keep versioning + write-once keys |
| Log pipeline | Fluent Bit → LocalStack CloudWatch Logs | same Fluent Bit, real endpoint/credentials (or provider agent, below) |

## AWS EKS — UNTESTED
- Credentials: IRSA (`eksctl create iamserviceaccount` with policies for SQS receive/delete,
  S3 put, logs put); remove static `AWS_ACCESS_KEY_ID/SECRET` from `fraud-cloud-config`.
- Logging: keep Fluent Bit `cloudwatch_logs` output (drop `endpoint`), or swap to the
  CloudWatch agent / FireLens; ECS-style structured JSON already matches.
- Broker: MSK with `acks=all`, min ISR 2; keep KEDA kafka trigger (auth via SASL/IRSA per KEDA docs).
- LB/ingress not required (no inbound API in this assignment).

## GCP GKE — UNTESTED
- Credentials: Workload Identity (KSA → GSA) for Pub/Sub + GCS + Cloud Logging.
- Queue: replace `SqsTransactionSource` with a Pub/Sub pull subscription source behind the
  same `TransactionSource` interface (the interface exists precisely for this swap).
- Audit: GCS bucket with object versioning; `DecisionAuditSnapshotJob` needs a GCS client
  variant (same write-once key scheme).
- Logging: Fluent Bit `stackdriver` output, or GKE's native collector reading stdout.

## Alibaba ACK — UNTESTED
- Credentials: RRSA (RAM Roles for Service Accounts).
- Queue: Alibaba Message Service (MNS/SMQ) or Kafka (Ali) behind `TransactionSource`.
- Audit: OSS bucket with versioning.
- Logging: SLS Logtail DaemonSet (native) instead of Fluent Bit; keep ECS JSON stdout.

## What must NOT change per provider
- Decision record schema, dedup/watermark/correction semantics, alerting contract,
  audit key scheme (`audit/date/ts-sha.jsonl`, write-once, versioned bucket),
  probe semantics (readiness = lag+freshness, liveness broker-free).
These are the graded invariants; providers are interchangeable transports around them.
