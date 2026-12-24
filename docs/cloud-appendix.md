# Cloud appendix — running the same manifests on real clouds

**UNTESTED — no cloud budget.** Everything below is a reviewed diff against the kind +
LocalStack setup plus a written runbook, not an executed deployment. The manifests are
provider-neutral; only the integration points below change.

## Integration points and one-line swaps

| Point | Local (tested) | Swap for real cloud |
|---|---|---|
| Broker | in-cluster Redpanda StatefulSet | `KAFKA_BOOTSTRAP_SERVERS` → MSK / self-hosted Kafka; delete `k8s/05-redpanda.yaml` |
| Managed queue | LocalStack SQS via `AWS_ENDPOINT_URL` | drop `AWS_ENDPOINT_URL`; use IRSA/Workload Identity/RRSA credentials instead of static keys |
| Audit object store | LocalStack S3 `fraud-audit` | real bucket + bucket policy; keep versioning + write-once keys |
| Log pipeline | **in-app `CloudWatchLogShipper`** (logback appender → batched PutLogEvents; a Fluent Bit DaemonSet was tried and rejected — findings in OCB-4-4) | same shipper, real endpoint/credentials via IRSA; drop `AWS_ENDPOINT_URL` |
| Inbound sync API | `port-forward svc/fraud-decision-api` (OCB-4-9) | ALB/Ingress + TLS + WAF rate limiting (see runbook step 8) |
| Image | `fraud-detector:local`, `imagePullPolicy: Never` (kind load) | push to ECR/GAR/ACR; real image ref, `imagePullPolicy: IfNotPresent` |

## AWS EKS runbook — UNTESTED, written not executed

Estimated burn while validating: ~USD 0.2–0.4/h (2× t3.medium + MSK single-broker dev
config + NLB/ALB + CW ingestion). Teardown is step 10 — run it the same day.

Recommended layout: keep `k8s/` as the kustomize **base**; add `overlays/eks/` that
patches only what this runbook lists (image ref, serviceAccountName, drop
05-redpanda/80-localstack/86-netpol-cloud/65-metrics-server, ALB annotations). No
manifest forks.

1. **Tooling & cluster.** `eksctl create cluster --name fraud --region <region>
   --node-type t3.medium --nodes 2 --nodes-min 2 --nodes-max 4 --with-oidc`
   (`--with-oidc` is required for IRSA). EKS ships metrics-server as a managed add-on —
   `k8s/65-metrics-server.yaml` is kind-only, do not apply it here.
2. **IAM via IRSA (no static keys).** One service account per role, both bound to the
   same policy: `eksctl create iamserviceaccount --cluster fraud --namespace fraud
   --name fraud-detector --attach-policy-arn arn:aws:iam::<acct>:policy/fraud-detector
   --approve` (repeat for `fraud-decision-api`). Policy least-privilege:
   `sqs:GetQueueUrl,ReceiveMessage,DeleteMessage` on the one queue ARN;
   `s3:PutObject,GetBucketVersioning,PutBucketVersioning` on the audit bucket ARN;
   `logs:CreateLogGroup,CreateLogStream,PutLogEvents` on
   `arn:aws:logs:*:*:log-group:/fraud/detector*`. Then set `serviceAccountName` in both
   deployments and delete the static `AWS_ACCESS_KEY_ID/SECRET` entries from
   `fraud-cloud-config` (the yml already reads env with `test` defaults — on EKS the
   SDK picks up IRSA when the env vars are absent).
3. **Broker = MSK.** Create a dev-size cluster (kafka.m5.large ×1 for validation,
   ×3 for anything real); IAM auth or SASL/SCRAM. Security groups: MSK ↔ EKS node SG
   both directions on 9092/9094/9098. Create topics with the app's own topology
   (`fraud.transactions/decisions/alerts` + `.dlq`, partitions ≥ 3, RF=3,
   `min.insync.replicas=2`). Point `KAFKA_BOOTSTRAP_SERVERS` in the ConfigMap at the
   MSK bootstrap string; drop `k8s/05-redpanda.yaml`.
4. **Real S3 + CloudWatch.** `aws s3api create-bucket` (versioning is enabled by the
   audit job on first run — keep it; add a bucket policy denying non-TLS access).
   `aws logs create-log-group --log-group-name /fraud/detector` +
   `put-retention-policy --retention-in-days 30` (the shipper creates streams; retention
   must be set once out-of-band or CW keeps logs forever). Do not apply
   `k8s/80-localstack.yaml`; keep `SQS_INGEST_ENABLED/AUDIT_ENABLED/CW_LOGS_ENABLED=true`
   with **no** `AWS_ENDPOINT_URL` — that single env var is the only local/real switch
   in `AwsClients`.
5. **Workloads.** `kubectl apply -k overlays/eks/` covering 00-namespace, 10-configmap
   (bootstrap patched), 20-secret (non-AWS values only), 30-deployment,
   35-decision-api, 50-pdb, 55-netpol, 60-hpa. **Netpol caveat:** the default VPC CNI
   only enforces NetworkPolicy with the network-policy add-on enabled (or Calico) —
   otherwise 55-netpol is a silent no-op; also extend its ingress ipBlocks from kind's
   `172.18.0.0/16` to the VPC CIDR (probes now come from VPC addresses).
6. **Autoscaling.** Nodes: Karpenter or cluster-autoscaler. Workload: KEDA via its
   official helm chart (no mirror needed off the authoring network); apply
   `k8s/70-scaledobject.yaml` with the MSK bootstrap + auth metadata per KEDA's kafka
   scaler docs; skip 60-hpa for the detector (KEDA owns it). Keep
   `fraud-decision-api-cpu` HPA — different workload, no conflict with the webhook.
7. **Image.** `docker build -t <acct>.dkr.ecr.<region>.amazonaws.com/fraud-detector:<sha>
   . && docker push`; overlay patches the image ref and `imagePullPolicy: IfNotPresent`.
   Tag with the git sha, not `latest` (reproducible rollbacks; matches the audit-trail
   posture).
8. **Inbound for the sync API.** AWS Load Balancer Controller + an ALB Ingress for
   `svc/fraud-decision-api`: internal-facing by default (callers are your own services);
   ACM cert + TLS listener; WAF rate-based rule as the edge limiter **on top of** the
   in-app `ApiAdmission` (edge sheds floods, app sheds beyond its SLA budget — two
   different jobs). Health check path `/actuator/health/readiness` (already correct:
   the api role's lag indicator short-circuits UP).
9. **Evidence pass (mirrors the local chain).** `kubectl rollout status` both roles →
   curl a decision through the ALB (expect 200 + `X-Decision-Id`; replay →
   `X-Dedup-Replay: true`) → CW Insights query on `/fraud/detector` returns the decision
   line → S3 shows write-once audit objects (1 version/key) → chaos: `kubectl delete pod`
   (restart class) and terminate an instance (node class) under a datagen stream, assert
   lost=0 dup=0 with the same manifest diff → KEDA scales on a manufactured lag.
   Record every number in a run summary the way `tools/loadtest/results/` does.
10. **Teardown (same day).** `eksctl delete cluster --name fraud`; delete MSK cluster;
    empty + delete the S3 bucket (versioned buckets need
    `aws s3api delete-objects` on noncurrent versions first); delete CW log group,
    IAM policies/roles, ECR repo, and any ALB the controller left behind. Verify the
    bill returns to ~0 the next day.

## GCP GKE — UNTESTED
- Credentials: Workload Identity (KSA → GSA) for Pub/Sub + GCS + Cloud Logging.
- Queue: replace `SqsTransactionSource` with a Pub/Sub pull subscription source behind
  the same `TransactionSource` interface (the interface exists precisely for this swap).
- Audit: GCS bucket with object versioning; `DecisionAuditSnapshotJob` needs a GCS client
  variant (same write-once key scheme).
- Logging: the in-app shipper is CW-specific; on GKE prefer stdout + native collector
  (the shipper self-disables without `CW_LOGS_ENABLED`).
- Ingress: GKE Gateway/Ingress + Cloud Armor rate limits for the sync API role.

## Alibaba ACK — UNTESTED
- Credentials: RRSA (RAM Roles for Service Accounts).
- Queue: Alibaba Message Service (MNS/SMQ) or Kafka (Ali) behind `TransactionSource`.
- Audit: OSS bucket with versioning.
- Logging: SLS Logtail DaemonSet (native) reading stdout; keep ECS JSON; CW shipper off.
- Ingress: ALB Ingress (Ali) + WAF for the sync API role.

## What must NOT change per provider
- Decision record schema, dedup/watermark/correction semantics, alerting contract,
  audit key scheme (`audit/date/ts-sha.jsonl`, write-once, versioned bucket),
  probe semantics (readiness = lag+freshness, liveness broker-free), sync API contract
  (200/400/404/409/503 + replay headers), role split (detector vs decision-api).
These are the graded invariants; providers are interchangeable transports around them.
