# OCB-4-3 — Infra & resilience: compose, kind, LocalStack, probes, chaos evidence

**Status:** TODO · **Commit:** — · **Depends on:** OCB-4-2

## Objective
Deliver the deployment story the assignment grades (K8s HA, cloud-native logging) and
the resilience evidence almost nobody submits: executable failure injection with
assertions. No cloud spend: Redpanda + kind + LocalStack only.

## Binding design decisions
1. **Broker for local/demo**: Redpanda single node via `docker-compose.yml`
   (pin an exact image tag; verify it pulls before committing). EmbeddedKafka remains
   the CI path — compose is for humans and demos.
2. **Scaling**: KEDA `ScaledObject` on consumer lag, **not** HPA on CPU (CPU is the wrong
   signal for queue consumers). Keep an HPA only as fallback with a comment saying why
   it is not the primary. `maxReplicaCount` ≤ partition count; document the mapping.
3. **Probes**: readiness = context up **and** consumer lag ≤ threshold **and**
   `LastContact` fresh (a partitioned consumer reports lag 0 trivially — guard against
   that). Liveness must **never** include lag or broker connectivity (killing a lagging
   pod removes a consumer and worsens everyone's lag).
4. **Pod hygiene**: `preStop` sleep + `terminationGracePeriodSeconds` ≥ worst in-flight
   processing; graceful shutdown stops fetching, drains in-flight, commits, closes.
   `PodDisruptionBudget minAvailable: 1`; `topologySpreadConstraints` across zones;
   non-root, `readOnlyRootFilesystem`, default-deny `NetworkPolicy` with explicit allows.
5. **Audit sink**: LocalStack S3 bucket `fraud-audit`; a scheduled job snapshots
   decisions (object key includes date + content hash; objects written once, never
   updated). This is the "immutable archive" story for the grader.
6. **Logging**: structured JSON (ECS format) via property; no PAN/card data anywhere;
   document the CloudWatch/Cloud Logging swap as a one-line config change.
7. Secrets: none exist yet; when introduced use k8s `Secret` + `.gitignore`d examples,
   never literals in manifests.

## Deliverables
- `docker-compose.yml` (redpanda pinned, localstack), `Makefile` targets:
  `up`, `down`, `deploy-kind`, `chaos-restart`, `chaos-node`, `chaos-kafka`, `chaos-network`.
- `k8s/` manifests: namespace, deployment, service, pdb, netpol, keda scaledobject,
  configmap, secret example; `deploy/kind/cluster.yaml` (3 nodes, multi-AZ labels).
- `tools/chaos/*.sh` + `tools/chaos/assert.sh`.
- Custom `HealthIndicator` for lag+LastContact readiness.

## Acceptance criteria (assertions, not descriptions)
- [ ] `make up && make run` processes demo traffic end to end on a reviewer machine.
- [ ] `make deploy-kind` yields a Running deployment with PDB and spread constraints
      visible in `kubectl get pdb,deploy -o wide`.
- [ ] `chaos-restart`: while synthetic flow runs, kill the app pod; assertions pass:
      zero lost txnIds, zero duplicate decisions, recovery time printed and < 60s.
- [ ] `chaos-kafka`: stop one broker (compose profile with 3 brokers for this test only);
      producer `acks=all` + `min.insync.replicas=2` hold; no loss.
- [ ] Readiness goes NotReady when lag is artificially held above threshold, while
      liveness stays Ready (scripted proof in `tools/chaos/probe-semantics.sh`).
- [ ] LocalStack bucket contains one immutable snapshot per run; re-running does not
      mutate previous objects.

## Verification
```
make test          # CI path unchanged, no Docker needed
make up && make demo
make chaos-restart && make chaos-kafka
```

## Definition of done
README "How to deploy" sections for compose and kind are real (remove the
"lands in OCB-4-3" markers); architecture.md §6 rows for availability/readiness/audit
moved to "current"; BOARD updated with sha.

## Known traps
- Redpanda/Kafka tag must be verified by an actual `docker pull` before commit.
- KEDA needs metrics access to the broker; in kind use the KEDA kafka scaler with
  in-cluster Redpanda service, not external bootstrap.
- Chaos scripts must be idempotent and clean up (no leaked pods/topics between runs).
