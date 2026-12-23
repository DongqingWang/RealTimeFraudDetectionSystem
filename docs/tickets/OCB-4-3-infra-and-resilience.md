# OCB-4-3 — Cluster & resilience: kind manifests, probe semantics, visible HPA, chaos evidence

**Status:** TODO · **Commit:** — · **Depends on:** OCB-4-2

## Objective
Deliver the graded Kubernetes story (Deployment / Service / HPA, high availability) and
the resilience evidence almost nobody submits: executable failure injection with
assertions. Broker here is Redpanda in docker compose; **LocalStack services belong to
OCB-4-4 — keep this ticket free of them.**

## Binding design decisions
1. **Compose**: Redpanda single node, **exact image tag pinned and verified by a real
   `docker pull` before commit**. `make up` / `make down`.
2. **Autoscaling — an HPA object must be visible to a literal grader**: KEDA
   `ScaledObject` on consumer lag (it materializes an HPA object) **plus** a baseline
   CPU HPA manifest. Acceptance asserts `kubectl get hpa` is non-empty. Document the
   division: lag is the correct signal for queue consumers; the CPU HPA is a floor,
   not the primary. `maxReplicaCount` ≤ partition count; document the mapping.
3. **Probes**: readiness = context up **and** lag ≤ threshold **and** `LastContact`
   fresh (a partitioned consumer reports lag 0 trivially — guard it). Liveness **never**
   includes lag or broker connectivity (killing a lagging pod removes a consumer and
   worsens everyone's lag). Custom `HealthIndicator`.
4. **Pod hygiene**: `preStop` sleep + `terminationGracePeriodSeconds` ≥ worst in-flight;
   graceful shutdown stops fetching, drains in-flight, commits, closes.
   `PodDisruptionBudget minAvailable: 1`; `topologySpreadConstraints` across zone labels;
   non-root, `readOnlyRootFilesystem`, default-deny `NetworkPolicy` with explicit allows;
   CPU/memory requests set (HPA needs a baseline).
5. **kind**: 3-node cluster with zone labels (`deploy/kind/cluster.yaml`);
   `make deploy-kind` applies everything and waits for rollout.
6. Secrets: none exist yet; when introduced use k8s `Secret` + gitignored examples,
   never literals in manifests.

## Deliverables
- `docker-compose.yml` (redpanda only); `Makefile`: `up`, `down`, `deploy-kind`,
  `chaos-restart`, `chaos-node`, `chaos-kafka`, `chaos-network`, `probe-semantics`.
- `k8s/`: namespace, deployment, service, pdb, netpol, hpa (baseline),
  keda scaledobject, configmap, secret example.
- `tools/chaos/*.sh`, `tools/chaos/assert.sh`, `tools/chaos/probe-semantics.sh`.

## Acceptance criteria (assertions, not descriptions)
- [ ] `make up && make run` processes demo traffic end to end on a reviewer machine.
- [ ] `make deploy-kind` → Running deployment; `kubectl get pdb,hpa,scaledobject`
      all non-empty; spread constraints visible in `kubectl get deploy -o yaml`.
- [ ] `chaos-restart` under synthetic flow: zero lost txnIds, zero duplicate decisions,
      recovery time printed and < 60s.
- [ ] `chaos-node` (drain/delete a kind node): PDB respected, no data loss, pods
      rescheduled across remaining zones.
- [ ] `chaos-kafka` (compose profile with 3 brokers, this test only): `acks=all` +
      `min.insync.replicas=2` hold; no loss.
- [ ] `probe-semantics`: readiness NotReady while lag is artificially held high,
      liveness Ready throughout.

## Verification
```
make test                 # CI path unchanged, no Docker needed
make up && make demo
make deploy-kind && make chaos-restart && make chaos-node
```

## Definition of done
README "How to deploy" cluster section becomes real (drop the "lands in" marker for the
cluster part); architecture.md §6 availability/readiness rows → current; BOARD updated.

## Known traps
- Verify the Redpanda tag by pulling it; never commit an unverified tag.
- KEDA in kind must point at the in-cluster Redpanda service, not an external bootstrap.
- Chaos scripts must be idempotent and clean up (no leaked pods/topics between runs).
- Deleting a kind node is slow; `chaos-node` must budget the reschedule window in its
  recovery-time assertion.
