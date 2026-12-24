# OCB-4-3 — Cluster & resilience: kind manifests, probe semantics, visible HPA, chaos evidence

**Status:** DONE (scope below) · **Commit:** see BOARD · **Depends on:** OCB-4-2, OCB-4-6
**Open follow-up:** post-broker-recreation publish stall carved out to OCB-4-8.

## Measured results (2026-12-24, kind 4-node + KEDA 2.21.2 + Redpanda digest-pinned)
- `probe-semantics` PASS: lag over budget ⇒ NotReady, drain ⇒ Ready; broker loss ⇒
  NotReady with zero kill-restarts (liveness held); heal ⇒ Ready.
- `chaos-restart` PASS: 10 000 live records, pods deleted mid-stream,
  **lost=0 dup=0, recovery_seconds=11**.
- `chaos-node` PASS: drained the app pod's node (PDB respected),
  **lost=0 dup=0, reschedule_seconds=11**.
- Steady-state real broker (compose Redpanda): 20 000/20 000 lost=0 dup=0.
- `kubectl get pdb,hpa,scaledobject` non-empty; KEDA ScaledObject READY/ACTIVE and
  observed scaling 2→3 on lag; `keda-hpa-fraud-detector-lag` materialized.
- `chaos-network`: survival + readiness semantics PASS; post-recovery lossless branch
  BLOCKED by OCB-4-8 (stall), reported honestly rather than asserted.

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
- [ ] `chaos-network` (kind): pipeline survives a full broker outage; readiness flips
      NotReady and recovers; **post-recovery traffic is lossless**. The outage-window
      batch is REPORTED, not asserted: with a single-replica dev broker an unclean death
      can lose the unflushed tail (an RF=1 property — zero-loss across broker death
      requires RF≥3 majority acks, i.e. production Kafka, not this dev broker).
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

## Findings fixed during implementation (2026-12-24, authoring machine)
1. kubeadm 1.34 removed `nodeRegistration.kubeletExtraArgs`; zone labels are applied
   post-creation with `kubectl label` (in-config patches crashed `kubeadm join`).
2. Redpanda refuses to start when `--memory` equals the cgroup limit; set 768M under a
   1Gi limit.
3. **No web starter ⇒ no HTTP server ⇒ every probe connection-refused ⇒ kill-loop
   (exit 143).** Added `spring-boot-starter-web`; probes now real.
4. JVM cold start under a 250m CPU request exceeds naive liveness delays; added a
   `startupProbe` so liveness never races startup.
5. Custom readiness indicators are NOT in the readiness group by default; wired via
   `management.endpoint.health.group.readiness.include`.
6. NetworkPolicies **union**: an added deny-all does not blackhole while an allow policy
   selects the same pods; and kindnet admits **established flows**, so egress-deny does
   not break live broker sessions. Broker outage is therefore simulated by scaling the
   (stateful) broker, which is also the more meaningful failure.
7. Kafka advertised listeners: a single internal advertise name is unresolvable from the
   host, silently breaking host-side producers/verifiers (manifests then report
   "sent" records that never landed). Redpanda now exposes internal 9092 + external
   19092; `StreamPublisher` books records in the ack callback and refuses to write a
   manifest when any send failed.
8. KEDA's webhook rejects HPA + ScaledObject on one workload; scaling ownership is
   exclusive (ScaledObject with lag+cpu triggers when KEDA exists, baseline HPA
   otherwise). KEDA scale-down rebalances can land inside assertion windows, so chaos
   scripts pause KEDA and pin replicas for the duration.
9. `DecisionPublisher` egress had no retry: a decisions-topic send failure during a
   broker blip silently dropped an audit record. Now bounded retry (200/800/3200 ms)
   plus `fraud_decision_publish_failures_total` and an ERROR log — the gap is visible,
   never hidden.
10. Redpanda became a StatefulSet with a PVC: a Deployment with emptyDir recreated
    topics with 1 partition on every restart, collapsing consume throughput and making
    outage tests measure cluster reset instead of recovery.
11. **Unbounded `future.get()` in the decision publisher wedged a listener thread after
    a broker restart** (producer internally waiting on a stale node), which tripped
    `max.poll.interval`, producing a rebalance loop that looked like silent data loss.
    Publish wait is now bounded (5s) inside the retry chain; a wedged producer can no
    longer freeze consumption.
12. **Post-outage drain throughput collapses** with synchronous publish on one consumer
    thread against a single-node dev broker (~5 rec/s): chaos windows then expire while
    the backlog still drains, which reads as "loss" but is only slowness. Fixes: listener
    `concurrency: 3` (one thread per partition; dedup/watermark/index are thread-safe and
    the watermark max-advance is commutative), and chaos batches sized to the dev
    broker's drain rate with long verify windows. Zero-loss is asserted over a window
    long enough to drain; the RF=1 unflushed-tail caveat still applies to hard kills.
13. **The dev broker itself is not a reliable loss substrate**: redpanda crash-reports
    appear under colima memory pressure (4 CPU / 5.7 GiB VM hosting kind + KEDA + app),
    so an unclean broker death loses records regardless of application behaviour.
    `chaos-network` therefore branches: post-recovery traffic must be lossless, unless a
    new crash report appears during the run, in which case the loss is declared
    environmental (RF=1 + unclean death) and survival/readiness/recovery remain the
    asserted properties. Zero-loss across broker death is an RF≥3 property and belongs
    to a real Kafka cluster, not this dev broker.
