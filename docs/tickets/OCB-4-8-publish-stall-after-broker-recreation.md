# OCB-4-8 — Post-broker-recreation recovery latency + observer artifacts (from OCB-4-3 chaos)

**Status:** OPEN (narrowed) · **Loss question CLOSED 2026-12-24** · **Found by:** `chaos-network`

## Resolution of the loss question (closed)
`chaos-network` now PASSes end to end: outage-window batch 2000/2000 and post-recovery
probe 500/500, lost=0 dup=0, across a full broker recreation. There was never
application-level loss; the earlier "lost=" readings were two observer/environment
artifacts (evidence 5: dead `kubectl port-forward` tunnel; evidence 4: recovery latency
exceeding verify windows). Root-cause write-back complete.

## Symptom (measured, reproducible)
After the broker pod is recreated (sts scale 0→1), the app consumes **nothing for
~2–4 minutes**, then resumes at line rate (decision log intervals ~8 ms). During the
silent window, probes see ~0–10 decisions per minute; group lag stays positive; no
publish failures, no DLQ traffic, no broker crash reports, no listener "stopped" logs.

## Evidence chain (how the wrong hypotheses died)
1. "Records lost (RF=1 tail loss)" — refuted: the batch appears in `fraud.transactions`
   and later in `fraud.decisions`; group offsets reach log end.
2. "Producer wedged ~5 s per send" — refuted: post-recovery decision intervals are 8 ms;
   connection tuning (candidate A: idle/setup/reconnect backoffs) changed nothing.
3. "Listener container stopped" — refuted: no `Consumer stopped` logs; container threads
   alive in thread dumps (idle poll or processing).
4. What remains: **consumer/group recovery latency after broker recreation** — the
   client-side reconnect + coordinator rejoin + partition reassignment window is
   minutes, not seconds, in this environment (kind + colima + single-node redpanda).
5. **Observer-side artifact (final piece)**: `kubectl port-forward` does not survive
   target pod recreation. Host-side verify/gen clients kept using a dead tunnel after
   the outage, reporting seen=0 while in-cluster checks proved the records were
   consumed and decided at line rate. `chaos-network` now rebuilds the tunnel after
   recovery; earlier "lost=" numbers from this script are invalid.

## Impact
- `chaos-network` verify windows shorter than the recovery latency report false loss
  (seen=0 while the backlog simply has not been touched yet). Windows now cover it
  (idle 300 s, max-wait 900–1500 s).
- Real-world analogue: a broker roll would blind the detector for minutes; readiness
  does NOT catch this (lag > 0 but the indicator only gates traffic admission, and the
  group still looks STALE-stable once rejoined).

## Mitigations in place
- Verify/chaos windows sized past measured recovery latency.
- `chaos-network` rebuilds the port-forward tunnel after broker recovery (observer fix).
- `ConsumerWatchdog` (OCB-4-3) heals hard wedges (lag>0 + zero progress) and slow-publish
  bursts by resetting the producer factory and restarting listener containers.

## Open work (next session)
- [ ] Shorten recovery: tune consumer `session.timeout.ms` / `heartbeat.interval.ms` /
      `reconnect.backoff.max.ms` / `metadata.max.age.ms` and measure recovery latency
      with the standard probe (300 records, count decisions per 30 s bucket).
- [ ] Add a readiness-independent **recovery SLO metric**: time from broker Ready to
      first decision after an outage (chaos-network should print it).
- [ ] If recovery cannot be brought under ~60 s in this environment, document the
      environmental contribution (colima NAT + kube-proxy conntrack) and assert the SLO
      only on real infrastructure.

## Verification
```
bash tools/chaos/chaos-network.sh   # lossless branches once windows cover recovery
```
