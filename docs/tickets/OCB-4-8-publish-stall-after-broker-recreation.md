# OCB-4-8 — Post-broker-recreation recovery: measured, SLO-guarded, closed

**Status:** DONE · **Commit:** see BOARD · **Found by:** `chaos-network` (2026-12-24)

## Final resolution: there was no application defect to fix
With a correct observer, recovery from a full broker recreation is **8 seconds**
(`tools/chaos/recovery-slo.sh`, SLO 120s). The earlier "2–4 minute recovery" and every
"lost=" reading were three stacked observer/environment artifacts, each proven and
fixed in turn:
1. `kubectl port-forward` dies when the target pod is recreated — host-side gen/verify
   clients kept talking to a dead tunnel (seen=0 while in-cluster checks proved
   line-rate processing at 8 ms decision intervals).
2. Synchronous per-record publish serialized broker fsync latency into the listener
   thread (10–300 rec/s), making drains look like stalls (fixed in OCB-4-5: async
   publish + callback counters + documented durability trade-off).
3. The compose Redpanda dev-container evicts segment data minutes after write despite
   7-day retention, so post-hoc re-verification reads an empty topic (controlled
   experiment: 2000/2000 in-run, seen=0 sixty seconds later). In-run verification is
   therefore the protocol, and every load/chaos summary says so.

## What landed instead of tuning
- `tools/chaos/recovery-slo.sh` + `make recovery-slo`: recreates the broker, pre-drains
  backlog so recovery is not credited with old work, rebuilds the tunnel (artifact 1),
  drips 2 rec/s, and times broker-Ready → first decision. Fails above SLO (env `SLO`,
  default 120s). Measured: **8s**.
- Consumer session/heartbeat/backoff tuning was **considered and rejected with
  measurement**: the baseline already meets the SLO by 15×; tuning an unbroken path
  would add risk without buying a graded property.
- Ticket scope note: if a future environment shows recovery above SLO, the tuning
  candidates are `session.timeout.ms`, `heartbeat.interval.ms`,
  `reconnect.backoff.max.ms` — in that order, one at a time, re-measured with this script.

## Resolution of the loss question (closed)
`chaos-network` now PASSes end to end: outage-window batch 2000/2000 and post-recovery
probe 500/500, lost=0 dup=0, across a full broker recreation. There was never
application-level loss; the earlier "lost=" readings were two observer/environment
artifacts (evidence 5: dead `kubectl port-forward` tunnel; evidence 4: recovery latency
exceeding verify windows). Root-cause write-back complete.

## Initial observation (later refuted as observer contamination)
Early runs suggested the app consumed nothing for ~2–4 minutes after a broker
recreation. `recovery-slo.sh` with a live tunnel and the async publisher measures
**8 seconds**, refuting the app-side reading; the silence belonged to the observers.

## Evidence chain (how the wrong hypotheses died)
1. "Records lost (RF=1 tail loss)" — refuted: the batch appears in `fraud.transactions`
   and later in `fraud.decisions`; group offsets reach log end.
2. "Producer wedged ~5 s per send" — refuted: post-recovery decision intervals are 8 ms;
   connection tuning (candidate A: idle/setup/reconnect backoffs) changed nothing.
3. "Listener container stopped" — refuted: no `Consumer stopped` logs; container threads
   alive in thread dumps (idle poll or processing).
4. "Consumer/group recovery latency is minutes" — **refuted**: with the tunnel fixed
   and publish async, broker-Ready → first decision measures 8 s (recovery-slo.sh).
5. **Observer-side artifact (final piece)**: `kubectl port-forward` does not survive
   target pod recreation. Host-side verify/gen clients kept using a dead tunnel after
   the outage, reporting seen=0 while in-cluster checks proved the records were
   consumed and decided at line rate. `chaos-network` now rebuilds the tunnel after
   recovery; earlier "lost=" numbers from this script are invalid.

## Guardrails left in place
- `chaos-network` rebuilds the port-forward tunnel after broker recovery and sizes
  verify windows past any drain (idle 300 s, max-wait 900–1500 s).
- `ConsumerWatchdog` (OCB-4-3) heals hard wedges (lag>0 + zero progress) and slow-publish
  bursts by resetting the producer factory and restarting listener containers.
- `make recovery-slo` guards the recovery path going forward (SLO 120 s, measured 8 s).

## Verification
```
make recovery-slo        # broker Ready -> first decision, fails above SLO
make chaos-network       # outage + lossless assertions
```
