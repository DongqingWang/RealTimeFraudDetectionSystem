# OCB-4-8 — Post-broker-recreation publish stall (open finding from OCB-4-3 chaos)

**Status:** OPEN · **Found:** 2026-12-24 by `chaos-network` · **Owner:** next session

## Symptom (measured, reproducible)
After the broker pod is recreated (scale 0→1, StatefulSet + PVC), every producer send
from the app takes ~5 s (first attempt times out at `request.timeout.ms=5000`, retry
succeeds). Effective decision throughput collapses to ~0.1–5 rec/s for minutes.
Evidence: 300-record probe 60 s after recovery → 10 decisions; group offsets commit to
the log end while decisions lag far behind; no publish-failure logs (retries absorb it);
no broker crash reports during the window.

## Why it matters
`chaos-network` cannot assert post-recovery zero-loss while this stall exceeds the
verify window; more importantly, a real broker roll (rolling upgrade, node failure)
would degrade decision latency to seconds per record.

## Leading hypotheses (test in order)
1. **Stale pooled connection to the dead pod IP**: the producer reuses a TCP connection
   whose peer vanished; SYN/segments blackhole until `request.timeout.ms`; kube-proxy
   conntrack may keep DNATing the established flow to the old endpoint. Test: set
   `connections.max.idle.ms=5000` + `reconnect.backoff.ms=50` and/or
   `socket.connection.setup.timeout.ms=1000`; if unchanged, inspect conntrack
   (`conntrack -L` on the node) during the stall.
2. **Metadata leader cache**: partition leader endpoint cached per partition; force
   `metadata.max.age.ms=1000` (already 5000) and compare.
3. **Service endpoint propagation delay**: check `Endpoints` age vs stall window
   (expected << 5 s; if endpoints are correct while sends stall, hypothesis 1 wins).

## Acceptance criteria
- [ ] After `kubectl scale sts/redpanda 0→1`, a 300-record probe drains at ≥ 50 rec/s
      (measure via decision log count in 60 s).
- [ ] `chaos-network` post-recovery branch passes lossless without the crash caveat.
- [ ] Root cause written back here with the config change or code fix that resolved it.

## Verification
```
make deploy-kind   # cluster up
bash tools/chaos/chaos-network.sh
```
