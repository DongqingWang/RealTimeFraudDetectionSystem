#!/usr/bin/env bash
# recovery-slo: measure "broker Ready -> first decision after recreation" in seconds.
# This is the OCB-4-8 SLO metric. Recreates the broker itself, drips slow traffic so a
# "first decision" always exists, and times the gap. Prints recovery_seconds=<n> and
# exits non-zero when the SLO (default 120s) is breached.
set -euo pipefail
cd "$(dirname "$0")/../.."
NS=fraud
SLO=${SLO:-120}
SEED=${SEED:-$RANDOM}
OUT=target/recovery-slo

kubectl -n "$NS" annotate scaledobject fraud-detector-lag autoscaling.keda.sh/paused=true --overwrite 2>/dev/null || true
kubectl -n "$NS" scale deploy/fraud-detector --replicas=2
trap 'kubectl -n '"$NS"' annotate scaledobject fraud-detector-lag autoscaling.keda.sh/paused- 2>/dev/null || true; kill $PF 2>/dev/null || true' EXIT

pkill -f "kubectl.*port-forward.*19092" 2>/dev/null || true
kubectl -n "$NS" port-forward svc/redpanda 19092:19092 >/dev/null 2>&1 &
PF=$!
sleep 3

# pre-drain: the measurement must not credit backlog decisions to "recovery"
for i in $(seq 1 20); do
  RECENT=$(kubectl -n "$NS" logs -l app=fraud-detector --since=20s 2>/dev/null | grep -c "decision txnId=" || true)
  [ "$RECENT" = "0" ] && break
  sleep 5
done

kubectl -n "$NS" scale sts/redpanda --replicas=0
sleep 10
kubectl -n "$NS" scale sts/redpanda --replicas=1
kubectl -n "$NS" rollout status sts/redpanda --timeout=180s
T0=$(date +%s)
echo "broker ready at T0=$T0"

# the pre-outage tunnel is dead (port-forward does not survive pod recreation)
kill $PF 2>/dev/null || true
pkill -f "kubectl.*port-forward.*19092" 2>/dev/null || true
sleep 2
kubectl -n "$NS" port-forward svc/redpanda 19092:19092 >/dev/null 2>&1 &
PF=$!
sleep 3

# slow drip guarantees a "first decision after recovery" exists immediately
nohup make gen ARGS="stream --count 600 --rate 2 --threads 1 --seed $SEED --brokers localhost:19092 --out $OUT" \
  > "$OUT-stream.log" 2>&1 &
DRIP=$!

BATCH=$(python3 -c "import json;print(json.load(open('$OUT/manifest.json'))['batchId'])" 2>/dev/null || true)
# manifest only exists after the drip finishes; derive the batch id the same way gen does:
# load-<not used here>; gen batch ids are b<epochms>; instead detect any new decision line.
FIRST_LOG=""
for i in $(seq 1 100); do
  FIRST_LOG=$(kubectl -n "$NS" logs -l app=fraud-detector --since=$(( $(date +%s) - T0 + 5 ))s 2>/dev/null \
    | grep -m1 "decision txnId=" || true)
  [ -n "$FIRST_LOG" ] && break
  sleep 3
done
T1=$(date +%s)
kill $DRIP 2>/dev/null || true

if [ -z "$FIRST_LOG" ]; then
  echo "recovery_seconds=NONE (no decision within 300s of broker Ready)"
  exit 1
fi
RECOVERY=$((T1 - T0))
echo "recovery_seconds=$RECOVERY (SLO=${SLO}s)"
[ "$RECOVERY" -le "$SLO" ] || { echo "FAIL: recovery ${RECOVERY}s > SLO ${SLO}s"; exit 1; }
echo "recovery-slo PASS"
