#!/usr/bin/env bash
# chaos-restart: kill app pods under live traffic; assert zero loss, zero duplicate
# decisions and recovery < 60s. Requires: make deploy-kind done.
set -euo pipefail
cd "$(dirname "$0")/../.."
NS=fraud
OUT=target/chaos-restart
rm -rf "$OUT"

kubectl -n "$NS" port-forward svc/redpanda 19092:19092 >/dev/null 2>&1 &
PF_PID=$!
kubectl -n "$NS" annotate scaledobject fraud-detector-lag autoscaling.keda.sh/paused=true --overwrite 2>/dev/null || true
kubectl -n "$NS" scale deploy/fraud-detector --replicas=2
trap 'kill $PF_PID 2>/dev/null || true; kubectl -n '"$NS"' annotate scaledobject fraud-detector-lag autoscaling.keda.sh/paused- 2>/dev/null || true' EXIT
sleep 3

nohup make gen ARGS="stream --count 10000 --rate 2000 --threads 4 --seed 91 --brokers localhost:19092 --out $OUT" \
  > "$OUT-stream.log" 2>&1 &
STREAM_PID=$!
sleep 8

START=$(date +%s)
kubectl -n "$NS" delete pod -l app=fraud-detector
kubectl -n "$NS" rollout status deploy/fraud-detector --timeout=120s
READY=$(date +%s)
RECOVERY=$((READY - START))
echo "recovery_seconds=$RECOVERY"

wait "$STREAM_PID"
make verify-data ARGS="--manifest $OUT --expect-dedup true --brokers localhost:19092"
[ "$RECOVERY" -lt 60 ] || { echo "FAIL: recovery ${RECOVERY}s >= 60s"; exit 1; }
echo "chaos-restart PASS (recovery=${RECOVERY}s)"
