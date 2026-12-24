#!/usr/bin/env bash
# chaos-node: drain the node hosting an app pod; PDB must keep service and no record
# may be lost. Requires: make deploy-kind done.
set -euo pipefail
cd "$(dirname "$0")/../.."
NS=fraud
OUT=target/chaos-node
rm -rf "$OUT"

kubectl -n "$NS" port-forward svc/redpanda 19092:19092 >/dev/null 2>&1 &
PF_PID=$!
kubectl -n "$NS" annotate scaledobject fraud-detector-lag autoscaling.keda.sh/paused=true --overwrite 2>/dev/null || true
kubectl -n "$NS" scale deploy/fraud-detector --replicas=2
trap 'kill $PF_PID 2>/dev/null || true; kubectl -n '"$NS"' annotate scaledobject fraud-detector-lag autoscaling.keda.sh/paused- 2>/dev/null || true' EXIT
sleep 3

nohup make gen ARGS="stream --count 10000 --rate 2000 --threads 4 --seed 92 --brokers localhost:19092 --out $OUT" \
  > "$OUT-stream.log" 2>&1 &
STREAM_PID=$!
sleep 8

REDPANDA_NODE=$(kubectl -n "$NS" get pod -l app=redpanda -o jsonpath='{.items[0].spec.nodeName}')
NODE=$(kubectl -n "$NS" get pod -l app=fraud-detector \
  -o jsonpath='{range .items[*]}{.spec.nodeName}{"\n"}{end}' | grep -v "^$REDPANDA_NODE$" | head -1)
echo "draining node $NODE (redpanda lives on $REDPANDA_NODE and stays put)"
START=$(date +%s)
kubectl drain "$NODE" --ignore-daemonsets --delete-emptydir-data --force --timeout=120s
kubectl -n "$NS" rollout status deploy/fraud-detector --timeout=180s
READY=$(date +%s)
echo "reschedule_seconds=$((READY - START))"
kubectl uncordon "$NODE"
kubectl -n "$NS" rollout status sts/redpanda --timeout=180s
kubectl -n "$NS" rollout status deploy/fraud-detector --timeout=180s
sleep 10

wait "$STREAM_PID"
make verify-data ARGS="--manifest $OUT --expect-dedup true --brokers localhost:19092"
echo "chaos-node PASS"
