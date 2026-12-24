#!/usr/bin/env bash
# probe-semantics: prove readiness and liveness mean different things.
#   Phase A: burst traffic above consume capacity pushes consumer lag past
#            fraud.health.max-lag => readiness NotReady while liveness holds.
#   Phase B: broker scaled to zero => readiness NotReady (broker unreachable)
#            while liveness holds (no kill-restarts); healing restores readiness.
# NOTE: netpol egress-deny is NOT used: kindnet admits established flows, so a
# blackhole does not break live broker sessions. Scaling the broker does.
set -euo pipefail
cd "$(dirname "$0")/../.."
NS=fraud

restarts() { kubectl -n "$NS" get pod -l app=fraud-detector \
  -o jsonpath='{.items[0].status.containerStatuses[0].restartCount}'; }
ready() { kubectl -n "$NS" get pod -l app=fraud-detector \
  -o jsonpath='{.items[0].status.conditions[?(@.type=="Ready")].status}'; }
wait_ready() {
  local want=$1
  for _ in $(seq 1 60); do [ "$(ready)" = "$want" ] && return 0; sleep 3; done
  return 1
}

kubectl -n "$NS" port-forward svc/redpanda 19092:19092 >/dev/null 2>&1 &
PF=$!
trap 'kill $PF 2>/dev/null || true; kubectl -n '"$NS"' scale deploy/fraud-detector --replicas=2 >/dev/null 2>&1 || true' EXIT
sleep 3

echo "== phase A: lag above budget (backlog injected while consumers are absent) =="
kubectl -n "$NS" scale deploy/fraud-detector --replicas=0
kubectl -n "$NS" wait --for=delete pod -l app=fraud-detector --timeout=120s
make gen ARGS="stream --count 200000 --rate 50000 --threads 4 --seed 97 --brokers localhost:19092 --out target/probe-lag" \
  > target/probe-lag-stream.log 2>&1
kubectl -n "$NS" scale deploy/fraud-detector --replicas=1
if ! wait_ready False; then
  echo "FAIL: readiness stayed Ready with a 200k backlog"; exit 1
fi
echo "readiness NotReady while lag above budget: OK"
if ! wait_ready True; then echo "FAIL: readiness did not recover after drain"; exit 1; fi
echo "readiness recovered after drain: OK"

echo "== phase B: broker loss =="
R1=$(restarts)
kubectl -n "$NS" scale sts/redpanda --replicas=0
sleep 10
if wait_ready False; then
  echo "readiness NotReady under broker loss: OK"
else
  kubectl -n "$NS" scale sts/redpanda --replicas=1
  echo "FAIL: readiness stayed Ready without broker"; exit 1
fi
R2=$(restarts)
[ "$R2" = "$R1" ] \
  && echo "liveness held throughout phase B (restarts=$R2): OK" \
  || { echo "FAIL: restarts changed $R1 -> $R2"; exit 1; }
kubectl -n "$NS" scale sts/redpanda --replicas=1
kubectl -n "$NS" rollout status sts/redpanda --timeout=180s
if ! wait_ready True; then echo "FAIL: readiness did not recover after broker return"; exit 1; fi
echo "readiness recovered after broker return: OK"
echo "probe-semantics PASS"
