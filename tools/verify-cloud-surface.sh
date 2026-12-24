#!/usr/bin/env bash
# verify-cloud-surface: assert the LocalStack-backed cloud surface actually works:
# SQS queue exists, S3 audit snapshots are write-once (single version per key),
# CloudWatch Logs group /fraud/detector has events.
# Runs in-cluster via throwaway pods (label app=awscheck so netpol admits them) using
# the amazon/aws-cli image (its entrypoint IS `aws`; the LocalStack image entrypoint
# starts the server and cannot run one-shot commands).
set -euo pipefail
cd "$(dirname "$0")/../.."
NS=fraud
IMG=docker.io/amazon/aws-cli:2.32.9
EP=http://localstack.fraud.svc.cluster.local:4566
ENVOVR='{"metadata":{"labels":{"app":"awscheck"}},"spec":{"containers":[{"name":"c","image":"IMGPLACEHOLDER","command":["sh","-c","CMDPLACEHOLDER"],"env":[{"name":"AWS_ACCESS_KEY_ID","value":"test"},{"name":"AWS_SECRET_ACCESS_KEY","value":"test"},{"name":"AWS_REGION","value":"us-east-1"}]}]}}'
i=0
run() {
  i=$((i + 1))
  local ov=${ENVOVR//IMGPLACEHOLDER/$IMG}
  ov=${ov//CMDPLACEHOLDER/$1}
  kubectl -n "$NS" run "awscheck-$i-$$" --rm -i --restart=Never --image="$IMG" \
    --overrides="$ov" 2>/dev/null | awk '/^{/{f=1} f'
}

echo "-- SQS queue:"
run "aws sqs get-queue-url --queue-name fraud-transactions --endpoint-url $EP" | grep -q QueueUrl \
  && echo "queue fraud-transactions: OK" || { echo "FAIL: queue missing"; exit 1; }

echo "-- S3 audit snapshots (write-once):"
READOUT=$(run "aws s3api list-object-versions --bucket fraud-audit --endpoint-url $EP --output json")
OBJECTS=$(echo "$READOUT" | python3 -c "import json,sys; s=sys.stdin.read(); d=json.JSONDecoder().raw_decode(s[s.index('{'):])[0]; vs=d.get('Versions',[]); ks={v['Key'] for v in vs}; print(len(ks))")
SINGLE=$(echo "$READOUT" | python3 -c "import json,sys; s=sys.stdin.read(); d=json.JSONDecoder().raw_decode(s[s.index('{'):])[0]; vs=d.get('Versions',[]); ks={v['Key'] for v in vs}; print('yes' if len(vs)==len(ks) and len(ks)>0 else 'no')")
echo "objects=$OBJECTS write_once=$SINGLE"
[ "$OBJECTS" -ge 1 ] || { echo "FAIL: no audit snapshots"; exit 1; }
[ "$SINGLE" = "yes" ] || { echo "FAIL: an audit object has >1 version"; exit 1; }

echo "-- CloudWatch Logs:"
STREAM=$(run "aws logs describe-log-streams --log-group-name /fraud/detector --endpoint-url $EP --output json" \
  | python3 -c "import json,sys; t=sys.stdin.read(); s=json.JSONDecoder().raw_decode(t[t.index('{'):])[0].get('logStreams',[]); print(s[0]['logStreamName'] if s else '')")
[ -n "$STREAM" ] || { echo "FAIL: no log streams in /fraud/detector"; exit 1; }
EVENTS=$(run "aws logs get-log-events --log-group-name /fraud/detector --log-stream-name '$STREAM' --endpoint-url $EP --output json" \
  | python3 -c "import json,sys; t=sys.stdin.read(); print(len(json.JSONDecoder().raw_decode(t[t.index('{'):])[0].get('events',[])))")
echo "log_stream=$STREAM events=$EVENTS"
[ "$EVENTS" -ge 1 ] || { echo "FAIL: no log events"; exit 1; }
echo "verify-cloud-surface PASS"
