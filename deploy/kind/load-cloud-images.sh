#!/usr/bin/env bash
# Load cloud-surface images into kind nodes from the host's docker store.
# Needed on networks where in-cluster mirror pulls are rate-limited (authoring
# machine); a no-op cost-wise when images are absent on the host (nodes pull normally).
set -euo pipefail
CLUSTER=${1:-fraud}
for img in docker.io/localstack/localstack:4.5 docker.io/amazon/aws-cli:2.32.9; do
  if docker image inspect "$img" >/dev/null 2>&1; then
    tar=/tmp/$(echo "$img" | tr '/:' '__').tar
    docker save "$img" -o "$tar"
    for node in $(kind get nodes --name "$CLUSTER"); do
      docker exec -i "$node" ctr --namespace k8s.io images import - < "$tar" > /dev/null \
        && echo "loaded $img into $node"
    done
    rm -f "$tar"
  else
    echo "skip $img (not present on host; nodes will pull it)"
  fi
done
