#!/usr/bin/env bash
# Configure containerd on every kind node to resolve docker.io through a mirror.
# Needed only on networks where docker.io egress is blocked (authoring machine);
# on normal networks this script is a no-op requirement (manifests use canonical names).
set -euo pipefail
CLUSTER=${1:-fraud}
MIRROR=${2:-https://docker.1ms.run}
for node in $(kind get nodes --name "$CLUSTER"); do
  docker exec "$node" sh -c "mkdir -p /etc/containerd/certs.d/docker.io && cat > /etc/containerd/certs.d/docker.io/hosts.toml <<EOF
server = \"https://docker.io\"

[host.\"$MIRROR\"]
  capabilities = [\"pull\", \"resolve\"]
EOF"
  echo "mirror configured on $node"
done
