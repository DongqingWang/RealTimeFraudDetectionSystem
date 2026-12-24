#!/usr/bin/env bash
# Kind node tuning required by the Fluent Bit tail input: the default inotify
# instance limit (128/user) makes inotify_init() fail with EMFILE inside the
# container after repeated restarts. Idempotent; safe to re-run.
set -euo pipefail
CLUSTER=${1:-fraud}
for node in $(kind get nodes --name "$CLUSTER"); do
  docker exec "$node" sh -c 'sysctl -w fs.inotify.max_user_instances=1024 fs.inotify.max_user_watches=524288' > /dev/null
  echo "inotify limits raised on $node"
done
