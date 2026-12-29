#!/bin/sh
# Replication against a real Gitaly (both directions), in a throwaway container.
#
#   scripts/gitaly-interop.sh            # Gitaly v19.6.3 on 127.0.0.1:18075
#
# Needs docker. The container is removed afterwards; nothing outside it is touched.
set -eu
IMAGE=${GITALY_IMAGE:-registry.gitlab.com/gitlab-org/build/cng/gitaly:v19.6.3}
PORT=${GITALY_PORT:-18075}
TOKEN=interop-secret
NAME=walgit-gitaly-interop-$$
CONF=$(mktemp -d)
trap 'docker rm -f "$NAME" >/dev/null 2>&1 || true; rm -rf "$CONF"' EXIT

cat > "$CONF/config.toml" <<TOML
bin_dir = "/usr/local/bin"
listen_addr = "0.0.0.0:8075"
runtime_dir = "/tmp/gitaly-runtime"
[auth]
token = "$TOKEN"
[[storage]]
name = "default"
path = "/home/git/repositories"
[gitlab]
url = "http://127.0.0.1:9"
secret = "unused"
[gitlab-shell]
dir = "/tmp"
[logging]
format = "text"
level = "warn"
TOML
chmod 0755 "$CONF"; chmod 0644 "$CONF/config.toml"

docker run -d --name "$NAME" -p "127.0.0.1:$PORT:8075" \
  --add-host host.docker.internal:host-gateway \
  -v "$CONF/config.toml:/etc/gitaly/interop.toml:ro" \
  --entrypoint sh "$IMAGE" -c 'mkdir -p /tmp/gitaly-runtime && exec gitaly /etc/gitaly/interop.toml' >/dev/null
for _ in $(seq 1 30); do
  if docker logs "$NAME" 2>&1 | grep -q "starting Gitaly\|listening"; then break; fi
  sleep 1
done
sleep 2
docker logs "$NAME" 2>&1 | tail -5

GITALY_ADDR="tcp://127.0.0.1:$PORT" GITALY_TOKEN="$TOKEN" GITALY_STORAGE=default \
  WALGIT_HOST_FROM_GITALY=host.docker.internal \
  cargo test -p walgit-gitaly --test gitaly_interop -- --ignored --nocapture
