#!/bin/sh
# walgit's object-store contract, then memory while publishing a big repository, against a real
# S3 API (throwaway rustfs container).
#
#   scripts/s3-memory.sh
#
# Needs docker. The containers are removed afterwards; nothing outside them is touched.
set -eu
PORT=${S3_PORT:-19000}
NET=walgit-s3-$$
NAME=walgit-s3-rustfs-$$
KEY=walgit-test
SECRET=walgit-test-secret
BUCKET=walgit-test
trap 'docker rm -f "$NAME" >/dev/null 2>&1 || true; docker network rm "$NET" >/dev/null 2>&1 || true' EXIT

docker network create "$NET" >/dev/null
docker run -d --name "$NAME" --network "$NET" -p "127.0.0.1:$PORT:9000" \
  -e RUSTFS_ACCESS_KEY=$KEY -e RUSTFS_SECRET_KEY=$SECRET \
  -e RUSTFS_ADDRESS=0.0.0.0:9000 -e RUSTFS_VOLUMES=/data \
  rustfs/rustfs:latest >/dev/null
for _ in $(seq 1 30); do
  if curl -sf "http://127.0.0.1:$PORT/minio/health/live" >/dev/null 2>&1; then break; fi
  sleep 1
done
docker run --rm --network "$NET" -e AWS_ACCESS_KEY_ID=$KEY -e AWS_SECRET_ACCESS_KEY=$SECRET \
  -e AWS_DEFAULT_REGION=us-east-1 amazon/aws-cli:latest \
  --endpoint-url "http://$NAME:9000" s3 mb "s3://$BUCKET" >/dev/null

export WALGIT_TEST_S3_ENDPOINT="http://127.0.0.1:$PORT" WALGIT_TEST_S3_BUCKET=$BUCKET \
  WALGIT_TEST_S3_ACCESS_KEY=$KEY WALGIT_TEST_S3_SECRET_KEY=$SECRET \
  AWS_ACCESS_KEY_ID=$KEY AWS_SECRET_ACCESS_KEY=$SECRET

# walgit's object-store contract (conditional create/update races, listing, ranges) on the same S3.
(cd vendor/walgit && cargo test -p walgit-store --test contract -- s3_contract)
cargo test --release -p walgit-gitaly --test publish_memory -- --ignored --nocapture --test-threads=1
