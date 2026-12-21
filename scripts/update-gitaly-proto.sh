#!/usr/bin/env bash
# Replace proto/gitaly with the .proto files from a Gitaly release tag.
# Usage: scripts/update-gitaly-proto.sh v19.6.3   (match your GitLab version)
set -euo pipefail

tag="${1:?usage: $0 <gitaly tag, e.g. v19.6.3>}"
root="$(cd "$(dirname "$0")/.." && pwd)"
dest="$root/proto/gitaly"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

curl -sfL -o "$tmp/proto.tgz" \
  "https://gitlab.com/gitlab-org/gitaly/-/archive/$tag/gitaly-$tag.tar.gz?path=proto"
tar -xzf "$tmp/proto.tgz" -C "$tmp"

rm -f "$dest"/*.proto
cp "$tmp/gitaly-$tag-proto/proto/"*.proto "$dest/"
echo "$tag" > "$dest/VERSION"
echo "proto/gitaly now at $tag ($(ls "$dest"/*.proto | wc -l | tr -d ' ') files)"
