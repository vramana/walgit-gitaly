# walgit-gitaly

A [Gitaly](https://gitlab.com/gitlab-org/gitaly)-compatible gRPC server built on
[walgit](https://github.com/tobi/walgit), so self-hosted GitLab can keep its repositories in
object storage (Hetzner Object Storage, S3, GCS) with the local disk used only as a cache.

GitLab itself is unchanged: disable the bundled Gitaly and point the repository storage at this
server. See [docs/PLAN.md](docs/PLAN.md) for the architecture and roadmap.

**Status:** every Gitaly RPC GitLab 19.6.3 calls is implemented (see `docs/RPC_INVENTORY.md`); not yet run against a real GitLab.

## Layout

| Path | What |
|---|---|
| `proto/gitaly/` | Gitaly `.proto` files, pinned to the release in `VERSION` |
| `crates/gitaly-proto` | Generated tonic/prost bindings |
| `crates/walgit-gitaly` | The server |
| `vendor/walgit` | walgit, as a git submodule (engine crates used by path): branch `walgit-gitaly` of the fork [vramana/walgit](https://github.com/vramana/walgit), upstream plus fixes not yet merged there |

## Develop

Requires `protoc` (`brew install protobuf`) and the Rust toolchain in `rust-toolchain.toml`.

```sh
git submodule update --init
cargo test
cp walgit-gitaly.example.toml walgit-gitaly.toml
cargo run -p walgit-gitaly -- --config walgit-gitaly.toml
```

Poke it with [grpcurl](https://github.com/fullstorydev/grpcurl):

```sh
grpcurl -plaintext -import-path proto/gitaly -proto server.proto \
  localhost:8075 gitaly.ServerService/ServerInfo
```

Replication against a real Gitaly v19.6.3, both directions (needs docker; throwaway container):

```sh
scripts/gitaly-interop.sh
```

Memory while publishing a 512 MiB pack to a real S3 API (throwaway rustfs container):

```sh
scripts/s3-memory.sh
```

Update the Gitaly protos to match your GitLab version:

```sh
scripts/update-gitaly-proto.sh v19.6.3
```

## Container image

`ghcr.io/vramana/walgit-gitaly` is built by `.github/workflows/image.yml` for linux/amd64 and
linux/arm64 (`latest` from `main`, plus `sha-<short>` and `v*` tags). It bundles git built from
source (>= 2.51 is needed for every RPC; Debian ships 2.47).

```sh
docker run -d -p 8075:8075 \
  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY \
  -v ./walgit-gitaly.toml:/etc/walgit-gitaly/walgit-gitaly.toml:ro \
  -v walgit-gitaly-cache:/var/cache/walgit-gitaly \
  ghcr.io/vramana/walgit-gitaly:latest
```

Start from `walgit-gitaly.example.toml`. The cache volume is disposable; the bucket holds all
durable state. Build locally with `docker build -t walgit-gitaly .` (needs the submodule).

## License

MIT. Gitaly's `.proto` files are MIT-licensed by GitLab Inc.
