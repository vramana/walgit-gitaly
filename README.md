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
| `vendor/walgit` | walgit, as a git submodule (engine crates used by path) |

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

Update the Gitaly protos to match your GitLab version:

```sh
scripts/update-gitaly-proto.sh v19.6.3
```

## License

MIT. Gitaly's `.proto` files are MIT-licensed by GitLab Inc.
