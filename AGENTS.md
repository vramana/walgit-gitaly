# AGENTS.md

Read `docs/PLAN.md` first, then `vendor/walgit/GOAL.md` and `vendor/walgit/AGENTS.md` for the engine's rules.

- The Gitaly protocol is the contract. Behaviour (error codes, field semantics, streaming chunk
  shapes) must match upstream Gitaly for the version in `proto/gitaly/VERSION`. When unsure, read
  the Go implementation at that tag (`internal/gitaly/service/<service>/`) and its tests.
- The object store is the only source of truth. Never acknowledge a write before walgit's
  manifest CAS succeeds. Local disk is a cache.
- Don't edit `proto/gitaly/*.proto` by hand; use `scripts/update-gitaly-proto.sh`.
- Prefer changes in this repo over patches to `vendor/walgit`. When the engine needs a change,
  keep it small and upstreamable, and note it in the commit.
- Each new RPC gets an integration test in `crates/walgit-gitaly/tests/` that drives it through
  the generated client.
- `cargo test` and `cargo clippy --all-targets -- -D warnings` must pass.
