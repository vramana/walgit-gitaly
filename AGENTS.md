# AGENTS.md

Read `docs/PLAN.md` and `docs/DURABILITY.md` first, then `vendor/walgit/GOAL.md` and `vendor/walgit/AGENTS.md` for the engine's rules.
`docs/RPC_INVENTORY.md` lists every RPC GitLab 19.6.3 calls, who calls it, and why.

- The Gitaly protocol is the contract. Behaviour (error codes, field semantics, streaming chunk
  shapes) must match upstream Gitaly for the version in `proto/gitaly/VERSION`. When unsure, read
  the Go implementation at that tag (`internal/gitaly/service/<service>/`) and its tests.
- The object store is the only source of truth. Never acknowledge a write before walgit's
  manifest CAS succeeds. Local disk is a cache. `docs/DURABILITY.md` is the contract (five
  rules): every ref change goes through `write::commit`, every create through `create_repo`
  (one manifest write), new objects stay in a scratch until their commit, and nothing in the
  bucket is deleted while serving a request; a new operation gets a row in its table.
- Don't edit `proto/gitaly/*.proto` by hand; use `scripts/update-gitaly-proto.sh`.
- Prefer changes in this repo over patches to `vendor/walgit`. When the engine needs a change,
  keep it small and upstreamable, and note it in the commit.
- Each new RPC gets an integration test in `crates/walgit-gitaly/tests/` that drives it through
  the generated client.
- `cargo test`, `cargo clippy --all-targets -- -D warnings` and `cargo fmt --check` must pass.
  Production code must not `unwrap`/`expect`/panic; tests may.

## Implementing an RPC

One module per service in `crates/walgit-gitaly/src/` (`ref_service.rs`, ...), registered in
`lib.rs::serve`. The building blocks:

- **Resolve and open**: `state.open(req.repository.as_ref()).await?` → `OpenRepo` (maps
  `relative_path` to a walgit id via `repo_path.rs`; `NotFound` / `InvalidArgument` like Gitaly).
  `state.resolve(..)` validates without I/O (for `CreateRepository`, `RepositoryExists`).
- **Read**: `open.read(|dir| async move { git::run(&dir, [...]).await }).await` runs against a
  freshly synced bare repository, like Gitaly runs git. `read_refs` when only refs are needed.
  `dir` already points `GIT_OBJECT_DIRECTORY` at a quarantine when the request names one.
  Never write into that directory.
- **Write**: create objects in a `write::Scratch` (a temp bare repo borrowing the cache's objects
  through alternates; run plumbing in `scratch.git()`), then
  `write::publish(&open, Some(&scratch), updates, extra)` packs the new objects (in the scratch)
  and commits them with the ref updates in one manifest CAS; walgit moves the pack into the
  cache after the commit. Never write objects into the cache directly. `Update { old: None, .. }` checks against the ref's
  current value; `Some(zero)` means "must not exist"; `new` = zero deletes.
- **GitLab hooks** around every user-visible ref change (pushes and `OperationService`):
  `state.hooks.pre_receive(&ctx, &changes, Some(&quarantine.token))` before publishing, with
  `let quarantine = state.register_quarantine(scratch.object_dir())` so GitLab's access checks
  can read the new objects; `state.hooks.post_receive(&ctx, &changes)` after the CAS.
- **No implicit state**: run subprocesses only via `git::command`/`git::run` or
  `dir.exec.command(..)`; temp files only via `dir.exec.tempdir(..)`/`tempfile(..)`; never read
  `std::env`; gate newer git features on `dir.exec.git` (`GitInfo`); new per-repository objects
  outside the WAL go in `sidecar.rs`. See "State" in `docs/PLAN.md`.
- **Tests**: `tests/common/mod.rs` starts a server on an in-memory store; `common::seed(&server,
  &path, script)` builds history with a shell script and publishes it; `common::BASIC` is a
  small fixture (main, feature, v1.0.0, annotated v1.1.0).
- Gitaly's Go source for v19.6.3 is the reference: `internal/gitaly/service/<service>/`.
