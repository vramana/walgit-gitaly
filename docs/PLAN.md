# Plan

Goal: GitLab CE (Omnibus) runs unchanged, with `gitaly['enable'] = false` and its repository
storage pointed at `walgit-gitaly`. Repositories live in Hetzner Object Storage through walgit;
the local disk is only a cache.

```text
GitLab Rails / Workhorse / Shell
        │  gRPC (Gitaly protocol, pinned to proto/gitaly/VERSION)
        ▼
walgit-gitaly            ← this repo: protocol adapter + GitLab hook integration
        │  Rust calls
        ▼
walgit engine            ← vendor/walgit: WAL, manifest CAS, cache, gix reads, git upload-pack
        │  S3
        ▼
Object storage (only source of truth)
```

## How we find what to build

Gitaly exposes ~165 RPCs; GitLab uses a subset, and in a predictable order. Run GitLab against
this server and read the trace log: every call is logged with its method path, and anything
unregistered returns `UNIMPLEMENTED`. Implement the most frequent failing RPC, repeat.

## Phases

### 0. Skeleton — done
- Gitaly v19.6.3 protos vendored and compiled (`gitaly-proto`).
- `ServerService` (ServerInfo, DiskStatistics, ReadinessCheck, ServerSignature).
- Integration test harness with generated clients.

### 1. GitLab boots and shows an empty project
- Auth: verify GitLab's `gitaly_token` (v2 HMAC scheme) on every call.
- Map `Repository { storage_name, relative_path }` (`@hashed/ab/cd/<sha>.git`) to a walgit repo key.
- `RepositoryService`: `RepositoryExists`, `CreateRepository`, `RemoveRepository`, `RepositoryInfo`/`RepositorySize`, `ObjectFormat`.
- `RefService`: `FindDefaultBranchName`, `RefExists`, `ListRefs`, `FindLocalBranches`, `FindAllTags`.

### 2. Browse a populated repository (read path via walgit's gix reads)
- `CommitService`: `FindCommit`, `ListCommits`, `TreeEntry`, `GetTreeEntries`, `CountCommits`, `LastCommitForPath`, `ListLastCommitsForTree`, `CommitIsAncestor`.
- `BlobService`: `GetBlob`, `GetBlobs`, `ListBlobs`.
- `DiffService`: `CommitDiff`, `FindChangedPaths`, `DiffStats`, `RawDiff`/`RawPatch`.

### 3. Clone, fetch, push
- `SmartHTTPService` and `SSHService` upload-pack (incl. sidechannel variants) → walgit's upload path
  (native `git upload-pack` over the materialized cache).
- receive-pack → walgit's receive + WAL publish. Before the CAS commit, run GitLab's access checks
  the way `gitaly-hooks` does: `POST /api/v4/internal/allowed` (pre-receive), then
  `/api/v4/internal/post_receive` after the push is durable. `HookService` + `GITALY_HOOKS_PAYLOAD`
  semantics need to be matched.
- Push is acknowledged only after the bucket ACKs (walgit's existing guarantee).

### 4. Web edits and merge requests (`OperationService`)
- `UserCreateBranch`, `UserDeleteBranch`, `UserCommitFiles`, `UserMergeToRef`, `UserMergeBranch`,
  `UserFFBranch`, `UserSquash`, `UserRebaseToRef`, `UserCreateTag`.
- All need a write path that creates objects without a worktree (`git merge-tree --write-tree`,
  `git mktree`/`hash-object`) and then publishes refs through the same WAL + hooks as a push.
- `ConflictsService`, `RefService.UpdateReferences`, keep-around refs (`refs/keep-around/*`), MR refs
  (`refs/merge-requests/*`).

### 5. Lifecycle and housekeeping
- `OptimizeRepository`, `PruneUnreachableObjects` → walgit maintenance/repack.
- Forks (`CreateFork`), imports (`CreateRepositoryFromURL`, `FetchRemote`), bundles/backups
  (`BackupRepository`/`RestoreRepository` can become near no-ops: the bucket is the backup).
- Object pools (`ObjectPoolService`): decide whether to implement or report unsupported.

## Decisions
- **Repository ids**: a pure function of `relative_path` (`repo_path.rs`).
  `@hashed/ab/cd/<hex>[.wiki|.design].git` → walgit `hashed/<hex>[.wiki|.design]` (likewise
  `@pools`, `@snippets`); anything else → `path/<sha256(relative_path)>`. No lookup table.
- **Storages**: one walgit store + registry per Gitaly storage, configured inline
  (`[storage.walgit]` is a walgit.toml document). Separate storages use separate buckets or
  prefixes and cache dirs.
- **walgit's HTTP server is not used**: this process embeds walgit-store/-wal/-git directly.
- **Writes** go through a scratch repository with alternates to the cache, then one
  `publish_push` (pack + ref transaction, one manifest CAS). See `write.rs`.
- **Quarantine**: GitLab's `/allowed` checks call back with `git_object_directory`; we hand out
  an opaque token for the scratch object dir (`AppState::register_quarantine`).
- **Hooks**: `gitlab.rs` calls `/internal/allowed` + `/internal/pre_receive` before the CAS and
  `/internal/post_receive` after it, as Gitaly's hooks do.
- **Auth**: Gitaly v2 tokens (HMAC-SHA256 over the timestamp, ±30 s); health check exempt.
- **Moving projects on and off walgit** (`ReplicateRepository`, `repository_replicate.rs`):
  a source storage this server does not have is reached through `gitaly-servers` metadata
  (`tcp://` and `unix:`; `tls://` not yet). All refs come from the source's `ListRefs`
  (keep-around, tmp and remotes included, which upload-pack hides); objects are fetched by id
  with `git fetch` over a loopback smart-HTTP proxy to the source's
  `PostUploadPackWithSidechannel`; refs, prunes and HEAD land in one publish; custom hooks
  follow. The other way, a real Gitaly replicates from us with `GetSnapshot`, `GetConfig`
  (a fresh bare-repo config: walgit keeps none), upload-pack and `GetCustomHooks`. Both
  directions, and matching `CalculateChecksum`, are tested against Gitaly v19.6.3 by
  `scripts/gitaly-interop.sh`.
- **Publishing streams**: a scratch repository's new objects reach walgit without being held in
  memory: a single pack on disk (what `git fetch`/`clone` leave) is ingested as is, otherwise
  `pack-objects` is piped into the ingest; walgit uploads from the file (striped parts above
  256 MiB). Resident memory stays flat with repository size (`scripts/s3-memory.sh`).
- **Refs-only reads** (`OpenRepo::read_refs`) may run before any pack is local (cold cache):
  only git commands that read no objects belong there; checksums come from walgit's ref
  snapshot. `tests/cold_cache.rs` covers each caller.
- **Cancelled creates**: a repository created by a request that is cancelled before it is
  populated is removed (drop guard in `repository_import::create_repo`).
- **Scratch ownership**: `<scratch_dir>/<instance_name>/`, held by an `flock` on
  `<instance_name>.lock`; startup clears its own leftovers and those of dead instances.

## Deletes in the write path

(Superseded in detail by `docs/DURABILITY.md`, the durability contract.)

Rule: never delete on a guess. An error, a 412, or "I could not see it" is not evidence that
an object is unreferenced; unreferenced objects are left for a later sweep. Every delete that
remains, and why it is safe:

- **Own log segment after a lost manifest CAS** (`walgit-wal` `drop_own_slot`): only when
  `resolve_cas` says `Lost`: the CAS failed with 412 *and* a fresh read of the manifest does not
  reference the segment *and* no checkpoint covers its seqs. Our `If-Match` names a version that
  is gone, so no manifest can ever reference this segment version; the delete is conditional on
  the version we wrote. Any other outcome (a 5xx, an unreadable manifest, a checkpoint that may
  have folded our entries in) keeps the segment and reports the error.
- **Burned orphan segments** (`sweep_burned`): after *our* manifest CAS succeeded, the orphans
  we skipped at claim time are deleted (conditional on their versions). Their writers' CASes were
  conditioned on a manifest version our successful CAS replaced, so none can land; had one landed
  first, our CAS would have failed.
- **Repository removal** (`Registry::delete`, for `RemoveRepository`, `DeleteObjectPool`, and a
  half-made repository whose create failed or was cancelled): the manifest goes first (the
  repository disappears atomically for readers), then every object under the prefix. Creates and
  removals of one repository are serialised on this instance (`Storage::lifecycle_lock`); a
  cancelled create hands its lock to its clean-up, so a retry waits for it to finish
  (`exists_settled`). Not serialised across instances: GitLab sends one repository's calls to the
  one address of its storage.
- **Custom hooks / pool link sidecars**: replaced or removed on request (`SetCustomHooks`,
  `DisconnectGitAlternates`); not referenced by the WAL.
- **Leases** (`walgit-store` `coord`): conditional on the holder's version; coordination only.
- Local cache files (scratch of dead instances, superseded local packs) are never in the bucket.

Not done here: no process deletes unreferenced packs or segments from the bucket yet (walgit's
`maintain` GC is part of walgit-server, which this server does not run). Garbage only grows,
slowly; a sweep with a grace period and a fresh manifest read is future work.

## The cache never speaks for the bucket

- **Incarnations**: every repository gets a random id when it is created (`Manifest.incarnation`,
  recorded with the local copy in `walgit-state.json`). A local copy whose id differs from the
  manifest's (the path was removed and created again, here or on another instance, or a removal
  was interrupted before it reached the local copy) is discarded on open; create always starts
  from an empty directory; a cached handle that sees a different id reports `NotFound` and is
  evicted. Log segment keys carry the id (`log/<incarnation>/<seq>.pb`), so leftovers of an
  interrupted removal never collide with a new repository's log. Manifests written before
  incarnations have an empty id and keep working (and keep `log/<seq>.pb`).
- **Replication is verified in the bucket** (`verify.rs`): before `ReplicateRepository` reports
  success (GitLab deletes the original right after), a separate registry with a fresh temporary
  cache downloads the copy from the object store alone, and every ref, HEAD and the
  connectivity of every reachable object must match the source. Packs stream to disk (walgit's
  range downloads no longer collect 16 × 32 MiB in memory), so memory stays flat.
- **Removals run to completion** in a task of their own, even if the caller goes away; once the
  manifest is gone the repository is gone, and what an interruption leaves is unreferenced.
- **Per-repository create/remove lock** (`Storage::lifecycle_lock`): one lock per repository, so
  a slow copy blocks nothing else.
- **S3 deadlines** (as the GCS client has): connect 10 s, metadata 30 s, reads 60 s to open and
  60 s between chunks, uploads 30 s + 1 s per MiB. A timeout is retryable; a timed-out
  conditional PUT is settled by re-reading like any ambiguous one.

## Damaged repositories

A repository whose bucket contents contradict themselves (a referenced object missing, a
manifest that does not decode) still exists (`RepositoryExists` checks only that the manifest
is present, as Gitaly checks the directory) and can be removed. Reads that need what is
missing answer `DataLoss` "repository is damaged: ..." (logged at error level), so backups
(`gitaly-backup` reads `NotFound` as "nothing to back up") fail loudly instead of skipping it.
The two reads GitLab's project list makes through its repository cache (`HasLocalBranches`,
`FindDefaultBranchName`) answer `NotFound` instead, which GitLab turns into its fallback rather
than failing every page that lists the project. Transient store errors are never reported as
either.

## State (all of it)
- **Object store** (source of truth): each repository's WAL under `repos/<owner>/<name>/`
  (walgit), plus the sidecar objects in `src/sidecar.rs` (custom hooks tarball, pool link).
- **Cache dirs** (`[storage.walgit.cache] dir`): disposable materialized copies; wipe freely.
- **Scratch dir** (`[process] scratch_dir`): scratch repos and quarantines of in-flight writes,
  per instance; leftovers of crashed processes are removed at the next startup.
- **Memory** (`AppState`): open repository handles (walgit `Registry`), and the quarantine
  registry. Quarantine tokens are bound to the issuing `instance_name`, so GitLab's `/allowed`
  callbacks must reach the instance handling the push: one walgit-gitaly address per storage.
- **Process identity**: `instance_name` (config) → walgit's writer id `<name>/<pid>`.
- **Nothing implicit**: subprocesses get only `[process]` (git binary, `PATH`,
  `network_env`); no `TMPDIR`/proxy/`RUST_LOG`/`WALGIT__*` is read from the environment; `auth`
  and `hooks` have no defaults; git features are probed once (`exec::GitInfo`), not tried.

## Open questions
- ~~Hetzner Object Storage must honour conditional PUT~~ Answered (nbg1, 2026-12): 20-way
  races of `If-Match` and of `If-None-Match: *` PUTs have exactly one winner, whose content is
  stored. Two quirks, both handled in walgit's `s3.rs` with tests: `If-Match` must carry the
  bare ETag (the quoted form always 412s), and losers often get `500 UnknownError` instead of
  412, so ambiguous conditional PUTs are settled by re-reading the object.
  Not relied on (nothing to check on Hetzner): conditional multipart completion and compose.
  Multipart is used only for unconditional overwrites; S3 compose is not used by pack uploads.
  Open: a pack is uploaded as one `If-None-Match: *` PUT, so packs above the provider's
  single-PUT limit (5 GiB on AWS) cannot be published.
- Which GitLab feature flags assume local filesystem access to repositories (none should, since
  GitLab 14 removed NFS/rugged paths — verify).
- Concurrency: GitLab may issue reads during a receive; walgit's manifest CAS should cover this,
  but `UpdateReferences` with expected old OIDs needs the same CAS discipline.

## Running against GitLab (when phase 1 lands)

`gitlab.rb` on the GitLab host:

```ruby
gitaly['enable'] = false
gitlab_rails['repositories_storages'] = {
  'default' => {
    'gitaly_address' => 'tcp://walgit-gitaly.internal:8075',
    'gitaly_token'   => '<same as auth_token in walgit-gitaly.toml>',
  },
}
```

Then `gitlab-ctl reconfigure`, and watch this server's log while clicking around.
