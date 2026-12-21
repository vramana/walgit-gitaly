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

## Open questions
- Repo key layout in the bucket: reuse GitLab's `@hashed/...` path directly, or map via a table?
- One walgit "instance" per storage, or one shared instance with namespaced repos?
- Should walgit's own HTTP/web UI be disabled entirely in this mode?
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
