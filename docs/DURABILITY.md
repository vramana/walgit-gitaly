# Durability contract

walgit-gitaly replaces Gitaly. The object store (the bucket) is the only durable state; every
local directory is a cache. These invariants hold at every moment, including after any crash,
timeout, cancellation, restart or storage error:

- **A.** Opened from the bucket alone with an empty cache, every existing repository opens and
  passes `git fsck --connectivity-only`.
- **B.** Every acknowledged write is in the bucket; an unacknowledged one is fully there or
  not at all.
- **C.** Success is never reported for something the bucket does not hold.

Once a write is persisted (its manifest CAS succeeded) nothing ever has to repair it.

**What we assume of the bucket:** a 2xx to a PUT means the object is stored and readable
(S3 and Hetzner Object Storage give strong read-after-write consistency); conditional PUTs
(`If-Match`, `If-None-Match: *`) are honoured. A reply may be lost or garbled (Hetzner answers
some losing conditional PUTs with 500), and any request may reach the bucket late.

"Exists" means: `manifest.pb` is present and is not a tombstone (`removed`). A manifest that
does not decode is a *damaged* repository: it exists (so it can be reported and removed), and
reads answer `DataLoss`.

## The five rules

1. **Objects get unique keys and are never overwritten with different content; they are
   uploaded before a manifest names them.** Packs are content-addressed (`wal/<checksum>`);
   log segments are unique per write attempt (`log/<seq>-<uuid>.pb`); checkpoints too.
   An upload that fails or whose reply is lost is settled by looking (a pack of the expected
   size is there) or simply sent again (a segment: same bytes, a key nobody else writes).
2. **The manifest CAS is the only commit point.** Any failure of it, a 412 included (a lost
   reply to a retried request looks the same), is decided by re-reading the manifest: if it
   lists a segment this request wrote, the write committed; otherwise re-sync and retry with
   a CAS on the version then current, so an earlier attempt and the retry can never both land
   (`walgit-wal` `publish::cas_landed`).
3. **The local cache only ever holds what a committed manifest references.** New objects are
   built in a scratch repository (`write::Scratch`, borrowing the cache's objects read-only);
   the new pack stays there through the commit and walgit moves it into the cache afterwards.
   A request that fails, is cancelled or is killed leaves nothing in the cache, so nothing
   built later can lean on an object the bucket lacks.
4. **Every use of the cache checks it against the bucket.** Each manifest has a random
   `incarnation`; the local copy records it. A sync re-reads the manifest (conditional GET):
   a tombstone, or another incarnation (the path was removed and created again), answers
   NotFound and drops the cached handle; open discards a local copy of another incarnation.
   A stale `commit-graph-chain.lock` left by a killed process is removed.
5. **Nothing is deleted while serving a request.** Removing a repository replaces its
   manifest with a tombstone (a CAS on the version read); its objects stay, unreferenced.
   Segments of attempts that lost their CAS stay, unreferenced. S3 has no conditional DELETE,
   and a DELETE that reached the bucket late would hit whatever is at that key then; with no
   DELETEs there is no such case. Sidecars (custom hooks, pool link) are cleared by writing
   them empty.

Creates are one manifest write too (`Registry::create_with`): a populated create (fork,
import, replication, pool) fills an empty scratch repository, then walgit uploads its pack and
first log segment and creates the manifest (or takes a tombstone over) with one conditional
PUT. Before it nothing is visible; after it the whole repository is. A create's own lost
reply is recognised by its incarnation.

Before every commit, `write::commit` checks that each new ref target is connected using only
the manifest's packs and the pack being added (`git rev-list --objects --not --all`). By
rule 3 this cannot fail; it is kept as a cheap guard (about 100 ms on a repository with
200 000 commits and 5 000 refs).

## Operations

"Commit" means `write::commit` → walgit publish (rules 1–2).

| Operation | Bucket writes, in order |
|---|---|
| Push (`PostReceivePack`, `SSHReceivePack`) | pack (from the quarantine), log segment, manifest CAS |
| `OperationService` (commits, merges, cherry-picks, reverts, rebases, squash, tags, branches) | same as push (scratch pack, then commit) |
| `WriteRef`, `UpdateReferences`, `DeleteRefs`, `FetchSourceBranch`, `FetchBundle`, `FetchRemote`, `ApplyBfgObjectMapStream`, `FetchIntoObjectPool` | commit (with or without a new pack) |
| `CreateRepository`, `CreateRepositoryFromURL` / `FromBundle` / `FromSnapshot`, `CreateFork`, `CreateObjectPool` | pack, log segment, manifest create (one write) |
| `ReplicateRepository`, new target | as a create; then read back from the bucket alone (a separate registry with an empty cache) and compared with the source; one that does not verify is removed again |
| `ReplicateRepository`, existing target | commit; then the same read-back (it only reads: a failure reports an error and GitLab keeps the source) |
| `OptimizeRepository`, automatic checkpoints | refs snapshot and checkpoint (unique keys), manifest CAS |
| `PruneUnreachableObjects` | nothing (no object is ever deleted) |
| `RemoveRepository`, `DeleteObjectPool` | tombstone (manifest CAS) |
| `SetCustomHooks`, `RestoreCustomHooks`, `LinkRepositoryToObjectPool`, `DisconnectGitAlternates` | sidecar PUT (`sidecar/<incarnation>/<name>`; empty = cleared) |

## What a crash leaves

- Before the manifest write: objects no manifest names (harmless; they stay), a scratch
  directory (temporary; removed with the process's temp dir), nothing in the cache.
- After it: the write is persisted. The cache may be behind (the new pack not yet moved in,
  refs not applied); the next sync catches it up from the log.
- A local copy set aside to be discarded (`*.discarded-*`) is removed at the next start.

## Tests

- `tests/write_faults.rs`: every bucket write of a push, a create and a replication fails as
  landed-then-500, landed-then-412 and not-landed; then an empty-cache fsck, and acknowledged
  results must be there.
- `tests/retry_after_kill.rs`: for `UserCommitFiles`, `UserMergeToRef`, `UserCherryPick`,
  `UserRevert`, `UserSquash`, `FetchSourceBranch`, `FetchRemote` and `FetchBundle`, every
  bucket write of the first attempt fails (each fault kind, or hangs as if the process were
  killed); the server restarts on the same cache and the identical request must succeed and
  pass an empty-cache fsck.
- `tests/random_sequences.rs`: seeded random sequences on two instances sharing one bucket
  (create, replicate, commit, remove, delete branch, reads that cache handles, restarts that
  keep the cache, identical retries) with random faults, writes that land after their sender
  gave up, and cancellations; judged after every step from the bucket alone (A, B, C).
- `tests/lifecycle_regressions.rs`: a removal sends no manifest DELETE; a create after a
  removal on another instance is fresh; a create killed at its manifest write leaves nothing.
- walgit `crates/walgit-wal/tests/lifecycle.rs`: tombstones and takeover; a handle of a
  removed repository is never reused.

## Model

`spec/lifecycle.spock` models the rules (two instances, incarnations, requests that land late,
kills, restarts) and is checked with [spock](https://github.com/leostera/spock) in CI
(`npx spock-cli@0.21.0 check spec/lifecycle.spock`). Model `simple` holds A, B/C and "a retry
is never refused over a cache leftover"; each `without_*` model takes one rule away and finds
the failure it prevents; `upstream` (walgit as first used) fails in four steps.

## Known limits

- Storage only grows: removed repositories, unreachable commits and lost attempts' segments
  stay in the bucket. Reclaiming them, or purging a leaked secret, would be a separate offline
  tool; there is none.
- Locks are per instance. GitLab sends one storage's calls to one address; two instances
  serving one storage rely on the bucket CASes alone (which hold A–C) but may fail more
  operations.
- If a checkpoint folds a push's segment out of the manifest between that push's lost CAS
  reply and its re-read, the push cannot see that it committed; its retry then reports a ref
  conflict for a push that did land.
- GitLab answered 500 when deleting a project whose repository is damaged; the cause is not
  found.
