# Durability contract

walgit-gitaly replaces Gitaly. The object store (the bucket) is the only durable state; every
local directory is a cache. These invariants hold at every moment, including after any crash,
timeout, cancellation, restart or storage error:

- **A.** Opened from the bucket alone with an empty cache, every existing repository opens and
  passes `git fsck --connectivity-only`.
- **B.** Every acknowledged write is in the bucket; an unacknowledged one is fully there or
  not at all.
- **C.** Success is never reported for something the bucket does not hold.

"Exists" means: `manifest.pb` is present, decodes, and is neither `pending_create` nor a
tombstone (`removed`). A manifest that
does not decode is a *damaged* repository: it exists (so it can be reported and removed), and
reads answer `DataLoss`.

## Mechanisms

Every rule below is enforced in code at one place; the sections after this list say which
operation relies on which.

1. **One manifest writer** (`walgit-wal` `publish::cas_manifest`). Every manifest update
   (push, compaction, settings, pack annotation, classification, checkpoint, create seal) goes
   through it. Before the conditional PUT it confirms, with a HEAD each, that every object the
   new manifest references and the old one did not (packs, indexes, side files, log segments,
   checkpoint and refs snapshot) is in the bucket at the size the manifest records; any miss
   refuses the write. After the PUT it reads the manifest version back; a different version
   makes the write *unconfirmed*, decided like a lost response (below). Content integrity of
   what is HEADed: keys of packs and snapshots are content-addressed, packs carry git's own
   trailer checksum (verified by `index-pack` when any instance downloads them), the S3 SDK
   sends request checksums on PUT, and the manifest records sizes. A full re-download per
   commit is not done (see Costs).
2. **Ambiguous outcomes are decided from the bucket.** Conditional PUTs are sent without SDK
   retries; a 5xx, a timeout or no answer is settled by re-reading the object (exact bytes =
   ours; condition excluded = lost; unchanged = try again). A failed manifest CAS, a 412
   included, re-reads the manifest and looks for our log segment (`resolve_cas`): referenced =
   committed, provably unreferenceable = lost, anything else = unknown (error, nothing
   deleted).
3. **One commit path for ref changes** (`walgit-gitaly` `write::commit`). Pushes,
   `OperationService`, ref RPCs, imports, forks, replication and pool fetches all commit
   through it. Before handing the transaction to walgit, every new ref target must be
   connected using only objects the manifest references: `git rev-list --objects --not --all`
   runs against an object directory holding links to exactly the manifest's packs plus the
   pack being added, never the local cache as a whole. Scratch repositories borrow objects
   the same way: their alternates point at a view of the manifest's packs (`Scratch::new`), so
   a write can never build on an object the bucket lacks. A pack ingested for a publish that
   did not commit is removed from the cache again once no request carrying the same pack still
   holds it (`PackClaim`, counted per repository and checksum, so two identical concurrent
   requests cannot delete each other's pack). A process killed in between leaves such packs
   (and loose objects) behind; opening a repository drops every local pack the manifest does
   not reference and every loose object (`Registry::open` → `drop_unreferenced`).
4. **Creates are atomic** (`Registry::create_pending` → populate → `RepoHandle::seal_create`).
   The manifest is written `pending_create` (invisible: `RepositoryExists` false, `open`
   NotFound, walks skip it, on the creating instance too: a pending handle is never put in the
   handle cache), populated, verified where applicable, and sealed with one CAS. A create that
   fails or is cancelled stays invisible; nothing is deleted; the next create of the path takes
   the unfinished manifest (or a tombstone) over with a CAS on its version. Create never returns
   a cached handle: it drops any under the per-repository gate and reads the bucket.
5. **Incarnations and layouts.** Every repository gets a random `incarnation` at create; new
   repositories (layout 1) keep every object but the manifest under `i/<incarnation>/`. Log
   segment keys are attempt-unique (`log/<inc>/<seq>-<uuid>.pb`), so no key is ever written
   twice. A removal commits by replacing the manifest with a **tombstone** (`removed = true`)
   through `cas_manifest`, conditional on the version it read and read back like any other
   manifest write; an ambiguous outcome is settled by re-reading (a tombstone of the same
   incarnation = removed; the same incarnation still live = try again; another incarnation =
   not ours, NotFound). The manifest is never DELETEd: S3 has no conditional DELETE, and one
   that reached the bucket late would remove whatever manifest is there then. Only after the
   tombstone is confirmed does the removal delete its own incarnation's subtree (or, for repositories created before layouts, its flat objects, never
   an `i/` subtree): a removal can never touch another incarnation's objects, even one created
   on another instance while the removal runs. A local copy records its incarnation; one that
   does not match the manifest is discarded on open, and create starts from an empty directory.
   Hence no DELETE is ever sent for a key that can later be referenced: a deleted object
   belongs to an incarnation whose manifest is a tombstone, and no new manifest can name it.
6. **Read back what is reported.** `ReplicateRepository` (after which GitLab deletes the
   original) opens the copy with a separate registry over a fresh temporary cache, downloads
   it from the bucket alone, and compares every ref, HEAD and object connectivity with the
   source before reporting success; a new replica is verified *before* it is sealed. Sidecar
   writes (custom hooks, pool link) are read back and compared. For an *existing* target the
   read-back runs after the commit and writes nothing: the target is at the state of its last
   successful manifest CAS (old or new), which is whole by (1) and (3). A failed read-back
   reports an error, so GitLab keeps the source and retries; it cannot damage the target. A
   read-back that could not *read* (a storage error) is `Unavailable`; only a mismatch or
   missing objects are `DataLoss`.
7. **Per-repository lifecycle lock** (`Storage::lifecycle_lock`): creates and removals of one
   repository are serialised on an instance; removals run to completion in their own task.
8. **Cached handles are not trusted.** Every open re-validates its handle against the bucket
   (conditional GET on the manifest version): a manifest that is absent, a tombstone, or of
   another incarnation answers NotFound, and a removal evicts this instance's handle before and
   after its tombstone commits. A repository removed on another instance is gone here on the
   next request.

## Operations

For each: what it trusts in the local cache, what orders its bucket writes, and why A, B and C
hold. "Commit" means `write::commit` → walgit publish → `cas_manifest`.

| Operation | Trusts in the cache | Bucket writes, in order | A / B / C |
|---|---|---|---|
| Push (`PostReceivePack`, `SSHReceivePack`) | refs (from the WAL); objects of the manifest's packs, but only via the manifest-pack view | pack + idx (content-addressed, create-if-absent), log segment (create), manifest (CAS) | A: (1)+(3). B: one CAS is the commit point; before it nothing is referenced, after it everything is. C: (1) read-back + (2) |
| `UserCommitFiles`, merges, cherry-picks, reverts, rebases, tags, branch create/delete (`OperationService`) | same as push | same as push (scratch pack, then commit) | same as push |
| `UserSquash` (objects only, no ref) | none | pack via `add_pack` (compaction entry): pack, log segment, manifest (CAS) | (1); the pack is unreachable from refs, so A cannot depend on it |
| `WriteRef`, `UpdateReferences`, `DeleteRefs`, `FetchSourceBranch`, `FetchBundle`, `FetchRemote`, `ApplyBfgObjectMapStream` | same as push | commit (with or without a new pack) | same as push |
| `CreateRepository` | none | manifest (create, pending), then seal (CAS) | (4) |
| `CreateRepositoryFromURL` / `FromBundle` / `FromSnapshot`, `CreateFork` | the staged source (a scratch clone), not the cache | pending manifest; commit of the staged objects; seal | (4) + commit |
| `ReplicateRepository` (new target) | source refs via `ListRefs` of the source Gitaly | pending manifest; commit; bucket read-back (6); seal; custom hooks (read back) | (4) + commit + (6) |
| `ReplicateRepository` (existing target) | as push | commit; bucket read-back (6); custom hooks | commit + (6); a mismatch is reported as an error (GitLab keeps the source) |
| `CreateObjectPool` | the origin's synced copy | as a create from a staged source | (4) |
| `FetchIntoObjectPool` | as push | commit | commit |
| `LinkRepositoryToObjectPool`, `DisconnectGitAlternates` | none | sidecar PUT/DELETE, read back | not referenced by the manifest; (6) for C |
| `SetCustomHooks`, `RestoreCustomHooks` | none | sidecar PUT/DELETE, read back | as above |
| `OptimizeRepository`, automatic checkpoints | the refs snapshot is taken from the synced copy at a fixed seq | refs snapshot + checkpoint (attempt-unique keys), manifest (CAS via (1)) | (1); a phantom 412 re-reads and finds its own checkpoint |
| `PruneUnreachableObjects` | — | nothing (walgit keeps the bucket; no GC runs here) | trivially |
| `RemoveRepository`, `DeleteObjectPool` | none | tombstone (manifest CAS, read back), then its own incarnation's objects | (5); once the tombstone is confirmed the repository is gone; leftovers are unreferenced |
| `RenameRepository` | — | not implemented (GitLab 19.6.3 does not call it) | — |

## Deletes

Rule: never delete a bucket object that a live manifest references, or that an in-flight
publish may be about to reference; never delete on a guess (an error, a 412, "I could not see
it" is not evidence). The deletes that exist:

- **Own log segment after a lost CAS** (`drop_own_slot`): only for `CasOutcome::Lost` (a 412,
  and a fresh manifest that does not reference the segment, and no checkpoint covering its
  seqs). Our `If-Match` names a version that is gone, so no manifest can ever reference it;
  the delete is conditional on the version we wrote.
- **Burned orphan segments** (`sweep_burned`): after our own CAS succeeded; their writers'
  CASes were conditioned on a version ours replaced, so none can land.
- **Repository removal**: never the manifest (it becomes a tombstone); after the tombstone is
  confirmed, the removed incarnation's objects only (5). An in-flight publish of the removed
  incarnation fails its CAS (the version is gone); whatever it uploads afterwards lands in that
  incarnation's subtree, which no manifest references. Its DELETEs may land arbitrarily late
  and still touch nothing live.
- **Sidecars** (custom hooks, pool link): on request; not referenced by the manifest.
- **Leases**: conditional on the holder's version; coordination only.
- **Local** (never the bucket): scratch of dead instances, discarded local copies
  (`*.discarded-*`, also swept at startup), packs whose publish did not commit, superseded
  local packs.

**Garbage sweep (not implemented yet; this is the rule it must follow).** It may delete:
(a) a whole `i/<incarnation>/` subtree when the repository's manifest is absent or names a
different incarnation, the subtree's newest object is older than a grace period G, and the
manifest is re-read immediately before deleting; (b) within the live incarnation, an object
the current manifest does not reference, older than G, again with the manifest re-read just
before the delete and the delete skipped if the object is referenced then. G must exceed the
longest a publish can take from its first upload to its manifest CAS (bounded by the request
deadlines; G = 24 h). Nothing referenced by the manifest is ever a candidate, and a publish
that is still running references only objects it uploaded less than G ago.

## Costs (measured 2026-12-31, local rustfs, Apple M-series)

Per commit the choke point adds: one HEAD per newly referenced object, run in parallel
(typically pack, idx, log segment: one round trip), one HEAD reading the manifest version back
(one round trip), and one `git rev-list --objects --not --all` over the manifest's packs. On a
synthetic repository with 200 000 commits, 5 000 refs and a 139 MiB pack, that rev-list takes
about 100 ms for a one-commit push and about 105 ms for a 1 000-commit push (it is dominated by
loading the refs, not by the new objects). End-to-end pushes through the test harness were
within noise of the unchecked path (232–267 ms either way, dominated by the harness). On
Hetzner the two extra round trips are two S3 HEAD latencies. If the rev-list ever matters, the
manifest's commit-graph layers can be linked into the view as well; the check is not to be
dropped.

## Tests

- `tests/write_faults.rs`: every bucket write of a push, a create and a replication fails as
  landed-then-500, landed-then-412, not-landed and swallowed; then an empty-cache fsck, and
  acknowledged results must be there.
- `tests/write_sequences.rs`: create-remove-create and replicate-remove-replicate with an
  interruption at every write of the removal and a restart keeping the cache; remove racing
  replicate.
- `tests/random_sequences.rs`: seeded random sequences on two instances sharing one bucket
  (create, replicate, commit, remove, delete branch, reads that cache handles, restarts that
  keep the cache, identical retries of failed requests) with random faults, delayed writes
  and deletes that land after their sender gave up, and cancellations; judged after every
  step from the bucket alone against a model (A, B, C). Runs in CI; `WALGIT_SEEDS` /
  `WALGIT_STEPS` widen it (20 seeds × 40 steps pass).
- `tests/retry_after_kill.rs`: for `UserCommitFiles`, `UserMergeToRef`, `UserCherryPick`,
  `UserRevert`, `UserSquash`, `FetchSourceBranch`, `FetchRemote` and `FetchBundle`, every
  bucket write of the first attempt fails (each fault kind, swallowed, or hangs as if the
  process were killed); the server restarts on the same cache and the identical request must
  succeed and pass an empty-cache fsck.
- `tests/lifecycle_regressions.rs`: a removal sends no manifest DELETE; a create after a
  removal on another instance is fresh; a pending create is invisible on its own instance.
- `tests/durability.rs`: refs cannot lean on objects only in the cache; discarded local copies
  are removed at startup.
- `tests/damaged.rs`, `tests/cold_cache.rs`, `tests/remote_gitaly.rs`: damaged repositories,
  refs-only reads on a cold cache, cancellation.

## Model

`spec/lifecycle.spock` is a model of the protocol above (two instances, incarnations,
attempt-unique keys, requests that land late, restarts) checked with
[spock](https://github.com/leostera/spock) (`npx spock-cli@0.21.0 check spec/lifecycle.spock`).
Model `fixed` holds A, B/C and "no valid request is refused"; each `without_*` model switches
one mechanism off and finds the counterexample it prevents (tombstones, attempt-unique keys,
fresh creates, hidden pending creates, the manifest-pack view). `fixed_large` is a bigger
instance (about 51 million states) to run by hand.

## Known limits

- Locks are per instance. GitLab sends one storage's calls to one address; two instances
  serving one storage concurrently rely on the bucket CASes alone (which hold A–C) but may
  fail more operations.
- A repository whose manifest does not decode leaves its incarnation subtree behind when
  removed (the layout is unknown); the sweep's rule (a) collects it.
- Content of HEADed objects is checked by size, not by re-reading (see Costs).
- Not yet covered by `retry_after_kill.rs`: `UserRebaseConfirmable`, `UserMergeBranch` (two
  phases on one stream) and `FetchIntoObjectPool`; they use the same commit path and scratch
  view.
- Open: GitLab answered 500 when deleting a project whose repository is damaged; the cause is
  not found. A lead: `FindDefaultBranchName` can answer NotFound for a damaged repository
  (GitLab's `NoRepository`), and `Repositories::DestroyService#before_delete` calls it
  (`expire_branch_cache if exists?` → `root_ref`), so GitLab may take the repository as
  already gone. `RemoveRepository` itself removes damaged repositories (`tests/damaged.rs`).
