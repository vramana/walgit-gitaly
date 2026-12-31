//! The write path: create objects in a scratch repository, then publish them and the ref updates
//! through walgit's WAL (one manifest CAS). Nothing is acknowledged before that CAS succeeds.
//!
//! ```text
//! let scratch = Scratch::new(&cache_dir).await?;       // alternates → the synced cache
//! git::run(scratch.path(), ["commit-tree", ...])        // objects land loose in scratch
//! write::publish(&repo, Some(&scratch), updates).await?;
//! ```

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tonic::Status;
use walgit_git::{IngestOptions, IngestedPack, LocalRepo};
use walgit_proto::v1::{RefTransaction, RefUpdate};
use walgit_wal::{PublishResult, RefError};

use crate::git::{self, GitDir};
use crate::state::{OpenRepo, wal_status};

/// A throw-away bare repository whose object store borrows the cached repository's objects
/// through `objects/info/alternates`. New objects written here are packed and published by
/// [`publish`]; the cached repository itself is never written to.
pub struct Scratch {
    _dir: tempfile::TempDir,
    repo: PathBuf,
    git: GitDir,
}

impl Scratch {
    /// A scratch repository borrowing the objects of `cache` (a synced repository directory).
    pub async fn new(cache: &GitDir) -> Result<Self, Status> {
        let local = cache.path.as_path();
        let format = git::run(&cache.at(local), ["rev-parse", "--show-object-format"]).await?;
        let format = String::from_utf8_lossy(&format).trim().to_owned();
        let dir = cache
            .exec
            .tempdir("scratch-")
            .map_err(|e| Status::internal(format!("scratch dir: {e}")))?;
        let repo = dir.path().join("repo.git");
        let init = git::run_raw(
            &cache.at(dir.path()),
            [
                "init".as_ref(),
                "--bare".as_ref(),
                "--quiet".as_ref(),
                format!("--object-format={format}").as_ref(),
                repo.as_os_str(),
            ],
            None,
        )
        .await?;
        if !init.success() {
            return Err(Status::internal(format!(
                "scratch init: {}",
                init.stderr_str()
            )));
        }
        // Borrow exactly the objects the manifest referenced at the sync this scratch is built
        // on (links to those packs), never the whole cache: objects that only lie in the cache
        // (a pack whose publish never committed, left by a kill) would otherwise be left out of
        // this scratch's pack while the bucket lacks them.
        let borrowed = match &cache.live_packs {
            Some(packs) => {
                let view = dir.path().join("view");
                let pack_dir = view.join("pack");
                tokio::fs::create_dir_all(&pack_dir)
                    .await
                    .map_err(|e| Status::internal(format!("scratch view: {e}")))?;
                for checksum in packs.iter() {
                    for ext in ["pack", "idx", "rev"] {
                        let name = format!("pack-{checksum}.{ext}");
                        let src = local.join("objects/pack").join(&name);
                        if ext == "rev" && !src.exists() {
                            continue;
                        }
                        std::os::unix::fs::symlink(&src, pack_dir.join(&name)).map_err(|e| {
                            Status::internal(format!("scratch view: {}: {e}", src.display()))
                        })?;
                    }
                }
                view
            }
            None => local.join("objects"),
        };
        let alternates = repo.join("objects/info/alternates");
        tokio::fs::write(&alternates, format!("{}\n", borrowed.display()))
            .await
            .map_err(|e| Status::internal(format!("scratch alternates: {e}")))?;
        Ok(Self {
            _dir: dir,
            git: cache.at(&repo),
            repo,
        })
    }

    /// The scratch repository; run plumbing here to create objects.
    pub fn path(&self) -> &Path {
        &self.repo
    }

    pub fn git(&self) -> &GitDir {
        &self.git
    }

    /// The scratch object directory, to read the cached repository *with* the new objects
    /// (`GitDir { object_dir: Some(..) }`, and Gitaly's quarantine semantics).
    pub fn object_dir(&self) -> PathBuf {
        self.repo.join("objects")
    }

    /// Ids of objects written into the scratch repository itself, loose or packed (not the ones
    /// borrowed through alternates, which are hidden while listing).
    async fn new_objects(&self) -> Result<Vec<String>, Status> {
        let alternates = self.repo.join("objects/info/alternates");
        let saved = tokio::fs::read(&alternates)
            .await
            .map_err(|e| Status::internal(format!("reading alternates: {e}")))?;
        tokio::fs::remove_file(&alternates)
            .await
            .map_err(|e| Status::internal(format!("hiding alternates: {e}")))?;
        let listed = git::run(
            &self.git,
            [
                "cat-file",
                "--batch-check=%(objectname)",
                "--batch-all-objects",
                "--unordered",
            ],
        )
        .await;
        tokio::fs::write(&alternates, saved)
            .await
            .map_err(|e| Status::internal(format!("restoring alternates: {e}")))?;
        Ok(String::from_utf8_lossy(&listed?)
            .lines()
            .map(str::to_owned)
            .collect())
    }

    /// Hand the scratch repository's own objects to `local` as one ingested pack (`None` when
    /// there are none), without ever holding pack data in memory.
    ///
    /// When everything new is already one pack on disk (what `git fetch`, `index-pack` and
    /// `clone` leave), that file is streamed in as it is. Otherwise (loose objects, several
    /// packs) `pack-objects` is piped straight into the ingest.
    async fn ingest(&self, local: &LocalRepo) -> Result<Option<IngestedPack>, Status> {
        let opts = IngestOptions {
            fsck: false,
            max_bytes: None,
            thin: false,
        };
        let objects = self.repo.join("objects");
        let packs = own_packs(&objects.join("pack"))?;
        if !has_loose_objects(&objects)? {
            match packs.as_slice() {
                [] => return Ok(None),
                [pack] => {
                    let file = tokio::fs::File::open(pack).await.map_err(|e| {
                        Status::internal(format!("opening {}: {e}", pack.display()))
                    })?;
                    return local
                        .ingest_pack(file, opts)
                        .await
                        .map_err(|e| Status::internal(format!("ingest: {e}")));
                }
                _ => {}
            }
        }
        let ids = self.new_objects().await?;
        if ids.is_empty() {
            return Ok(None);
        }
        let mut cmd = git::command(
            &self.git,
            [
                "-c",
                "pack.windowMemory=100m",
                "pack-objects",
                "--stdout",
                "--quiet",
            ],
        );
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| Status::internal(format!("spawning pack-objects: {e}")))?;
        let (Some(mut stdin), Some(stdout), Some(mut stderr)) =
            (child.stdin.take(), child.stdout.take(), child.stderr.take())
        else {
            return Err(Status::internal("pack-objects: missing pipes"));
        };
        let feed = tokio::spawn(async move {
            for id in ids {
                if stdin.write_all(id.as_bytes()).await.is_err()
                    || stdin.write_all(b"\n").await.is_err()
                {
                    break;
                }
            }
            let _ = stdin.shutdown().await;
        });
        let errors = tokio::spawn(async move {
            let mut buf = Vec::new();
            let _ = stderr.read_to_end(&mut buf).await;
            buf
        });
        let ingested = local.ingest_pack(stdout, opts).await;
        let status = child
            .wait()
            .await
            .map_err(|e| Status::internal(format!("waiting for pack-objects: {e}")))?;
        let _ = feed.await;
        let stderr = errors.await.unwrap_or_default();
        if !status.success() {
            return Err(Status::internal(format!(
                "pack-objects: {}",
                String::from_utf8_lossy(&stderr).trim()
            )));
        }
        ingested.map_err(|e| Status::internal(format!("ingest: {e}")))
    }
}

/// `*.pack` files directly in `dir` (none if it does not exist).
fn own_packs(dir: &Path) -> Result<Vec<PathBuf>, Status> {
    let entries = match std::fs::read_dir(dir) {
        Ok(e) => e,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(Status::internal(format!("listing {}: {e}", dir.display()))),
    };
    let mut packs: Vec<PathBuf> = entries
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "pack"))
        .collect();
    packs.sort();
    Ok(packs)
}

/// Whether `objects` holds any loose object (`objects/xx/...`).
fn has_loose_objects(objects: &Path) -> Result<bool, Status> {
    let entries = std::fs::read_dir(objects)
        .map_err(|e| Status::internal(format!("listing {}: {e}", objects.display())))?;
    for entry in entries.filter_map(Result::ok) {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.len() == 2
            && name.bytes().all(|b| b.is_ascii_hexdigit())
            && std::fs::read_dir(entry.path()).is_ok_and(|mut d| d.next().is_some())
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// A ref update: `old` = expected current value (`None` = don't check, all-zero = must not
/// exist), `new` all-zero = delete.
#[derive(Debug, Clone)]
pub struct Update {
    pub name: String,
    pub old: Option<String>,
    pub new: String,
}

/// Point `HEAD` at `target` (a full ref name).
pub fn head_update(target: &str) -> RefUpdate {
    RefUpdate {
        name: "HEAD".into(),
        new_symbolic_target: target.into(),
        ..RefUpdate::default()
    }
}

/// Why a publish did not apply.
#[derive(Debug)]
pub enum PublishError {
    /// A ref's current value was not the expected `old`.
    Conflict {
        name: String,
        message: String,
    },
    Other(Status),
}

impl From<PublishError> for Status {
    fn from(e: PublishError) -> Self {
        match e {
            PublishError::Conflict { name, message } => {
                Status::failed_precondition(format!("reference update failed: {name}: {message}"))
            }
            PublishError::Other(s) => s,
        }
    }
}

/// Pack `scratch`'s new objects (if any) and publish them atomically with `updates`.
///
/// Updates whose `old` is `None` are checked against the ref's current value at publish time
/// (read from the synced cache), so a concurrent writer still loses cleanly.
pub async fn publish(
    repo: &OpenRepo,
    scratch: Option<&Scratch>,
    updates: Vec<Update>,
    extra: Vec<RefUpdate>,
) -> Result<u64, PublishError> {
    let current = current_refs(repo).await.map_err(PublishError::Other)?;
    let zero = zero_oid(repo).await.map_err(PublishError::Other)?;
    let mut txn = RefTransaction {
        updates: Vec::with_capacity(updates.len() + extra.len()),
        push_options: Vec::new(),
        atomic: true,
    };
    for u in updates {
        let old = match u.old {
            Some(old) => old,
            None => current
                .get(&u.name)
                .cloned()
                .unwrap_or_else(|| zero.clone()),
        };
        txn.updates.push(RefUpdate {
            name: u.name,
            old_oid: old,
            new_oid: u.new,
            new_symbolic_target: String::new(),
            new_peeled: String::new(),
        });
    }
    txn.updates.extend(extra);
    for u in &txn.updates {
        walgit_git::validate_ref_update(u)
            .map_err(|e| PublishError::Other(Status::invalid_argument(e.to_string())))?;
    }

    let ingested = match scratch {
        Some(s) => s
            .ingest(repo.handle.local())
            .await
            .map_err(PublishError::Other)?,
        None => None,
    };
    let _claim = ingested.as_ref().map(|p| PackClaim::new(repo, p));
    repo.handle.local().fill_peeled(&mut txn);
    if txn.updates.is_empty() {
        return Ok(0);
    }
    let result: PublishResult = commit(repo, ingested.as_ref(), txn, HashMap::new())
        .await
        .map_err(PublishError::Other)?;
    for (name, r) in result.per_ref {
        if let Err(e) = r {
            let message = match e {
                RefError::Conflict { expected, actual } => {
                    format!("expected {expected}, got {actual}")
                }
                other => other.to_string(),
            };
            return Err(PublishError::Conflict { name, message });
        }
    }
    Ok(result.seq)
}

/// The one way a ref change made on this server reaches the WAL (pushes, operations, ref
/// RPCs, imports, replication). Before walgit commits it, every new ref target must be
/// connected using only objects the manifest references (its packs) and the pack being
/// added: never objects that merely lie in the local cache (a pack ingested by a publish that
/// did not commit, say), which the bucket may not hold. walgit then confirms every newly
/// referenced object is in the bucket before the manifest CAS (`cas_manifest`).
pub async fn commit(
    repo: &OpenRepo,
    pack: Option<&IngestedPack>,
    txn: RefTransaction,
    meta: HashMap<String, String>,
) -> Result<PublishResult, Status> {
    let tips: Vec<String> = txn
        .updates
        .iter()
        .filter(|u| {
            u.new_symbolic_target.is_empty() && !crate::repository_util::is_zero_oid(&u.new_oid)
        })
        .map(|u| u.new_oid.clone())
        .collect();
    if !tips.is_empty() {
        connected_in_manifest(repo, &tips, pack).await?;
    }
    repo.handle
        .publish_push(pack.cloned(), txn, meta)
        .await
        .map_err(wal_status)
}

/// A publish's hold on a pack it ingested into the local cache. Dropped (success, failure,
/// or the request's future dropped), the last holder removes the pack from the cache unless
/// the manifest references it: the cache then holds only what the manifest references, so
/// nothing later can lean on objects the bucket lacks. Counted per process, so a failing
/// request never removes a pack an identical concurrent request is still publishing.
pub struct PackClaim {
    repo: OpenRepo,
    checksum: walgit_git::ObjectId,
    key: String,
}

impl PackClaim {
    pub fn new(repo: &OpenRepo, pack: &IngestedPack) -> Self {
        let key = format!("{}/{}", repo.r.id, pack.checksum.to_hex());
        if let Ok(mut m) = repo.r.storage.inflight_packs.lock() {
            *m.entry(key.clone()).or_insert(0) += 1;
        }
        Self {
            repo: repo.clone(),
            checksum: pack.checksum,
            key,
        }
    }
}

impl Drop for PackClaim {
    fn drop(&mut self) {
        let last = match self.repo.r.storage.inflight_packs.lock() {
            Ok(mut m) => match m.get_mut(&self.key) {
                Some(n) if *n > 1 => {
                    *n -= 1;
                    false
                }
                _ => {
                    m.remove(&self.key);
                    true
                }
            },
            Err(_) => false,
        };
        if !last {
            return;
        }
        let hex = self.checksum.to_hex().to_string();
        if self
            .repo
            .handle
            .manifest()
            .packs
            .iter()
            .any(|p| p.checksum == hex)
        {
            return;
        }
        tracing::info!(repo = %self.repo.r.id, pack = %hex, "removing a pack whose publish did not commit");
        if let Err(e) = self.repo.handle.local().remove_pack(&self.checksum) {
            tracing::warn!(repo = %self.repo.r.id, pack = %hex, error = %e, "removing an unpublished pack");
        }
    }
}

/// `tips` and everything they reach exist in the manifest's packs plus `pack`, stopping at
/// what the current refs reach. Runs `rev-list` against an object directory holding links to
/// exactly those packs.
async fn connected_in_manifest(
    repo: &OpenRepo,
    tips: &[String],
    pack: Option<&IngestedPack>,
) -> Result<(), Status> {
    let guard = repo.handle.sync().await.map_err(|e| repo.sync_error(e))?;
    let manifest = guard.manifest();
    let local = guard.local();
    let view = repo
        .r
        .exec
        .tempdir("connectivity-")
        .map_err(|e| Status::internal(format!("connectivity: {e}")))?;
    let pack_dir = view.path().join("pack");
    std::fs::create_dir_all(&pack_dir)
        .map_err(|e| Status::internal(format!("connectivity: {e}")))?;
    let link = |pack_file: &Path| -> Result<(), Status> {
        for ext in ["pack", "idx", "rev"] {
            let src = pack_file.with_extension(ext);
            if ext == "rev" && !src.exists() {
                continue;
            }
            let Some(name) = src.file_name() else {
                continue;
            };
            std::os::unix::fs::symlink(&src, pack_dir.join(name)).map_err(|e| {
                Status::internal(format!("connectivity: linking {}: {e}", src.display()))
            })?;
        }
        Ok(())
    };
    for p in &manifest.packs {
        let path = local
            .path()
            .join("objects/pack")
            .join(format!("pack-{}.pack", p.checksum));
        if !path.exists() {
            return Err(Status::unavailable(format!(
                "connectivity: pack {} of the manifest is not in the local copy",
                p.checksum
            )));
        }
        link(&path)?;
    }
    if let Some(p) = pack
        && !manifest
            .packs
            .iter()
            .any(|m| m.checksum == p.checksum.to_hex().to_string())
    {
        link(&p.pack_path)?;
    }
    let mut input = tips.join("\n");
    input.push('\n');
    let mut cmd = git::command_in(
        &repo.r.exec,
        local.path(),
        [
            "rev-list",
            "--objects",
            "--stdin",
            "--not",
            "--all",
            "--quiet",
        ],
    );
    cmd.env("GIT_OBJECT_DIRECTORY", view.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let mut child = cmd
        .spawn()
        .map_err(|e| Status::internal(format!("connectivity: {e}")))?;
    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(input.as_bytes()).await;
        let _ = stdin.shutdown().await;
    }
    let out = child
        .wait_with_output()
        .await
        .map_err(|e| Status::internal(format!("connectivity: {e}")))?;
    drop(guard);
    if !out.status.success() {
        tracing::error!(repo = %repo.r.id, stderr = %String::from_utf8_lossy(&out.stderr).trim(), "new refs reach objects the manifest does not reference");
        return Err(Status::failed_precondition(format!(
            "the new refs need objects the repository does not hold: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }
    Ok(())
}

/// Current refs (name → oid) from a refs-level sync.
pub async fn current_refs(repo: &OpenRepo) -> Result<HashMap<String, String>, Status> {
    let guard = repo
        .handle
        .sync_refs()
        .await
        .map_err(|e| repo.sync_error(e))?;
    let refs = guard
        .local()
        .refs()
        .map_err(|e| Status::internal(e.to_string()))?;
    Ok(refs.refs.into_iter().map(|r| (r.name, r.oid)).collect())
}

/// The all-zero object id for the repository's hash.
pub async fn zero_oid(repo: &OpenRepo) -> Result<String, Status> {
    let dir = GitDir::new(&repo.r.exec, repo.handle.local().path());
    let format = git::run(&dir, ["rev-parse", "--show-object-format"]).await?;
    Ok(match String::from_utf8_lossy(&format).trim() {
        "sha256" => "0".repeat(64),
        _ => "0".repeat(40),
    })
}

/// Publish `scratch`'s new objects without any ref update (one tier-0 pack entry), for RPCs that
/// only create objects (`UserSquash`). `None` when the scratch repository holds no new objects.
pub async fn publish_objects(repo: &OpenRepo, scratch: &Scratch) -> Result<Option<u64>, Status> {
    let ids = scratch.new_objects().await?;
    if ids.is_empty() {
        return Ok(None);
    }
    let dir = scratch
        .git
        .exec
        .tempdir("objects-")
        .map_err(|e| Status::internal(format!("pack dir: {e}")))?;
    let mut input = ids.join("\n");
    input.push('\n');
    let base = dir.path().join("pack");
    let out = git::run_raw(
        &scratch.git,
        [
            "pack-objects".as_ref(),
            "--quiet".as_ref(),
            base.as_os_str(),
        ],
        Some(input.as_bytes()),
    )
    .await?;
    if !out.success() {
        return Err(Status::internal(format!(
            "pack-objects: {}",
            out.stderr_str()
        )));
    }
    let checksum = out.stdout_str().trim().to_owned();
    let pack = dir.path().join(format!("pack-{checksum}.pack"));
    let idx = dir.path().join(format!("pack-{checksum}.idx"));
    match repo.handle.add_pack(&pack, &idx, 0, None).await {
        Ok(seq) => Ok(Some(seq)),
        Err(e) => {
            // `add_pack` installs the pack locally before it publishes: drop it again unless
            // the manifest references it (see `discard_unpublished`).
            if !repo
                .handle
                .manifest()
                .packs
                .iter()
                .any(|p| p.checksum == checksum)
                && let Ok(oid) = walgit_git::ObjectId::from_hex(checksum.as_bytes())
            {
                let _ = repo.handle.local().remove_pack(&oid);
            }
            Err(wal_status(e))
        }
    }
}
