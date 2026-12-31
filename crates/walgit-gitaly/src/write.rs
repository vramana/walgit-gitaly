//! The write path: create objects in a scratch repository, then publish them and the ref updates
//! through walgit's WAL (one manifest CAS). Nothing is acknowledged before that CAS succeeds.
//!
//! ```text
//! let scratch = Scratch::new(&cache_dir).await?;       // alternates → the synced cache
//! git::run(scratch.path(), ["commit-tree", ...])        // objects land loose in scratch
//! write::publish(&repo, Some(&scratch), updates).await?;
//! ```

use std::collections::HashMap;
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;

use tokio::io::AsyncWriteExt;
use tonic::Status;
use walgit_git::IngestedPack;
use walgit_proto::v1::{RefTransaction, RefUpdate};
use walgit_wal::{PublishResult, RefError};

use crate::exec::Exec;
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
        // Borrow the cached repository's objects. The cache only ever holds what a committed
        // manifest references (new packs enter it after their commit), so nothing built here
        // can lean on an object the bucket lacks.
        let borrowed = local.join("objects");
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

    /// An empty scratch repository borrowing nothing: the content of a repository being
    /// created (`repository_import::create_repo`).
    pub async fn empty(exec: &Arc<Exec>, format: &str) -> Result<Self, Status> {
        let dir = exec
            .tempdir("scratch-")
            .map_err(|e| Status::internal(format!("scratch dir: {e}")))?;
        let repo = dir.path().join("repo.git");
        let git = GitDir::new(exec, dir.path());
        let init = git::run_raw(
            &git,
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
        Ok(Self {
            _dir: dir,
            git: git.at(&repo),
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
        let saved = match tokio::fs::read(&alternates).await {
            Ok(saved) => Some(saved),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(Status::internal(format!("reading alternates: {e}"))),
        };
        if saved.is_some() {
            tokio::fs::remove_file(&alternates)
                .await
                .map_err(|e| Status::internal(format!("hiding alternates: {e}")))?;
        }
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
        if let Some(saved) = saved {
            tokio::fs::write(&alternates, saved)
                .await
                .map_err(|e| Status::internal(format!("restoring alternates: {e}")))?;
        }
        Ok(String::from_utf8_lossy(&listed?)
            .lines()
            .map(str::to_owned)
            .collect())
    }

    /// The scratch repository's own objects as one pack inside the scratch directory (`None`
    /// when there are none). It enters the cached repository only after its publish commits
    /// (walgit moves it in), so a failed or killed request leaves nothing in the cache.
    ///
    /// When everything new is already one pack on disk (what `git fetch`, `index-pack` and
    /// `clone` leave), that pack is used as it is; otherwise `pack-objects` writes one.
    pub async fn pack(&self) -> Result<Option<IngestedPack>, Status> {
        let objects = self.repo.join("objects");
        let packs = own_packs(&objects.join("pack"))?;
        if !has_loose_objects(&objects)? {
            match packs.as_slice() {
                [] => return Ok(None),
                [pack] => return ingested(pack).map(Some),
                _ => {}
            }
        }
        let ids = self.new_objects().await?;
        if ids.is_empty() {
            return Ok(None);
        }
        let out = self.repo.join("new-pack");
        tokio::fs::create_dir_all(&out)
            .await
            .map_err(|e| Status::internal(format!("new pack dir: {e}")))?;
        let mut input = ids.join("\n");
        input.push('\n');
        let base = out.join("pack");
        let mut cmd = git::command(
            &self.git,
            [
                OsStr::new("-c"),
                OsStr::new("pack.windowMemory=100m"),
                OsStr::new("pack-objects"),
                OsStr::new("--quiet"),
                base.as_os_str(),
            ],
        );
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| Status::internal(format!("spawning pack-objects: {e}")))?;
        if let Some(mut stdin) = child.stdin.take() {
            let _ = stdin.write_all(input.as_bytes()).await;
            let _ = stdin.shutdown().await;
        }
        let done = child
            .wait_with_output()
            .await
            .map_err(|e| Status::internal(format!("pack-objects: {e}")))?;
        if !done.status.success() {
            return Err(Status::internal(format!(
                "pack-objects: {}",
                String::from_utf8_lossy(&done.stderr).trim()
            )));
        }
        let hash = String::from_utf8_lossy(&done.stdout).trim().to_owned();
        ingested(&out.join(format!("pack-{hash}.pack"))).map(Some)
    }
}

/// An existing `pack-<hex>.pack` with its `.idx`, described for walgit.
pub(crate) fn ingested(pack: &Path) -> Result<IngestedPack, Status> {
    let bad = |what: &str| Status::internal(format!("{what}: {}", pack.display()));
    let hex = pack
        .file_stem()
        .and_then(|s| s.to_str())
        .and_then(|s| s.strip_prefix("pack-"))
        .ok_or_else(|| bad("not a pack file name"))?;
    let checksum =
        walgit_git::ObjectId::from_hex(hex.as_bytes()).map_err(|_| bad("not a pack checksum"))?;
    let idx = pack.with_extension("idx");
    let size = |p: &Path| {
        std::fs::metadata(p)
            .map(|m| m.len())
            .map_err(|e| Status::internal(format!("{}: {e}", p.display())))
    };
    // Object count: the last fanout entry of the index (after the 8-byte version-2 header).
    let bytes =
        std::fs::read(&idx).map_err(|e| Status::internal(format!("{}: {e}", idx.display())))?;
    let fanout = if bytes.starts_with(b"\xfftOc") { 8 } else { 0 };
    let last = bytes
        .get(fanout + 255 * 4..fanout + 256 * 4)
        .ok_or_else(|| bad("truncated index"))?;
    let object_count = u64::from(u32::from_be_bytes([last[0], last[1], last[2], last[3]]));
    Ok(IngestedPack {
        checksum,
        pack_size: size(pack)?,
        idx_size: size(&idx)?,
        pack_path: pack.to_path_buf(),
        idx_path: idx,
        object_count,
    })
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

/// Fill `new_peeled` of tag updates (what an annotated tag finally points at), reading objects
/// in `dir`: a scratch repository sees the cache and its own new objects, which enter the
/// cache only after the commit.
pub async fn fill_peeled(dir: &GitDir, txn: &mut RefTransaction) -> Result<(), Status> {
    let tags: Vec<usize> = txn
        .updates
        .iter()
        .enumerate()
        .filter(|(_, u)| {
            u.name.starts_with("refs/tags/")
                && u.new_symbolic_target.is_empty()
                && u.new_peeled.is_empty()
                && !u.new_oid.is_empty()
                && !crate::repository_util::is_zero_oid(&u.new_oid)
        })
        .map(|(i, _)| i)
        .collect();
    if tags.is_empty() {
        return Ok(());
    }
    let mut args = vec!["rev-parse".to_owned()];
    args.extend(
        tags.iter()
            .map(|&i| format!("{}^{{}}", txn.updates[i].new_oid)),
    );
    let out = git::run(dir, &args).await?;
    for (&i, peeled) in tags.iter().zip(String::from_utf8_lossy(&out).lines()) {
        let u = &mut txn.updates[i];
        if peeled != u.new_oid {
            u.new_peeled = peeled.to_owned();
        }
    }
    Ok(())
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
        Some(s) => s.pack().await.map_err(PublishError::Other)?,
        None => None,
    };
    let peel_dir = match scratch {
        Some(s) => s.git().clone(),
        None => GitDir::new(&repo.r.exec, repo.handle.local().path()),
    };
    fill_peeled(&peel_dir, &mut txn)
        .await
        .map_err(PublishError::Other)?;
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

/// Publish `scratch`'s new objects without any ref update (one tier-0 pack entry), for RPCs
/// that only create objects (`UserSquash`). `None` when the scratch repository holds no new
/// objects.
pub async fn publish_objects(repo: &OpenRepo, scratch: &Scratch) -> Result<Option<u64>, Status> {
    // The pack stays in the scratch until its commit; walgit moves it into the cache after.
    let Some(pack) = scratch.pack().await? else {
        return Ok(None);
    };
    repo.handle
        .add_pack(&pack.pack_path, &pack.idx_path, 0, None)
        .await
        .map(Some)
        .map_err(wal_status)
}
