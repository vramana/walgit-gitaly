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

use tonic::Status;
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
        let alternates = repo.join("objects/info/alternates");
        tokio::fs::write(
            &alternates,
            format!("{}\n", local.join("objects").display()),
        )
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

    /// Pack the scratch repository's own objects (`None` when there are none).
    async fn pack(&self) -> Result<Option<Vec<u8>>, Status> {
        let ids = self.new_objects().await?;
        if ids.is_empty() {
            return Ok(None);
        }
        let mut input = ids.join("\n");
        input.push('\n');
        let out = git::run_raw(
            &self.git,
            ["pack-objects", "--stdout", "--quiet"],
            Some(input.as_bytes()),
        )
        .await?;
        if !out.success() {
            return Err(Status::internal(format!(
                "pack-objects: {}",
                out.stderr_str()
            )));
        }
        Ok(Some(out.stdout))
    }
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

    let pack = match scratch {
        Some(s) => s.pack().await.map_err(PublishError::Other)?,
        None => None,
    };
    let ingested = match pack {
        Some(bytes) => repo
            .handle
            .local()
            .ingest_pack(
                std::io::Cursor::new(bytes),
                walgit_git::IngestOptions {
                    fsck: false,
                    max_bytes: None,
                    thin: false,
                },
            )
            .await
            .map_err(|e| PublishError::Other(Status::internal(format!("ingest: {e}"))))?,
        None => None,
    };
    repo.handle.local().fill_peeled(&mut txn);
    if txn.updates.is_empty() {
        return Ok(0);
    }
    let result: PublishResult = repo
        .handle
        .publish_push(ingested, txn, HashMap::new())
        .await
        .map_err(|e| PublishError::Other(wal_status(e)))?;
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

/// Current refs (name → oid) from a refs-level sync.
pub async fn current_refs(repo: &OpenRepo) -> Result<HashMap<String, String>, Status> {
    let guard = repo.handle.sync_refs().await.map_err(wal_status)?;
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
    let seq = repo
        .handle
        .add_pack(&pack, &idx, 0, None)
        .await
        .map_err(wal_status)?;
    Ok(Some(seq))
}
