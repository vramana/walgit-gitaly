//! Getting history from elsewhere into a walgit repository: other repositories on this server
//! (forks, replication, merge-request source branches), URLs, bundles and snapshots.
//!
//! Every import ends the same way as any other write: objects land in a [`Scratch`] and are
//! published together with the ref updates in one manifest CAS ([`write::publish`]).
//!
//! * **Into an existing repository** ([`fetch`]): `git fetch` runs *in the scratch repository*,
//!   whose alternates point at the synced cache. Git negotiates with the cache's refs (alternate
//!   refs are advertised as haves), so only missing objects travel, and the fetched pack lands in
//!   the scratch object directory. The scratch starts without refs, so after the fetch its refs
//!   are exactly what the remote offered through the refspecs; [`plan`] turns them into updates.
//! * **Creating a repository** ([`create_from_staged`]): the source is first cloned into a
//!   standalone temporary bare repository (git picks the object format there, which is not known
//!   up front for URLs, bundles and snapshots). The walgit repository is then created with that
//!   format and populated by a local fetch from the staged copy. When populating fails the new
//!   repository is deleted again, so a failed import does not leave an empty repository behind
//!   (Gitaly gets the same effect by cloning into a temporary directory and renaming).

use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::path::{Path, PathBuf};

use tonic::Status;
use walgit_git::ObjectFormat;
use walgit_wal::WalError;

use std::sync::Arc;

use crate::exec::Exec;
use crate::git::{self, GitDir};
use crate::repository_util::{config_env, head_target, list_refs, object_format, zero_oid};
use crate::state::{OpenRepo, RepoRef, wal_status};
use crate::write::{self, Scratch, Update};

/// One `git fetch` into a scratch repository.
#[derive(Default)]
pub struct Fetch {
    /// URL or local path of the remote.
    pub remote: OsString,
    pub refspecs: Vec<String>,
    /// Extra `git fetch` options (`--no-tags`, `--force`, ...).
    pub args: Vec<String>,
    /// Configuration passed through the environment (credentials stay off the command line).
    pub config: Vec<(String, String)>,
    pub env: Vec<(String, String)>,
}

/// The outcome of a [`fetch`]: the scratch holding new objects, and the refs the fetch wrote.
pub struct Fetched {
    pub scratch: Scratch,
    pub refs: Vec<(String, String)>,
}

pub enum FetchError {
    /// `git fetch` failed; its stderr.
    Failed(String),
    Other(Status),
}

impl From<Status> for FetchError {
    fn from(s: Status) -> Self {
        FetchError::Other(s)
    }
}

/// Fetch into a fresh scratch repository that borrows `open`'s objects.
pub async fn fetch(open: &OpenRepo, spec: Fetch) -> Result<Fetched, FetchError> {
    let result = open
        .read(|dir| async move {
            let scratch = Scratch::new(&dir).await?;
            let mut args: Vec<OsString> = vec![
                "fetch".into(),
                "--quiet".into(),
                "--no-write-fetch-head".into(),
                "--no-auto-maintenance".into(),
                "--no-recurse-submodules".into(),
            ];
            args.extend(spec.args.iter().map(OsString::from));
            args.push(spec.remote.clone());
            args.extend(spec.refspecs.iter().map(OsString::from));
            let mut cmd = git::command(scratch.git(), &args);
            cmd.env("GIT_PROTOCOL", "version=2");
            let mut config = vec![
                ("fetch.fsckObjects".to_owned(), "false".to_owned()),
                ("transfer.bundleURI".to_owned(), "false".to_owned()),
                ("fetch.writeCommitGraph".to_owned(), "false".to_owned()),
            ];
            config.extend(spec.config.iter().cloned());
            config_env(&mut cmd, &config);
            for (k, v) in &spec.env {
                cmd.env(k, v);
            }
            let out = cmd
                .stdin(std::process::Stdio::null())
                .output()
                .await
                .map_err(|e| Status::internal(format!("spawning git fetch: {e}")))?;
            if !out.status.success() {
                return Ok(Err(String::from_utf8_lossy(&out.stderr).trim().to_owned()));
            }
            let refs = list_refs(scratch.git()).await?;
            Ok(Ok(Fetched { scratch, refs }))
        })
        .await?;
    result.map_err(FetchError::Failed)
}

/// Updates that make the target's refs equal `desired`; refs for which `prune` holds and that
/// `desired` lacks are deleted. Every update carries the current value as its expected old
/// value, so a concurrent change makes the publish fail instead of being overwritten.
pub fn plan(
    current: &HashMap<String, String>,
    desired: &[(String, String)],
    prune: impl Fn(&str) -> bool,
    zero: &str,
) -> Vec<Update> {
    let mut updates = Vec::new();
    let wanted: HashSet<&str> = desired.iter().map(|(n, _)| n.as_str()).collect();
    for (name, oid) in desired {
        if current.get(name) != Some(oid) {
            updates.push(Update {
                name: name.clone(),
                old: Some(
                    current
                        .get(name)
                        .cloned()
                        .unwrap_or_else(|| zero.to_owned()),
                ),
                new: oid.clone(),
            });
        }
    }
    let mut stale: Vec<(&String, &String)> = current
        .iter()
        .filter(|(name, _)| !wanted.contains(name.as_str()) && prune(name))
        .collect();
    stale.sort();
    for (name, oid) in stale {
        updates.push(Update {
            name: name.clone(),
            old: Some(oid.clone()),
            new: zero.to_owned(),
        });
    }
    updates
}

/// Whether `name` is a destination of one of `refspecs` (`[+]src:dst`, `dst` may end in `*`).
pub fn refspec_covers(refspecs: &[String], name: &str) -> bool {
    refspecs.iter().any(|spec| {
        let spec = spec.strip_prefix('+').unwrap_or(spec);
        let dst = spec.split_once(':').map_or(spec, |(_, d)| d);
        match dst.strip_suffix('*') {
            Some(prefix) => name.starts_with(prefix),
            None => name == dst,
        }
    })
}

/// A standalone temporary bare repository (`<tmp>/repo.git`).
pub struct Staged {
    dir: tempfile::TempDir,
    pub path: PathBuf,
    exec: Arc<Exec>,
}

impl Staged {
    pub fn new(exec: &Arc<Exec>) -> Result<Self, Status> {
        let dir = exec
            .tempdir("import-")
            .map_err(|e| Status::internal(format!("staging dir: {e}")))?;
        let path = dir.path().join("repo.git");
        Ok(Self {
            dir,
            path,
            exec: exec.clone(),
        })
    }

    /// The directory holding the repository (for helper files such as bundles).
    pub fn root(&self) -> &Path {
        self.dir.path()
    }

    pub fn git(&self) -> GitDir {
        GitDir::new(&self.exec, &self.path)
    }

    /// `git clone <args> <source> repo.git`; `Err(stderr)` when git fails.
    pub async fn clone_from(
        &self,
        args: &[&str],
        source: &OsString,
        config: &[(String, String)],
    ) -> Result<Result<(), String>, Status> {
        let mut argv: Vec<OsString> = vec!["clone".into(), "--quiet".into()];
        argv.extend(args.iter().map(OsString::from));
        argv.push("--end-of-options".into());
        argv.push(source.clone());
        argv.push(self.path.clone().into_os_string());
        let mut cmd = git::command_in(&self.exec, self.dir.path(), &argv);
        self.exec.with_network_env(&mut cmd);
        let mut cfg = vec![
            ("transfer.bundleURI".to_owned(), "false".to_owned()),
            ("fetch.fsckObjects".to_owned(), "false".to_owned()),
        ];
        cfg.extend(config.iter().cloned());
        config_env(&mut cmd, &cfg);
        let out = cmd
            .stdin(std::process::Stdio::null())
            .output()
            .await
            .map_err(|e| Status::internal(format!("spawning git clone: {e}")))?;
        if out.status.success() {
            Ok(Ok(()))
        } else {
            Ok(Err(String::from_utf8_lossy(&out.stderr).trim().to_owned()))
        }
    }
}

/// `AlreadyExists` the way Gitaly words it (`<what>: repository exists already`).
pub fn already_exists(what: &str) -> Status {
    Status::already_exists(format!("{what}: repository exists already"))
}

/// Create `target` with `format`, then run `populate`; on failure the new repository is removed.
pub async fn create_repo<F, Fut>(
    target: &RepoRef,
    format: ObjectFormat,
    what: &str,
    populate: F,
) -> Result<(), Status>
where
    F: FnOnce(OpenRepo) -> Fut,
    Fut: std::future::Future<Output = Result<(), Status>>,
{
    // Held from the existence check until the attempt is settled, including the clean-up of a
    // cancelled attempt (the guard hands it to that task): a retry waits for it.
    let lock = target.storage.lifecycle_lock(&target.id).await;
    if target.exists().await? {
        return Err(already_exists(what));
    }
    target
        .storage
        .registry
        .create(&target.id, format)
        .await
        .map_err(|e| match e {
            WalError::AlreadyExists => already_exists(what),
            other => wal_status(other),
        })?;
    // Until `populate` succeeds the new repository is half made: remove it on failure, and
    // also when this future is dropped (the caller went away mid-copy), from a spawned task
    // that keeps the lock until the removal is done.
    let mut guard = RemoveUnlessDone {
        target: Some((target.clone(), lock)),
    };
    let open = target.open().await?;
    match populate(open).await {
        Ok(()) => {
            guard.target = None;
            Ok(())
        }
        Err(e) => {
            if let Some((target, _lock)) = guard.target.take() {
                remove_half_created(&target).await;
            }
            Err(e)
        }
    }
}

/// Remove a repository, to the end even if the caller goes away (a spawned task, holding the
/// lifecycle lock). The manifest is removed first: once it is gone the repository is gone, and
/// what an interruption leaves under its prefix is unreferenced (log segments are keyed by the
/// repository's incarnation, so a later repository at this path never collides with them).
pub async fn remove_repository(r: &RepoRef) -> Result<(), Status> {
    let r = r.clone();
    let task = tokio::spawn(async move {
        let _lock = r.storage.lifecycle_lock(&r.id).await;
        match r.storage.registry.delete(&r.id).await {
            Ok(()) => Ok(()),
            Err(e) => {
                // Gone already (the manifest delete landed, a later object delete failed):
                // done, leftovers are harmless.
                if matches!(r.exists().await, Ok(false)) && !matches!(e, WalError::NotFound) {
                    tracing::warn!(repo = %r.id, error = %e, "repository removed; some of its objects were left behind");
                    Ok(())
                } else {
                    Err(wal_status(e))
                }
            }
        }
    });
    task.await
        .map_err(|e| Status::internal(format!("removing repository: {e}")))?
}

async fn remove_half_created(target: &RepoRef) {
    if let Err(del) = target.storage.registry.delete(&target.id).await {
        tracing::warn!(repo = %target.id, error = %del, "removing half-created repository");
    }
}

/// Removes the repository when dropped while still holding it.
struct RemoveUnlessDone {
    target: Option<(RepoRef, tokio::sync::OwnedMutexGuard<()>)>,
}

impl Drop for RemoveUnlessDone {
    fn drop(&mut self) {
        if let Some((target, lock)) = self.target.take()
            && let Ok(rt) = tokio::runtime::Handle::try_current()
        {
            tracing::warn!(repo = %target.id, "request cancelled: removing half-created repository");
            rt.spawn(async move {
                remove_half_created(&target).await;
                drop(lock);
            });
        }
    }
}

pub fn walgit_format(name: &str) -> ObjectFormat {
    if name == "sha256" {
        ObjectFormat::Sha256
    } else {
        ObjectFormat::Sha1
    }
}

/// Create `target` from a staged repository: every ref and `HEAD`.
pub async fn create_from_staged(
    target: &RepoRef,
    staged: &Staged,
    what: &str,
) -> Result<(), Status> {
    let format = object_format(&staged.git()).await?;
    let head = head_target(&staged.git()).await?;
    let remote = staged.path.clone().into_os_string();
    create_repo(target, walgit_format(&format), what, |open| async move {
        let fetched = match fetch(
            &open,
            Fetch {
                remote,
                refspecs: vec!["+refs/*:refs/*".into()],
                args: vec!["--no-tags".into()],
                ..Fetch::default()
            },
        )
        .await
        {
            Ok(f) => f,
            Err(FetchError::Failed(stderr)) => {
                return Err(Status::internal(format!(
                    "{what}: fetching objects: {stderr}"
                )));
            }
            Err(FetchError::Other(s)) => return Err(s),
        };
        let current = write::current_refs(&open).await?;
        let updates = plan(&current, &fetched.refs, |_| false, &zero_oid(&format));
        let extra = head
            .map(|h| vec![write::head_update(&h)])
            .unwrap_or_default();
        write::publish(&open, Some(&fetched.scratch), updates, extra).await?;
        Ok(())
    })
    .await
}

/// `refs/heads/<x>` a detached `HEAD` value most likely came from (Gitaly's `GuessHead`):
/// the current default branch, `main`, `master`, then the first branch with that commit.
pub fn guess_head(
    refs: &HashMap<String, String>,
    current_head: Option<&str>,
    oid: &str,
) -> Option<String> {
    let points = |name: &str| refs.get(name).is_some_and(|o| o == oid);
    for candidate in [
        current_head.unwrap_or(""),
        "refs/heads/main",
        "refs/heads/master",
    ] {
        if !candidate.is_empty() && points(candidate) {
            return Some(candidate.to_owned());
        }
    }
    let mut branches: Vec<&String> = refs
        .iter()
        .filter(|(n, o)| n.starts_with("refs/heads/") && o.as_str() == oid)
        .map(|(n, _)| n)
        .collect();
    branches.sort();
    branches.first().map(|s| (*s).clone())
}
