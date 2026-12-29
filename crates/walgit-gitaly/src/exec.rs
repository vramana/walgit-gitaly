//! Everything a subprocess sees, decided once at startup.
//!
//! No subprocess inherits this server's environment, current directory or temp dir. The git
//! binary, `PATH`, the scratch directory, and the extra environment for commands that talk to
//! remotes (proxies, CA bundles) all come from [`ProcessConfig`]; git's capabilities are probed
//! once and recorded in [`GitInfo`] so RPCs branch on facts, not on "try it and see".

use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, bail};
use serde::Deserialize;
use tokio::process::Command;

/// `[process]` in the server config.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessConfig {
    /// Directory for scratch repositories, quarantines and temporary files. Pushes and imports
    /// stage whole packs here, so put it on a disk with room (ideally the cache disk).
    pub scratch_dir: PathBuf,
    /// The git executable. A bare name is resolved against `path` at startup.
    #[serde(default = "default_git")]
    pub git_bin: PathBuf,
    /// `PATH` for every subprocess (git looks up `ssh`, `gpg`, helpers here; also `tar`, `gzip`).
    #[serde(default = "default_path")]
    pub path: String,
    /// Extra environment for commands that contact remote repositories (mirror pushes, imports,
    /// `ls-remote`): e.g. `https_proxy`, `no_proxy`, `SSL_CERT_FILE`. Nothing else is passed.
    #[serde(default)]
    pub network_env: std::collections::BTreeMap<String, String>,
}

fn default_git() -> PathBuf {
    PathBuf::from("git")
}

fn default_path() -> String {
    "/usr/local/bin:/usr/bin:/bin".to_owned()
}

impl ProcessConfig {
    pub fn new(scratch_dir: impl Into<PathBuf>) -> Self {
        Self {
            scratch_dir: scratch_dir.into(),
            git_bin: default_git(),
            path: default_path(),
            network_env: Default::default(),
        }
    }
}

/// What the configured git can do, probed once at startup.
#[derive(Debug, Clone)]
pub struct GitInfo {
    /// `2.51.0`.
    pub version: String,
    /// `(major, minor)`.
    pub semver: (u32, u32),
}

impl GitInfo {
    /// `git last-modified` (2.51): `ListLastCommitsForTree`, `GetTreeEntries` with last commits.
    pub fn has_last_modified(&self) -> bool {
        self.semver >= (2, 51)
    }
    /// `git diff-pairs` (2.49): `DiffBlobs` with `raw_info`.
    pub fn has_diff_pairs(&self) -> bool {
        self.semver >= (2, 49)
    }
}

/// The resolved process environment; shared by every [`crate::git::GitDir`].
#[derive(Debug)]
pub struct Exec {
    pub git_bin: PathBuf,
    pub path: OsString,
    /// This instance's own scratch directory: `<process.scratch_dir>/<instance_name>`.
    pub scratch_dir: PathBuf,
    pub network_env: Vec<(String, String)>,
    pub git: GitInfo,
    /// Held for the life of the process: proves `scratch_dir` belongs to a live instance.
    _scratch_lock: ScratchLock,
}

/// Oldest git this server supports (`merge-tree --write-tree`, `cat-file --batch-command`,
/// `check-attr --source`). Newer features are gated on [`GitInfo`].
const MIN_GIT: (u32, u32) = (2, 40);

impl Exec {
    /// Resolve git, probe it, and take ownership of `<scratch_dir>/<instance_name>` (see
    /// [`claim_scratch`]).
    pub fn new(cfg: &ProcessConfig, instance_name: &str) -> anyhow::Result<Arc<Self>> {
        let path = OsString::from(&cfg.path);
        let git_bin = resolve(&cfg.git_bin, &path)
            .with_context(|| format!("git binary {:?} not found in {:?}", cfg.git_bin, cfg.path))?;
        let (scratch_dir, scratch_lock) = claim_scratch(&cfg.scratch_dir, instance_name)?;
        let out = std::process::Command::new(&git_bin)
            .arg("--version")
            .env_clear()
            .env("PATH", &path)
            .output()
            .with_context(|| format!("running {} --version", git_bin.display()))?;
        let version = String::from_utf8_lossy(&out.stdout)
            .trim()
            .strip_prefix("git version ")
            .map(str::to_owned)
            .unwrap_or_default();
        let semver = parse_semver(&version);
        if semver < MIN_GIT {
            bail!(
                "git {version:?} at {} is too old; need {}.{} or newer",
                git_bin.display(),
                MIN_GIT.0,
                MIN_GIT.1
            );
        }
        Ok(Arc::new(Self {
            git_bin,
            path,
            scratch_dir,
            network_env: cfg
                .network_env
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            git: GitInfo { version, semver },
            _scratch_lock: scratch_lock,
        }))
    }

    /// Any program, with nothing inherited but what this struct says.
    pub fn command(&self, program: impl AsRef<OsStr>) -> Command {
        let mut cmd = Command::new(program);
        cmd.env_clear()
            .env("PATH", &self.path)
            .env("TMPDIR", &self.scratch_dir)
            .env("LANG", "C")
            .env("LC_ALL", "C")
            .current_dir(&self.scratch_dir)
            .kill_on_drop(true);
        cmd
    }

    /// `tar`, never adding macOS AppleDouble (`._*`) entries for extended attributes (bsdtar
    /// does by default; a Gitaly extracting a snapshot would take them for refs and packs).
    pub fn tar(&self) -> Command {
        let mut cmd = self.command("tar");
        cmd.env("COPYFILE_DISABLE", "1");
        cmd
    }

    /// Blocking variant of [`command`](Self::command), for pipelines run on a blocking thread.
    pub fn std_command(&self, program: impl AsRef<OsStr>) -> std::process::Command {
        let mut cmd = std::process::Command::new(program);
        cmd.env_clear()
            .env("PATH", &self.path)
            .env("TMPDIR", &self.scratch_dir)
            .env("LANG", "C")
            .env("LC_ALL", "C")
            .current_dir(&self.scratch_dir);
        cmd
    }

    /// Add the configured network environment (for commands that contact remotes).
    pub fn with_network_env<'a>(&self, cmd: &'a mut Command) -> &'a mut Command {
        for (k, v) in &self.network_env {
            cmd.env(k, v);
        }
        cmd
    }

    /// An HTTP client builder for remote downloads: proxies only from `network_env`
    /// (`https_proxy`/`http_proxy`/`no_proxy`), never from this process's environment.
    pub fn http_client_builder(&self) -> reqwest::ClientBuilder {
        let mut b = reqwest::Client::builder().no_proxy();
        let get = |k: &str| {
            self.network_env
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(k))
                .map(|(_, v)| v.clone())
        };
        let no_proxy = get("no_proxy").and_then(|v| reqwest::NoProxy::from_string(&v));
        for (scheme, key) in [("https", "https_proxy"), ("http", "http_proxy")] {
            if let Some(url) = get(key) {
                let proxy = match scheme {
                    "https" => reqwest::Proxy::https(&url),
                    _ => reqwest::Proxy::http(&url),
                };
                if let Ok(p) = proxy {
                    b = b.proxy(p.no_proxy(no_proxy.clone()));
                }
            }
        }
        b
    }

    /// A temporary directory under `scratch_dir`, removed on drop.
    pub fn tempdir(&self, prefix: &str) -> std::io::Result<tempfile::TempDir> {
        tempfile::Builder::new()
            .prefix(prefix)
            .tempdir_in(&self.scratch_dir)
    }

    /// A temporary file under `scratch_dir`, removed on drop.
    pub fn tempfile(&self, prefix: &str) -> std::io::Result<tempfile::NamedTempFile> {
        tempfile::Builder::new()
            .prefix(prefix)
            .tempfile_in(&self.scratch_dir)
    }
}

/// An exclusive `flock` on `<scratch_dir>/<instance>.lock`, released when the process exits
/// (however it exits: the kernel drops the lock with the file descriptor).
#[derive(Debug)]
struct ScratchLock(#[allow(dead_code)] std::fs::File);

const LOCK_SUFFIX: &str = ".lock";

/// Take `<root>/<instance>` for this process and delete what dead processes left behind.
///
/// Scratch holds whole packs and quarantines, and a crash (or `docker kill`) skips every `Drop`
/// that would remove them, so cleanup has to happen at startup. Several instances may share
/// `root` (one volume, several containers), so ownership is a lock, not a guess:
///
/// - `<instance>.lock` is held exclusively while the instance runs. If another live process
///   holds it, startup fails: two processes with one `instance_name` would also collide in
///   walgit's writer identity and quarantine tokens.
/// - Our own `<instance>/` is emptied: whatever is in it belongs to a previous run.
/// - Any other `<name>/` whose `<name>.lock` we can take belongs to a dead instance: removed
///   while holding its lock, so it cannot restart into a half-deleted directory. Lock files are
///   left in place (unlinking one would race with a process that has it open).
/// - Anything else directly under `root` (from versions before per-instance directories) is
///   removed.
fn claim_scratch(root: &Path, instance: &str) -> anyhow::Result<(PathBuf, ScratchLock)> {
    std::fs::create_dir_all(root)
        .with_context(|| format!("creating scratch_dir {}", root.display()))?;
    let root = std::fs::canonicalize(root)?;
    let lock = try_lock(&root, instance)?.with_context(|| {
        format!(
            "scratch_dir {} is in use by another live process with instance_name {instance:?}; \
             instance_name must be unique per process",
            root.display()
        )
    })?;
    let own = root.join(instance);
    let mut removed = 0usize;
    if own.exists() {
        removed += remove_children(&own)?;
    } else {
        std::fs::create_dir(&own).with_context(|| format!("creating {}", own.display()))?;
    }

    let mut entries: Vec<_> = std::fs::read_dir(&root)?
        .filter_map(Result::ok)
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    entries.sort();
    for name in &entries {
        if name == instance || name.strip_suffix(LOCK_SUFFIX) == Some(instance) {
            continue;
        }
        if let Some(other) = name.strip_suffix(LOCK_SUFFIX) {
            // Another instance's lock: if we can take it, that instance is dead.
            if let Some(dead) = try_lock(&root, other)? {
                let dir = root.join(other);
                if dir.exists() {
                    removed += remove_path(&dir)?;
                    tracing::info!(instance = other, "removed scratch of a dead instance");
                }
                drop(dead);
            }
            continue;
        }
        if entries.contains(&format!("{name}{LOCK_SUFFIX}")) {
            continue; // an instance directory, handled through its lock above
        }
        removed += remove_path(&root.join(name))?;
    }
    if removed > 0 {
        tracing::info!(removed, dir = %root.display(), "removed leftover scratch files");
    }
    Ok((own, lock))
}

/// `Some(lock)` if `<root>/<name>.lock` was free, `None` if a live process holds it.
fn try_lock(root: &Path, name: &str) -> anyhow::Result<Option<ScratchLock>> {
    use rustix::fs::{FlockOperation, flock};
    let path = root.join(format!("{name}{LOCK_SUFFIX}"));
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)
        .with_context(|| format!("opening {}", path.display()))?;
    match flock(&file, FlockOperation::NonBlockingLockExclusive) {
        Ok(()) => Ok(Some(ScratchLock(file))),
        Err(rustix::io::Errno::WOULDBLOCK) => Ok(None),
        Err(e) => Err(e).with_context(|| format!("locking {}", path.display())),
    }
}

/// Remove everything inside `dir`; returns how many entries were removed.
fn remove_children(dir: &Path) -> anyhow::Result<usize> {
    let mut n = 0;
    for entry in std::fs::read_dir(dir)? {
        n += remove_path(&entry?.path())?;
    }
    Ok(n)
}

fn remove_path(path: &Path) -> anyhow::Result<usize> {
    let meta = match std::fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e.into()),
    };
    let result = if meta.is_dir() {
        std::fs::remove_dir_all(path)
    } else {
        std::fs::remove_file(path)
    };
    match result {
        Ok(()) => Ok(1),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(e) => Err(e).with_context(|| format!("removing {}", path.display())),
    }
}

fn resolve(bin: &Path, path: &OsStr) -> Option<PathBuf> {
    if bin.components().count() > 1 {
        return bin.is_file().then(|| bin.to_path_buf());
    }
    std::env::split_paths(path)
        .map(|dir| dir.join(bin))
        .find(|p| p.is_file())
}

fn parse_semver(v: &str) -> (u32, u32) {
    let mut it = v.split(['.', ' ', '-']).map(|p| p.parse::<u32>().ok());
    match (it.next().flatten(), it.next().flatten()) {
        (Some(a), Some(b)) => (a, b),
        _ => (0, 0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn semver() {
        assert_eq!(parse_semver("2.54.0 (Apple Git-157)"), (2, 54));
        assert_eq!(parse_semver("2.47.1"), (2, 47));
        assert_eq!(parse_semver(""), (0, 0));
    }

    /// What a crash leaves behind: files in our own directory, a dead instance's directory,
    /// and files from before per-instance directories. A live instance's directory is kept.
    #[test]
    fn startup_removes_leftovers_but_not_live_instances() {
        let root = tempfile::tempdir().unwrap();
        let r = root.path();
        std::fs::create_dir_all(r.join("me/scratch-old/objects")).unwrap();
        std::fs::write(r.join("me/tmp-pack"), b"x").unwrap();
        std::fs::create_dir_all(r.join("dead/scratch-1")).unwrap();
        std::fs::write(r.join("dead.lock"), b"").unwrap();
        std::fs::create_dir_all(r.join("scratch-legacy")).unwrap();
        std::fs::write(r.join("legacy-file"), b"x").unwrap();
        let (live_dir, live) = claim_scratch(r, "live").unwrap();
        std::fs::write(live_dir.join("in-flight"), b"x").unwrap();

        let (me_dir, _me) = claim_scratch(r, "me").unwrap();

        assert!(std::fs::read_dir(&me_dir).unwrap().next().is_none());
        assert!(!r.join("dead").exists());
        assert!(!r.join("scratch-legacy").exists());
        assert!(!r.join("legacy-file").exists());
        assert!(
            live_dir.join("in-flight").exists(),
            "a live instance's scratch was removed"
        );

        // A second process with a live instance's name is refused.
        let err = claim_scratch(r, "live").unwrap_err().to_string();
        assert!(err.contains("in use by another live process"), "{err}");
        drop(live);
        // Once it is gone, its name can be claimed again (and its leftovers are cleared).
        let (dir, _again) = claim_scratch(r, "live").unwrap();
        assert!(!dir.join("in-flight").exists());
    }
}
