//! Running `git` against a synced local repository, the way Gitaly does.
//!
//! The local bare repository from [`crate::state::OpenRepo::read`] is a cache: reading it with
//! `git` is fine, but nothing written into it directly ever reaches the bucket. Writes go through
//! [`crate::write`].

use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;

use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tonic::Status;

use crate::exec::Exec;

/// A repository to run git in: a bare repository path, optionally with its object directory
/// redirected to a quarantine (objects of a push or operation not yet published).
#[derive(Debug, Clone)]
pub struct GitDir {
    pub path: PathBuf,
    /// `GIT_OBJECT_DIRECTORY` override; the quarantine's `info/alternates` points back at the
    /// repository's own objects, so everything stays readable.
    pub object_dir: Option<PathBuf>,
    /// The process environment every command here runs with.
    pub exec: Arc<Exec>,
    /// The packs the manifest referenced when this view of the cache was synced. A scratch
    /// repository built on it borrows exactly these (not whatever else lies in the cache), so
    /// the objects it packs are complete with respect to the bucket.
    pub live_packs: Option<Arc<Vec<String>>>,
}

impl GitDir {
    pub fn new(exec: &Arc<Exec>, path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            object_dir: None,
            exec: exec.clone(),
            live_packs: None,
        }
    }

    /// Another directory, same process environment.
    pub fn at(&self, path: impl Into<PathBuf>) -> Self {
        Self::new(&self.exec, path)
    }
}

impl AsRef<GitDir> for GitDir {
    fn as_ref(&self) -> &GitDir {
        self
    }
}

/// A `git` command in `repo` with a clean, deterministic environment.
pub fn command<I, S>(repo: &GitDir, args: I) -> Command
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    let mut cmd = command_in(&repo.exec, &repo.path, args);
    if let Some(objects) = &repo.object_dir {
        cmd.env("GIT_OBJECT_DIRECTORY", objects);
    }
    cmd
}

/// A `git` command in a plain directory path. Only `exec`'s environment is passed; no system
/// or global git config is read (`HOME` is the repository, `GIT_CONFIG_NOSYSTEM`).
pub fn command_in<I, S>(exec: &Exec, repo: &Path, args: I) -> Command
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    let mut cmd = exec.command(&exec.git_bin);
    cmd.arg("-C")
        .arg(repo)
        .args(["-c", "core.quotePath=false", "-c", "safe.directory=*"])
        .args(args)
        .env("HOME", repo)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_TERMINAL_PROMPT", "0");
    cmd
}

/// Blocking variant of [`command_in`].
pub fn std_command_in<I, S>(exec: &Exec, repo: &Path, args: I) -> std::process::Command
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    let mut cmd = exec.std_command(&exec.git_bin);
    cmd.arg("-C")
        .arg(repo)
        .args(["-c", "core.quotePath=false", "-c", "safe.directory=*"])
        .args(args)
        .env("HOME", repo)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_TERMINAL_PROMPT", "0");
    cmd
}

/// Output of a finished git command.
pub struct Output {
    pub status: std::process::ExitStatus,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

impl Output {
    pub fn success(&self) -> bool {
        self.status.success()
    }
    pub fn stderr_str(&self) -> String {
        String::from_utf8_lossy(&self.stderr).trim().to_owned()
    }
    pub fn stdout_str(&self) -> String {
        String::from_utf8_lossy(&self.stdout).into_owned()
    }
}

/// Run git, feeding `stdin`, and collect its output whatever the exit status.
pub async fn run_raw<I, S>(repo: &GitDir, args: I, stdin: Option<&[u8]>) -> Result<Output, Status>
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    let mut cmd = command(repo, args);
    cmd.stdin(if stdin.is_some() {
        Stdio::piped()
    } else {
        Stdio::null()
    })
    .stdout(Stdio::piped())
    .stderr(Stdio::piped());
    let mut child = cmd
        .spawn()
        .map_err(|e| Status::internal(format!("spawning git: {e}")))?;
    if let (Some(input), Some(mut pipe)) = (stdin, child.stdin.take()) {
        let input = input.to_vec();
        tokio::spawn(async move {
            let _ = pipe.write_all(&input).await;
        });
    }
    let out = child
        .wait_with_output()
        .await
        .map_err(|e| Status::internal(format!("waiting for git: {e}")))?;
    Ok(Output {
        status: out.status,
        stdout: out.stdout,
        stderr: out.stderr,
    })
}

/// Run git and return stdout; a non-zero exit is `Internal` with git's stderr.
pub async fn run<I, S>(repo: &GitDir, args: I) -> Result<Vec<u8>, Status>
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    let out = run_raw(repo, args, None).await?;
    if !out.success() {
        return Err(Status::internal(format!("git: {}", out.stderr_str())));
    }
    Ok(out.stdout)
}

/// Resolve a revision to an object id, or `None` when it does not resolve.
pub async fn rev_parse(repo: &GitDir, rev: &[u8]) -> Result<Option<String>, Status> {
    if rev.is_empty() || rev.first() == Some(&b'-') {
        return Ok(None);
    }
    let mut spec = rev.to_vec();
    spec.extend_from_slice(b"^{object}");
    let out = run_raw(
        repo,
        [
            OsStr::new("rev-parse"),
            OsStr::new("--verify"),
            OsStr::new("--quiet"),
            OsStr::new("--end-of-options"),
            os_str(&spec),
        ],
        None,
    )
    .await?;
    Ok(out
        .success()
        .then(|| out.stdout_str().trim().to_owned())
        .filter(|s| !s.is_empty()))
}

/// Bytes as an `OsStr` (Unix: lossless).
pub fn os_str(b: &[u8]) -> &OsStr {
    use std::os::unix::ffi::OsStrExt;
    OsStr::from_bytes(b)
}
