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
    pub scratch_dir: PathBuf,
    pub network_env: Vec<(String, String)>,
    pub git: GitInfo,
}

/// Oldest git this server supports (`merge-tree --write-tree`, `cat-file --batch-command`,
/// `check-attr --source`). Newer features are gated on [`GitInfo`].
const MIN_GIT: (u32, u32) = (2, 40);

impl Exec {
    pub fn new(cfg: &ProcessConfig) -> anyhow::Result<Arc<Self>> {
        let path = OsString::from(&cfg.path);
        let git_bin = resolve(&cfg.git_bin, &path)
            .with_context(|| format!("git binary {:?} not found in {:?}", cfg.git_bin, cfg.path))?;
        std::fs::create_dir_all(&cfg.scratch_dir)
            .with_context(|| format!("creating scratch_dir {}", cfg.scratch_dir.display()))?;
        let scratch_dir = std::fs::canonicalize(&cfg.scratch_dir)?;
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
}
