//! `gitaly.RemoteService`: talking to repositories outside this server.
//!
//! * `FindRemoteRepository`: `git ls-remote <url> HEAD`, no repository needed.
//! * `FindRemoteRootRef`: `git remote show` against an in-memory remote, from the repository's
//!   synced cache.
//! * `UpdateRemoteMirror` (push mirroring): compares `ls-remote` of the mirror with the local
//!   branches and tags and pushes the difference from the synced cache, in batches of 10, honouring
//!   `only_branches_matching` and `keep_divergent_refs` exactly like Gitaly. Nothing in this
//!   repository changes, so nothing is published.
//!
//! Remote configuration (URL, `http.<url>.extraHeader`, `http.curloptResolve`) goes to git
//! through `GIT_CONFIG_COUNT` environment variables, never the command line, so credentials do
//! not show up in process listings.

use std::collections::{BTreeMap, BTreeSet};
use std::net::IpAddr;
use std::path::Path;
use std::sync::Arc;

use gitaly_proto::remote_service_server::RemoteService;
use gitaly_proto::{
    FindRemoteRepositoryRequest, FindRemoteRepositoryResponse, FindRemoteRootRefRequest,
    FindRemoteRootRefResponse, UpdateRemoteMirrorRequest, UpdateRemoteMirrorResponse,
};
use regex::Regex;
use tokio::process::Command;
use tonic::{Request, Response, Status, Streaming};

use crate::git::{self, GitDir, Output};
use crate::state::AppState;

/// Most branches pushed per `git push`.
const PUSH_BATCH_SIZE: usize = 10;
/// Most divergent refs reported by `UpdateRemoteMirror`.
const MAX_DIVERGENT_REFS: usize = 100;

pub struct Service {
    state: Arc<AppState>,
}

impl Service {
    pub fn new(state: Arc<AppState>) -> Self {
        Self { state }
    }
}

#[tonic::async_trait]
impl RemoteService for Service {
    async fn find_remote_repository(
        &self,
        request: Request<FindRemoteRepositoryRequest>,
    ) -> Result<Response<FindRemoteRepositoryResponse>, Status> {
        let req = request.into_inner();
        if req.remote.is_empty() {
            return Err(Status::invalid_argument("empty remote can't be checked."));
        }
        let mut config = Vec::new();
        let mut url = req.remote.clone();
        if !req.resolved_address.is_empty() {
            let (u, c) = resolve_config(&url, &req.resolved_address).map_err(|e| {
                Status::invalid_argument(format!("couldn't get curloptResolve config: {e}"))
            })?;
            url = u;
            config = c;
        }
        let tmp = self
            .state
            .exec
            .tempdir("ls-remote-")
            .map_err(|e| Status::internal(format!("creating temporary directory: {e}")))?;
        let out = run_remote(
            &self.state.git_dir(tmp.path()),
            &config,
            None,
            ["ls-remote", url.as_str(), "HEAD"],
        )
        .await?;
        let exists = out.success() && remote_head_exists(&out.stdout);
        Ok(Response::new(FindRemoteRepositoryResponse { exists }))
    }

    async fn find_remote_root_ref(
        &self,
        request: Request<FindRemoteRootRefRequest>,
    ) -> Result<Response<FindRemoteRootRefResponse>, Status> {
        let req = request.into_inner();
        if req.remote_url.is_empty() {
            return Err(Status::invalid_argument("missing remote URL"));
        }
        let open = self.state.open(req.repository.as_ref()).await?;
        let mut config = Vec::new();
        let mut url = req.remote_url.clone();
        if !req.resolved_address.is_empty() {
            let (u, c) = resolve_config(&url, &req.resolved_address).map_err(|e| {
                Status::invalid_argument(format!("couldn't get curloptResolve config: {e}"))
            })?;
            url = u;
            config = c;
        }
        config.push(("remote.inmemory.url".to_owned(), url));
        if !req.http_authorization_header.is_empty() {
            config.push((
                format!("http.{}.extraHeader", req.remote_url),
                format!("Authorization: {}", req.http_authorization_header),
            ));
        }
        let out = open
            .read_refs(|dir| async move {
                run_remote(&dir, &config, None, ["remote", "show", "inmemory"]).await
            })
            .await?;
        for line in String::from_utf8_lossy(&out.stdout).lines() {
            if let Some(head) = line.trim().strip_prefix("HEAD branch: ") {
                if head == "(unknown)" {
                    return Err(Status::not_found("no remote HEAD found"));
                }
                return Ok(Response::new(FindRemoteRootRefResponse {
                    r#ref: head.to_owned(),
                }));
            }
        }
        if !out.success() {
            return Err(Status::internal(exit_message(&out)));
        }
        Err(Status::not_found("couldn't query the remote HEAD"))
    }

    async fn update_remote_mirror(
        &self,
        request: Request<Streaming<UpdateRemoteMirrorRequest>>,
    ) -> Result<Response<UpdateRemoteMirrorResponse>, Status> {
        let mut input = request.into_inner();
        let first = input
            .message()
            .await
            .map_err(|e| Status::internal(format!("receive first request: {e}")))?
            .ok_or_else(|| Status::internal("receive first request: EOF"))?;
        let r = self.state.resolve(first.repository.as_ref())?;
        let remote = first
            .remote
            .clone()
            .ok_or_else(|| Status::invalid_argument("missing Remote"))?;
        if remote.url.is_empty() {
            return Err(Status::invalid_argument("remote is missing URL"));
        }
        let open = r.open().await?;

        let mut matchers = first.only_branches_matching.clone();
        while let Some(req) = input
            .message()
            .await
            .map_err(|e| Status::internal(format!("receive: {e}")))?
        {
            matchers.extend(req.only_branches_matching);
        }
        let matcher = reference_matcher(&matchers)
            .map_err(|e| Status::internal(format!("create reference matcher: {e}")))?;

        let mut config = Vec::new();
        let mut url = remote.url.clone();
        if !remote.resolved_address.is_empty() {
            let (u, c) = resolve_config(&url, &remote.resolved_address).map_err(|e| {
                Status::internal(format!("couldn't get curloptResolve config: {e}"))
            })?;
            url = u;
            config = c;
        }
        config.push(("remote.inmemory.url".to_owned(), url));
        if !remote.http_authorization_header.is_empty() {
            config.push((
                format!("http.{}.extraHeader", remote.url),
                format!("Authorization: {}", remote.http_authorization_header),
            ));
        }
        let ssh = SshCommand::new(&self.state.exec, &first.ssh_key, &first.known_hosts)
            .map_err(|e| Status::internal(format!("build ssh invocation: {e}")))?;
        let mirror = Mirror {
            config,
            ssh,
            matcher,
            keep_divergent_refs: first.keep_divergent_refs,
        };
        let divergent_refs = open
            .read(|dir| async move { mirror.update(&dir).await })
            .await?;
        Ok(Response::new(UpdateRemoteMirrorResponse { divergent_refs }))
    }
}

struct Mirror {
    config: Vec<(String, String)>,
    ssh: SshCommand,
    matcher: Regex,
    keep_divergent_refs: bool,
}

impl Mirror {
    /// Gitaly's `updateRemoteMirror`; returns the divergent refs.
    async fn update(&self, dir: &GitDir) -> Result<Vec<Vec<u8>>, Status> {
        let mut remote_refs = self.remote_refs(dir).await?;
        let local_refs = local_refs(dir).await?;
        let default_branch = head_reference(dir).await?;

        let mut default_branch_exists = false;
        let mut divergent = Vec::new();
        let mut to_update = BTreeMap::new();
        for (name, target) in &local_refs {
            if *name == default_branch {
                default_branch_exists = true;
            }
            let Some(remote_target) = remote_refs.remove(name) else {
                to_update.insert(name.clone(), target.clone());
                continue;
            };
            if remote_target == *target {
                continue;
            }
            if self.keep_divergent_refs && !is_ancestor(dir, &remote_target, target).await? {
                if self.matcher.is_match(name) && divergent.len() < MAX_DIVERGENT_REFS {
                    divergent.push(name.as_bytes().to_vec());
                }
                continue;
            }
            to_update.insert(name.clone(), target.clone());
        }

        let mut to_delete = BTreeSet::new();
        if default_branch_exists && !self.keep_divergent_refs {
            for (name, oid) in &remote_refs {
                // Keep remote branches whose commits are not merged into the local default
                // branch, to avoid losing work.
                if is_ancestor(dir, oid, &default_branch).await? {
                    to_delete.insert(name.clone());
                }
            }
        }

        let mut refspecs: Vec<String> = Vec::new();
        let mut push = |refspec: String, name: &str| {
            refspecs.push(refspec);
            if name == default_branch {
                // The default branch goes in the first batch: features depend on it existing.
                let last = refspecs.len() - 1;
                refspecs.swap(0, last);
            }
        };
        for name in to_update.keys().filter(|n| self.matcher.is_match(n)) {
            push(name.clone(), name);
        }
        for name in to_delete.iter().filter(|n| self.matcher.is_match(n)) {
            push(format!(":{name}"), name);
        }

        for batch in refspecs.chunks(PUSH_BATCH_SIZE) {
            let mut args = vec!["push".to_owned()];
            if !self.keep_divergent_refs {
                args.push("--force".to_owned());
            }
            args.push("inmemory".to_owned());
            args.extend(batch.iter().cloned());
            let out = run_remote(dir, &self.config, Some(&self.ssh), &args).await?;
            if !out.success() {
                return Err(Status::internal(format!(
                    "push to mirror: git push: {}, stderr: {:?}",
                    exit_message(&out),
                    String::from_utf8_lossy(&out.stderr)
                )));
            }
        }
        Ok(divergent)
    }

    /// Non-symbolic `refs/heads/*` and `refs/tags/*` of the mirror.
    async fn remote_refs(&self, dir: &GitDir) -> Result<BTreeMap<String, String>, Status> {
        let out = run_remote(
            dir,
            &self.config,
            Some(&self.ssh),
            [
                "ls-remote",
                "--refs",
                "--symref",
                "inmemory",
                "refs/heads/*",
                "refs/tags/*",
            ],
        )
        .await?;
        if !out.success() {
            return Err(Status::internal(format!(
                "get remote references: create git ls-remote: {}, stderr: {:?}",
                exit_message(&out),
                String::from_utf8_lossy(&out.stderr)
            )));
        }
        let mut refs = BTreeMap::new();
        let mut symbolic = BTreeSet::new();
        for line in String::from_utf8_lossy(&out.stdout).lines() {
            let Some((target, name)) = line.split_once('\t') else {
                return Err(Status::internal(format!(
                    "get remote references: invalid ls-remote output line: {line:?}"
                )));
            };
            if target.starts_with("ref: ") {
                symbolic.insert(name.to_owned());
            } else if !symbolic.contains(name) {
                refs.insert(name.to_owned(), target.to_owned());
            }
        }
        Ok(refs)
    }
}

/// Local `refs/heads/` and `refs/tags/` (sorted), symbolic refs excluded.
async fn local_refs(dir: &GitDir) -> Result<BTreeMap<String, String>, Status> {
    let out = git::run(
        dir,
        [
            "for-each-ref",
            "--format=%(refname)%00%(objectname)%00%(symref)",
            "refs/heads/",
            "refs/tags/",
        ],
    )
    .await?;
    Ok(String::from_utf8_lossy(&out)
        .lines()
        .filter_map(|l| {
            let mut parts = l.split('\0');
            let (name, oid, symref) = (parts.next()?, parts.next()?, parts.next()?);
            symref.is_empty().then(|| (name.to_owned(), oid.to_owned()))
        })
        .collect())
}

async fn head_reference(dir: &GitDir) -> Result<String, Status> {
    let out = git::run(dir, ["symbolic-ref", "HEAD"])
        .await
        .map_err(|e| Status::internal(format!("get default branch: {}", e.message())))?;
    Ok(String::from_utf8_lossy(&out).trim().to_owned())
}

/// `git merge-base --is-ancestor`; an object missing locally (the mirror has commits we
/// don't) is "not an ancestor", like Gitaly's `InvalidCommitError` handling.
async fn is_ancestor(dir: &GitDir, ancestor: &str, descendant: &str) -> Result<bool, Status> {
    let out = git::run_raw(
        dir,
        ["merge-base", "--is-ancestor", ancestor, descendant],
        None,
    )
    .await?;
    match out.status.code() {
        Some(0) => Ok(true),
        Some(1) | Some(128) => Ok(false),
        _ => Err(Status::internal(format!(
            "checking for ancestry: {}",
            out.stderr_str()
        ))),
    }
}

/// `^refs/tags/.+$|^refs/heads/(<patterns>)$` with `*` as a wildcard; no patterns = all branches.
fn reference_matcher(patterns: &[Vec<u8>]) -> Result<Regex, regex::Error> {
    let branches = if patterns.is_empty() {
        ".+".to_owned()
    } else {
        patterns
            .iter()
            .map(|p| {
                String::from_utf8_lossy(p)
                    .split('*')
                    .map(regex::escape)
                    .collect::<Vec<_>>()
                    .join(".*")
            })
            .collect::<Vec<_>>()
            .join("|")
    };
    Regex::new(&format!("^refs/tags/.+$|^refs/heads/({branches})$"))
}

/// Whether `git ls-remote <url> HEAD` output names the remote's own HEAD with a SHA-1 or
/// SHA-256 object id (other refs ending in `HEAD` don't count).
fn remote_head_exists(output: &[u8]) -> bool {
    for line in output.split_inclusive(|b| *b == b'\n') {
        let Some(tab) = line.iter().position(|b| *b == b'\t') else {
            continue;
        };
        if &line[tab + 1..] != b"HEAD\n" {
            continue;
        }
        return tab == 40 || tab == 64;
    }
    false
}

/// Gitaly's `GetURLAndResolveConfig`: pin the remote host to `resolved_address`.
fn resolve_config(url: &str, resolved: &str) -> Result<(String, Vec<(String, String)>), String> {
    if url.is_empty() {
        return Err("URL is empty".into());
    }
    if resolved.parse::<IpAddr>().is_err() {
        return Err("resolved address has invalid IPv4/IPv6 address".into());
    }
    if url.starts_with("http://") || url.starts_with("https://") || url.starts_with("git://") {
        let parsed =
            reqwest::Url::parse(url).map_err(|e| format!("couldn't parse remoteURL: {e}"))?;
        let host = parsed
            .host_str()
            .ok_or("couldn't parse remoteURL: missing host")?
            .trim_start_matches('[')
            .trim_end_matches(']');
        let port = match parsed.port() {
            Some(p) => p.to_string(),
            None => match parsed.scheme() {
                "http" => "80".into(),
                "https" => "443".into(),
                "git" => "9418".into(),
                other => return Err(format!("unknown schema provided: {other}")),
            },
        };
        return Ok((
            url.to_owned(),
            vec![(
                "http.curloptResolve".into(),
                format!("{host}:{port}:{resolved}"),
            )],
        ));
    }
    if let Some(rest) = url.strip_prefix("ssh://") {
        // `u.Host = resolvedAddress`: user info and path are kept, host and port replaced.
        let (authority, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
        let user = authority.rfind('@').map_or("", |i| &authority[..=i]);
        return Ok((format!("ssh://{user}{resolved}{path}"), Vec::new()));
    }
    // scp-like `[user@]host:path`.
    let Some((host, path)) = url.split_once(':') else {
        return Err(format!("invalid protocol/URL encountered: {url}"));
    };
    if host.contains('/') {
        return Err("SSH URLs with '/' before colon are unsupported".into());
    }
    let user = url.find('@').map_or("", |i| &url[..=i]);
    Ok((format!("{user}{resolved}:{path}"), Vec::new()))
}

/// `GIT_SSH_COMMAND` with the request's key and known hosts in a private temp directory
/// (removed on drop), like Gitaly's `BuildSSHInvocation`.
struct SshCommand {
    command: Option<String>,
    _dir: Option<tempfile::TempDir>,
}

impl SshCommand {
    fn new(exec: &crate::exec::Exec, key: &str, known_hosts: &str) -> std::io::Result<Self> {
        if key.is_empty() && known_hosts.is_empty() {
            return Ok(Self {
                command: None,
                _dir: None,
            });
        }
        let dir = exec.tempdir("ssh-")?;
        let mut args = vec!["ssh".to_owned()];
        if !key.is_empty() {
            let path = dir.path().join("ssh-key");
            write_private(&path, key)?;
            args.push("-oIdentitiesOnly=yes".into());
            args.push(format!("-oIdentityFile={}", path.display()));
        }
        if !known_hosts.is_empty() {
            let path = dir.path().join("known-hosts");
            write_private(&path, known_hosts)?;
            args.push("-oStrictHostKeyChecking=yes".into());
            args.push("-oCheckHostIP=no".into());
            args.push(format!("-oUserKnownHostsFile={}", path.display()));
        }
        Ok(Self {
            command: Some(args.join(" ")),
            _dir: Some(dir),
        })
    }
}

fn write_private(path: &Path, contents: &str) -> std::io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    f.write_all(contents.as_bytes())
}

/// Run git in `dir` with `config` passed through the environment.
async fn run_remote<I, S>(
    dir: &GitDir,
    config: &[(String, String)],
    ssh: Option<&SshCommand>,
    args: I,
) -> Result<Output, Status>
where
    I: IntoIterator<Item = S>,
    S: AsRef<std::ffi::OsStr>,
{
    let mut cmd: Command = git::command_in(&dir.exec, &dir.path, args);
    cmd.env("GIT_CONFIG_COUNT", config.len().to_string());
    for (i, (k, v)) in config.iter().enumerate() {
        cmd.env(format!("GIT_CONFIG_KEY_{i}"), k)
            .env(format!("GIT_CONFIG_VALUE_{i}"), v);
    }
    if let Some(command) = ssh.and_then(|s| s.command.as_deref()) {
        cmd.env("GIT_SSH_COMMAND", command);
    }
    // Proxies and CA bundles come from `process.network_env`, never from our own environment.
    dir.exec.with_network_env(&mut cmd);
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let out = cmd
        .output()
        .await
        .map_err(|e| Status::internal(format!("spawning git: {e}")))?;
    Ok(Output {
        status: out.status,
        stdout: out.stdout,
        stderr: out.stderr,
    })
}

fn exit_message(out: &Output) -> String {
    match out.status.code() {
        Some(code) => format!("exit status {code}"),
        None => "killed by signal".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matcher_follows_gitaly() {
        let all = reference_matcher(&[]).unwrap();
        assert!(all.is_match("refs/heads/main"));
        assert!(all.is_match("refs/tags/v1"));
        assert!(!all.is_match("refs/heads/"));
        let some = reference_matcher(&[b"feat*".to_vec(), b"main".to_vec()]).unwrap();
        assert!(some.is_match("refs/heads/main"));
        assert!(some.is_match("refs/heads/feature/x"));
        assert!(!some.is_match("refs/heads/mainline"));
        assert!(some.is_match("refs/tags/anything"));
        let dots = reference_matcher(&[b"a.b".to_vec()]).unwrap();
        assert!(!dots.is_match("refs/heads/aXb"));
    }

    #[test]
    fn head_detection() {
        let sha1 = "58fbff2e0d3b620f591a748c158799ead87b51cd";
        assert!(remote_head_exists(format!("{sha1}\tHEAD\n").as_bytes()));
        assert!(!remote_head_exists(
            format!("{sha1}\trefs/remotes/origin/HEAD\n").as_bytes()
        ));
        assert!(!remote_head_exists(b"abc\tHEAD\n"));
        assert!(!remote_head_exists(b""));
    }

    #[test]
    fn resolve_config_variants() {
        let (url, cfg) = resolve_config("https://gitlab.com/a/b.git", "192.168.0.1").unwrap();
        assert_eq!(url, "https://gitlab.com/a/b.git");
        assert_eq!(
            cfg,
            [(
                "http.curloptResolve".to_owned(),
                "gitlab.com:443:192.168.0.1".to_owned()
            )]
        );
        let (_, cfg) = resolve_config("http://example.com:8080/x", "::1").unwrap();
        assert_eq!(cfg[0].1, "example.com:8080:::1");
        let (url, _) = resolve_config("ssh://git@gitlab.com:22/a/b.git", "10.0.0.1").unwrap();
        assert_eq!(url, "ssh://git@10.0.0.1/a/b.git");
        let (url, _) = resolve_config("git@gitlab.com:a/b.git", "10.0.0.1").unwrap();
        assert_eq!(url, "git@10.0.0.1:a/b.git");
        assert_eq!(
            resolve_config("https://x", "nope").unwrap_err(),
            "resolved address has invalid IPv4/IPv6 address"
        );
        assert!(resolve_config("a/b:c", "10.0.0.1").is_err());
    }
}
