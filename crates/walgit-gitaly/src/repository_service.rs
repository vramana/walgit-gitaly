//! `gitaly.RepositoryService`: repository lifecycle (create, import, fork, replicate, remove),
//! repository-wide reads (archives, bundles, snapshots, search, sizes) and maintenance.
//!
//! Helpers: [`crate::repository_util`] (validation, errors, streaming),
//! [`crate::repository_import`] (fetching into a scratch repository and publishing),
//! [`crate::repository_read`] (git-backed reads) and [`crate::repository_license`].
//!
//! Decisions specific to walgit:
//!
//! * **Sizes** (`RepositorySize`, `GetObjectDirectorySize`, `RepositoryInfo`) come from the
//!   manifest's pack set (pack + index bytes), the authoritative data in the bucket. Gitaly
//!   measures its repository directory; the local cache here is partial and not the repository.
//! * **Housekeeping**: the bucket is maintained by walgit (compaction, retirement of unreachable
//!   objects). `OptimizeRepository` writes a WAL checkpoint when one is due (always for the eager
//!   strategy); `PruneUnreachableObjects` succeeds without doing anything: removing objects from
//!   the bucket is walgit maintenance's job, not something to race from an RPC.
//! * **Custom hooks** are kept as the tarball GitLab sent, at `custom_hooks.tar` under the
//!   repository's store prefix, so they survive cache loss, replicate with the repository and
//!   disappear with it. They are stored and returned, never executed (this server runs no
//!   server-side git hooks; GitLab's own checks go through its internal API).
//! * **Server-side backups** (`BackupRepository`/`RestoreRepository`) are not configured, which
//!   Gitaly reports as `FailedPrecondition`; `gitaly-backup` in its default bundle mode works.

use std::collections::HashMap;
use std::ffi::OsString;
use std::sync::Arc;

use gitaly_proto::repository_service_server::RepositoryService;
use gitaly_proto::*;
use tokio::io::AsyncWriteExt;
use tonic::codegen::BoxStream;
use tonic::{Code, Request, Response, Status, Streaming};
use walgit_store::{ObjectStore, ObjectStoreExt, PutMode};

use crate::git::{self, GitDir};
use crate::repository_import::{
    self as import, Fetch, FetchError, Staged, already_exists, create_from_staged, plan,
};
use crate::repository_read::{self as read, Archive};
use crate::repository_util::{
    Chunker, channel, drain, head_target, is_zero_oid, object_format, send, send_bytes, spawn_read,
    status_with_detail, validate_revision, zero_oid,
};
use crate::state::{AppState, OpenRepo, RepoRef, wal_status};
use crate::write::{self, Update};

/// Store key (under the repository prefix) of the custom hooks tarball.
const CUSTOM_HOOKS_KEY: &str = crate::sidecar::CUSTOM_HOOKS;

pub struct Service {
    state: Arc<AppState>,
}

impl Service {
    pub fn new(state: Arc<AppState>) -> Self {
        Self { state }
    }

    async fn open(&self, repo: Option<&Repository>) -> Result<OpenRepo, Status> {
        self.state.open(repo).await
    }
}

fn invalid(e: impl std::fmt::Display) -> Status {
    Status::invalid_argument(e.to_string())
}

/// Bytes of the packs (and their indexes) the manifest lists.
async fn stored_bytes(open: &OpenRepo) -> Result<(u64, u64, usize), Status> {
    let guard = open.handle.sync_refs().await.map_err(wal_status)?;
    let manifest = guard.manifest();
    let packs: u64 = manifest.packs.iter().map(|p| p.pack_size).sum();
    let idx: u64 = manifest.packs.iter().map(|p| p.idx_size).sum();
    Ok((packs, idx, manifest.packs.len()))
}

fn base64(data: &[u8]) -> String {
    const T: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b = [
            chunk[0],
            chunk.get(1).copied().unwrap_or(0),
            chunk.get(2).copied().unwrap_or(0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        for (i, shift) in [18u32, 12, 6, 0].iter().enumerate() {
            if i <= chunk.len() {
                out.push(char::from(T[((n >> shift) & 63) as usize]));
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// `http.curloptResolve` for a resolved address (Gitaly's `GetURLAndResolveConfig`, http(s)).
fn resolve_config(url: &str, resolved: &str) -> Result<Vec<(String, String)>, Status> {
    if resolved.is_empty() {
        return Ok(Vec::new());
    }
    let parsed = reqwest::Url::parse(url)
        .map_err(|e| invalid(format!("couldn't get curloptResolve config: {e}")))?;
    let (Some(host), Some(port)) = (parsed.host_str(), parsed.port_or_known_default()) else {
        return Ok(Vec::new());
    };
    if !matches!(parsed.scheme(), "http" | "https") {
        return Ok(Vec::new());
    }
    Ok(vec![(
        "http.curloptResolve".into(),
        format!("{host}:{port}:{resolved}"),
    )])
}

/// Write the data of a client stream into `path`.
async fn spool<T>(
    path: &std::path::Path,
    first: Vec<u8>,
    stream: &mut Streaming<T>,
    data: impl Fn(T) -> Vec<u8>,
) -> Result<(), Status> {
    let mut file = tokio::fs::File::create(path)
        .await
        .map_err(|e| Status::internal(format!("create temp bundle: {e}")))?;
    file.write_all(&first)
        .await
        .map_err(|e| Status::internal(format!("create temp bundle: {e}")))?;
    while let Some(msg) = stream.message().await? {
        file.write_all(&data(msg))
            .await
            .map_err(|e| Status::internal(format!("create temp bundle: {e}")))?;
    }
    file.flush()
        .await
        .map_err(|e| Status::internal(format!("create temp bundle: {e}")))?;
    Ok(())
}

fn fetch_failure(prefix: &str, e: FetchError) -> Status {
    match e {
        FetchError::Failed(stderr) => Status::internal(format!("{prefix}: {stderr}")),
        FetchError::Other(s) => s,
    }
}

/// The `refs/heads/<x>` that `HEAD` of `bundle` designates, if the bundle records `HEAD`.
async fn bundle_head(
    dir: &GitDir,
    bundle: &std::path::Path,
    refs: &HashMap<String, String>,
    current: Option<&str>,
) -> Result<Option<String>, Status> {
    let out = git::run_raw(
        dir,
        [
            OsString::from("bundle"),
            "list-heads".into(),
            bundle.as_os_str().to_owned(),
            "HEAD".into(),
        ],
        None,
    )
    .await?;
    let head = out
        .stdout_str()
        .lines()
        .filter_map(|l| l.split_once(' '))
        .find(|(_, name)| *name == "HEAD")
        .map(|(oid, _)| oid.to_owned());
    Ok(head.and_then(|oid| import::guess_head(refs, current, &oid)))
}

#[tonic::async_trait]
impl RepositoryService for Service {
    async fn repository_exists(
        &self,
        request: Request<RepositoryExistsRequest>,
    ) -> Result<Response<RepositoryExistsResponse>, Status> {
        let r = self.state.resolve(request.get_ref().repository.as_ref())?;
        Ok(Response::new(RepositoryExistsResponse {
            exists: r.exists().await?,
        }))
    }

    async fn repository_size(
        &self,
        request: Request<RepositorySizeRequest>,
    ) -> Result<Response<RepositorySizeResponse>, Status> {
        let open = self.open(request.get_ref().repository.as_ref()).await?;
        let (packs, idx, _) = stored_bytes(&open).await?;
        Ok(Response::new(RepositorySizeResponse {
            size: i64::try_from((packs + idx) / 1024).unwrap_or(i64::MAX),
        }))
    }

    async fn get_object_directory_size(
        &self,
        request: Request<GetObjectDirectorySizeRequest>,
    ) -> Result<Response<GetObjectDirectorySizeResponse>, Status> {
        let open = self.open(request.get_ref().repository.as_ref()).await?;
        let (packs, idx, _) = stored_bytes(&open).await?;
        Ok(Response::new(GetObjectDirectorySizeResponse {
            size: i64::try_from((packs + idx) / 1024).unwrap_or(i64::MAX),
        }))
    }

    async fn repository_info(
        &self,
        request: Request<RepositoryInfoRequest>,
    ) -> Result<Response<RepositoryInfoResponse>, Status> {
        let open = self.open(request.get_ref().repository.as_ref()).await?;
        let (packs, idx, count) = stored_bytes(&open).await?;
        Ok(Response::new(RepositoryInfoResponse {
            size: packs + idx,
            references: Some(repository_info_response::ReferencesInfo {
                loose_count: 0,
                packed_size: 0,
                reference_backend: ReferenceBackend::Files as i32,
            }),
            objects: Some(repository_info_response::ObjectsInfo {
                size: packs,
                recent_size: packs,
                packfile_count: count as u64,
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn objects_size(
        &self,
        request: Request<Streaming<ObjectsSizeRequest>>,
    ) -> Result<Response<ObjectsSizeResponse>, Status> {
        let mut stream = request.into_inner();
        let first = stream
            .message()
            .await?
            .ok_or_else(|| Status::internal("receiving initial request: EOF"))?;
        let open = self.open(first.repository.as_ref()).await?;
        let messages = drain(first, &mut stream).await?;
        let mut input = Vec::new();
        for (i, msg) in messages.iter().enumerate() {
            if i != 0 && msg.repository.is_some() {
                return Err(invalid("subsequent requests must not contain repository"));
            }
            if msg.revisions.is_empty() {
                return Err(invalid("no revisions specified"));
            }
            for rev in &msg.revisions {
                let pseudo = matches!(
                    rev.as_slice(),
                    b"--all" | b"--not" | b"--branches" | b"--tags" | b"--alternate-refs"
                ) || rev.starts_with(b"--branches=")
                    || rev.starts_with(b"--tags=")
                    || rev.starts_with(b"--glob=");
                if !pseudo {
                    validate_revision(rev)
                        .map_err(|e| invalid(format!("validating revision: {e}")))?;
                }
                input.extend_from_slice(rev);
                input.push(b'\n');
            }
        }
        let out = open
            .read(|dir| async move {
                git::run_raw(
                    &dir,
                    ["rev-list", "--disk-usage", "--objects", "--stdin"],
                    Some(&input),
                )
                .await
            })
            .await?;
        if !out.success() {
            let stderr = out.stderr_str();
            if let Some(rev) = stderr
                .strip_prefix("fatal: bad revision '")
                .and_then(|r| r.split('\'').next())
            {
                return Err(Status::not_found(format!("revision not found: {rev}")));
            }
            return Err(Status::unknown(format!(
                "rev-list failed with error code {}: {stderr}",
                out.status.code().unwrap_or(-1)
            )));
        }
        let size = out
            .stdout_str()
            .trim()
            .parse()
            .map_err(|e| Status::internal(format!("parsing object size: {e}")))?;
        Ok(Response::new(ObjectsSizeResponse { size }))
    }

    async fn object_format(
        &self,
        request: Request<ObjectFormatRequest>,
    ) -> Result<Response<ObjectFormatResponse>, Status> {
        let open = self.open(request.get_ref().repository.as_ref()).await?;
        let format = match open.handle.local().object_format() {
            walgit_git::ObjectFormat::Sha1 => ObjectFormat::Sha1,
            walgit_git::ObjectFormat::Sha256 => ObjectFormat::Sha256,
        };
        Ok(Response::new(ObjectFormatResponse {
            format: format as i32,
        }))
    }

    async fn fetch_remote(
        &self,
        request: Request<FetchRemoteRequest>,
    ) -> Result<Response<FetchRemoteResponse>, Status> {
        let req = request.into_inner();
        let open = self.open(req.repository.as_ref()).await?;
        let remote = req
            .remote_params
            .ok_or_else(|| invalid("missing remote params"))?;
        if remote.url.is_empty() {
            return Err(invalid("blank or empty remote URL"));
        }
        let refspecs: Vec<String> = if remote.mirror_refmaps.is_empty() {
            vec!["refs/*:refs/*".into()]
        } else {
            remote
                .mirror_refmaps
                .iter()
                .map(|m| match m.as_str() {
                    "all_refs" => "refs/*:refs/*".to_owned(),
                    "heads" => "refs/heads/*:refs/heads/*".to_owned(),
                    "tags" => "refs/tags/*:refs/tags/*".to_owned(),
                    other => other.to_owned(),
                })
                .collect()
        };
        let mut config = resolve_config(&remote.url, &remote.resolved_address)?;
        if !remote.http_authorization_header.is_empty() {
            config.push((
                format!("http.{}.extraHeader", remote.url),
                format!("Authorization: {}", remote.http_authorization_header),
            ));
        }
        // SSH credentials live in files for the duration of the fetch.
        let ssh_dir = self
            .state
            .exec
            .tempdir("ssh-")
            .map_err(|e| Status::internal(e.to_string()))?;
        let mut env = Vec::new();
        if !req.ssh_key.is_empty() || !req.known_hosts.is_empty() {
            let mut ssh = "ssh".to_owned();
            if !req.ssh_key.is_empty() {
                let key = ssh_dir.path().join("ssh-key");
                write_private(&key, req.ssh_key.as_bytes()).await?;
                ssh.push_str(&format!(
                    " -oIdentitiesOnly=yes -oIdentityFile={}",
                    key.display()
                ));
            }
            if !req.known_hosts.is_empty() {
                let hosts = ssh_dir.path().join("known-hosts");
                write_private(&hosts, req.known_hosts.as_bytes()).await?;
                ssh.push_str(&format!(
                    " -oStrictHostKeyChecking=yes -oCheckHostIP=no -oUserKnownHostsFile={}",
                    hosts.display()
                ));
            }
            env.push(("GIT_SSH_COMMAND".to_owned(), ssh));
        }
        let fetch_tags = !req.no_tags;
        let spec = Fetch {
            remote: remote.url.clone().into(),
            refspecs: refspecs.clone(),
            args: vec![if fetch_tags { "--tags" } else { "--no-tags" }.into()],
            config,
            env,
        };
        let fetched = if req.timeout > 0 {
            let secs = u64::try_from(req.timeout).unwrap_or(0);
            tokio::time::timeout(
                std::time::Duration::from_secs(secs),
                import::fetch(&open, spec),
            )
            .await
            .map_err(|_| Status::deadline_exceeded("fetch remote: timed out"))?
        } else {
            import::fetch(&open, spec).await
        };
        let fetched = match fetched {
            Ok(f) => f,
            Err(FetchError::Failed(stderr)) => {
                return Err(Status::internal(format!("fetch remote: {stderr:?}")));
            }
            Err(FetchError::Other(s)) => return Err(s),
        };

        let current = write::current_refs(&open).await?;
        let zero = zero_oid(&object_format(fetched.scratch.git()).await?);
        let forced = |name: &str| {
            req.force
                || refspecs.iter().any(|s| {
                    s.starts_with('+') && import::refspec_covers(std::slice::from_ref(s), name)
                })
        };
        let mut updates = Vec::new();
        let (mut tags_changed, mut repo_changed) = (false, false);
        for (name, new) in &fetched.refs {
            let old = current.get(name);
            if old == Some(new) {
                continue;
            }
            if let Some(old) = old {
                let allowed = if name.starts_with("refs/tags/") {
                    forced(name)
                } else {
                    forced(name)
                        || git::run_raw(
                            fetched.scratch.git(),
                            ["merge-base", "--is-ancestor", old.as_str(), new.as_str()],
                            None,
                        )
                        .await?
                        .success()
                };
                if !allowed {
                    continue;
                }
            }
            if name.starts_with("refs/tags/") {
                tags_changed = true;
            }
            repo_changed = true;
            updates.push(Update {
                name: name.clone(),
                old: Some(old.cloned().unwrap_or_else(|| zero.clone())),
                new: new.clone(),
            });
        }
        if !req.no_prune {
            let fetched_names: std::collections::HashSet<&String> =
                fetched.refs.iter().map(|(n, _)| n).collect();
            let mut stale: Vec<(&String, &String)> = current
                .iter()
                .filter(|(n, _)| {
                    !fetched_names.contains(n)
                        && (import::refspec_covers(&refspecs, n)
                            || (fetch_tags && n.starts_with("refs/tags/")))
                })
                .collect();
            stale.sort();
            for (name, oid) in stale {
                updates.push(Update {
                    name: name.clone(),
                    old: Some(oid.clone()),
                    new: zero.clone(),
                });
            }
        }
        write::publish(&open, Some(&fetched.scratch), updates, Vec::new()).await?;
        Ok(Response::new(FetchRemoteResponse {
            tags_changed: if req.check_tags_changed {
                tags_changed
            } else {
                true
            },
            repo_changed,
        }))
    }

    async fn create_repository(
        &self,
        request: Request<CreateRepositoryRequest>,
    ) -> Result<Response<CreateRepositoryResponse>, Status> {
        let req = request.into_inner();
        let target = self.state.resolve(req.repository.as_ref())?;
        let format = match req.object_format {
            0 | 1 => walgit_git::ObjectFormat::Sha1,
            2 => walgit_git::ObjectFormat::Sha256,
            other => return Err(invalid(format!("unknown object format: \"{other}\""))),
        };
        let head = if req.default_branch.is_empty() {
            None
        } else {
            let branch = String::from_utf8_lossy(&req.default_branch).into_owned();
            let full = format!("refs/heads/{branch}");
            if walgit_git::validate_ref_name(&full).is_err() {
                return Err(Status::internal(format!(
                    "creating repository: exit status 128, stderr: \"fatal: invalid initial branch name: '{branch}'\\n\""
                )));
            }
            Some(full).filter(|h| h != "refs/heads/main")
        };
        import::create_repo(&target, format, "creating repository", |open| async move {
            if let Some(head) = head {
                write::publish(&open, None, Vec::new(), vec![write::head_update(&head)]).await?;
            }
            Ok(())
        })
        .await?;
        Ok(Response::new(CreateRepositoryResponse {}))
    }

    async fn get_archive(
        &self,
        request: Request<GetArchiveRequest>,
    ) -> Result<Response<BoxStream<GetArchiveResponse>>, Status> {
        let req = request.into_inner();
        let open = self.open(req.repository.as_ref()).await?;
        let archive = Archive::parse(&req)?;
        if req.include_lfs_blobs {
            tracing::info!(
                commit = %req.commit_id,
                "GetArchive: include_lfs_blobs requested; LFS pointers are archived as-is"
            );
        }
        let archive = open
            .read(|dir| async move {
                let mut archive = archive;
                archive.check(&dir).await?;
                Ok(archive)
            })
            .await?;
        Ok(Response::new(spawn_read(open, move |dir, tx| async move {
            archive.stream(dir, tx).await
        })))
    }

    async fn has_local_branches(
        &self,
        request: Request<HasLocalBranchesRequest>,
    ) -> Result<Response<HasLocalBranchesResponse>, Status> {
        // GitLab's project list reads this through its repository cache: a damaged repository
        // answers NotFound here (see `damaged_as_absent`), DataLoss everywhere else.
        let absent = crate::state::damaged_as_absent;
        let open = self
            .open(request.get_ref().repository.as_ref())
            .await
            .map_err(absent)?;
        // `--format=%(refname)`: the default format reads the object, which a refs-only sync
        // may not have.
        let value = open
            .read_refs(|dir| async move { crate::operation_common::has_branches(&dir).await })
            .await
            .map_err(absent)?;
        Ok(Response::new(HasLocalBranchesResponse { value }))
    }

    async fn fetch_source_branch(
        &self,
        request: Request<FetchSourceBranchRequest>,
    ) -> Result<Response<FetchSourceBranchResponse>, Status> {
        let req = request.into_inner();
        let target = self.open(req.repository.as_ref()).await?;
        validate_revision(&req.source_branch).map_err(invalid)?;
        validate_revision(&req.target_ref).map_err(invalid)?;
        let branch = req.source_branch.clone();

        let same = match (&req.repository, &req.source_repository) {
            (Some(a), Some(b)) => {
                a.storage_name == b.storage_name && a.relative_path == b.relative_path
            }
            _ => false,
        };
        // (oid, scratch holding fetched objects)
        let resolved = if same {
            target
                .read(|dir| async move { git::rev_parse(&dir, &branch).await })
                .await?
                .map(|oid| (oid, None))
        } else {
            let source = self.open(req.source_repository.as_ref()).await?;
            let target2 = target.clone();
            source
                .read(|sdir| async move {
                    let Some(oid) = git::rev_parse(&sdir, &branch).await? else {
                        return Ok(None);
                    };
                    let probe = format!("{oid}^{{commit}}");
                    let contained = target2
                        .read(|tdir| async move {
                            Ok(
                                git::run_raw(&tdir, ["cat-file", "-e", probe.as_str()], None)
                                    .await?
                                    .success(),
                            )
                        })
                        .await?;
                    if contained {
                        return Ok(Some((oid, None)));
                    }
                    let spec = Fetch {
                        remote: sdir.path.clone().into_os_string(),
                        refspecs: vec![oid.clone()],
                        args: vec!["--no-tags".into()],
                        ..Fetch::default()
                    };
                    match import::fetch(&target2, spec).await {
                        Ok(f) => Ok(Some((oid, Some(f.scratch)))),
                        Err(FetchError::Failed(stderr)) => {
                            tracing::warn!(%oid, %stderr, "git fetch failed");
                            Ok(None)
                        }
                        Err(FetchError::Other(s)) => Err(s),
                    }
                })
                .await?
        };
        let Some((oid, scratch)) = resolved else {
            return Ok(Response::new(FetchSourceBranchResponse { result: false }));
        };
        let update = Update {
            name: String::from_utf8_lossy(&req.target_ref).into_owned(),
            old: (!req.expected_target_old_oid.is_empty())
                .then(|| req.expected_target_old_oid.clone()),
            new: oid,
        };
        write::publish(&target, scratch.as_ref(), vec![update], Vec::new()).await?;
        Ok(Response::new(FetchSourceBranchResponse { result: true }))
    }

    /// Gitaly's `git fsck`: no `--strict`, and the same `fsck.*` exceptions, so old harmless
    /// defects (zero-padded modes, bad timezones) are not reported as corruption.
    async fn fsck(&self, request: Request<FsckRequest>) -> Result<Response<FsckResponse>, Status> {
        let req = request.into_inner();
        let open = self.open(req.repository.as_ref()).await?;
        let output = open
            .read(|dir| async move {
                let mut args: Vec<String> = FSCK_CONFIG
                    .iter()
                    .flat_map(|(k, v)| ["-c".to_owned(), format!("{k}={v}")])
                    .collect();
                args.extend(["fsck", "--no-progress", "--no-dangling"].map(str::to_owned));
                if req.repo_only {
                    args.push("--no-full".to_owned());
                }
                let out = git::run_raw(&dir, &args, None).await?;
                Ok((!out.success()).then(|| {
                    let mut text = out.stdout.clone();
                    text.extend_from_slice(&out.stderr);
                    text
                }))
            })
            .await?;
        Ok(Response::new(FsckResponse {
            error: output.unwrap_or_default(),
        }))
    }

    async fn write_ref(
        &self,
        request: Request<WriteRefRequest>,
    ) -> Result<Response<WriteRefResponse>, Status> {
        let req = request.into_inner();
        let open = self.open(req.repository.as_ref()).await?;
        validate_revision(&req.r#ref).map_err(|e| invalid(format!("invalid ref: {e}")))?;
        validate_revision(&req.revision).map_err(|e| invalid(format!("invalid revision: {e}")))?;
        if !req.old_revision.is_empty() {
            validate_revision(&req.old_revision)
                .map_err(|e| invalid(format!("invalid OldRevision: {e}")))?;
        }
        if req.r#ref != b"HEAD" && !req.r#ref.starts_with(b"refs/") {
            return Err(invalid("ref has to be a full reference"));
        }
        let name = String::from_utf8_lossy(&req.r#ref).into_owned();
        if name == "HEAD" {
            let target = String::from_utf8_lossy(&req.revision).into_owned();
            write::publish(&open, None, Vec::new(), vec![write::head_update(&target)])
                .await
                .map_err(|e| {
                    let s = Status::from(e);
                    Status::new(s.code(), format!("setting default branch: {}", s.message()))
                })?;
            return Ok(Response::new(WriteRefResponse {}));
        }
        let (new, old) = open
            .read(|dir| async move {
                let resolve = |rev: Vec<u8>, what: &'static str| {
                    let dir = dir.clone();
                    async move {
                        let text = String::from_utf8_lossy(&rev).into_owned();
                        if is_zero_oid(&text) {
                            return Ok(zero_oid(&object_format(&dir).await?));
                        }
                        git::rev_parse(&dir, &rev).await?.ok_or_else(|| {
                            status_with_detail(
                                Code::NotFound,
                                format!("resolving {what} revision: reference not found"),
                                "gitaly.ReferenceNotFoundError",
                                &ReferenceNotFoundError {
                                    reference_name: rev.clone(),
                                },
                            )
                        })
                    }
                };
                let new = resolve(req.revision.clone(), "new").await?;
                let old = if req.old_revision.is_empty() {
                    None
                } else {
                    Some(resolve(req.old_revision.clone(), "old").await?)
                };
                Ok((new, old))
            })
            .await?;
        write::publish(&open, None, vec![Update { name, old, new }], Vec::new())
            .await
            .map_err(|e| match e {
                write::PublishError::Conflict { name, message } => Status::internal(format!(
                    "error when running update-ref command: reference {name}: {message}"
                )),
                write::PublishError::Other(s) => s,
            })?;
        Ok(Response::new(WriteRefResponse {}))
    }

    async fn find_merge_base(
        &self,
        request: Request<FindMergeBaseRequest>,
    ) -> Result<Response<FindMergeBaseResponse>, Status> {
        let req = request.into_inner();
        let open = self.open(req.repository.as_ref()).await?;
        if req.revisions.len() < 2 {
            return Err(invalid("at least 2 revisions are required"));
        }
        let base = open
            .read(|dir| async move {
                let mut args: Vec<OsString> = vec!["merge-base".into(), "--end-of-options".into()];
                args.extend(req.revisions.iter().map(|r| crate::repository_util::arg(r)));
                let out = git::run_raw(&dir, &args, None).await?;
                Ok(if out.success() {
                    out.stdout_str().trim().to_owned()
                } else {
                    String::new()
                })
            })
            .await?;
        Ok(Response::new(FindMergeBaseResponse { base }))
    }

    async fn create_fork(
        &self,
        request: Request<CreateForkRequest>,
    ) -> Result<Response<CreateForkResponse>, Status> {
        let req = request.into_inner();
        let source_ref = self
            .state
            .resolve(req.source_repository.as_ref())
            .map_err(|e| {
                Status::new(
                    e.code(),
                    format!("validating source repository: {}", e.message()),
                )
            })?;
        let target = self.state.resolve(req.repository.as_ref())?;
        let mut clone_args = vec!["--bare".to_owned(), "--no-local".to_owned()];
        let revision = String::from_utf8_lossy(&req.revision).into_owned();
        if !revision.is_empty() {
            let Some(branch) = revision.strip_prefix("refs/heads/") else {
                return Err(invalid("reference is not a branch"));
            };
            if branch.is_empty() {
                return Err(invalid("branch name is empty"));
            }
            clone_args.extend([
                "--no-tags".to_owned(),
                "--single-branch".to_owned(),
                format!("--branch={branch}"),
            ]);
        }
        if target.exists_settled().await? {
            return Err(already_exists("creating fork"));
        }
        let source = source_ref.open().await?;
        let staged = Staged::new(&self.state.exec)?;
        let staged = source
            .read(|sdir| async move {
                let args: Vec<&str> = clone_args.iter().map(String::as_str).collect();
                staged
                    .clone_from(&args, &sdir.path.clone().into_os_string(), &[])
                    .await?
                    .map_err(|stderr| {
                        Status::internal(format!(
                            "creating fork: fetching source repo: stderr: {stderr:?}"
                        ))
                    })?;
                Ok(staged)
            })
            .await?;
        if !revision.is_empty() {
            let head = head_target(&staged.git()).await?;
            if head.as_deref() != Some(revision.as_str()) {
                return Err(Status::internal(
                    "creating fork: HEAD points to unexpected reference",
                ));
            }
        }
        create_from_staged(&target, &staged, "creating fork").await?;
        Ok(Response::new(CreateForkResponse {}))
    }

    async fn create_repository_from_url(
        &self,
        request: Request<CreateRepositoryFromUrlRequest>,
    ) -> Result<Response<CreateRepositoryFromUrlResponse>, Status> {
        let req = request.into_inner();
        let target = self.state.resolve(req.repository.as_ref())?;
        if req.url.is_empty() {
            return Err(invalid("empty Url"));
        }
        if target.exists_settled().await? {
            return Err(already_exists("creating repository"));
        }
        let mut url = reqwest::Url::parse(&req.url).ok();
        let mut config = Vec::new();
        if let Some(u) = url.as_mut().filter(|u| !u.username().is_empty()) {
            let creds = match u.password() {
                Some(p) => format!("{}:{}", u.username(), p),
                None => u.username().to_owned(),
            };
            let creds = percent_decode(&creds);
            let _ = u.set_username("");
            let _ = u.set_password(None);
            config.push((
                "http.extraHeader".to_owned(),
                format!("Authorization: Basic {}", base64(creds.as_bytes())),
            ));
        } else if !req.http_authorization_header.is_empty() {
            config.push((
                "http.extraHeader".to_owned(),
                format!("Authorization: {}", req.http_authorization_header),
            ));
        }
        let url_string = url.map_or_else(|| req.url.clone(), |u| u.to_string());
        config.extend(resolve_config(&url_string, &req.resolved_address)?);
        let staged = Staged::new(&self.state.exec)?;
        let mode = if req.mirror { "--mirror" } else { "--bare" };
        if let Err(stderr) = staged
            .clone_from(&[mode], &url_string.clone().into(), &config)
            .await?
        {
            let not_found = regex::Regex::new(r"fatal: repository '.*' not found")
                .map_err(|e| Status::internal(e.to_string()))?;
            if not_found.is_match(&stderr) {
                return Err(status_with_detail(
                    Code::NotFound,
                    "cloning repository: repository at given URL not found",
                    "gitaly.CreateRepositoryFromURLError",
                    &CreateRepositoryFromUrlError {
                        error: Some(create_repository_from_url_error::Error::RemoteNotFound(
                            RemoteNotFoundError {},
                        )),
                    },
                ));
            }
            return Err(Status::internal(format!(
                "cloning repository: exit status 128, stderr: {stderr:?}"
            )));
        }
        create_from_staged(&target, &staged, "creating repository").await?;
        Ok(Response::new(CreateRepositoryFromUrlResponse {}))
    }

    async fn create_bundle(
        &self,
        request: Request<CreateBundleRequest>,
    ) -> Result<Response<BoxStream<CreateBundleResponse>>, Status> {
        let open = self.open(request.get_ref().repository.as_ref()).await?;
        Ok(Response::new(spawn_read(open, |dir, tx| async move {
            read::create_bundle(&dir, None, &tx, |data| CreateBundleResponse { data }).await
        })))
    }

    async fn create_bundle_from_ref_list(
        &self,
        request: Request<Streaming<CreateBundleFromRefListRequest>>,
    ) -> Result<Response<BoxStream<CreateBundleFromRefListResponse>>, Status> {
        let mut stream = request.into_inner();
        let first = stream
            .message()
            .await?
            .ok_or_else(|| Status::internal("first request: EOF"))?;
        let open = self.open(first.repository.as_ref()).await?;
        let messages = drain(first, &mut stream).await?;
        let mut patterns = Vec::new();
        for msg in messages {
            patterns.extend_from_slice(&msg.patterns.join(&b'\n'));
            patterns.push(b'\n');
        }
        Ok(Response::new(spawn_read(open, |dir, tx| async move {
            read::create_bundle(&dir, Some(patterns), &tx, |data| {
                CreateBundleFromRefListResponse { data }
            })
            .await
        })))
    }

    async fn fetch_bundle(
        &self,
        request: Request<Streaming<FetchBundleRequest>>,
    ) -> Result<Response<FetchBundleResponse>, Status> {
        let mut stream = request.into_inner();
        let first = stream
            .message()
            .await
            .map_err(|e| Status::internal(format!("first request: {}", e.message())))?
            .ok_or_else(|| Status::internal("first request: EOF"))?;
        let open = self.open(first.repository.as_ref()).await?;
        let update_head = first.update_head;
        let tmp = open
            .r
            .exec
            .tempdir("bundle-")
            .map_err(|e| Status::internal(e.to_string()))?;
        let bundle = tmp.path().join("repo.bundle");
        spool(&bundle, first.data, &mut stream, |m| m.data).await?;

        let fetched = import::fetch(
            &open,
            Fetch {
                remote: bundle.clone().into_os_string(),
                refspecs: vec!["+refs/*:refs/*".into()],
                ..Fetch::default()
            },
        )
        .await
        .map_err(|e| fetch_failure("fetch bundle", e))?;
        let current = write::current_refs(&open).await?;
        let zero = zero_oid(&object_format(fetched.scratch.git()).await?);
        let updates = plan(&current, &fetched.refs, |_| false, &zero);
        let mut extra = Vec::new();
        if update_head {
            let mut after = current.clone();
            after.extend(fetched.refs.iter().cloned());
            let head_now = open
                .read_refs(|dir| async move { head_target(&dir).await })
                .await?;
            if let Some(head) =
                bundle_head(fetched.scratch.git(), &bundle, &after, head_now.as_deref()).await?
                && head_now.as_deref() != Some(head.as_str())
            {
                extra.push(write::head_update(&head));
            }
        }
        write::publish(&open, Some(&fetched.scratch), updates, extra)
            .await
            .map_err(|e| {
                let s = Status::from(e);
                Status::internal(format!("fetch bundle: {}", s.message()))
            })?;
        Ok(Response::new(FetchBundleResponse {}))
    }

    async fn create_repository_from_bundle(
        &self,
        request: Request<Streaming<CreateRepositoryFromBundleRequest>>,
    ) -> Result<Response<CreateRepositoryFromBundleResponse>, Status> {
        let mut stream = request.into_inner();
        let first = stream
            .message()
            .await
            .map_err(|e| Status::internal(format!("first request failed: {}", e.message())))?
            .ok_or_else(|| Status::internal("first request failed: EOF"))?;
        let target = self.state.resolve(first.repository.as_ref())?;
        if target.exists_settled().await? {
            return Err(already_exists("creating repository"));
        }
        let staged = Staged::new(&self.state.exec)?;
        let bundle = staged.root().join("repo.bundle");
        spool(&bundle, first.data, &mut stream, |m| m.data).await?;
        staged
            .clone_from(&["--mirror"], &bundle.into_os_string(), &[])
            .await?
            .map_err(|stderr| {
                Status::internal(format!(
                    "creating repository: cloning bundle: waiting for git-clone: stderr: {stderr:?}"
                ))
            })?;
        create_from_staged(&target, &staged, "creating repository").await?;
        Ok(Response::new(CreateRepositoryFromBundleResponse {}))
    }

    async fn find_license(
        &self,
        request: Request<FindLicenseRequest>,
    ) -> Result<Response<FindLicenseResponse>, Status> {
        let open = self.open(request.get_ref().repository.as_ref()).await?;
        let resp = open
            .read(|dir| async move { crate::repository_license::find_license(&dir).await })
            .await?;
        Ok(Response::new(resp))
    }

    async fn get_info_attributes(
        &self,
        request: Request<GetInfoAttributesRequest>,
    ) -> Result<Response<BoxStream<GetInfoAttributesResponse>>, Status> {
        let open = self.open(request.get_ref().repository.as_ref()).await?;
        Ok(Response::new(spawn_read(open, |dir, tx| async move {
            let out = git::run_raw(&dir, ["cat-file", "-p", "HEAD:.gitattributes"], None).await?;
            let data = if out.success() {
                out.stdout
            } else {
                Vec::new()
            };
            send_bytes(&tx, &data, true, |attributes| GetInfoAttributesResponse {
                attributes,
            })
            .await
        })))
    }

    async fn calculate_checksum(
        &self,
        request: Request<CalculateChecksumRequest>,
    ) -> Result<Response<CalculateChecksumResponse>, Status> {
        let open = self.open(request.get_ref().repository.as_ref()).await?;
        let checksum = crate::praefect_info_service::repo_checksum(&open).await?;
        Ok(Response::new(CalculateChecksumResponse { checksum }))
    }

    async fn get_snapshot(
        &self,
        request: Request<GetSnapshotRequest>,
    ) -> Result<Response<BoxStream<GetSnapshotResponse>>, Status> {
        let open = self.open(request.get_ref().repository.as_ref()).await?;
        let (tx, stream) = channel();
        tokio::spawn(async move {
            if let Err(e) = snapshot(&open, &tx).await {
                let _ = tx.send(Err(e)).await;
            }
        });
        Ok(Response::new(stream))
    }

    async fn create_repository_from_snapshot(
        &self,
        request: Request<CreateRepositoryFromSnapshotRequest>,
    ) -> Result<Response<CreateRepositoryFromSnapshotResponse>, Status> {
        let req = request.into_inner();
        let target = self.state.resolve(req.repository.as_ref())?;
        if target.exists_settled().await? {
            return Err(already_exists("creating repository"));
        }
        let staged = Staged::new(&self.state.exec)?;
        extract_snapshot(&self.state.exec, &req, &staged.path)
            .await
            .map_err(|e| {
                Status::new(
                    e.code(),
                    format!("creating repository: extracting snapshot: {}", e.message()),
                )
            })?;
        create_from_staged(&target, &staged, "creating repository").await?;
        Ok(Response::new(CreateRepositoryFromSnapshotResponse {}))
    }

    async fn get_raw_changes(
        &self,
        request: Request<GetRawChangesRequest>,
    ) -> Result<Response<BoxStream<GetRawChangesResponse>>, Status> {
        let req = request.into_inner();
        let open = self.open(req.repository.as_ref()).await?;
        let (from, to) = (req.from_revision, req.to_revision);
        let changes = open
            .read(|dir| async move {
                for (rev, what) in [(&from, "from"), (&to, "to")] {
                    if !is_zero_oid(rev) && git::rev_parse(&dir, rev.as_bytes()).await?.is_none() {
                        return Err(invalid(format!("invalid '{what}' revision: {rev:?}")));
                    }
                }
                if is_zero_oid(&to) {
                    return Ok(Vec::new());
                }
                read::raw_changes(&dir, &from, &to).await
            })
            .await?;
        let (tx, stream) = channel();
        tokio::spawn(async move {
            let mut chunker = Chunker::default();
            for change in changes {
                if let Some(batch) = chunker.push(change)
                    && send(&tx, GetRawChangesResponse { raw_changes: batch })
                        .await
                        .is_err()
                {
                    return;
                }
            }
            let rest = chunker.finish();
            if !rest.is_empty() {
                let _ = send(&tx, GetRawChangesResponse { raw_changes: rest }).await;
            }
        });
        Ok(Response::new(stream))
    }

    async fn search_files_by_content(
        &self,
        request: Request<SearchFilesByContentRequest>,
    ) -> Result<Response<BoxStream<SearchFilesByContentResponse>>, Status> {
        let req = request.into_inner();
        let open = self.open(req.repository.as_ref()).await?;
        read::validate_search(&req.query, &req.r#ref)?;
        read::validate_pathspecs(&req.pathspecs)?;
        Ok(Response::new(spawn_read(open, move |dir, tx| async move {
            read::search_by_content(
                &dir,
                &req.r#ref,
                &req.query,
                &req.pathspecs,
                req.limit,
                req.max_match_bytes as usize,
                &tx,
            )
            .await
        })))
    }

    async fn search_files_by_name(
        &self,
        request: Request<SearchFilesByNameRequest>,
    ) -> Result<Response<BoxStream<SearchFilesByNameResponse>>, Status> {
        let req = request.into_inner();
        let open = self.open(req.repository.as_ref()).await?;
        read::validate_search(&req.query, &req.r#ref)?;
        let filter = if req.filter.is_empty() {
            None
        } else {
            if req.filter.len() > read::FILTER_MAX_LEN {
                return Err(invalid("filter exceeds maximum length"));
            }
            Some(
                regex::bytes::Regex::new(&req.filter)
                    .map_err(|e| invalid(format!("filter did not compile: {e}")))?,
            )
        };
        let files = open
            .read(|dir| async move {
                read::search_by_name(
                    &dir,
                    &req.r#ref,
                    &req.query,
                    filter.as_ref(),
                    req.offset as usize,
                    req.limit as usize,
                )
                .await
            })
            .await?;
        let (tx, stream) = channel();
        let _ = send(&tx, SearchFilesByNameResponse { files }).await;
        Ok(Response::new(stream))
    }

    async fn restore_custom_hooks(
        &self,
        request: Request<Streaming<RestoreCustomHooksRequest>>,
    ) -> Result<Response<RestoreCustomHooksResponse>, Status> {
        let mut stream = request.into_inner();
        let first = stream
            .message()
            .await
            .map_err(|e| Status::internal(format!("getting first request: {}", e.message())))?
            .ok_or_else(|| Status::internal("getting first request: EOF"))?;
        let open = self.open(first.repository.as_ref()).await?;
        let data: Vec<u8> = drain(first, &mut stream)
            .await?
            .into_iter()
            .flat_map(|m| m.data)
            .collect();
        store_custom_hooks(&open, data).await?;
        Ok(Response::new(RestoreCustomHooksResponse {}))
    }

    async fn set_custom_hooks(
        &self,
        request: Request<Streaming<SetCustomHooksRequest>>,
    ) -> Result<Response<SetCustomHooksResponse>, Status> {
        let mut stream = request.into_inner();
        let first = stream
            .message()
            .await
            .map_err(|e| Status::internal(format!("getting first request: {}", e.message())))?
            .ok_or_else(|| Status::internal("getting first request: EOF"))?;
        let open = self.open(first.repository.as_ref()).await?;
        let data: Vec<u8> = drain(first, &mut stream)
            .await?
            .into_iter()
            .flat_map(|m| m.data)
            .collect();
        store_custom_hooks(&open, data).await?;
        Ok(Response::new(SetCustomHooksResponse {}))
    }

    async fn backup_custom_hooks(
        &self,
        request: Request<BackupCustomHooksRequest>,
    ) -> Result<Response<BoxStream<BackupCustomHooksResponse>>, Status> {
        let open = self.open(request.get_ref().repository.as_ref()).await?;
        let data = load_custom_hooks(&open).await?;
        let (tx, stream) = channel();
        tokio::spawn(async move {
            let _ = send_bytes(&tx, &data, false, |data| BackupCustomHooksResponse { data }).await;
        });
        Ok(Response::new(stream))
    }

    async fn get_custom_hooks(
        &self,
        request: Request<GetCustomHooksRequest>,
    ) -> Result<Response<BoxStream<GetCustomHooksResponse>>, Status> {
        let open = self.open(request.get_ref().repository.as_ref()).await?;
        let data = load_custom_hooks(&open).await?;
        let (tx, stream) = channel();
        tokio::spawn(async move {
            let _ = send_bytes(&tx, &data, false, |data| GetCustomHooksResponse { data }).await;
        });
        Ok(Response::new(stream))
    }

    /// Gitaly streams the repository's `config` file. walgit keeps no per-repository git
    /// config (the cache's own settings are not the repository's), so this is the config a
    /// fresh bare repository of the same object format has. A Gitaly replicating from here
    /// (`ReplicateRepository`, the way back off walgit) installs it as the replica's config.
    async fn get_config(
        &self,
        request: Request<GetConfigRequest>,
    ) -> Result<Response<BoxStream<GetConfigResponse>>, Status> {
        let open = self.open(request.get_ref().repository.as_ref()).await?;
        let data = repository_config(open.handle.local().object_format()).into_bytes();
        let (tx, stream) = channel();
        tokio::spawn(async move {
            let _ = send_bytes(&tx, &data, false, |data| GetConfigResponse { data }).await;
        });
        Ok(Response::new(stream))
    }

    async fn remove_repository(
        &self,
        request: Request<RemoveRepositoryRequest>,
    ) -> Result<Response<RemoveRepositoryResponse>, Status> {
        let r = self.state.resolve(request.get_ref().repository.as_ref())?;
        crate::repository_import::remove_repository(&r).await?;
        Ok(Response::new(RemoveRepositoryResponse {}))
    }

    async fn replicate_repository(
        &self,
        request: Request<ReplicateRepositoryRequest>,
    ) -> Result<Response<ReplicateRepositoryResponse>, Status> {
        let md = request.metadata().clone();
        let req = request.into_inner();
        let target = self.state.resolve(req.repository.as_ref())?;
        let source_msg = req
            .source
            .as_ref()
            .ok_or_else(|| invalid("source repository cannot be empty"))?;
        if req.repository.as_ref().map(|r| r.storage_name.as_str())
            == Some(source_msg.storage_name.as_str())
        {
            return Err(invalid("repository and source have the same storage"));
        }
        if !self.state.storages.contains_key(&source_msg.storage_name) {
            // A storage served by another Gitaly (a project moving onto walgit).
            let hooks = crate::repository_replicate::from_remote(&md, source_msg, &target).await?;
            store_custom_hooks(&target.open().await?, hooks).await?;
            return Ok(Response::new(ReplicateRepositoryResponse {}));
        }
        let source_ref = self.state.resolve(Some(source_msg))?;
        if !source_ref.exists().await? {
            return Err(Status::not_found("invalid source repository"));
        }
        let source = source_ref.open().await?;
        replicate(&source, &target).await?;
        let (want_refs, want_head) = source
            .read_refs(|dir| async move {
                Ok((
                    crate::repository_util::list_refs(&dir).await?,
                    head_target(&dir).await?,
                ))
            })
            .await?;
        crate::verify::in_bucket(&target, &want_refs, want_head.as_deref()).await?;
        // Custom hooks follow the repository.
        let hooks = load_custom_hooks(&source).await?;
        let target_open = target.open().await?;
        store_custom_hooks(&target_open, hooks).await?;
        Ok(Response::new(ReplicateRepositoryResponse {}))
    }

    async fn optimize_repository(
        &self,
        request: Request<OptimizeRepositoryRequest>,
    ) -> Result<Response<OptimizeRepositoryResponse>, Status> {
        let req = request.into_inner();
        let open = self.open(req.repository.as_ref()).await?;
        let eager = match optimize_repository_request::Strategy::try_from(req.strategy) {
            Ok(
                optimize_repository_request::Strategy::Unspecified
                | optimize_repository_request::Strategy::Heuristical,
            ) => false,
            Ok(optimize_repository_request::Strategy::Eager) => true,
            Ok(optimize_repository_request::Strategy::Offloading) => {
                return Err(Status::unimplemented("offloading feature not enabled"));
            }
            Ok(optimize_repository_request::Strategy::Rehydration) => {
                return Err(invalid("offloading configuration missing sink URL"));
            }
            Err(_) => {
                return Err(invalid(format!(
                    "unsupported optimization strategy {}",
                    req.strategy
                )));
            }
        };
        let guard = open.handle.sync_refs().await.map_err(wal_status)?;
        let manifest = guard.manifest();
        drop(guard);
        let due = open.handle.checkpoint_due();
        let at_head = manifest
            .checkpoint
            .as_ref()
            .is_some_and(|c| c.seq == manifest.head_seq);
        if manifest.head_seq > 0 && !at_head && (eager || due.is_some()) {
            let cp = open
                .handle
                .write_checkpoint()
                .await
                .map_err(|e| Status::internal(e.to_string()))?;
            tracing::info!(repo = %open.r.id, seq = cp.seq, eager, "OptimizeRepository: wrote WAL checkpoint");
        } else {
            tracing::info!(repo = %open.r.id, eager, "OptimizeRepository: nothing to do (walgit maintains the bucket)");
        }
        Ok(Response::new(OptimizeRepositoryResponse {}))
    }

    async fn prune_unreachable_objects(
        &self,
        request: Request<PruneUnreachableObjectsRequest>,
    ) -> Result<Response<PruneUnreachableObjectsResponse>, Status> {
        let open = self.open(request.get_ref().repository.as_ref()).await?;
        tracing::info!(
            repo = %open.r.id,
            "PruneUnreachableObjects: no-op, unreachable objects are retired by walgit maintenance"
        );
        Ok(Response::new(PruneUnreachableObjectsResponse {}))
    }

    async fn backup_repository(
        &self,
        _request: Request<BackupRepositoryRequest>,
    ) -> Result<Response<BackupRepositoryResponse>, Status> {
        Err(Status::failed_precondition(
            "backup repository: server-side backups are not configured",
        ))
    }

    async fn restore_repository(
        &self,
        _request: Request<RestoreRepositoryRequest>,
    ) -> Result<Response<RestoreRepositoryResponse>, Status> {
        Err(Status::failed_precondition(
            "restore repository: server-side backups are not configured",
        ))
    }

    async fn get_file_attributes(
        &self,
        request: Request<GetFileAttributesRequest>,
    ) -> Result<Response<GetFileAttributesResponse>, Status> {
        let req = request.into_inner();
        let open = self.open(req.repository.as_ref()).await?;
        if req.revision.is_empty() {
            return Err(invalid("revision is required"));
        }
        if req.paths.is_empty() {
            return Err(invalid("file paths are required"));
        }
        if req.attributes.is_empty() {
            return Err(invalid("attributes are required"));
        }
        let infos = open
            .read(|dir| async move {
                read::file_attributes(&dir, &req.revision, &req.attributes, &req.paths).await
            })
            .await?;
        Ok(Response::new(GetFileAttributesResponse {
            attribute_infos: infos
                .into_iter()
                .map(
                    |(path, attribute, value)| get_file_attributes_response::AttributeInfo {
                        path,
                        attribute,
                        value,
                    },
                )
                .collect(),
        }))
    }
}

async fn write_private(path: &std::path::Path, data: &[u8]) -> Result<(), Status> {
    use std::os::unix::fs::PermissionsExt;
    tokio::fs::write(path, data)
        .await
        .map_err(|e| Status::internal(format!("writing ssh file: {e}")))?;
    tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
        .await
        .map_err(|e| Status::internal(format!("writing ssh file: {e}")))
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && let Some(hex) = bytes.get(i + 1..i + 3)
            && let Ok(v) = u8::from_str_radix(&String::from_utf8_lossy(hex), 16)
        {
            out.push(v);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

async fn load_custom_hooks(open: &OpenRepo) -> Result<Vec<u8>, Status> {
    Ok(open
        .handle
        .store()
        .get_bytes(CUSTOM_HOOKS_KEY)
        .await
        .map_err(|e| Status::internal(format!("reading custom hooks: {e}")))?
        .map(|(_, b)| b.to_vec())
        .unwrap_or_default())
}

/// Store the hooks tarball (empty data removes it, like extracting an empty archive does).
async fn store_custom_hooks(open: &OpenRepo, data: Vec<u8>) -> Result<(), Status> {
    let store = open.handle.store();
    if data.is_empty() {
        return store
            .delete(CUSTOM_HOOKS_KEY, None)
            .await
            .map_err(|e| Status::internal(format!("setting custom hooks: {e}")));
    }
    let mut check = open.r.exec.tar();
    check
        .args(["-tf", "-"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    let mut child = check
        .spawn()
        .map_err(|e| Status::internal(format!("setting custom hooks: {e}")))?;
    if let Some(mut stdin) = child.stdin.take() {
        let input = data.clone();
        tokio::spawn(async move {
            let _ = stdin.write_all(&input).await;
        });
    }
    let out = child
        .wait_with_output()
        .await
        .map_err(|e| Status::internal(format!("setting custom hooks: {e}")))?;
    if !out.status.success() {
        return Err(Status::internal(format!(
            "setting custom hooks: extracting hooks: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }
    store
        .put_bytes(CUSTOM_HOOKS_KEY, data, PutMode::Overwrite)
        .await
        .map_err(|e| Status::internal(format!("setting custom hooks: {e}")))?;
    Ok(())
}

/// Make `target` a mirror of `source`: created from a mirror clone when missing, otherwise
/// every ref synchronised (stale ones deleted) and `HEAD` moved to the source's.
async fn replicate(source: &OpenRepo, target: &RepoRef) -> Result<(), Status> {
    if !target.exists_settled().await? {
        let staged = Staged::new(&source.r.exec)?;
        let staged = source
            .read(|sdir| async move {
                staged
                    .clone_from(
                        &["--mirror", "--no-local"],
                        &sdir.path.clone().into_os_string(),
                        &[],
                    )
                    .await?
                    .map_err(|stderr| {
                        Status::internal(format!("replicating repository: {stderr}"))
                    })?;
                Ok(staged)
            })
            .await?;
        return create_from_staged(target, &staged, "replicating repository").await;
    }
    let target_open = target.open().await?;
    let t2 = target_open.clone();
    let (fetched, source_head) = source
        .read(|sdir| async move {
            let head = head_target(&sdir).await?;
            let fetched = import::fetch(
                &t2,
                Fetch {
                    remote: sdir.path.clone().into_os_string(),
                    refspecs: vec!["+refs/*:refs/*".into()],
                    args: vec!["--no-tags".into()],
                    ..Fetch::default()
                },
            )
            .await
            .map_err(|e| fetch_failure("replicating repository: fetch internal remote", e))?;
            Ok((fetched, head))
        })
        .await?;
    let current = write::current_refs(&target_open).await?;
    let zero = zero_oid(&object_format(fetched.scratch.git()).await?);
    let updates = plan(&current, &fetched.refs, |_| true, &zero);
    let current_head = target_open
        .read_refs(|dir| async move { head_target(&dir).await })
        .await?;
    let extra = match source_head {
        Some(h) if current_head.as_deref() != Some(h.as_str()) => vec![write::head_update(&h)],
        _ => Vec::new(),
    };
    write::publish(&target_open, Some(&fetched.scratch), updates, extra).await?;
    Ok(())
}

/// Tar of the bare repository (Gitaly's `CreateSnapshot`): `HEAD`, refs, objects (no
/// `objects/info`), `shallow`, and a config reduced to the repository format settings.
async fn snapshot(
    open: &OpenRepo,
    tx: &crate::repository_util::Tx<GetSnapshotResponse>,
) -> Result<(), Status> {
    let guard = open.handle.sync_full().await.map_err(wal_status)?;
    let path = guard.local().path().to_path_buf();
    let cfg_dir = open
        .r
        .exec
        .tempdir("snapshot-")
        .map_err(|e| Status::internal(e.to_string()))?;
    let out = git::run_raw(
        &GitDir::new(&open.r.exec, &path),
        [
            "config",
            "--file",
            "config",
            "--get-regexp",
            r"^(core\.repositoryformatversion|extensions\..*)$",
        ],
        None,
    )
    .await?;
    let mut core = String::new();
    let mut extensions = String::new();
    for line in out.stdout_str().lines() {
        let Some((key, value)) = line.split_once(' ') else {
            continue;
        };
        if let Some(k) = key.strip_prefix("extensions.") {
            extensions.push_str(&format!("\t{k} = {value}\n"));
        } else if let Some(k) = key.strip_prefix("core.") {
            core.push_str(&format!("\t{k} = {value}\n"));
        }
    }
    let mut config = format!("[core]\n{core}");
    if !extensions.is_empty() {
        config.push_str(&format!("[extensions]\n{extensions}"));
    }
    tokio::fs::write(cfg_dir.path().join("config"), config)
        .await
        .map_err(|e| Status::internal(format!("building snapshot failed: {e}")))?;

    let mut args: Vec<OsString> = vec![
        "--exclude=objects/info".into(),
        "-cf".into(),
        "-".into(),
        "-C".into(),
        cfg_dir.path().as_os_str().to_owned(),
        "config".into(),
        "-C".into(),
        path.as_os_str().to_owned(),
    ];
    for entry in ["HEAD", "packed-refs", "refs", "objects", "shallow"] {
        if path.join(entry).exists() {
            args.push(entry.into());
        }
    }
    let mut cmd = open.r.exec.tar();
    cmd.args(&args)
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true);
    let result = crate::repository_util::stream_stdout(
        cmd,
        tx,
        |data| GetSnapshotResponse { data },
        |e| Status::internal(format!("building snapshot failed: {e}")),
    )
    .await;
    drop(guard);
    result
}

/// Download a snapshot tarball and unpack it into `dest` (a new directory).
async fn extract_snapshot(
    exec: &crate::exec::Exec,
    req: &CreateRepositoryFromSnapshotRequest,
    dest: &std::path::Path,
) -> Result<(), Status> {
    let url =
        reqwest::Url::parse(&req.http_url).map_err(|e| invalid(format!("Bad HTTP URL: {e}")))?;
    let mut builder = exec
        .http_client_builder()
        .redirect(reqwest::redirect::Policy::none());
    if !req.resolved_address.is_empty() {
        let ip: std::net::IpAddr = req.resolved_address.parse().map_err(|_| {
            invalid(format!(
                "invalid resolved address {:?}",
                req.resolved_address
            ))
        })?;
        let port = url
            .port_or_known_default()
            .ok_or_else(|| invalid(format!("unsupported schema {:?}", url.scheme())))?;
        let host = url.host_str().unwrap_or_default().to_owned();
        builder = builder.resolve(&host, std::net::SocketAddr::new(ip, port));
    }
    let client = builder
        .build()
        .map_err(|e| Status::internal(format!("HTTP client: {e}")))?;
    let mut get = client.get(url);
    if !req.http_auth.is_empty() {
        get = get.header("Authorization", &req.http_auth);
    }
    let mut resp = get
        .send()
        .await
        .map_err(|e| Status::internal(format!("HTTP request failed: {e}")))?;
    if !resp.status().is_success() {
        return Err(Status::internal(format!("HTTP server: {}", resp.status())));
    }
    tokio::fs::create_dir_all(dest)
        .await
        .map_err(|e| Status::internal(e.to_string()))?;
    let mut tar = exec.tar();
    tar.arg("-C")
        .arg(dest)
        .args(["-xf", "-"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    let mut child = tar
        .spawn()
        .map_err(|e| Status::internal(format!("spawning tar: {e}")))?;
    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| Status::internal("tar stdin"))?;
    while let Some(chunk) = resp
        .chunk()
        .await
        .map_err(|e| Status::internal(format!("HTTP body: {e}")))?
    {
        if stdin.write_all(&chunk).await.is_err() {
            break;
        }
    }
    drop(stdin);
    let out = child
        .wait_with_output()
        .await
        .map_err(|e| Status::internal(format!("waiting for tar: {e}")))?;
    if !out.status.success() {
        return Err(Status::internal(format!(
            "tar: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }
    Ok(())
}

/// The git config of a bare repository with `format`, as `git init --bare` writes it.
fn repository_config(format: walgit_git::ObjectFormat) -> String {
    match format {
        walgit_git::ObjectFormat::Sha1 => {
            "[core]\n\trepositoryformatversion = 0\n\tfilemode = true\n\tbare = true\n".to_owned()
        }
        walgit_git::ObjectFormat::Sha256 => "[core]\n\trepositoryformatversion = 1\n\tfilemode = true\n\tbare = true\n[extensions]\n\tobjectformat = sha256\n".to_owned(),
    }
}

/// Gitaly v19.6.3 `templateFsckConfiguration("fsck")` (internal/git/gitcmd/command_description.go).
pub(crate) const FSCK_CONFIG: [(&str, &str); 3] = [
    ("fsck.badTimezone", "ignore"),
    ("fsck.missingSpaceBeforeDate", "ignore"),
    ("fsck.zeroPaddedFilemode", "ignore"),
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_matches_rfc4648() {
        assert_eq!(base64(b""), "");
        assert_eq!(base64(b"f"), "Zg==");
        assert_eq!(base64(b"fo"), "Zm8=");
        assert_eq!(base64(b"foo"), "Zm9v");
        assert_eq!(base64(b"user:pass"), "dXNlcjpwYXNz");
    }

    #[test]
    fn percent_decoding() {
        assert_eq!(percent_decode("a%40b:p%3Ass"), "a@b:p:ss");
    }
}
