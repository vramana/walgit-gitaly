//! `ReplicateRepository` from another Gitaly server (a storage this server does not have):
//! how GitLab moves a project onto walgit-gitaly.
//!
//! Gitaly v19.6.3 (`internal/gitaly/service/repository/replicate.go`) creates a missing target
//! from `GetSnapshot`, then mirrors refs with an internal `git fetch` and copies custom hooks.
//! Its fetch goes through `upload-pack`, which hides `refs/keep-around/`, `refs/remotes/` and
//! `refs/tmp/`; GitLab needs those (keep-around refs keep pipeline and MR commits alive), so the
//! ref list here comes from `ListRefs` (every ref) and objects are fetched by id with
//! `uploadpack.allowAnySHA1InWant`, the option Gitaly's own internal fetch sets.
//!
//! The target ends up with exactly the source's refs (missing ones deleted), the source's
//! `HEAD` when it points at an existing branch, and its custom hooks. Git config is not copied:
//! walgit keeps no per-repository config.

use std::collections::BTreeSet;
use std::ffi::OsString;

use gitaly_proto::ref_service_client::RefServiceClient;
use gitaly_proto::repository_service_client::RepositoryServiceClient;
use gitaly_proto::{
    FindDefaultBranchNameRequest, GetCustomHooksRequest, ListRefsRequest, ObjectFormatRequest,
    Repository, RepositoryExistsRequest,
};
use tokio::io::AsyncWriteExt;
use tonic::Status;
use tonic::metadata::MetadataMap;

use crate::git::{self, GitDir};
use crate::remote_gitaly::{Remote, server_for};
use crate::repository_import::{create_repo, plan, walgit_format};
use crate::repository_util::{config_env, head_target, zero_oid};
use crate::state::{OpenRepo, RepoRef};
use crate::write::{self, Scratch};

/// What the source holds, read before anything is written.
struct Source {
    remote: Remote,
    repo: Repository,
    format: String,
    /// Every ref (`refs/*`), sorted by name.
    refs: Vec<(String, String)>,
    /// `HEAD`'s target (a ref name, possibly of a branch that does not exist yet).
    head: Option<String>,
    custom_hooks: Vec<u8>,
}

/// Replicate `source` (served by the Gitaly named in `md`) into `target`. Returns the custom
/// hooks archive for the caller to store with the target.
pub async fn from_remote(
    md: &MetadataMap,
    source: &Repository,
    target: &RepoRef,
) -> Result<Vec<u8>, Status> {
    let src = read_source(md, source).await?;
    let custom_hooks = src.custom_hooks.clone();
    let (want_refs, want_head) = (src.refs.clone(), src.head.clone());
    if target.exists_settled().await? {
        sync(&target.open().await?, &src).await?;
        // GitLab deletes the source as soon as this returns: the bucket, not the cache, must
        // hold it.
        crate::verify::in_bucket(target, &want_refs, want_head.as_deref()).await?;
    } else {
        // A new replica is created in one write with everything fetched from the source, then
        // read back from the bucket; one that does not verify is removed again.
        let what = "replicating repository";
        let head = src.head.clone();
        create_repo(target, walgit_format(&src.format), what, |dir| async move {
            fetch_into(&dir, &src).await?;
            Ok(head)
        })
        .await?;
        if let Err(e) = crate::verify::in_bucket(target, &want_refs, want_head.as_deref()).await {
            if let Err(removal) = crate::repository_import::remove_repository(target).await {
                tracing::error!(repo = %target.id, error = %removal.message(), "removing a replica that did not verify");
            }
            return Err(e);
        }
    }
    Ok(custom_hooks)
}

async fn read_source(md: &MetadataMap, source: &Repository) -> Result<Source, Status> {
    let info = server_for(md, &source.storage_name)?;
    let remote = Remote::dial(&info).await?;
    let ctx = |e: Status, what: &str| Status::new(e.code(), format!("{what}: {}", e.message()));
    let mut repos = RepositoryServiceClient::new(remote.channel());
    let exists = repos
        .repository_exists(remote.request(RepositoryExistsRequest {
            repository: Some(source.clone()),
        }))
        .await
        .map_err(|e| ctx(e, "checking for repo existence"))?
        .into_inner()
        .exists;
    if !exists {
        return Err(Status::not_found("invalid source repository"));
    }
    let format = repos
        .object_format(remote.request(ObjectFormatRequest {
            repository: Some(source.clone()),
        }))
        .await
        .map_err(|e| ctx(e, "source object format"))?
        .into_inner()
        .format;
    let format = if format == gitaly_proto::ObjectFormat::Sha256 as i32 {
        "sha256"
    } else {
        "sha1"
    };

    let mut refs_client = RefServiceClient::new(remote.channel());
    let mut stream = refs_client
        .list_refs(remote.request(ListRefsRequest {
            repository: Some(source.clone()),
            patterns: vec![b"refs/".to_vec()],
            ..Default::default()
        }))
        .await
        .map_err(|e| ctx(e, "listing source refs"))?
        .into_inner();
    let mut refs = Vec::new();
    while let Some(msg) = stream
        .message()
        .await
        .map_err(|e| ctx(e, "listing source refs"))?
    {
        for r in msg.references {
            refs.push((
                String::from_utf8_lossy(&r.name).into_owned(),
                r.target.clone(),
            ));
        }
    }
    refs.sort();
    refs.dedup();

    let head = refs_client
        .find_default_branch_name(remote.request(FindDefaultBranchNameRequest {
            repository: Some(source.clone()),
            head_only: true,
        }))
        .await
        .map_err(|e| ctx(e, "source HEAD"))?
        .into_inner()
        .name;
    // HEAD is copied even when it names a branch that does not exist yet (an empty
    // repository's `refs/heads/main`): GitLab reads the default branch from it.
    let head = String::from_utf8_lossy(&head).into_owned();
    let head = head.starts_with("refs/").then_some(head);

    let mut stream = repos
        .get_custom_hooks(remote.request(GetCustomHooksRequest {
            repository: Some(source.clone()),
        }))
        .await
        .map_err(|e| ctx(e, "getting custom hooks"))?
        .into_inner();
    let mut custom_hooks = Vec::new();
    while let Some(msg) = stream
        .message()
        .await
        .map_err(|e| ctx(e, "getting custom hooks"))?
    {
        custom_hooks.extend_from_slice(&msg.data);
    }

    Ok(Source {
        remote,
        repo: source.clone(),
        format: format.to_owned(),
        refs,
        head,
        custom_hooks,
    })
}

/// Make `open` a mirror of `src`: fetch the objects it lacks, then one publish for every ref
/// change and `HEAD`.
async fn sync(open: &OpenRepo, src: &Source) -> Result<(), Status> {
    let wanted: BTreeSet<&str> = src.refs.iter().map(|(_, oid)| oid.as_str()).collect();
    let wanted: Vec<String> = wanted.into_iter().map(str::to_owned).collect();
    let missing = open
        .read(|dir| async move { missing_objects(&dir, &wanted).await })
        .await?;
    let scratch = if missing.is_empty() {
        None
    } else {
        Some(fetch(open, src, missing).await?)
    };

    let current = write::current_refs(open).await?;
    let updates = plan(&current, &src.refs, |_| true, &zero_oid(&src.format));
    let current_head = open
        .read_refs(|dir| async move { head_target(&dir).await })
        .await?;
    let extra = match &src.head {
        Some(h) if current_head.as_deref() != Some(h.as_str()) => vec![write::head_update(h)],
        _ => Vec::new(),
    };
    if updates.is_empty() && extra.is_empty() {
        return Ok(());
    }
    write::publish(open, scratch.as_ref(), updates, extra).await?;
    Ok(())
}

/// Which of `oids` the repository does not have.
async fn missing_objects(dir: &GitDir, oids: &[String]) -> Result<Vec<String>, Status> {
    if oids.is_empty() {
        return Ok(Vec::new());
    }
    let mut input = oids.join("\n").into_bytes();
    input.push(b'\n');
    let out = git::run_raw(
        dir,
        ["cat-file", "--batch-check=%(objectname)"],
        Some(&input),
    )
    .await?;
    if !out.success() {
        return Err(Status::internal(format!(
            "checking objects: {}",
            out.stderr_str()
        )));
    }
    Ok(String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter_map(|l| l.strip_suffix(" missing"))
        .map(str::to_owned)
        .collect())
}

/// `git fetch` the `oids` from the source into a scratch repository that borrows `open`'s
/// objects (so negotiation offers everything the target already has).
async fn fetch(open: &OpenRepo, src: &Source, oids: Vec<String>) -> Result<Scratch, Status> {
    open.read(|dir| async move {
        let scratch = Scratch::new(&dir).await?;
        fetch_oids(scratch.git(), src, oids).await?;
        Ok(scratch)
    })
    .await
}

/// A new replica's content: every source object and ref, fetched into the empty scratch
/// repository `dir` (`create_repo` then commits it in one write).
async fn fetch_into(dir: &GitDir, src: &Source) -> Result<(), Status> {
    let wanted: BTreeSet<&str> = src.refs.iter().map(|(_, oid)| oid.as_str()).collect();
    fetch_oids(dir, src, wanted.into_iter().map(str::to_owned).collect()).await?;
    let mut input = String::new();
    for (name, oid) in &src.refs {
        input.push_str(&format!("create {name} {oid}\n"));
    }
    let out = git::run_raw(dir, ["update-ref", "--stdin"], Some(input.as_bytes())).await?;
    if !out.success() {
        return Err(Status::internal(format!(
            "replicating repository: setting refs: {}",
            out.stderr_str()
        )));
    }
    Ok(())
}

/// `git fetch` the `oids` from the source into the repository `dir`.
async fn fetch_oids(dir: &GitDir, src: &Source, oids: Vec<String>) -> Result<(), Status> {
    if oids.is_empty() {
        return Ok(());
    }
    let loopback = src
        .remote
        .upload_pack_url(
            src.repo.clone(),
            vec!["uploadpack.allowAnySHA1InWant=true".to_owned()],
        )
        .await?;
    let url = OsString::from(&loopback.url);
    let args: Vec<OsString> = [
        "fetch",
        "--quiet",
        "--stdin",
        "--no-tags",
        "--no-write-fetch-head",
        "--no-auto-maintenance",
        "--no-recurse-submodules",
    ]
    .into_iter()
    .map(OsString::from)
    .chain([url])
    .collect();
    let mut cmd = git::command(dir, &args);
    let config: Vec<(String, String)> = [
        ("protocol.version", "2"),
        ("fetch.fsckObjects", "false"),
        ("fetch.writeCommitGraph", "false"),
        ("fetch.negotiationAlgorithm", "skipping"),
        ("transfer.bundleURI", "false"),
        ("http.followRedirects", "false"),
        ("credential.helper", ""),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v.to_owned()))
    .collect();
    config_env(&mut cmd, &config);
    let mut child = cmd
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .map_err(|e| Status::internal(format!("spawning git fetch: {e}")))?;
    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| Status::internal("git fetch: no stdin"))?;
    let mut refspecs = oids.join("\n").into_bytes();
    refspecs.push(b'\n');
    let writer = tokio::spawn(async move {
        let _ = stdin.write_all(&refspecs).await;
        let _ = stdin.shutdown().await;
    });
    let out = child
        .wait_with_output()
        .await
        .map_err(|e| Status::internal(format!("waiting for git fetch: {e}")))?;
    let _ = writer.await;
    drop(loopback);
    if !out.status.success() {
        return Err(Status::internal(format!(
            "replicating repository: fetch from source: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }
    Ok(())
}
