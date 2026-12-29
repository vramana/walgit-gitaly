//! Replication against a real Gitaly, both directions. Run with `scripts/gitaly-interop.sh`
//! (starts a throwaway Gitaly v19.6.3 container); ignored otherwise.
//!
//! - Gitaly → walgit-gitaly: how GitLab moves a project onto walgit.
//! - walgit-gitaly → Gitaly: the rollback.
//!
//! Each checks every ref (keep-around, merge-requests, pipelines, environments, tmp, remotes,
//! tags), `HEAD` and custom hooks, then changes the source and replicates again.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use base64::Engine;
use gitaly_proto::ref_service_client::RefServiceClient;
use gitaly_proto::repository_service_client::RepositoryServiceClient;
use gitaly_proto::*;
use tonic::transport::Channel;

struct Peer {
    addr: String,
    token: String,
    storage: String,
}

fn peer() -> Peer {
    let var = |k: &str| {
        std::env::var(k).unwrap_or_else(|_| panic!("{k} not set: run scripts/gitaly-interop.sh"))
    };
    Peer {
        addr: var("GITALY_ADDR"),
        token: var("GITALY_TOKEN"),
        storage: var("GITALY_STORAGE"),
    }
}

fn with_token<T>(token: &str, msg: T) -> tonic::Request<T> {
    let mut req = tonic::Request::new(msg);
    if !token.is_empty() {
        req.metadata_mut().insert(
            "authorization",
            walgit_gitaly::auth::bearer(token).parse().unwrap(),
        );
    }
    req
}

fn servers(
    storage: &str,
    addr: &str,
    token: &str,
) -> tonic::metadata::MetadataValue<tonic::metadata::Ascii> {
    let json = format!(r#"{{"{storage}":{{"address":"{addr}","token":"{token}"}}}}"#);
    base64::engine::general_purpose::STANDARD
        .encode(json)
        .parse()
        .unwrap()
}

async fn channel(addr: &str) -> Channel {
    Channel::from_shared(addr.replace("tcp://", "http://"))
        .unwrap()
        .connect()
        .await
        .unwrap()
}

fn gitaly_repo(storage: &str, path: &str) -> Repository {
    Repository {
        storage_name: storage.into(),
        relative_path: path.into(),
        gl_repository: "project-1".into(),
        gl_project_path: "group/project".into(),
        ..Repository::default()
    }
}

/// Every ref and HEAD of `repo` on the server at `addr`, through RPCs (as text, sorted).
async fn refs(addr: &str, token: &str, repo: &Repository) -> String {
    let mut c = RefServiceClient::new(channel(addr).await);
    let mut stream = c
        .list_refs(with_token(
            token,
            ListRefsRequest {
                repository: Some(repo.clone()),
                patterns: vec![b"refs/".to_vec()],
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    let mut lines = Vec::new();
    while let Some(m) = stream.message().await.unwrap() {
        for r in m.references {
            lines.push(format!("{} {}", String::from_utf8_lossy(&r.name), r.target));
        }
    }
    lines.sort();
    let head = c
        .find_default_branch_name(with_token(
            token,
            FindDefaultBranchNameRequest {
                repository: Some(repo.clone()),
                head_only: true,
            },
        ))
        .await
        .unwrap()
        .into_inner()
        .name;
    lines.push(format!("HEAD -> {}", String::from_utf8_lossy(&head)));
    lines.join("\n")
}

/// `CalculateChecksum`: GitLab compares source and target after a storage move.
async fn checksum(addr: &str, token: &str, repo: &Repository) -> String {
    RepositoryServiceClient::new(channel(addr).await)
        .calculate_checksum(with_token(
            token,
            CalculateChecksumRequest {
                repository: Some(repo.clone()),
            },
        ))
        .await
        .unwrap()
        .into_inner()
        .checksum
}

async fn hooks(addr: &str, token: &str, repo: &Repository) -> Vec<u8> {
    let mut c = RepositoryServiceClient::new(channel(addr).await);
    let mut stream = c
        .get_custom_hooks(with_token(
            token,
            GetCustomHooksRequest {
                repository: Some(repo.clone()),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    let mut out = Vec::new();
    while let Some(m) = stream.message().await.unwrap() {
        out.extend_from_slice(&m.data);
    }
    out
}

/// Tar entry names of a custom-hooks archive.
fn tar_names(data: &[u8]) -> Vec<String> {
    let dir = tempfile::tempdir().unwrap();
    let f = dir.path().join("h.tar");
    std::fs::write(&f, data).unwrap();
    let out = std::process::Command::new("tar")
        .arg("-tf")
        .arg(&f)
        .output()
        .unwrap();
    let mut names: Vec<String> = String::from_utf8_lossy(&out.stdout)
        .lines()
        .map(|l| l.trim_end_matches('/').to_owned())
        .filter(|l| !l.is_empty() && l != ".")
        .collect();
    names.sort();
    names
}

fn sh(dir: &std::path::Path, script: &str) {
    let out = std::process::Command::new("sh")
        .arg("-c")
        .arg(format!("set -e\n{script}"))
        .current_dir(dir)
        .env("GIT_AUTHOR_NAME", "Jane Doe")
        .env("GIT_AUTHOR_EMAIL", "jane@example.com")
        .env("GIT_COMMITTER_NAME", "Jane Doe")
        .env("GIT_COMMITTER_EMAIL", "jane@example.com")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("HOME", dir)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

const HISTORY: &str = r#"
git init -q -b main .
echo a > a && git add a && git commit -q -m one
git branch feature
echo b > b && git add b && git commit -q -m two
git tag light HEAD~1
git tag -a -m annotated v1.0
git update-ref refs/merge-requests/1/head HEAD~1
git update-ref refs/pipelines/7 HEAD
git update-ref refs/environments/9 HEAD
echo k > k && git add k && git commit -q -m kept
git update-ref refs/keep-around/$(git rev-parse HEAD) HEAD
git update-ref refs/tmp/scratch HEAD
git update-ref refs/remotes/origin/old HEAD~1
git reset -q --hard HEAD~1
"#;

fn hooks_tar() -> Vec<u8> {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("custom_hooks")).unwrap();
    std::fs::write(
        dir.path().join("custom_hooks/pre-receive"),
        "#!/bin/sh\nexit 0\n",
    )
    .unwrap();
    std::process::Command::new("tar")
        .args(["-cf", "-", "custom_hooks"])
        .current_dir(dir.path())
        .output()
        .unwrap()
        .stdout
}

fn check_refs(refs: &str) {
    for r in [
        "refs/keep-around/",
        "refs/tmp/scratch",
        "refs/remotes/origin/old",
        "refs/merge-requests/1/head",
        "refs/pipelines/7",
        "refs/environments/9",
        "refs/tags/v1.0",
        "refs/tags/light",
        "HEAD -> refs/heads/main",
    ] {
        assert!(refs.contains(r), "{r} missing:\n{refs}");
    }
}

/// Gitaly → walgit-gitaly, then again after the source changes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Gitaly: scripts/gitaly-interop.sh"]
async fn replicate_from_gitaly() {
    let p = peer();
    let path = common::hashed_path(&format!("interop-in-{}", std::process::id()));
    let src = gitaly_repo(&p.storage, &path);

    // Seed the Gitaly repository from a bundle with every ref.
    let work = tempfile::tempdir().unwrap();
    sh(work.path(), HISTORY);
    sh(
        work.path(),
        "git bundle create ../all.bundle --all 2>/dev/null",
    );
    let bundle = std::fs::read(work.path().join("../all.bundle")).unwrap();
    let mut msgs = vec![CreateRepositoryFromBundleRequest {
        repository: Some(src.clone()),
        data: Vec::new(),
    }];
    for chunk in bundle.chunks(64 * 1024) {
        msgs.push(CreateRepositoryFromBundleRequest {
            repository: None,
            data: chunk.to_vec(),
        });
    }
    let mut g = RepositoryServiceClient::new(channel(&p.addr).await);
    g.create_repository_from_bundle(with_token(&p.token, tokio_stream::iter(msgs)))
        .await
        .unwrap();
    // Gitaly's bundle import leaves out refs/remotes/; write that one directly.
    let old = std::process::Command::new("git")
        .args(["rev-parse", "refs/remotes/origin/old"])
        .current_dir(work.path())
        .output()
        .unwrap();
    g.write_ref(with_token(
        &p.token,
        WriteRefRequest {
            repository: Some(src.clone()),
            r#ref: b"refs/remotes/origin/old".to_vec(),
            revision: String::from_utf8_lossy(&old.stdout)
                .trim()
                .as_bytes()
                .to_vec(),
            old_revision: vec![],
        },
    ))
    .await
    .unwrap();
    let tar = hooks_tar();
    g.set_custom_hooks(with_token(
        &p.token,
        tokio_stream::iter(vec![SetCustomHooksRequest {
            repository: Some(src.clone()),
            data: tar.clone(),
        }]),
    ))
    .await
    .unwrap();

    let target = common::start_storage("walgit", None).await;
    let dst = gitaly_repo("walgit", &path);
    let replicate = || async {
        let mut c = RepositoryServiceClient::new(channel(&target.url).await);
        let mut req = tonic::Request::new(ReplicateRepositoryRequest {
            repository: Some(dst.clone()),
            source: Some(src.clone()),
        });
        req.metadata_mut()
            .insert("gitaly-servers", servers(&p.storage, &p.addr, &p.token));
        c.replicate_repository(req).await.unwrap();
    };

    replicate().await;
    let want = refs(&p.addr, &p.token, &src).await;
    check_refs(&want);
    assert_eq!(refs(&target.url, "", &dst).await, want);
    assert_eq!(
        tar_names(&hooks(&target.url, "", &dst).await),
        tar_names(&tar)
    );

    // The source moves on: a new default branch, a deleted branch, a deleted keep-around.
    let main = refs(&p.addr, &p.token, &src)
        .await
        .lines()
        .find_map(|l| l.strip_prefix("refs/heads/main ").map(str::to_owned))
        .unwrap();
    let keep = refs(&p.addr, &p.token, &src)
        .await
        .lines()
        .find(|l| l.starts_with("refs/keep-around/"))
        .map(|l| l.split(' ').next().unwrap().to_owned())
        .unwrap();
    for (r, rev) in [
        ("refs/heads/next".to_owned(), main),
        ("refs/heads/feature".to_owned(), "0".repeat(40)),
        (keep, "0".repeat(40)),
        ("HEAD".to_owned(), "refs/heads/next".to_owned()),
    ] {
        g.write_ref(with_token(
            &p.token,
            WriteRefRequest {
                repository: Some(src.clone()),
                r#ref: r.into_bytes(),
                revision: rev.into_bytes(),
                old_revision: vec![],
            },
        ))
        .await
        .unwrap();
    }
    replicate().await;
    let want = refs(&p.addr, &p.token, &src).await;
    assert!(!want.contains("refs/heads/feature") && !want.contains("refs/keep-around/"));
    assert!(want.contains("HEAD -> refs/heads/next"), "{want}");
    assert_eq!(refs(&target.url, "", &dst).await, want);
    assert_eq!(
        checksum(&target.url, "", &dst).await,
        checksum(&p.addr, &p.token, &src).await
    );
}

/// walgit-gitaly → Gitaly (the rollback), then again after the source changes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Gitaly: scripts/gitaly-interop.sh"]
async fn replicate_to_gitaly() {
    let p = peer();
    let host = std::env::var("WALGIT_HOST_FROM_GITALY").unwrap_or_else(|_| "127.0.0.1".into());
    let source = common::start_storage_at("walgit", None, "0.0.0.0:0").await;
    let port = source.url.rsplit(':').next().unwrap().to_owned();
    let path = common::hashed_path(&format!("interop-out-{}", std::process::id()));
    common::seed(
        &source,
        &path,
        HISTORY
            .trim_start()
            .trim_start_matches("git init -q -b main .\n"),
    )
    .await;
    let src = gitaly_repo("walgit", &path);
    let tar = hooks_tar();
    let mut w = RepositoryServiceClient::new(channel(&source.url).await);
    w.set_custom_hooks(tokio_stream::iter(vec![SetCustomHooksRequest {
        repository: Some(src.clone()),
        data: tar.clone(),
    }]))
    .await
    .unwrap();

    let dst = gitaly_repo(&p.storage, &path);
    let replicate = || async {
        let mut g = RepositoryServiceClient::new(channel(&p.addr).await);
        let mut req = with_token(
            &p.token,
            ReplicateRepositoryRequest {
                repository: Some(dst.clone()),
                source: Some(src.clone()),
            },
        );
        req.metadata_mut().insert(
            "gitaly-servers",
            servers("walgit", &format!("tcp://{host}:{port}"), ""),
        );
        g.replicate_repository(req).await.unwrap();
    };

    replicate().await;
    let want = refs(&source.url, "", &src).await;
    check_refs(&want);
    let got = refs(&p.addr, &p.token, &dst).await;
    assert_eq!(got, want);
    assert_eq!(
        checksum(&p.addr, &p.token, &dst).await,
        checksum(&source.url, "", &src).await
    );
    assert_eq!(
        tar_names(&hooks(&p.addr, &p.token, &dst).await),
        tar_names(&tar)
    );
    let fsck = RepositoryServiceClient::new(channel(&p.addr).await)
        .fsck(with_token(
            &p.token,
            FsckRequest {
                repository: Some(dst.clone()),
                repo_only: false,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(
        fsck.error.is_empty(),
        "{}",
        String::from_utf8_lossy(&fsck.error)
    );

    // The source moves on.
    common::seed(
        &source,
        &path,
        "echo c > c && git add c && git commit -q -m three\ngit branch next\n",
    )
    .await;
    for (r, rev) in [
        (
            "refs/heads/feature",
            "0000000000000000000000000000000000000000",
        ),
        ("HEAD", "refs/heads/next"),
    ] {
        w.write_ref(WriteRefRequest {
            repository: Some(src.clone()),
            r#ref: r.as_bytes().to_vec(),
            revision: rev.as_bytes().to_vec(),
            old_revision: vec![],
        })
        .await
        .unwrap();
    }
    replicate().await;
    let want = refs(&source.url, "", &src).await;
    assert!(want.contains("HEAD -> refs/heads/next"));
    assert_eq!(refs(&p.addr, &p.token, &dst).await, want);
    assert_eq!(
        checksum(&p.addr, &p.token, &dst).await,
        checksum(&source.url, "", &src).await
    );
}
