#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;

use gitaly_proto::remote_service_client::RemoteServiceClient;
use gitaly_proto::update_remote_mirror_request::Remote;
use gitaly_proto::{
    FindRemoteRepositoryRequest, FindRemoteRootRefRequest, UpdateRemoteMirrorRequest,
};
use tonic::Code;

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_AUTHOR_NAME", "Jane Doe")
        .env("GIT_AUTHOR_EMAIL", "jane@example.com")
        .env("GIT_COMMITTER_NAME", "Jane Doe")
        .env("GIT_COMMITTER_EMAIL", "jane@example.com")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn bare_mirror() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    git(dir.path(), &["init", "-q", "--bare", "-b", "main", "."]);
    dir
}

fn refs(dir: &Path) -> BTreeMap<String, String> {
    git(dir, &["for-each-ref", "--format=%(refname) %(objectname)"])
        .lines()
        .filter_map(|l| l.split_once(' '))
        .map(|(n, o)| (n.to_owned(), o.to_owned()))
        .collect()
}

fn url(dir: &Path) -> String {
    format!("file://{}", dir.display())
}

fn mirror_request(path: &str, url: String) -> UpdateRemoteMirrorRequest {
    UpdateRemoteMirrorRequest {
        repository: Some(common::repo(path)),
        remote: Some(Remote {
            url,
            ..Remote::default()
        }),
        ..UpdateRemoteMirrorRequest::default()
    }
}

#[tokio::test]
async fn find_remote_repository() {
    let server = common::start().await;
    let mut client = RemoteServiceClient::connect(server.url.clone())
        .await
        .unwrap();
    let mirror = bare_mirror();

    // An empty repository has an unborn HEAD: it does not count.
    let resp = client
        .find_remote_repository(FindRemoteRepositoryRequest {
            remote: url(mirror.path()),
            storage_name: common::STORAGE.into(),
            resolved_address: String::new(),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(!resp.exists);

    let work = tempfile::tempdir().unwrap();
    git(work.path(), &["init", "-q", "-b", "main", "."]);
    git(work.path(), &["commit", "-q", "--allow-empty", "-m", "x"]);
    let resp = client
        .find_remote_repository(FindRemoteRepositoryRequest {
            remote: url(work.path()),
            storage_name: common::STORAGE.into(),
            resolved_address: String::new(),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(resp.exists);

    let resp = client
        .find_remote_repository(FindRemoteRepositoryRequest {
            remote: url(&work.path().join("does-not-exist")),
            storage_name: common::STORAGE.into(),
            resolved_address: String::new(),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(!resp.exists);

    let err = client
        .find_remote_repository(FindRemoteRepositoryRequest::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "empty remote can't be checked.");

    let err = client
        .find_remote_repository(FindRemoteRepositoryRequest {
            remote: "https://example.com/a.git".into(),
            storage_name: common::STORAGE.into(),
            resolved_address: "not-an-ip".into(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(
        err.message(),
        "couldn't get curloptResolve config: resolved address has invalid IPv4/IPv6 address"
    );
}

#[tokio::test]
async fn find_remote_root_ref() {
    let server = common::start().await;
    let path = common::hashed_path("root-ref");
    common::seed(&server, &path, common::BASIC).await;
    let mut client = RemoteServiceClient::connect(server.url.clone())
        .await
        .unwrap();

    let remote = tempfile::tempdir().unwrap();
    git(remote.path(), &["init", "-q", "-b", "develop", "."]);
    git(remote.path(), &["commit", "-q", "--allow-empty", "-m", "x"]);
    let resp = client
        .find_remote_root_ref(FindRemoteRootRefRequest {
            repository: Some(common::repo(&path)),
            remote_url: url(remote.path()),
            ..FindRemoteRootRefRequest::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.r#ref, "develop");

    let err = client
        .find_remote_root_ref(FindRemoteRootRefRequest {
            repository: Some(common::repo(&path)),
            ..FindRemoteRootRefRequest::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "missing remote URL");

    let err = client
        .find_remote_root_ref(FindRemoteRootRefRequest {
            repository: Some(common::repo(&path)),
            remote_url: url(&remote.path().join("missing")),
            ..FindRemoteRootRefRequest::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Internal);

    let err = client
        .find_remote_root_ref(FindRemoteRootRefRequest {
            repository: Some(common::repo(&common::hashed_path("missing"))),
            remote_url: url(remote.path()),
            ..FindRemoteRootRefRequest::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
}

#[tokio::test]
async fn update_remote_mirror_pushes_branches_and_tags() {
    let server = common::start().await;
    let path = common::hashed_path("mirror");
    let source = common::seed(&server, &path, common::BASIC).await;
    let mut client = RemoteServiceClient::connect(server.url.clone())
        .await
        .unwrap();
    let mirror = bare_mirror();

    let resp = client
        .update_remote_mirror(tokio_stream::iter([mirror_request(
            &path,
            url(mirror.path()),
        )]))
        .await
        .unwrap()
        .into_inner();
    assert!(resp.divergent_refs.is_empty());
    let expected: BTreeMap<String, String> = source.iter().cloned().collect();
    assert_eq!(refs(mirror.path()), expected);

    // Idempotent; then an extra mirror branch merged into main is deleted, an unmerged one kept,
    // and an outdated branch is updated.
    let main = expected["refs/heads/main"].clone();
    let feature = expected["refs/heads/feature"].clone();
    git(
        mirror.path(),
        &["update-ref", "refs/heads/merged", &format!("{main}~1")],
    );
    git(
        mirror.path(),
        &["update-ref", "refs/heads/unmerged", &feature],
    );
    git(
        mirror.path(),
        &["update-ref", "refs/heads/main", &format!("{main}~2")],
    );
    client
        .update_remote_mirror(tokio_stream::iter([mirror_request(
            &path,
            url(mirror.path()),
        )]))
        .await
        .unwrap();
    let after = refs(mirror.path());
    assert!(!after.contains_key("refs/heads/merged"));
    assert_eq!(after["refs/heads/unmerged"], feature);
    assert_eq!(after["refs/heads/main"], main);
}

#[tokio::test]
async fn update_remote_mirror_branch_selection_and_divergence() {
    let server = common::start().await;
    let path = common::hashed_path("mirror-select");
    let source: BTreeMap<String, String> = common::seed(&server, &path, common::BASIC)
        .await
        .into_iter()
        .collect();
    let mut client = RemoteServiceClient::connect(server.url.clone())
        .await
        .unwrap();

    // Only branches matching the selector (split over two messages), and all tags.
    let mirror = bare_mirror();
    let mut first = mirror_request(&path, url(mirror.path()));
    first.only_branches_matching = vec![b"feat*".to_vec()];
    let second = UpdateRemoteMirrorRequest {
        only_branches_matching: vec![b"nothing".to_vec()],
        ..UpdateRemoteMirrorRequest::default()
    };
    client
        .update_remote_mirror(tokio_stream::iter([first, second]))
        .await
        .unwrap();
    let got: Vec<String> = refs(mirror.path()).into_keys().collect();
    assert_eq!(
        got,
        ["refs/heads/feature", "refs/tags/v1.0.0", "refs/tags/v1.1.0"]
    );

    // keep_divergent_refs: a diverged mirror main is reported and left alone.
    let mirror = bare_mirror();
    let work = tempfile::tempdir().unwrap();
    git(work.path(), &["init", "-q", "-b", "main", "."]);
    git(
        work.path(),
        &["commit", "-q", "--allow-empty", "-m", "elsewhere"],
    );
    git(work.path(), &["push", "-q", &url(mirror.path()), "main"]);
    let diverged = refs(mirror.path())["refs/heads/main"].clone();
    let mut req = mirror_request(&path, url(mirror.path()));
    req.keep_divergent_refs = true;
    let resp = client
        .update_remote_mirror(tokio_stream::iter([req]))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.divergent_refs, vec![b"refs/heads/main".to_vec()]);
    let after = refs(mirror.path());
    assert_eq!(after["refs/heads/main"], diverged);
    assert_eq!(after["refs/heads/feature"], source["refs/heads/feature"]);

    // Without it the diverged branch is force-pushed.
    client
        .update_remote_mirror(tokio_stream::iter([mirror_request(
            &path,
            url(mirror.path()),
        )]))
        .await
        .unwrap();
    assert_eq!(
        refs(mirror.path())["refs/heads/main"],
        source["refs/heads/main"]
    );
}

#[tokio::test]
async fn update_remote_mirror_errors() {
    let server = common::start().await;
    let path = common::hashed_path("mirror-errors");
    common::seed(&server, &path, common::BASIC).await;
    let mut client = RemoteServiceClient::connect(server.url.clone())
        .await
        .unwrap();

    let mut req = mirror_request(&path, String::new());
    req.remote = None;
    let err = client
        .update_remote_mirror(tokio_stream::iter([req]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "missing Remote");

    let err = client
        .update_remote_mirror(tokio_stream::iter([mirror_request(&path, String::new())]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "remote is missing URL");

    let mut req = mirror_request(&path, "file:///nonexistent".into());
    req.repository = None;
    let err = client
        .update_remote_mirror(tokio_stream::iter([req]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let err = client
        .update_remote_mirror(tokio_stream::iter([mirror_request(
            &path,
            "file:///nonexistent/mirror.git".into(),
        )]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Internal);
}
