//! Regressions for the repository lifecycle (create, remove, recreate), each one a
//! counterexample the model in `spec/lifecycle.spock` finds when its fix is switched off.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::path::Path;
use std::time::Duration;

use gitaly_proto::ref_service_client::RefServiceClient;
use gitaly_proto::repository_service_client::RepositoryServiceClient;
use gitaly_proto::*;
use walgit_gitaly::state::Storage;
use walgit_store::DynStore;

use common::lossy::{Fault, Lossy};
use common::{TestServer, hashed_path, repo_on, seed};

async fn server(store: DynStore, cache: &Path) -> TestServer {
    let mut cfg = common::walgit_config(cache);
    cfg.wal.prefetch_packs = false;
    common::start_with_storage(
        Storage::new("walgit", store, cfg),
        tempfile::tempdir().unwrap(),
    )
    .await
}

async fn create(s: &TestServer, path: &str) -> Result<(), tonic::Status> {
    RepositoryServiceClient::connect(s.url.clone())
        .await
        .unwrap()
        .create_repository(CreateRepositoryRequest {
            repository: Some(repo_on(s, path)),
            ..Default::default()
        })
        .await
        .map(|_| ())
}

async fn remove(s: &TestServer, path: &str) {
    RepositoryServiceClient::connect(s.url.clone())
        .await
        .unwrap()
        .remove_repository(RemoveRepositoryRequest {
            repository: Some(repo_on(s, path)),
        })
        .await
        .unwrap();
}

async fn exists(s: &TestServer, path: &str) -> bool {
    RepositoryServiceClient::connect(s.url.clone())
        .await
        .unwrap()
        .repository_exists(RepositoryExistsRequest {
            repository: Some(repo_on(s, path)),
        })
        .await
        .unwrap()
        .into_inner()
        .exists
}

async fn branches(s: &TestServer, path: &str) -> Result<bool, tonic::Code> {
    RepositoryServiceClient::connect(s.url.clone())
        .await
        .unwrap()
        .has_local_branches(HasLocalBranchesRequest {
            repository: Some(repo_on(s, path)),
        })
        .await
        .map(|r| r.into_inner().value)
        .map_err(|e| e.code())
}

/// A removal commits with a conditional PUT of a tombstone and never sends a DELETE for the
/// manifest: S3 has no conditional delete, and one that landed late would remove a newer
/// repository's manifest.
#[tokio::test]
async fn removal_never_deletes_the_manifest() {
    let bucket: DynStore = walgit_store::memory::MemoryStore::shared();
    let lossy = Lossy::new(bucket.clone());
    let cache = tempfile::tempdir().unwrap();
    let s = server(lossy.clone(), cache.path()).await;
    let path = hashed_path("tombstone");
    seed(
        &s,
        &path,
        "echo a > a && git add a && git commit -q -m one\n",
    )
    .await;

    lossy.arm(None);
    remove(&s, &path).await;
    let log = lossy.disarm();
    assert!(
        log.iter()
            .any(|w| w.starts_with("put ") && w.contains("manifest.pb")),
        "no tombstone written: {log:?}"
    );
    assert!(
        !log.iter()
            .any(|w| w.starts_with("delete ") && w.contains("manifest.pb")),
        "a manifest DELETE was sent: {log:?}"
    );
    assert!(!exists(&s, &path).await);

    // A recreate takes the tombstone over and starts empty.
    create(&s, &path).await.unwrap();
    assert_eq!(branches(&s, &path).await, Ok(false));
    let cold = common::cold(&s).await;
    assert_eq!(branches(&cold, &path).await, Ok(false));
}

/// Instance B holds a handle from a read; A removes the repository; B's create must make a new,
/// empty repository, not hand back the removed one.
#[tokio::test]
async fn create_after_a_removal_elsewhere_is_fresh() {
    let bucket: DynStore = walgit_store::memory::MemoryStore::shared();
    let (ca, cb) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let a = server(bucket.clone(), ca.path()).await;
    let b = server(bucket.clone(), cb.path()).await;
    let path = hashed_path("stale-handle");
    seed(
        &a,
        &path,
        "echo a > a && git add a && git commit -q -m one\n",
    )
    .await;

    assert_eq!(branches(&b, &path).await, Ok(true));
    remove(&a, &path).await;
    // B sees the removal rather than its cached handle.
    assert_eq!(branches(&b, &path).await, Err(tonic::Code::NotFound));
    assert!(!exists(&b, &path).await);

    create(&b, &path).await.unwrap();
    assert_eq!(branches(&b, &path).await, Ok(false));
    assert_eq!(branches(&a, &path).await, Ok(false));
    let cold = common::cold(&a).await;
    assert_eq!(branches(&cold, &path).await, Ok(false));
}

/// A create killed at its one manifest write (the write never answers, as if the process
/// died) leaves no repository, on its own instance too; the retry after a restart creates it.
#[tokio::test]
async fn a_killed_create_leaves_nothing() {
    let bucket: DynStore = walgit_store::memory::MemoryStore::shared();
    let lossy = Lossy::new(bucket.clone());
    let cache = tempfile::tempdir().unwrap();
    let s = server(lossy.clone(), cache.path()).await;

    // The manifest write of a create (its only one, and its last).
    lossy.arm(None);
    create(&s, &hashed_path("probe")).await.unwrap();
    let log = lossy.disarm();
    let manifest_writes: Vec<usize> = log
        .iter()
        .enumerate()
        .filter(|(_, w)| w.starts_with("put ") && w.contains("manifest.pb"))
        .map(|(i, _)| i)
        .collect();
    assert_eq!(
        manifest_writes.len(),
        1,
        "one manifest write per create: {log:?}"
    );
    let at = manifest_writes[0];

    let path = hashed_path("killed");
    lossy.arm(Some((at, Fault::Hang)));
    let (url, r) = (s.url.clone(), repo_on(&s, &path));
    let stuck = tokio::spawn(async move {
        RepositoryServiceClient::connect(url)
            .await
            .unwrap()
            .create_repository(CreateRepositoryRequest {
                repository: Some(r),
                ..Default::default()
            })
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        while lossy.writes_seen() <= at {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the create never reached its manifest write");
    lossy.disarm();

    // (Not `RepositoryExists`: it waits for the create/remove lock the stuck create holds;
    // a killed process would have released it.)
    let target = s.state.resolve(Some(&repo_on(&s, &path))).unwrap();
    assert!(!target.exists().await.unwrap());
    assert_eq!(branches(&s, &path).await, Err(tonic::Code::NotFound));
    let write = RepositoryServiceClient::connect(s.url.clone())
        .await
        .unwrap()
        .write_ref(WriteRefRequest {
            repository: Some(repo_on(&s, &path)),
            r#ref: b"HEAD".to_vec(),
            revision: b"refs/heads/other".to_vec(),
            old_revision: vec![],
        })
        .await;
    assert_eq!(write.unwrap_err().code(), tonic::Code::NotFound);
    let refs = RefServiceClient::connect(s.url.clone())
        .await
        .unwrap()
        .find_default_branch_name(FindDefaultBranchNameRequest {
            repository: Some(repo_on(&s, &path)),
            head_only: false,
        })
        .await;
    assert_eq!(refs.unwrap_err().code(), tonic::Code::NotFound);
    stuck.abort();

    // After the "kill", the retried create succeeds.
    let s2 = server(lossy.clone(), cache.path()).await;
    create(&s2, &path).await.unwrap();
    assert!(exists(&s2, &path).await);
    assert_eq!(branches(&s2, &path).await, Ok(false));
}
