//! Sequences on one repository path with an interruption at every bucket write of the middle
//! step, a restart in between (same cache directory, as a container restart keeps its volume),
//! and the verdict always taken from an empty cache:
//!
//! - create, remove, create;
//! - replicate, remove, replicate (a project moved away and back);
//! - remove racing replicate, then replicate again.
//!
//! A sequence may fail along the way, but whatever it last reported as done must be in the
//! bucket: the right refs and a clean full fsck.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use base64::Engine;
use gitaly_proto::repository_service_client::RepositoryServiceClient;
use gitaly_proto::*;
use walgit_gitaly::state::Storage;
use walgit_store::DynStore;

use common::lossy::{FAULTS, Fault, Lossy};
use common::{TestServer, hashed_path, repo, seed};

const HISTORY: &str = "echo a > a && git add a && git commit -q -m one\ngit branch b1\ngit branch b2\necho b > b && git add b && git commit -q -m two\ngit branch b3\ngit tag -a -m t v1\ngit branch b4\n";

/// A server over `store` whose repository cache is `cache` (kept across "restarts").
async fn server(store: DynStore, name: &str, cache: &Path) -> TestServer {
    let mut cfg = common::walgit_config(cache);
    cfg.wal.prefetch_packs = false;
    // Scratch and instance lock: per process, like a real restart.
    common::start_with_storage(Storage::new(name, store, cfg), tempfile::tempdir().unwrap()).await
}

fn on(storage: &str, path: &str) -> Repository {
    let mut r = repo(path);
    r.storage_name = storage.into();
    r
}

/// Refs and a clean full fsck, from an empty cache; `None` if the repository does not exist.
async fn verdict(
    bucket: &DynStore,
    r: &Repository,
    case: &str,
) -> Option<BTreeMap<String, String>> {
    let cache = tempfile::tempdir().unwrap();
    let cold = server(bucket.clone(), &r.storage_name, cache.path()).await;
    if !cold.state.resolve(Some(r)).unwrap().exists().await.unwrap() {
        return None;
    }
    let mut c = RepositoryServiceClient::connect(cold.url.clone())
        .await
        .unwrap();
    let fsck = c
        .fsck(FsckRequest {
            repository: Some(r.clone()),
            repo_only: false,
        })
        .await
        .unwrap_or_else(|e| panic!("{case}: cold fsck: {e}"))
        .into_inner();
    assert!(
        fsck.error.is_empty(),
        "{case}: cold fsck: {}",
        String::from_utf8_lossy(&fsck.error)
    );
    let open = cold.state.open(Some(r)).await.unwrap();
    let refs = open
        .read(|dir| async move {
            let out = walgit_gitaly::git::run(
                &dir,
                ["for-each-ref", "--format=%(refname) %(objectname)"],
            )
            .await?;
            Ok(String::from_utf8_lossy(&out)
                .lines()
                .filter_map(|l| l.split_once(' '))
                .map(|(n, o)| (n.to_owned(), o.to_owned()))
                .collect())
        })
        .await
        .unwrap_or_else(|e| panic!("{case}: cold read: {e}"));
    Some(refs)
}

async fn remove(server: &TestServer, r: &Repository) -> Result<(), tonic::Status> {
    RepositoryServiceClient::connect(server.url.clone())
        .await
        .unwrap()
        .remove_repository(RemoveRepositoryRequest {
            repository: Some(r.clone()),
        })
        .await
        .map(|_| ())
}

/// Number the writes of `step` in a fault-free run, then run `sequence` once per (write, fault).
async fn each_interruption<F, Fut>(name: &str, sequence: F)
where
    F: Fn(Option<(usize, Fault)>) -> Fut,
    Fut: std::future::Future<Output = Vec<String>>,
{
    let writes = sequence(None).await;
    assert!(
        !writes.is_empty(),
        "{name}: the interrupted step wrote nothing"
    );
    for n in 0..writes.len() {
        for f in FAULTS {
            sequence(Some((n, f))).await;
        }
    }
}

fn label(what: &str, target: Option<(usize, Fault)>, writes: &[String]) -> String {
    format!(
        "{what} {target:?} ({})",
        target.map_or("-".into(), |(n, _)| writes
            .get(n)
            .cloned()
            .unwrap_or_default())
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_remove_create() {
    let upstream = tempfile::tempdir().unwrap();
    let out = std::process::Command::new("sh")
        .arg("-c")
        .arg(format!("set -e\ngit init -q -b main .\n{HISTORY}"))
        .current_dir(upstream.path())
        .env("GIT_AUTHOR_NAME", "a")
        .env("GIT_AUTHOR_EMAIL", "a@b")
        .env("GIT_COMMITTER_NAME", "a")
        .env("GIT_COMMITTER_EMAIL", "a@b")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("HOME", upstream.path())
        .output()
        .unwrap();
    assert!(out.status.success());
    let url = format!("file://{}", upstream.path().display());
    each_interruption("create-remove-create", |target| {
        let url = url.clone();
        async move {
            let bucket: DynStore = walgit_store::memory::MemoryStore::shared();
            let lossy = Lossy::new(bucket.clone());
            let cache = tempfile::tempdir().unwrap();
            let r = on("default", &hashed_path("seq-create"));
            let create = |s: &TestServer| {
                let (url, r, s_url) = (url.clone(), r.clone(), s.url.clone());
                async move {
                    RepositoryServiceClient::connect(s_url)
                        .await
                        .unwrap()
                        .create_repository_from_url(CreateRepositoryFromUrlRequest {
                            repository: Some(r),
                            url,
                            mirror: true,
                            ..Default::default()
                        })
                        .await
                }
            };
            let first = server(lossy.clone(), "default", cache.path()).await;
            create(&first).await.unwrap();
            let want = verdict(&bucket, &r, "first create").await.unwrap();
            assert_eq!(want.len(), 6, "{want:?}");

            lossy.arm(target);
            let removed = remove(&first, &r).await;
            let writes = lossy.disarm();
            let case = label("create-remove-create", target, &writes);
            drop(first);

            let second = server(lossy.clone(), "default", cache.path()).await; // restart
            let again = create(&second).await;
            match (&removed, &again) {
                (_, Ok(_)) => {}
                // The removal did not get as far as the manifest: the repository is still there.
                (Err(_), Err(e)) if e.code() == tonic::Code::AlreadyExists => {}
                (_, Err(e)) => panic!("{case}: create after removal ({removed:?}): {e:?}"),
            }
            let found = verdict(&bucket, &r, &case).await;
            assert_eq!(found.as_ref(), Some(&want), "{case}: removal {removed:?}");
            writes
        }
    })
    .await;
}

/// The source of the moves, and the `gitaly-servers` metadata naming it.
async fn source() -> (TestServer, String, BTreeMap<String, String>, String) {
    let source = common::start().await;
    let path = hashed_path("seq-moved");
    seed(&source, &path, HISTORY).await;
    let want = verdict(
        &source.state.storages["default"].store.clone(),
        &repo(&path),
        "source",
    )
    .await
    .unwrap();
    let servers = format!(
        r#"{{"default":{{"address":"{}","token":""}}}}"#,
        source.url.replace("http://", "tcp://")
    );
    (source, path, want, servers)
}

async fn replicate(server: &TestServer, path: &str, servers: &str) -> Result<(), tonic::Status> {
    let mut req = tonic::Request::new(ReplicateRepositoryRequest {
        repository: Some(on("walgit", path)),
        source: Some(repo(path)),
    });
    req.metadata_mut().insert(
        "gitaly-servers",
        base64::engine::general_purpose::STANDARD
            .encode(servers)
            .parse()
            .unwrap(),
    );
    RepositoryServiceClient::connect(server.url.clone())
        .await
        .unwrap()
        .replicate_repository(req)
        .await
        .map(|_| ())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicate_remove_replicate() {
    let (_source, path, want, servers) = source().await;
    each_interruption("replicate-remove-replicate", |target| {
        let (path, want, servers) = (path.clone(), want.clone(), servers.clone());
        async move {
            let bucket: DynStore = walgit_store::memory::MemoryStore::shared();
            let lossy = Lossy::new(bucket.clone());
            let cache = tempfile::tempdir().unwrap();
            let r = on("walgit", &path);
            let first = server(lossy.clone(), "walgit", cache.path()).await;
            replicate(&first, &path, &servers).await.unwrap();

            lossy.arm(target);
            let removed = remove(&first, &r).await;
            let writes = lossy.disarm();
            let case = label("replicate-remove-replicate", target, &writes);
            drop(first);

            let second = server(lossy.clone(), "walgit", cache.path()).await; // restart
            replicate(&second, &path, &servers)
                .await
                .unwrap_or_else(|e| panic!("{case}: moving back ({removed:?}): {e:?}"));
            let found = verdict(&bucket, &r, &case).await;
            assert_eq!(found.as_ref(), Some(&want), "{case}: removal {removed:?}");
            writes
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remove_racing_replicate() {
    let (_source, path, want, servers) = source().await;
    for round in 0..6 {
        let bucket: DynStore = walgit_store::memory::MemoryStore::shared();
        let cache = tempfile::tempdir().unwrap();
        let r = on("walgit", &path);
        let first = Arc::new(server(bucket.clone(), "walgit", cache.path()).await);
        replicate(&first, &path, &servers).await.unwrap();
        let (a, b) = (first.clone(), first.clone());
        let (path2, servers2, r2) = (path.clone(), servers.clone(), r.clone());
        let racing = tokio::spawn(async move { replicate(&a, &path2, &servers2).await });
        if round % 2 == 1 {
            tokio::time::sleep(std::time::Duration::from_millis(5 * round)).await;
        }
        let removed = remove(&b, &r2).await;
        let replicated = racing.await.unwrap();
        let case = format!("race round {round}: remove {removed:?}, replicate {replicated:?}");
        if let Some(found) = verdict(&bucket, &r, &case).await {
            assert_eq!(found, want, "{case}");
        }
        drop(first);

        let second = server(bucket.clone(), "walgit", cache.path()).await; // restart
        replicate(&second, &path, &servers)
            .await
            .unwrap_or_else(|e| panic!("{case}: replicate after restart: {e:?}"));
        assert_eq!(
            verdict(&bucket, &r, &case).await.as_ref(),
            Some(&want),
            "{case}"
        );
    }
}
