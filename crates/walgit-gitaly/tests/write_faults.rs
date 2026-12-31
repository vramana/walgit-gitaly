//! Every bucket write of a push, a create and a replication, made to fail in each way a real
//! object store can fail it, followed by a cold read of the whole repository.
//!
//! For write N of the operation (puts and deletes, numbered from a fault-free run):
//! - `LandedThen500`: the bucket applies it, the response is lost (a 5xx, a dropped connection);
//! - `LandedThen412`: the bucket applies it, a retry then sees its own write as a failed
//!   precondition (what an SDK retry turns a lost response into);
//! - `NotLanded`: a 5xx, nothing applied.
//!
//! Afterwards a server with an empty cache syncs the repository from the bucket and runs a full
//! fsck. The operation may fail, but it must never leave the bucket inconsistent, and if it
//! reported success its refs must be there.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;

use gitaly_proto::repository_service_client::RepositoryServiceClient;
use gitaly_proto::*;
use walgit_gitaly::state::Storage;
use walgit_store::DynStore;

use common::lossy::{FAULTS, Fault, Lossy};
use common::{TestServer, hashed_path, repo, seed};

/// A server whose storage `name` writes through `lossy`.
async fn server_on(lossy: &Arc<Lossy>, name: &str) -> TestServer {
    let cache = tempfile::tempdir().unwrap();
    let cfg = common::walgit_config(cache.path());
    let store: DynStore = lossy.clone();
    common::start_with_storage(Storage::new(name, store, cfg), cache).await
}

/// A fault-free server over `bucket` with an empty cache.
async fn cold_on(bucket: &DynStore, name: &str) -> TestServer {
    let cache = tempfile::tempdir().unwrap();
    let mut cfg = common::walgit_config(cache.path());
    cfg.wal.prefetch_packs = false;
    common::start_with_storage(Storage::new(name, bucket.clone(), cfg), cache).await
}

fn on(storage: &str, path: &str) -> Repository {
    let mut r = repo(path);
    r.storage_name = storage.into();
    r
}

/// Refs of `r` (name → oid) on `server`, through a full sync.
async fn refs_of(server: &TestServer, r: &Repository) -> Result<BTreeMap<String, String>, String> {
    let open = server
        .state
        .open(Some(r))
        .await
        .map_err(|e| e.to_string())?;
    open.read(|dir| async move {
        let out =
            walgit_gitaly::git::run(&dir, ["for-each-ref", "--format=%(refname) %(objectname)"])
                .await?;
        Ok(String::from_utf8_lossy(&out)
            .lines()
            .filter_map(|l| l.split_once(' '))
            .map(|(n, o)| (n.to_owned(), o.to_owned()))
            .collect())
    })
    .await
    .map_err(|e| e.to_string())
}

/// What a cold server finds: `None` when the repository does not exist; otherwise its refs,
/// after a full fsck that must be clean.
async fn cold_check(
    bucket: &DynStore,
    r: &Repository,
    case: &str,
) -> Option<BTreeMap<String, String>> {
    let cold = cold_on(bucket, &r.storage_name).await;
    let exists = cold.state.resolve(Some(r)).unwrap().exists().await.unwrap();
    if !exists {
        return None;
    }
    let fsck = RepositoryServiceClient::connect(cold.url.clone())
        .await
        .unwrap()
        .fsck(FsckRequest {
            repository: Some(r.clone()),
            repo_only: false,
        })
        .await
        .unwrap_or_else(|e| panic!("{case}: cold fsck failed: {e}"))
        .into_inner();
    assert!(
        fsck.error.is_empty(),
        "{case}: cold fsck: {}",
        String::from_utf8_lossy(&fsck.error)
    );
    Some(
        refs_of(&cold, r)
            .await
            .unwrap_or_else(|e| panic!("{case}: cold read: {e}")),
    )
}

const BEFORE: &str = "echo a > a && git add a && git commit -q -m one\ngit tag -a -m t v1\n";
const PUSHED: &str = "echo a > a && git add a && git commit -q -m one\ngit tag -a -m t v1\necho b > b && git add b && git commit -q -m two\ngit branch side HEAD~1\n";

/// Run `scenario` once per (write, fault), after a fault-free run that numbers the writes.
async fn each_fault<F, Fut>(name: &str, scenario: F)
where
    F: Fn(Option<(usize, Fault)>) -> Fut,
    Fut: std::future::Future<Output = Vec<String>>,
{
    let writes = scenario(None).await;
    assert!(!writes.is_empty(), "{name}: no writes seen");
    eprintln!("{name}: {} writes: {writes:#?}", writes.len());
    for n in 0..writes.len() {
        for f in FAULTS.into_iter().chain([Fault::Swallowed]) {
            scenario(Some((n, f))).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn push_survives_every_write_fault() {
    each_fault("push", |target| async move {
        let bucket: DynStore = walgit_store::memory::MemoryStore::shared();
        let lossy = Lossy::new(bucket.clone());
        let server = server_on(&lossy, "default").await;
        let path = hashed_path("fault-push");
        let r = on("default", &path);
        seed(&server, &path, BEFORE).await;
        let before = refs_of(&server, &r).await.unwrap();

        lossy.arm(target);
        // `seed` panics on a failed publish; catch it as "the push failed".
        let server_ref = &server;
        let pushed = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(async {
            seed(server_ref, &path, PUSHED).await
        }))
        .await;
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let writes = lossy.disarm();
        let case = format!(
            "push {target:?} ({})",
            target.map_or("-".into(), |(n, _)| writes
                .get(n)
                .cloned()
                .unwrap_or_default())
        );

        let found = cold_check(&bucket, &r, &case)
            .await
            .expect("repository vanished");
        match pushed {
            Ok(expected) => {
                let expected: BTreeMap<String, String> = expected.into_iter().collect();
                assert_eq!(
                    found, expected,
                    "{case}: acknowledged push not in the bucket"
                );
            }
            Err(_) => assert!(
                found == before || found.keys().any(|k| k == "refs/heads/side"),
                "{case}: failed push left neither state: {found:?}"
            ),
        }
        writes
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_survives_every_write_fault() {
    let upstream = tempfile::tempdir().unwrap();
    let out = std::process::Command::new("sh")
        .arg("-c")
        .arg(format!("set -e\ngit init -q -b main .\n{PUSHED}"))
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
    each_fault("create", |target| {
        let url = url.clone();
        async move {
            let bucket: DynStore = walgit_store::memory::MemoryStore::shared();
            let lossy = Lossy::new(bucket.clone());
            let server = server_on(&lossy, "default").await;
            let path = hashed_path("fault-create");
            let r = on("default", &path);
            lossy.arm(target);
            let created = RepositoryServiceClient::connect(server.url.clone())
                .await
                .unwrap()
                .create_repository_from_url(CreateRepositoryFromUrlRequest {
                    repository: Some(r.clone()),
                    url,
                    mirror: true,
                    ..Default::default()
                })
                .await;
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            let writes = lossy.disarm();
            let case = format!(
                "create {target:?} ({})",
                target.map_or("-".into(), |(n, _)| writes
                    .get(n)
                    .cloned()
                    .unwrap_or_default())
            );
            let found = cold_check(&bucket, &r, &case).await;
            if created.is_ok() {
                let found = found.unwrap_or_else(|| panic!("{case}: acknowledged create is gone"));
                assert!(found.contains_key("refs/heads/side"), "{case}: {found:?}");
            }
            writes
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replication_survives_every_write_fault() {
    let source = common::start().await;
    let path = hashed_path("fault-replicate");
    seed(&source, &path, PUSHED).await;
    let want = refs_of(&source, &repo(&path)).await.unwrap();
    let servers = format!(
        r#"{{"default":{{"address":"{}","token":""}}}}"#,
        source.url.replace("http://", "tcp://")
    );
    each_fault("replicate", |target| {
        let (servers, path, want) = (servers.clone(), path.clone(), want.clone());
        async move {
            use base64::Engine;
            let bucket: DynStore = walgit_store::memory::MemoryStore::shared();
            let lossy = Lossy::new(bucket.clone());
            let server = server_on(&lossy, "walgit").await;
            let r = on("walgit", &path);
            let mut req = tonic::Request::new(ReplicateRepositoryRequest {
                repository: Some(r.clone()),
                source: Some(repo(&path)),
            });
            req.metadata_mut().insert(
                "gitaly-servers",
                base64::engine::general_purpose::STANDARD
                    .encode(servers)
                    .parse()
                    .unwrap(),
            );
            lossy.arm(target);
            let replicated = RepositoryServiceClient::connect(server.url.clone())
                .await
                .unwrap()
                .replicate_repository(req)
                .await;
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            let writes = lossy.disarm();
            let case = format!(
                "replicate {target:?} ({})",
                target.map_or("-".into(), |(n, _)| writes
                    .get(n)
                    .cloned()
                    .unwrap_or_default())
            );
            let found = cold_check(&bucket, &r, &case).await;
            if replicated.is_ok() {
                let found = found.unwrap_or_else(|| panic!("{case}: acknowledged replica is gone"));
                assert_eq!(found, want, "{case}: acknowledged replica differs");
            }
            writes
        }
    })
    .await;
}

/// The safety net: whatever the store does, `ReplicateRepository` never reports success unless
/// the bucket holds the copy. Every write is swallowed in turn (acknowledged, not stored).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replication_is_verified_in_the_bucket() {
    let source = common::start().await;
    let path = hashed_path("verify-replicate");
    seed(&source, &path, PUSHED).await;
    let want = refs_of(&source, &repo(&path)).await.unwrap();
    let servers = format!(
        r#"{{"default":{{"address":"{}","token":""}}}}"#,
        source.url.replace("http://", "tcp://")
    );
    let run = |target: Option<(usize, Fault)>| {
        let (servers, path, want) = (servers.clone(), path.clone(), want.clone());
        async move {
            use base64::Engine;
            let bucket: DynStore = walgit_store::memory::MemoryStore::shared();
            let lossy = Lossy::new(bucket.clone());
            let server = server_on(&lossy, "walgit").await;
            let r = on("walgit", &path);
            let mut req = tonic::Request::new(ReplicateRepositoryRequest {
                repository: Some(r.clone()),
                source: Some(repo(&path)),
            });
            req.metadata_mut().insert(
                "gitaly-servers",
                base64::engine::general_purpose::STANDARD
                    .encode(servers)
                    .parse()
                    .unwrap(),
            );
            lossy.arm(target);
            let replicated = RepositoryServiceClient::connect(server.url.clone())
                .await
                .unwrap()
                .replicate_repository(req)
                .await;
            let writes = lossy.disarm();
            let case = format!("swallowed {target:?}");
            if replicated.is_ok() {
                // Then the bucket must really hold it (a swallowed write that did not matter,
                // like a custom-hooks delete of nothing).
                let found = cold_check(&bucket, &r, &case).await;
                assert_eq!(found.as_ref(), Some(&want), "{case}: reported success");
            }
            (writes, replicated.is_ok())
        }
    };
    let (writes, ok) = run(None).await;
    assert!(ok);
    let mut caught = 0;
    for n in 0..writes.len() {
        if !run(Some((n, Fault::Swallowed))).await.1 {
            caught += 1;
        }
    }
    assert!(caught > 0, "no swallowed write was ever noticed");
}

/// A create whose manifest PUT landed and was answered 412 (a retried request finding its own
/// object) is ours: it succeeds, instead of failing with AlreadyExists and leaving the
/// repository behind for the retry to trip over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_create_answered_412_after_landing_succeeds() {
    let bucket: DynStore = walgit_store::memory::MemoryStore::shared();
    let lossy = Lossy::new(bucket.clone());
    let server = server_on(&lossy, "default").await;
    let r = on("default", &hashed_path("create-412"));
    lossy.arm(Some((0, Fault::LandedThen412)));
    RepositoryServiceClient::connect(server.url.clone())
        .await
        .unwrap()
        .create_repository(CreateRepositoryRequest {
            repository: Some(r.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    let writes = lossy.disarm();
    assert!(writes[0].contains("manifest.pb Create"), "{writes:?}");
    assert!(cold_check(&bucket, &r, "create-412").await.is_some());
}
