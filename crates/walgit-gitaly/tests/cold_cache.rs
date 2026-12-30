//! RPCs that sync only refs (`OpenRepo::read_refs`) on a cold cache: the repository is in the
//! bucket, the local copy has its refs but none of its packs. Each must answer exactly what it
//! answers on a warm cache, without reading objects.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use gitaly_proto::cleanup_service_client::CleanupServiceClient;
use gitaly_proto::commit_service_client::CommitServiceClient;
use gitaly_proto::praefect_info_service_client::PraefectInfoServiceClient;
use gitaly_proto::remote_service_client::RemoteServiceClient;
use gitaly_proto::repository_service_client::RepositoryServiceClient;
use gitaly_proto::*;

use common::{TestServer, hashed_path, repo, seed};

const HISTORY: &str = r#"
echo a > a && git add a && git commit -q -m one
git branch feature
echo b > b && git add b && git commit -q -m two
git tag light HEAD~1
git tag -a -m annotated v1.0
git update-ref refs/merge-requests/1/head HEAD~1
git update-ref refs/keep-around/$(git rev-parse HEAD) HEAD
git update-ref refs/environments/9 HEAD
"#;

/// A warm server with `HISTORY` at a fresh path, and a cold one over the same bucket.
async fn warm_and_cold(name: &str) -> (TestServer, TestServer, String) {
    let warm = common::start().await;
    let path = hashed_path(name);
    seed(&warm, &path, HISTORY).await;
    let cold = common::cold(&warm).await;
    (warm, cold, path)
}

/// No pack of `path` is in `server`'s cache (the cold copy really is cold).
async fn assert_no_packs(server: &TestServer, path: &str) {
    let open = server.state.open(Some(&repo(path))).await.unwrap();
    let packs = open.handle.local().path().join("objects/pack");
    let n = std::fs::read_dir(&packs)
        .map(|d| {
            d.filter_map(Result::ok)
                .filter(|e| e.path().extension().is_some_and(|x| x == "pack"))
                .count()
        })
        .unwrap_or(0);
    assert_eq!(n, 0, "cold cache already holds packs of {path}");
}

async fn has_local_branches(server: &TestServer, path: &str) -> bool {
    RepositoryServiceClient::connect(server.url.clone())
        .await
        .unwrap()
        .has_local_branches(HasLocalBranchesRequest {
            repository: Some(repo(path)),
        })
        .await
        .unwrap()
        .into_inner()
        .value
}

async fn checksum(server: &TestServer, path: &str) -> String {
    RepositoryServiceClient::connect(server.url.clone())
        .await
        .unwrap()
        .calculate_checksum(CalculateChecksumRequest {
            repository: Some(repo(path)),
        })
        .await
        .unwrap()
        .into_inner()
        .checksum
}

async fn replicas_checksum(server: &TestServer, path: &str) -> String {
    PraefectInfoServiceClient::connect(server.url.clone())
        .await
        .unwrap()
        .repository_replicas(RepositoryReplicasRequest {
            repository: Some(repo(path)),
        })
        .await
        .unwrap()
        .into_inner()
        .primary
        .unwrap()
        .checksum
}

#[tokio::test]
async fn has_local_branches_on_a_cold_cache() {
    let (warm, cold, path) = warm_and_cold("cold-has-branches").await;
    assert!(has_local_branches(&warm, &path).await);
    assert!(has_local_branches(&cold, &path).await);
    assert_no_packs(&cold, &path).await;

    // No branches at all (only a tag) is still `false`, not an error.
    let tags_only = hashed_path("cold-tags-only");
    seed(
        &warm,
        &tags_only,
        "git commit -q --allow-empty -m x\ngit tag t\ngit checkout -q --detach\ngit branch -q -D main\n",
    )
    .await;
    let cold = common::cold(&warm).await;
    assert!(!has_local_branches(&cold, &tags_only).await);
}

#[tokio::test]
async fn checksums_on_a_cold_cache() {
    let (warm, cold, path) = warm_and_cold("cold-checksum").await;
    let want = checksum(&warm, &path).await;
    assert_ne!(want, "0".repeat(40));
    assert_eq!(checksum(&cold, &path).await, want);
    assert_eq!(replicas_checksum(&cold, &path).await, want);
    assert_eq!(replicas_checksum(&warm, &path).await, want);
    assert_no_packs(&cold, &path).await;

    // Only a repository with no refs has the zero checksum.
    let empty = hashed_path("cold-empty");
    RepositoryServiceClient::connect(warm.url.clone())
        .await
        .unwrap()
        .create_repository(CreateRepositoryRequest {
            repository: Some(repo(&empty)),
            ..Default::default()
        })
        .await
        .unwrap();
    let cold = common::cold(&warm).await;
    assert_eq!(checksum(&cold, &empty).await, "0".repeat(40));
    assert_eq!(replicas_checksum(&cold, &empty).await, "0".repeat(40));
}

#[tokio::test]
async fn apply_bfg_object_map_on_a_cold_cache() {
    let (warm, cold, path) = warm_and_cold("cold-bfg").await;
    let head = seed_head(&warm, &path).await;
    let map = format!("{head} {head}\n");
    let run = |url: String, path: String, map: String| async move {
        let mut stream = CleanupServiceClient::connect(url)
            .await
            .unwrap()
            .apply_bfg_object_map_stream(tokio_stream::iter([ApplyBfgObjectMapStreamRequest {
                repository: Some(repo(&path)),
                object_map: map.into_bytes(),
            }]))
            .await
            .unwrap()
            .into_inner();
        let mut entries = Vec::new();
        while let Some(m) = stream.message().await.unwrap() {
            entries.extend(m.entries.into_iter().map(|e| (e.old_oid, e.new_oid)));
        }
        entries
    };
    let want = run(warm.url.clone(), path.clone(), map.clone()).await;
    assert_eq!(run(cold.url.clone(), path, map).await, want);
}

async fn seed_head(server: &TestServer, path: &str) -> String {
    let open = server.state.open(Some(&repo(path))).await.unwrap();
    open.read_refs(|dir| async move {
        let out = walgit_gitaly::git::run(&dir, ["rev-parse", "refs/heads/main"]).await?;
        Ok(String::from_utf8_lossy(&out).trim().to_owned())
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn get_commit_signatures_on_a_cold_cache() {
    let (warm, cold, path) = warm_and_cold("cold-signatures").await;
    let head = seed_head(&warm, &path).await;
    let run = |url: String, path: String, head: String| async move {
        let mut stream = CommitServiceClient::connect(url)
            .await
            .unwrap()
            .get_commit_signatures(GetCommitSignaturesRequest {
                repository: Some(repo(&path)),
                commit_ids: vec![head],
            })
            .await
            .unwrap()
            .into_inner();
        let mut n = 0;
        while stream.message().await.unwrap().is_some() {
            n += 1;
        }
        n
    };
    assert_eq!(
        run(cold.url.clone(), path.clone(), head.clone()).await,
        run(warm.url.clone(), path, head).await
    );
}

#[tokio::test]
async fn find_remote_root_ref_on_a_cold_cache() {
    let (_warm, cold, path) = warm_and_cold("cold-remote-root").await;
    let upstream = tempfile::tempdir().unwrap();
    let out = std::process::Command::new("sh")
        .arg("-c")
        .arg("git init -q -b trunk . && git -c user.name=a -c user.email=a@b commit -q --allow-empty -m x")
        .current_dir(upstream.path())
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("HOME", upstream.path())
        .output()
        .unwrap();
    assert!(out.status.success());
    let resp = RemoteServiceClient::connect(cold.url.clone())
        .await
        .unwrap()
        .find_remote_root_ref(FindRemoteRootRefRequest {
            repository: Some(repo(&path)),
            remote_url: format!("file://{}", upstream.path().display()),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.r#ref, "trunk");
}

/// `ReplicateRepository` (storage to storage in one server) and `FetchBundle` read the target's
/// HEAD under a refs-only sync.
#[tokio::test]
async fn fetch_bundle_on_a_cold_cache() {
    let (warm, cold, path) = warm_and_cold("cold-fetch-bundle").await;
    let work = tempfile::tempdir().unwrap();
    let script = "set -e\ngit init -q -b main .\ngit -c user.name=a -c user.email=a@b commit -q --allow-empty -m x\ngit bundle create b.bundle --all 2>/dev/null";
    let out = std::process::Command::new("sh")
        .arg("-c")
        .arg(script)
        .current_dir(work.path())
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("HOME", work.path())
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let bundle = std::fs::read(work.path().join("b.bundle")).unwrap();
    RepositoryServiceClient::connect(cold.url.clone())
        .await
        .unwrap()
        .fetch_bundle(tokio_stream::iter([FetchBundleRequest {
            repository: Some(repo(&path)),
            data: bundle,
            update_head: true,
        }]))
        .await
        .unwrap();
    drop(warm);
}

/// `ReplicateRepository` into a target whose cache was wiped after the first copy: it reads the
/// target's HEAD and refs under refs-only syncs, then mirrors the source's changes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicate_repository_into_a_cold_target() {
    use base64::Engine;
    let source = common::start_storage("default", None).await;
    let target = common::start_storage("walgit", None).await;
    let path = hashed_path("cold-replicate");
    seed(&source, &path, HISTORY).await;
    let servers = format!(
        r#"{{"default":{{"address":"{}","token":""}}}}"#,
        source.url.replace("http://", "tcp://")
    );
    let mut dst = repo(&path);
    dst.storage_name = "walgit".into();
    let replicate = |url: String| {
        let servers = servers.clone();
        let dst = dst.clone();
        let path = path.clone();
        async move {
            let mut req = tonic::Request::new(ReplicateRepositoryRequest {
                repository: Some(dst),
                source: Some(repo(&path)),
            });
            req.metadata_mut().insert(
                "gitaly-servers",
                base64::engine::general_purpose::STANDARD
                    .encode(servers)
                    .parse()
                    .unwrap(),
            );
            RepositoryServiceClient::connect(url)
                .await
                .unwrap()
                .replicate_repository(req)
                .await
                .unwrap();
        }
    };
    replicate(target.url.clone()).await;
    seed(
        &source,
        &path,
        "echo c > c && git add c && git commit -q -m three\n",
    )
    .await;
    let cold = common::cold(&target).await;
    replicate(cold.url.clone()).await;
    let checksum_of = |url: String, r: gitaly_proto::Repository| async move {
        RepositoryServiceClient::connect(url)
            .await
            .unwrap()
            .calculate_checksum(CalculateChecksumRequest {
                repository: Some(r),
            })
            .await
            .unwrap()
            .into_inner()
            .checksum
    };
    assert_eq!(
        checksum_of(cold.url.clone(), dst.clone()).await,
        checksum_of(source.url.clone(), repo(&path)).await
    );
}

/// One commit pushed to several branches at once: the pushes carry identical packs and may
/// be committed in one batch. The manifest must list the pack once, or a cold sync downloads
/// it twice into the same place and the first reads fail.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn one_commit_pushed_to_many_branches_at_once() {
    let warm = common::start().await;
    let path = hashed_path("same-pack-many-branches");
    seed(&warm, &path, "git commit -q --allow-empty -m base\n").await;
    let pushes = (0..8).map(|i| {
        let (warm, path) = (&warm, path.clone());
        async move {
            seed(
                warm,
                &path,
                &format!(
                    "echo same > f && git add f && git commit -q -m same\ngit checkout -q -b b{i}\ngit branch -q -D main\n"
                ),
            )
            .await
        }
    });
    futures::future::join_all(pushes).await;

    let open = warm.state.open(Some(&repo(&path))).await.unwrap();
    let packs: Vec<String> = open
        .handle
        .manifest()
        .packs
        .iter()
        .map(|p| p.checksum.clone())
        .collect();
    let mut unique = packs.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(
        packs.len(),
        unique.len(),
        "a pack is listed twice: {packs:?}"
    );

    let cold = common::cold(&warm).await;
    let fsck = RepositoryServiceClient::connect(cold.url.clone())
        .await
        .unwrap()
        .fsck(FsckRequest {
            repository: Some(repo(&path)),
            repo_only: false,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(
        fsck.error.is_empty(),
        "{}",
        String::from_utf8_lossy(&fsck.error)
    );
}
