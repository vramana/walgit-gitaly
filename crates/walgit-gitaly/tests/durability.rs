//! The durability contract (docs/DURABILITY.md), checked directly.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use gitaly_proto::repository_service_client::RepositoryServiceClient;
use gitaly_proto::*;

use common::{hashed_path, repo, seed};

/// A ref may only be committed if its target is connected using objects the manifest
/// references. Objects that merely lie in the local cache (a pack left by a publish that did
/// not commit) are not in the bucket, and a commit leaning on them would damage the
/// repository for every other reader.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refs_cannot_lean_on_objects_only_in_the_cache() {
    let server = common::start().await;
    let path = hashed_path("cache-only-objects");
    seed(&server, &path, common::BASIC).await;

    // A commit whose objects reach the cache but not the bucket.
    let work = tempfile::tempdir().unwrap();
    let out = std::process::Command::new("sh")
        .arg("-c")
        .arg(
            "set -e\ngit init -q -b main .\necho x > x && git add x\n\
             git -c user.name=a -c user.email=a@b commit -q -m only-in-cache\n\
             git rev-parse HEAD\ngit rev-list --objects --all | git pack-objects --stdout -q > ../p.pack",
        )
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
    let commit = String::from_utf8_lossy(&out.stdout).trim().to_owned();
    let open = server.state.open(Some(&repo(&path))).await.unwrap();
    let pack = tokio::fs::File::open(work.path().join("../p.pack"))
        .await
        .unwrap();
    open.handle
        .local()
        .ingest_pack(
            pack,
            walgit_git::IngestOptions {
                fsck: false,
                max_bytes: None,
                thin: false,
            },
        )
        .await
        .unwrap()
        .unwrap();

    let err = RepositoryServiceClient::connect(server.url.clone())
        .await
        .unwrap()
        .write_ref(WriteRefRequest {
            repository: Some(repo(&path)),
            r#ref: b"refs/heads/leaning".to_vec(),
            revision: commit.into_bytes(),
            old_revision: vec![],
        })
        .await
        .unwrap_err();
    assert!(
        err.message().contains("does not hold"),
        "a ref was committed onto objects only the cache has: {err:?}"
    );

    // The bucket, read with an empty cache, is intact and has no such ref.
    let cold = common::cold(&server).await;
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

/// A local copy set aside for removal (`*.discarded-*`) whose removal a crash interrupted is
/// cleaned up when the server starts.
#[tokio::test]
async fn discarded_local_copies_are_removed_at_startup() {
    let cache = tempfile::tempdir().unwrap();
    let left = cache.path().join("hashed/abc.discarded-0123456789abcdef");
    std::fs::create_dir_all(left.join("objects/pack")).unwrap();
    std::fs::write(left.join("objects/pack/pack-x.pack"), b"x").unwrap();
    let keep = cache.path().join("hashed/def.git");
    std::fs::create_dir_all(&keep).unwrap();
    let cfg = common::walgit_config(cache.path());
    let store = walgit_store::memory::MemoryStore::shared();
    let _server = common::start_with_storage(
        walgit_gitaly::state::Storage::new("default", store, cfg),
        tempfile::tempdir().unwrap(),
    )
    .await;
    assert!(!left.exists(), "discarded copy survived a restart");
    assert!(keep.exists(), "a live local copy was removed");
}
