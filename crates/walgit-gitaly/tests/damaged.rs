//! A damaged repository in the bucket (a missing pack, a missing log segment, an undecodable
//! manifest) must not take GitLab down with it: the RPCs GitLab's project list makes answer
//! the way Gitaly answers for a corrupt repository on disk, and the repository can be removed.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use gitaly_proto::ref_service_client::RefServiceClient;
use gitaly_proto::repository_service_client::RepositoryServiceClient;
use gitaly_proto::*;
use walgit_store::{DynStore, ObjectStoreExt, PutMode};

use common::{TestServer, hashed_path, repo, seed};

#[derive(Debug, Clone, Copy)]
enum Damage {
    MissingPack,
    MissingLogSegment,
    GarbageManifest,
    /// A checkpoint whose refs snapshot is gone.
    MissingRefsSnapshot,
}

/// A repository with history in `bucket`, then `damage` done to its objects.
async fn damaged(damage: Damage) -> (DynStore, String) {
    let server = common::start().await;
    let path = hashed_path(&format!("damaged-{damage:?}"));
    seed(&server, &path, common::BASIC).await;
    if matches!(damage, Damage::MissingRefsSnapshot) {
        RepositoryServiceClient::connect(server.url.clone())
            .await
            .unwrap()
            .optimize_repository(OptimizeRepositoryRequest {
                repository: Some(repo(&path)),
                strategy: optimize_repository_request::Strategy::Eager as i32,
            })
            .await
            .unwrap();
    }
    let bucket = server.state.storages["default"].store.clone();
    let r = server.state.resolve(Some(&repo(&path))).unwrap();
    let prefix = format!(
        "repos/{}/",
        r.id.store_prefix()
            .trim_end_matches('/')
            .trim_start_matches("repos/")
    );
    let keys: Vec<String> = {
        use futures::StreamExt;
        bucket
            .list(&prefix, None)
            .map(|m| m.unwrap().key)
            .collect()
            .await
    };
    let pick = |suffix: &str| {
        keys.iter()
            .find(|k| k.contains(suffix))
            .unwrap_or_else(|| panic!("no {suffix} in {keys:?}"))
            .clone()
    };
    match damage {
        Damage::MissingPack => bucket.delete(&pick(".pack"), None).await.unwrap(),
        Damage::MissingLogSegment => bucket.delete(&pick("/log/"), None).await.unwrap(),
        Damage::MissingRefsSnapshot => bucket
            .delete(&pick("/checkpoints/refs/"), None)
            .await
            .unwrap(),
        Damage::GarbageManifest => {
            bucket
                .put_bytes(
                    &pick("manifest.pb"),
                    b"not a manifest".to_vec(),
                    PutMode::Overwrite,
                )
                .await
                .unwrap();
        }
    }
    (bucket, path)
}

async fn cold(bucket: &DynStore) -> TestServer {
    let cache = tempfile::tempdir().unwrap();
    let mut cfg = common::walgit_config(cache.path());
    cfg.wal.prefetch_packs = false;
    common::start_with_storage(
        walgit_gitaly::state::Storage::new("default", bucket.clone(), cfg),
        cache,
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn damaged_repositories_answer_the_project_list_and_can_be_removed() {
    for damage in [
        Damage::MissingPack,
        Damage::MissingLogSegment,
        Damage::GarbageManifest,
        Damage::MissingRefsSnapshot,
    ] {
        let (bucket, path) = damaged(damage).await;
        let server = cold(&bucket).await;
        let mut c = RepositoryServiceClient::connect(server.url.clone())
            .await
            .unwrap();
        let mut refs = RefServiceClient::connect(server.url.clone()).await.unwrap();
        let exists = c
            .repository_exists(RepositoryExistsRequest {
                repository: Some(repo(&path)),
            })
            .await;
        let branches = c
            .has_local_branches(HasLocalBranchesRequest {
                repository: Some(repo(&path)),
            })
            .await;
        let head = refs
            .find_default_branch_name(FindDefaultBranchNameRequest {
                repository: Some(repo(&path)),
                head_only: false,
            })
            .await;
        assert!(
            exists.unwrap().into_inner().exists,
            "{damage:?}: still exists"
        );
        // An answer, or NotFound (GitLab's `NoRepository`: cached repository methods fall back
        // instead of failing the page). Anything else breaks every list showing the project.
        for (rpc, code) in [
            ("HasLocalBranches", branches.err().map(|e| e.code())),
            ("FindDefaultBranchName", head.err().map(|e| e.code())),
        ] {
            assert!(
                matches!(code, None | Some(tonic::Code::NotFound)),
                "{damage:?}: {rpc}: {code:?}"
            );
        }

        // gitaly-backup: `ObjectFormat` decides whether the repository exists, then a bundle.
        // NotFound anywhere here means "skip silently"; a damaged repository must fail it.
        let format = c
            .object_format(ObjectFormatRequest {
                repository: Some(repo(&path)),
            })
            .await;
        assert!(
            !matches!(&format, Err(e) if e.code() == tonic::Code::NotFound),
            "{damage:?}: ObjectFormat says the repository does not exist: {format:?}"
        );
        let bundle = async {
            let mut stream = c
                .create_bundle(CreateBundleRequest {
                    repository: Some(repo(&path)),
                })
                .await?
                .into_inner();
            while stream.message().await?.is_some() {}
            Ok::<(), tonic::Status>(())
        }
        .await;
        assert_eq!(
            bundle.as_ref().err().map(tonic::Status::code),
            Some(tonic::Code::DataLoss),
            "{damage:?}: CreateBundle: {bundle:?}"
        );

        c.remove_repository(RemoveRepositoryRequest {
            repository: Some(repo(&path)),
        })
        .await
        .unwrap_or_else(|e| panic!("{damage:?}: RemoveRepository: {e:?}"));
        let after = c
            .repository_exists(RepositoryExistsRequest {
                repository: Some(repo(&path)),
            })
            .await
            .unwrap()
            .into_inner()
            .exists;
        assert!(!after, "{damage:?}: removed repository still exists");
    }
}
