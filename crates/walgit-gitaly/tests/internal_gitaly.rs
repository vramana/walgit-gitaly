#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use gitaly_proto::internal_gitaly_client::InternalGitalyClient;
use gitaly_proto::object_pool_service_client::ObjectPoolServiceClient;
use gitaly_proto::{
    CreateObjectPoolRequest, LinkRepositoryToObjectPoolRequest, ObjectPool,
    ScanPoolMetadataRequest, WalkReposRequest,
};
use tonic::Code;

#[tokio::test]
async fn walk_repos_lists_reversible_paths() {
    let server = common::start().await;
    let a = common::hashed_path("walk-a");
    let wiki = common::hashed_path("walk-b").replace(".git", ".wiki.git");
    common::seed(&server, &a, common::BASIC).await;
    common::create_repo(&server, &wiki).await;
    // Not reversible: skipped.
    common::create_repo(&server, "group/legacy.git").await;

    let mut client = InternalGitalyClient::connect(server.url.clone())
        .await
        .unwrap();
    let mut stream = client
        .walk_repos(WalkReposRequest {
            storage_name: common::STORAGE.into(),
        })
        .await
        .unwrap()
        .into_inner();
    let mut got = Vec::new();
    while let Some(r) = stream.message().await.unwrap() {
        assert!(r.modification_time.is_some());
        got.push(r.relative_path);
    }
    got.sort();
    let mut want = vec![a, wiki];
    want.sort();
    assert_eq!(got, want);

    let err = client
        .walk_repos(WalkReposRequest {
            storage_name: "nope".into(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn scan_pool_metadata_reports_linked_members() {
    let server = common::start().await;
    let origin = common::hashed_path("scan-origin");
    let other = common::hashed_path("scan-other");
    common::seed(&server, &origin, common::BASIC).await;
    common::seed(&server, &other, common::BASIC).await;
    let pool_path = common::hashed_path("scan-pool").replacen("@hashed/", "@pools/", 1);
    let pool = ObjectPool {
        repository: Some(common::repo(&pool_path)),
    };
    let mut pools = ObjectPoolServiceClient::connect(server.url.clone())
        .await
        .unwrap();
    pools
        .create_object_pool(CreateObjectPoolRequest {
            object_pool: Some(pool.clone()),
            origin: Some(common::repo(&origin)),
        })
        .await
        .unwrap();
    pools
        .link_repository_to_object_pool(LinkRepositoryToObjectPoolRequest {
            object_pool: Some(pool),
            repository: Some(common::repo(&origin)),
        })
        .await
        .unwrap();

    let mut client = InternalGitalyClient::connect(server.url.clone())
        .await
        .unwrap();
    let mut stream = client
        .scan_pool_metadata(ScanPoolMetadataRequest {
            storage_name: common::STORAGE.into(),
        })
        .await
        .unwrap()
        .into_inner();
    let mut got = Vec::new();
    while let Some(r) = stream.message().await.unwrap() {
        got.push((r.relative_path, r.pool_disk_path));
    }
    assert_eq!(got, [(origin, pool_path)]);

    let err = client
        .scan_pool_metadata(ScanPoolMetadataRequest {
            storage_name: String::new(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}
