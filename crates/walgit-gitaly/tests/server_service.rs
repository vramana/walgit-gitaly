#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use gitaly_proto::ServerInfoRequest;
use gitaly_proto::server_service_client::ServerServiceClient;
use tonic::metadata::MetadataValue;

#[tokio::test]
async fn server_info_reports_configured_storages() {
    let server = common::start().await;
    let mut client = ServerServiceClient::connect(server.url).await.unwrap();

    let info = client
        .server_info(ServerInfoRequest {})
        .await
        .unwrap()
        .into_inner();

    assert_eq!(info.server_version, walgit_gitaly::SERVER_VERSION);
    let names: Vec<_> = info
        .storage_statuses
        .iter()
        .map(|s| s.storage_name.as_str())
        .collect();
    assert_eq!(names, ["default"]);
    assert!(
        info.storage_statuses
            .iter()
            .all(|s| s.readable && s.writeable)
    );
}

#[tokio::test]
async fn token_auth_is_enforced() {
    let server = common::start_with_token(Some("s3cret")).await;
    let mut client = ServerServiceClient::connect(server.url).await.unwrap();

    let err = client.server_info(ServerInfoRequest {}).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::Unauthenticated);

    let mut req = tonic::Request::new(ServerInfoRequest {});
    let bad = format!("Bearer {}", walgit_gitaly::auth::sign(b"wrong", 0));
    req.metadata_mut()
        .insert("authorization", MetadataValue::try_from(bad).unwrap());
    let err = client.server_info(req).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied);

    let mut req = tonic::Request::new(ServerInfoRequest {});
    req.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(walgit_gitaly::auth::bearer("s3cret")).unwrap(),
    );
    client.server_info(req).await.unwrap();
}

#[tokio::test]
async fn seeded_repository_is_readable() {
    let server = common::start().await;
    let path = common::hashed_path("seed");
    let refs = common::seed(&server, &path, common::BASIC).await;
    assert!(refs.iter().any(|(n, _)| n == "refs/heads/feature"));

    let open = server.state.open(Some(&common::repo(&path))).await.unwrap();
    let head =
        open.read(|p| async move {
            walgit_gitaly::git::run(&p, ["log", "--format=%s", "-1", "HEAD"]).await
        })
        .await
        .unwrap();
    assert_eq!(String::from_utf8_lossy(&head).trim(), "Third commit");
}

#[tokio::test]
async fn quarantine_tokens_are_bound_to_the_issuing_instance() {
    let server = common::start().await;
    let mut repo = common::repo(&common::hashed_path("q"));

    repo.git_object_directory = "walgit-quarantine/elsewhere/abc".into();
    let err = server.state.resolve(Some(&repo)).err().unwrap();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    assert!(err.message().contains("elsewhere"), "{}", err.message());

    let guard = server
        .state
        .register_quarantine(std::path::PathBuf::from("/nonexistent/objects"));
    assert!(guard.token.starts_with("walgit-quarantine/test/"));
    repo.git_object_directory = guard.token.clone();
    let r = server.state.resolve(Some(&repo)).unwrap();
    assert_eq!(
        r.object_dir.as_deref(),
        Some(std::path::Path::new("/nonexistent/objects"))
    );
    drop(guard);
    assert_eq!(
        server.state.resolve(Some(&repo)).err().unwrap().code(),
        tonic::Code::InvalidArgument
    );
}
