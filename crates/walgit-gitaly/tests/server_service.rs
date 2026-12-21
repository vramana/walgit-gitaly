#![allow(clippy::unwrap_used, clippy::expect_used)]

use gitaly_proto::repository_service_client::RepositoryServiceClient;
use gitaly_proto::server_service_client::ServerServiceClient;
use gitaly_proto::{RepositoryExistsRequest, ServerInfoRequest};
use tokio::net::TcpListener;
use walgit_gitaly::Config;
use walgit_gitaly::config::StorageConfig;

async fn start() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let config = Config {
        listen_addr: addr,
        auth_token: None,
        storages: vec![StorageConfig {
            name: "default".into(),
        }],
    };
    tokio::spawn(walgit_gitaly::serve(
        config,
        listener,
        std::future::pending(),
    ));
    format!("http://{addr}")
}

#[tokio::test]
async fn server_info_reports_configured_storages() {
    let url = start().await;
    let mut client = ServerServiceClient::connect(url).await.unwrap();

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
async fn unregistered_services_return_unimplemented() {
    let url = start().await;
    let mut client = RepositoryServiceClient::connect(url).await.unwrap();

    let err = client
        .repository_exists(RepositoryExistsRequest { repository: None })
        .await
        .unwrap_err();

    assert_eq!(err.code(), tonic::Code::Unimplemented);
}
