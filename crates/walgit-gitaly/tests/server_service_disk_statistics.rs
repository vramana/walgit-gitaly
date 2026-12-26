#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use gitaly_proto::DiskStatisticsRequest;
use gitaly_proto::server_service_client::ServerServiceClient;

#[tokio::test]
async fn disk_statistics_reports_the_cache_filesystem() {
    let server = common::start().await;
    let mut client = ServerServiceClient::connect(server.url.clone())
        .await
        .unwrap();
    let resp = client
        .disk_statistics(DiskStatisticsRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.storage_statuses.len(), 1);
    let s = &resp.storage_statuses[0];
    assert_eq!(s.storage_name, common::STORAGE);
    assert!(s.available > 0, "{s:?}");
    assert!(s.used > 0, "{s:?}");
}
