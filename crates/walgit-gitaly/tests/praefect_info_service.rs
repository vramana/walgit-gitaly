#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use gitaly_proto::RepositoryReplicasRequest;
use gitaly_proto::praefect_info_service_client::PraefectInfoServiceClient;
use sha1::{Digest, Sha1};
use tonic::Code;

#[tokio::test]
async fn repository_replicas_reports_the_primary_checksum() {
    let server = common::start().await;
    let path = common::hashed_path("replicas");
    common::seed(&server, &path, common::BASIC).await;
    let mut client = PraefectInfoServiceClient::connect(server.url.clone())
        .await
        .unwrap();

    let resp = client
        .repository_replicas(RepositoryReplicasRequest {
            repository: Some(common::repo(&path)),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(resp.replicas.is_empty());
    let primary = resp.primary.unwrap();
    let repo = primary.repository.unwrap();
    assert_eq!(repo.storage_name, common::STORAGE);
    assert_eq!(repo.relative_path, path);

    // Gitaly's definition, computed independently from `git show-ref --head`.
    let open = server.state.open(Some(&common::repo(&path))).await.unwrap();
    let show_ref = open
        .read_refs(|dir| async move { walgit_gitaly::git::run(&dir, ["show-ref", "--head"]).await })
        .await
        .unwrap();
    let mut sum = [0u8; 20];
    for line in String::from_utf8_lossy(&show_ref).lines() {
        for (s, h) in sum.iter_mut().zip(Sha1::digest(line.as_bytes())) {
            *s ^= h;
        }
    }
    let start = sum.iter().position(|b| *b != 0).unwrap();
    assert_eq!(primary.checksum, hex::encode(&sum[start..]));

    // An empty repository has the zero checksum.
    let empty = common::hashed_path("replicas-empty");
    common::create_repo(&server, &empty).await;
    let resp = client
        .repository_replicas(RepositoryReplicasRequest {
            repository: Some(common::repo(&empty)),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.primary.unwrap().checksum, "0".repeat(40));

    let err = client
        .repository_replicas(RepositoryReplicasRequest {
            repository: Some(common::repo(&common::hashed_path("missing"))),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    let err = client
        .repository_replicas(RepositoryReplicasRequest { repository: None })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}
