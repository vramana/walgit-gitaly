//! The client for another Gitaly (`walgit_gitaly::remote_gitaly`), against an in-process
//! walgit-gitaly standing in for it.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::time::{Duration, Instant};

use common::{hashed_path, repo, seed};
use walgit_gitaly::remote_gitaly::{Remote, ServerInfo};

/// `upload-pack` processes running in `dir` (the `-C <dir>` git gets).
fn upload_packs_in(dir: &std::path::Path) -> Vec<String> {
    let out = std::process::Command::new("ps")
        .args(["-axo", "command"])
        .output()
        .unwrap();
    let dir = dir.display().to_string();
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter(|l| l.contains("upload-pack") && l.contains(&dir))
        .map(str::to_owned)
        .collect()
}

/// A fetch through the loopback proxy that is abandoned halfway (the caller of
/// `ReplicateRepository` went away) must not leave the source's upload-pack blocked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn abandoned_fetch_releases_the_source() {
    let source = common::start().await;
    let path = hashed_path("abandoned-fetch");
    // Incompressible: the pack is far bigger than every buffer between upload-pack and us.
    seed(
        &source,
        &path,
        "head -c 40000000 /dev/urandom > big && git add big && git commit -q -m big\n",
    )
    .await;
    let open = source.state.open(Some(&repo(&path))).await.unwrap();
    let dir = open.handle.local().path().to_path_buf();
    let head = open
        .read_refs(|d| async move {
            let out = walgit_gitaly::git::run(&d, ["rev-parse", "refs/heads/main"]).await?;
            Ok(String::from_utf8_lossy(&out).trim().to_owned())
        })
        .await
        .unwrap();

    let remote = Remote::dial(&ServerInfo {
        address: source.url.replace("http://", "tcp://"),
        token: String::new(),
    })
    .await
    .unwrap();
    let loopback = remote
        .upload_pack_url(repo(&path), Vec::new())
        .await
        .unwrap();

    let pkt = |s: &str| format!("{:04x}{s}", s.len() + 4);
    let body = format!(
        "{}0001{}{}0000",
        pkt("command=fetch\n"),
        pkt(&format!("want {head}\n")),
        pkt("done\n")
    );
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let mut resp = client
        .post(format!("{}/git-upload-pack", loopback.url))
        .header("git-protocol", "version=2")
        .header("content-type", "application/x-git-upload-pack-request")
        .body(body)
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success(), "{}", resp.status());
    let first = resp.chunk().await.unwrap().unwrap();
    assert!(!first.is_empty());
    assert!(
        !upload_packs_in(&dir).is_empty(),
        "upload-pack should be running mid-fetch"
    );

    // The caller goes away: response, connection and proxy dropped.
    drop(resp);
    drop(client);
    drop(loopback);
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let left = upload_packs_in(&dir);
        if left.is_empty() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "source upload-pack still running after the fetch was abandoned: {left:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// A move that is cancelled while it copies (GitLab gave up, the connection dropped) must not
/// leave an empty repository behind on the target.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_replication_leaves_no_repository() {
    use base64::Engine;
    use gitaly_proto::ReplicateRepositoryRequest;
    use gitaly_proto::repository_service_client::RepositoryServiceClient;

    let source = common::start().await;
    let target = common::start_storage("walgit", None).await;
    let path = hashed_path("cancelled-replication");
    seed(
        &source,
        &path,
        "head -c 120000000 /dev/urandom > big && git add big && git commit -q -m big\n",
    )
    .await;
    let mut dst = repo(&path);
    dst.storage_name = "walgit".into();
    let mut req = tonic::Request::new(ReplicateRepositoryRequest {
        repository: Some(dst.clone()),
        source: Some(repo(&path)),
    });
    let servers = format!(
        r#"{{"default":{{"address":"{}","token":""}}}}"#,
        source.url.replace("http://", "tcp://")
    );
    req.metadata_mut().insert(
        "gitaly-servers",
        base64::engine::general_purpose::STANDARD
            .encode(servers)
            .parse()
            .unwrap(),
    );
    let target_ref = target.state.resolve(Some(&dst)).unwrap();
    // The caller owns its connection; aborting it closes the connection, as when GitLab's
    // worker dies or gives up.
    let url = target.url.clone();
    let call = tokio::spawn(async move {
        let mut client = RepositoryServiceClient::connect(url).await.unwrap();
        client.replicate_repository(req).await
    });
    // Cancel as soon as the target repository exists (the copy is under way).
    let deadline = Instant::now() + Duration::from_secs(30);
    while !target_ref.exists().await.unwrap() {
        assert!(
            !call.is_finished(),
            "replication finished before it could be cancelled"
        );
        assert!(
            Instant::now() < deadline,
            "target repository never appeared"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    call.abort();

    let deadline = Instant::now() + Duration::from_secs(15);
    while target_ref.exists().await.unwrap() {
        assert!(
            Instant::now() < deadline,
            "cancelled replication left the target repository behind"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
