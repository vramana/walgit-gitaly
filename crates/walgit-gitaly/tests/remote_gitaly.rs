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
    while !manifest_written(&target_ref).await {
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

/// A retry that starts the moment a replication is cancelled (GitLab retrying a move) must end
/// up with an intact repository: the cancelled attempt's clean-up must not delete what the
/// retry writes. Checked from a cold cache, with a full fsck.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retry_right_after_a_cancelled_replication_is_intact() {
    use base64::Engine;
    use gitaly_proto::repository_service_client::RepositoryServiceClient;
    use gitaly_proto::{CalculateChecksumRequest, FsckRequest, ReplicateRepositoryRequest};

    let source = common::start().await;
    let bucket: walgit_store::DynStore = walgit_store::memory::MemoryStore::shared();
    let slow: walgit_store::DynStore = std::sync::Arc::new(common::SlowDeletes {
        inner: bucket,
        delay: Duration::from_millis(40),
    });
    let cache = tempfile::tempdir().unwrap();
    let cfg = common::walgit_config(cache.path());
    let target = common::start_with_storage(
        walgit_gitaly::state::Storage::new("walgit", slow, cfg),
        cache,
    )
    .await;
    let servers = format!(
        r#"{{"default":{{"address":"{}","token":""}}}}"#,
        source.url.replace("http://", "tcp://")
    );
    for round in 0..3 {
        let path = hashed_path(&format!("cancel-then-retry-{round}"));
        seed(
            &source,
            &path,
            "head -c 60000000 /dev/urandom > big && git add big && git commit -q -m big\ngit tag -a -m t v1\n",
        )
        .await;
        let mut dst = repo(&path);
        dst.storage_name = "walgit".into();
        let request = || {
            let mut req = tonic::Request::new(ReplicateRepositoryRequest {
                repository: Some(dst.clone()),
                source: Some(repo(&path)),
            });
            req.metadata_mut().insert(
                "gitaly-servers",
                base64::engine::general_purpose::STANDARD
                    .encode(&servers)
                    .parse()
                    .unwrap(),
            );
            req
        };
        let target_ref = target.state.resolve(Some(&dst)).unwrap();
        let url = target.url.clone();
        let first = request();
        let call = tokio::spawn(async move {
            let mut client = RepositoryServiceClient::connect(url).await.unwrap();
            client.replicate_repository(first).await
        });
        while !manifest_written(&target_ref).await {
            assert!(
                !call.is_finished(),
                "replication finished before it could be cancelled"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        call.abort();

        // The retry, at once.
        RepositoryServiceClient::connect(target.url.clone())
            .await
            .unwrap()
            .replicate_repository(request())
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;

        let cold = common::cold(&target).await;
        let mut c = RepositoryServiceClient::connect(cold.url.clone())
            .await
            .unwrap();
        let fsck = c
            .fsck(FsckRequest {
                repository: Some(dst.clone()),
                repo_only: false,
            })
            .await
            .unwrap()
            .into_inner();
        assert!(
            fsck.error.is_empty(),
            "round {round}: {}",
            String::from_utf8_lossy(&fsck.error)
        );
        let sum = |r: gitaly_proto::Repository| CalculateChecksumRequest {
            repository: Some(r),
        };
        let got = c
            .calculate_checksum(sum(dst.clone()))
            .await
            .unwrap()
            .into_inner()
            .checksum;
        let want = RepositoryServiceClient::connect(source.url.clone())
            .await
            .unwrap()
            .calculate_checksum(sum(repo(&path)))
            .await
            .unwrap()
            .into_inner()
            .checksum;
        assert_eq!(got, want, "round {round}");
    }
}

/// The target's manifest is in the bucket: its create has started (it stays invisible, pending,
/// until the copy is complete and verified).
async fn manifest_written(r: &walgit_gitaly::state::RepoRef) -> bool {
    r.storage
        .store
        .head(&format!("{}manifest.pb", r.id.store_prefix()))
        .await
        .unwrap()
        .is_some()
}
