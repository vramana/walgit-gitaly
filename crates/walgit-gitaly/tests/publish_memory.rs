//! Publishing a big repository must not hold its pack in memory: resident memory stays about
//! flat whatever the repository size. One test per binary (it samples this process's memory),
//! against a real S3 (the in-memory test store would itself hold the pack):
//! `scripts/s3-memory.sh` runs it with a throwaway rustfs.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use gitaly_proto::repository_service_client::RepositoryServiceClient;
use gitaly_proto::*;

const MIB: u64 = 1024 * 1024;
const DATA: u64 = 512 * MIB;
/// Runtime, S3 part buffers (walgit uploads striped parts), git output, index buffers.
const LIMIT: u64 = 128 * MIB;

fn rss_bytes() -> u64 {
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse::<u64>()
        .unwrap_or(0)
        * 1024
}

/// A server whose `default` storage is the S3 bucket named by `WALGIT_TEST_S3_*`.
async fn start_on_s3() -> common::TestServer {
    let var =
        |k: &str| std::env::var(k).unwrap_or_else(|_| panic!("{k}: run scripts/s3-memory.sh"));
    let cache = tempfile::tempdir().unwrap();
    let mut cfg = common::walgit_config(cache.path());
    cfg.store.backend = walgit_config::StoreBackend::S3;
    cfg.store.bucket = var("WALGIT_TEST_S3_BUCKET");
    cfg.store.prefix = format!("publish-memory-{}", std::process::id());
    cfg.store.s3.endpoint = var("WALGIT_TEST_S3_ENDPOINT");
    cfg.store.s3.region = "us-east-1".into();
    cfg.store.s3.access_key_env = "WALGIT_TEST_S3_ACCESS_KEY".into();
    cfg.store.s3.secret_key_env = "WALGIT_TEST_S3_SECRET_KEY".into();
    cfg.store.s3.force_path_style = true;
    let store = walgit_store::open_store(&cfg).await.unwrap();
    common::start_with_storage(
        walgit_gitaly::state::Storage::new("default", store, cfg),
        cache,
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs S3: scripts/s3-memory.sh"]
async fn mirroring_a_big_repository_does_not_buffer_its_pack() {
    let upstream = tempfile::tempdir().unwrap();
    let script = format!(
        "set -e\ngit init -q -b main .\nhead -c {DATA} /dev/urandom > big\ngit add big\ngit -c user.name=a -c user.email=a@b commit -q -m big\ngit repack -adq"
    );
    let out = std::process::Command::new("sh")
        .arg("-c")
        .arg(&script)
        .current_dir(upstream.path())
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("HOME", upstream.path())
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );

    let server = start_on_s3().await;
    let mut c = RepositoryServiceClient::connect(server.url.clone())
        .await
        .unwrap();
    let path = common::hashed_path("big-mirror");

    let base = rss_bytes();
    let peak = Arc::new(AtomicU64::new(base));
    let done = Arc::new(AtomicBool::new(false));
    let sampler = {
        let (peak, done) = (peak.clone(), done.clone());
        std::thread::spawn(move || {
            while !done.load(Ordering::Relaxed) {
                peak.fetch_max(rss_bytes(), Ordering::Relaxed);
                std::thread::sleep(Duration::from_millis(25));
            }
        })
    };
    c.create_repository_from_url(CreateRepositoryFromUrlRequest {
        repository: Some(common::repo(&path)),
        url: format!("file://{}", upstream.path().display()),
        mirror: true,
        ..Default::default()
    })
    .await
    .unwrap();
    done.store(true, Ordering::Relaxed);
    sampler.join().unwrap();

    let grew = peak.load(Ordering::Relaxed).saturating_sub(base);
    eprintln!(
        "publishing a {} MiB pack grew resident memory by {} MiB",
        DATA / MIB,
        grew / MIB
    );
    assert!(
        grew < LIMIT,
        "resident memory grew by {} MiB publishing a {} MiB pack (limit {} MiB)",
        grew / MIB,
        DATA / MIB,
        LIMIT / MIB
    );
}

/// A move onto walgit (`ReplicateRepository`) of a big repository, including the read-back of
/// the whole copy from the bucket before success is reported: memory stays flat.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs S3: scripts/s3-memory.sh"]
async fn replicating_a_big_repository_does_not_buffer_it() {
    use base64::Engine;
    // The source is another server in this process; its (in-memory) store is loaded before
    // the baseline is taken.
    let source = common::start_storage("gitaly", None).await;
    let path = common::hashed_path("big-replicate");
    common::seed(
        &source,
        &path,
        &format!("head -c {DATA} /dev/urandom > big && git add big && git commit -q -m big\n"),
    )
    .await;
    let target = start_on_s3().await;
    let mut dst = common::repo(&path);
    dst.storage_name = "default".into();
    let mut req = tonic::Request::new(ReplicateRepositoryRequest {
        repository: Some(dst),
        source: Some(common::repo(&path)),
    });
    // Source storage named differently from the target's, as in a storage move.
    let mut src = common::repo(&path);
    src.storage_name = "gitaly".into();
    req.get_mut().source = Some(src);
    let servers = format!(
        r#"{{"gitaly":{{"address":"{}","token":""}}}}"#,
        source.url.replace("http://", "tcp://")
    );
    req.metadata_mut().insert(
        "gitaly-servers",
        base64::engine::general_purpose::STANDARD
            .encode(servers)
            .parse()
            .unwrap(),
    );

    let base = rss_bytes();
    let peak = Arc::new(AtomicU64::new(base));
    let done = Arc::new(AtomicBool::new(false));
    let sampler = {
        let (peak, done) = (peak.clone(), done.clone());
        std::thread::spawn(move || {
            while !done.load(Ordering::Relaxed) {
                peak.fetch_max(rss_bytes(), Ordering::Relaxed);
                std::thread::sleep(Duration::from_millis(25));
            }
        })
    };
    let result = RepositoryServiceClient::connect(target.url.clone())
        .await
        .unwrap()
        .replicate_repository(req)
        .await;
    done.store(true, Ordering::Relaxed);
    sampler.join().unwrap();
    result.unwrap();
    let grew = peak.load(Ordering::Relaxed).saturating_sub(base);
    eprintln!(
        "replicating a {} MiB repository (with the bucket read-back) grew resident memory by {} MiB",
        DATA / MIB,
        grew / MIB
    );
    assert!(grew < LIMIT, "grew by {} MiB", grew / MIB);
}
