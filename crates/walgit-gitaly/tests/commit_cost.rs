//! What the commit choke point costs per push: run with `scripts/s3-memory.sh`-style
//! environment (`WALGIT_TEST_S3_*`) or against the in-memory store. Ignored by default.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::time::Instant;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "benchmark"]
async fn push_latency() {
    let cache = tempfile::tempdir().unwrap();
    let mut cfg = common::walgit_config(cache.path());
    let store: walgit_store::DynStore =
        if let Ok(endpoint) = std::env::var("WALGIT_TEST_S3_ENDPOINT") {
            cfg.store.backend = walgit_config::StoreBackend::S3;
            cfg.store.bucket = std::env::var("WALGIT_TEST_S3_BUCKET").unwrap();
            cfg.store.prefix = format!("commit-cost-{}", std::process::id());
            cfg.store.s3.endpoint = endpoint;
            cfg.store.s3.region = "us-east-1".into();
            cfg.store.s3.access_key_env = "WALGIT_TEST_S3_ACCESS_KEY".into();
            cfg.store.s3.secret_key_env = "WALGIT_TEST_S3_SECRET_KEY".into();
            cfg.store.s3.force_path_style = true;
            walgit_store::open_store(&cfg).await.unwrap()
        } else {
            walgit_store::memory::MemoryStore::shared()
        };
    let server = common::start_with_storage(
        walgit_gitaly::state::Storage::new("default", store, cfg),
        cache,
    )
    .await;
    let path = common::hashed_path("commit-cost");
    common::seed(&server, &path, common::BASIC).await;
    let n = 30;
    let mut total = std::time::Duration::ZERO;
    for i in 0..n {
        let script = format!(
            "echo {i} > f{i} && git add f{i} && git commit -q -m c{i}\ngit branch -f b{i}\n"
        );
        let t = Instant::now();
        common::seed(&server, &path, &script).await;
        total += t.elapsed();
    }
    eprintln!(
        "push via seed(): {:.1} ms average over {n}",
        total.as_secs_f64() * 1000.0 / f64::from(n)
    );
}
