//! The per-repository create/remove lock: a slow copy of one repository never holds up another.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::time::Duration;

use common::{hashed_path, repo};

#[tokio::test]
async fn one_repository_lock_never_blocks_another() {
    let server = common::start().await;
    let storage = server.state.storages["default"].clone();
    let ids: Vec<_> = (0..200)
        .map(|i| {
            server
                .state
                .resolve(Some(&repo(&hashed_path(&format!("lock-{i}")))))
                .unwrap()
                .id
        })
        .collect();
    let held = storage.lifecycle_lock(&ids[0]).await;
    for id in &ids[1..] {
        tokio::time::timeout(Duration::from_millis(200), storage.lifecycle_lock(id))
            .await
            .unwrap_or_else(|_| panic!("{id} waited on another repository's lock"));
    }
    // The same repository does wait.
    assert!(
        tokio::time::timeout(Duration::from_millis(100), storage.lifecycle_lock(&ids[0]))
            .await
            .is_err()
    );
    drop(held);
    tokio::time::timeout(Duration::from_millis(200), storage.lifecycle_lock(&ids[0]))
        .await
        .unwrap();
}
