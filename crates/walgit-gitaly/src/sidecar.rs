//! Per-repository state that is *not* in walgit's WAL.
//!
//! walgit owns `manifest.pb`, the log, checkpoints and packs; this server adds the objects
//! below, written directly (no manifest CAS, last writer wins) under
//! `sidecar/<incarnation>/<name>` in the repository's prefix: a repository created again at
//! the same path (a new incarnation) never inherits them. Clearing one writes it empty, never
//! a DELETE (a DELETE that reached the bucket late would remove a newer value). This list is
//! the complete inventory; anything that copies a repository (`ReplicateRepository`) must
//! decide for each key here.

/// Gitaly custom server hooks (`SetCustomHooks`), a tarball. Stored and returned, never run.
pub const CUSTOM_HOOKS: &str = "custom_hooks.tar";

/// The object pool this repository is linked to (`LinkRepositoryToObjectPool`): the pool's
/// relative path. Objects are never shared; the link only answers `GetObjectPool`.
pub const POOL_LINK: &str = "object-pool";

fn key(incarnation: &str, name: &str) -> String {
    format!("sidecar/{incarnation}/{name}")
}

/// Sidecar `name` of the repository incarnation `incarnation` (`None` if absent or cleared).
pub async fn read(
    store: &walgit_store::Prefixed,
    incarnation: &str,
    name: &str,
) -> Result<Option<Vec<u8>>, String> {
    use walgit_store::ObjectStoreExt;
    Ok(store
        .get_bytes(&key(incarnation, name))
        .await
        .map_err(|e| e.to_string())?
        .map(|(_, b)| b.to_vec())
        .filter(|b| !b.is_empty()))
}

/// Write sidecar `name` (`None` clears it).
pub async fn write(
    store: &walgit_store::Prefixed,
    incarnation: &str,
    name: &str,
    data: Option<Vec<u8>>,
) -> Result<(), String> {
    use walgit_store::{ObjectStoreExt, PutMode};
    store
        .put_bytes(
            &key(incarnation, name),
            data.unwrap_or_default(),
            PutMode::Overwrite,
        )
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
}
