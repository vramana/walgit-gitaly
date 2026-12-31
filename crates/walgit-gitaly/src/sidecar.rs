//! Per-repository state that is *not* in walgit's WAL.
//!
//! Everything about a repository lives in the object store under its prefix
//! (`repos/<owner>/<name>/`). walgit owns `manifest.pb`, the log, checkpoints and packs; this
//! server adds the objects below, written directly (no manifest CAS, last writer wins), in the
//! repository's own object store (its incarnation's subtree for repositories created with
//! layouts, so a later repository at the same path never inherits them). This list is the
//! complete inventory: `RemoveRepository` deletes them with the repository, and anything that
//! copies a repository (`ReplicateRepository`) must decide for each key here.

/// Gitaly custom server hooks (`SetCustomHooks`), a tarball. Stored and returned, never run.
pub const CUSTOM_HOOKS: &str = "custom_hooks.tar";

/// The object pool this repository is linked to (`LinkRepositoryToObjectPool`): the pool's
/// relative path. Objects are never shared; the link only answers `GetObjectPool`.
pub const POOL_LINK: &str = "gitaly/object-pool";

/// Every sidecar key.
pub const ALL: &[&str] = &[CUSTOM_HOOKS, POOL_LINK];

/// Write (`Some`) or remove (`None`) sidecar `key`, and confirm it by reading it back: success
/// is only reported for what the bucket holds (a write can be acknowledged and lost).
pub async fn write(
    store: &walgit_store::Prefixed,
    key: &str,
    data: Option<Vec<u8>>,
) -> Result<(), String> {
    use walgit_store::{ObjectStore, ObjectStoreExt, PutMode, StoreError};
    for _ in 0..3 {
        match &data {
            Some(d) => {
                store
                    .put_bytes(key, d.clone(), PutMode::Overwrite)
                    .await
                    .map_err(|e| e.to_string())?;
            }
            None => match store.delete(key, None).await {
                Ok(()) | Err(StoreError::NotFound { .. }) => {}
                Err(e) => return Err(e.to_string()),
            },
        }
        let now = store.get_bytes(key).await.map_err(|e| e.to_string())?;
        let confirmed = match (&data, now) {
            (Some(d), Some((_, b))) => b.as_ref() == d.as_slice(),
            (None, None) => true,
            _ => false,
        };
        if confirmed {
            return Ok(());
        }
        tracing::warn!(
            key,
            "sidecar write acknowledged but not read back; writing again"
        );
    }
    Err(format!(
        "{key}: the write was acknowledged but the bucket does not hold it"
    ))
}
