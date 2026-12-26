//! Per-repository state that is *not* in walgit's WAL.
//!
//! Everything about a repository lives in the object store under its prefix
//! (`repos/<owner>/<name>/`). walgit owns `manifest.pb`, the log, checkpoints and packs; this
//! server adds the objects below, written directly (no manifest CAS, last writer wins). This
//! list is the complete inventory: `RemoveRepository` deletes the whole prefix, and anything that
//! copies a repository (`ReplicateRepository`) must decide for each key here.

/// Gitaly custom server hooks (`SetCustomHooks`), a tarball. Stored and returned, never run.
pub const CUSTOM_HOOKS: &str = "custom_hooks.tar";

/// The object pool this repository is linked to (`LinkRepositoryToObjectPool`): the pool's
/// relative path. Objects are never shared; the link only answers `GetObjectPool`.
pub const POOL_LINK: &str = "gitaly/object-pool";

/// Every sidecar key.
pub const ALL: &[&str] = &[CUSTOM_HOOKS, POOL_LINK];
