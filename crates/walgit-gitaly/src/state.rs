//! Shared server state: one walgit store + registry per Gitaly storage, and the
//! `Repository` message → repository handle resolution every service uses.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use gitaly_proto::Repository;
use tonic::Status;
use walgit_git::RepoId;
use walgit_store::DynStore;
use walgit_wal::{Registry, RepoHandle, WalError};

use crate::config::Config;
use crate::exec::Exec;
use crate::git::GitDir;
use crate::repo_path::{PathError, repo_id};

/// One Gitaly storage backed by one walgit store.
pub struct Storage {
    pub name: String,
    pub store: DynStore,
    pub registry: Arc<Registry>,
    pub walgit: Arc<walgit_config::Config>,
    /// Serialises creating and removing a repository on this instance, one lock per
    /// repository: a removal deletes everything under the repository's prefix, so it must
    /// never overlap a create of the same repository (a retry of a cancelled create, say), and
    /// a slow copy must not hold up any other repository. Entries live while someone holds or
    /// waits for the lock.
    lifecycle: Mutex<HashMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>>,
    /// Packs ingested into a local copy for publishes still in flight, by `<repo>/<checksum>`,
    /// with how many publishes hold each (two identical requests ingest the same pack). A
    /// pack is only taken out of the cache when the last holder lets go and the manifest does
    /// not reference it (`write::PackClaim`).
    pub inflight_packs: Mutex<HashMap<String, usize>>,
}

impl Storage {
    pub fn new(name: impl Into<String>, store: DynStore, walgit: walgit_config::Config) -> Self {
        let walgit = Arc::new(walgit);
        Self {
            name: name.into(),
            registry: Registry::new(store.clone(), walgit.clone()),
            store,
            walgit,
            lifecycle: Mutex::new(HashMap::new()),
            inflight_packs: Mutex::new(HashMap::new()),
        }
    }

    /// Hold while creating or removing repository `id` (see `lifecycle`).
    pub async fn lifecycle_lock(&self, id: &RepoId) -> tokio::sync::OwnedMutexGuard<()> {
        let lock = {
            let mut map = self
                .lifecycle
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            map.retain(|_, w| w.strong_count() > 0);
            let key = id.to_string();
            match map.get(&key).and_then(std::sync::Weak::upgrade) {
                Some(l) => l,
                None => {
                    let l = Arc::new(tokio::sync::Mutex::new(()));
                    map.insert(key, Arc::downgrade(&l));
                    l
                }
            }
        };
        lock.lock_owned().await
    }
}

/// All state the server holds. Everything else lives in the object store (repositories, and the
/// per-repository files listed in [`crate::sidecar`]) or in each storage's cache directory
/// (a disposable copy).
pub struct AppState {
    /// This instance's name (config `instance_name`): the writer recorded by walgit and the
    /// owner of every quarantine token issued here.
    pub instance_name: String,
    pub storages: BTreeMap<String, Arc<Storage>>,
    pub auth_token: Option<String>,
    pub hooks: crate::gitlab::Hooks,
    /// Subprocess environment and git capabilities.
    pub exec: Arc<Exec>,
    /// Live quarantines: the token GitLab gets back as `Repository.git_object_directory`
    /// → the scratch object directory holding a push's not-yet-published objects.
    ///
    /// Process-local by design: a token is only valid on the instance that issued it, while the
    /// push or operation that created it is in flight. GitLab's `/allowed` callbacks must reach
    /// the same instance (one walgit-gitaly address per storage in `gitlab.rb`).
    pub quarantines: Mutex<HashMap<String, PathBuf>>,
}

/// Registration of a quarantine; removed from [`AppState::quarantines`] on drop.
pub struct QuarantineGuard {
    state: Arc<AppState>,
    pub token: String,
}

impl Drop for QuarantineGuard {
    fn drop(&mut self) {
        if let Ok(mut q) = self.state.quarantines.lock() {
            q.remove(&self.token);
        }
    }
}

/// A resolved `Repository` message: which storage, and which walgit repository in it.
#[derive(Clone)]
pub struct RepoRef {
    pub storage: Arc<Storage>,
    pub id: RepoId,
    pub relative_path: String,
    /// Set when the request named a quarantine (`git_object_directory`).
    pub object_dir: Option<PathBuf>,
    pub exec: Arc<Exec>,
}

impl AppState {
    /// Open every configured storage's object store.
    pub async fn from_config(config: &Config) -> anyhow::Result<Self> {
        let mut storages = BTreeMap::new();
        for sc in &config.storages {
            let walgit = sc.walgit_config()?;
            let store = walgit_store::open_store(&walgit).await?;
            storages.insert(
                sc.name.clone(),
                Arc::new(Storage::new(sc.name.clone(), store, walgit)),
            );
        }
        let hooks = match &config.hooks {
            crate::config::HooksConfig::Gitlab(g) => crate::gitlab::Hooks::new(Some(g))?,
            crate::config::HooksConfig::AllowAll => {
                tracing::warn!("hooks.mode = allow_all: every ref change is allowed");
                crate::gitlab::Hooks::disabled()
            }
        };
        if config.auth.token().is_none() {
            tracing::warn!("auth.mode = none: calls are not authenticated");
        }
        let exec = Exec::new(&config.process, &config.instance_name)?;
        Ok(Self::new(
            config.instance_name.clone(),
            storages,
            exec,
            config.auth.token().map(str::to_owned),
            hooks,
        ))
    }

    pub fn new(
        instance_name: String,
        storages: BTreeMap<String, Arc<Storage>>,
        exec: Arc<Exec>,
        auth_token: Option<String>,
        hooks: crate::gitlab::Hooks,
    ) -> Self {
        Self {
            instance_name,
            storages,
            auth_token,
            hooks,
            exec,
            quarantines: Mutex::new(HashMap::new()),
        }
    }

    /// A [`GitDir`] for `path` with this server's process environment.
    pub fn git_dir(&self, path: impl Into<PathBuf>) -> GitDir {
        GitDir::new(&self.exec, path)
    }

    /// Make `object_dir` addressable as `Repository.git_object_directory` until the guard drops.
    pub fn register_quarantine(self: &Arc<Self>, object_dir: PathBuf) -> QuarantineGuard {
        let token = format!("walgit-quarantine/{}/{}", self.instance_name, random_hex());
        if let Ok(mut q) = self.quarantines.lock() {
            q.insert(token.clone(), object_dir);
        }
        QuarantineGuard {
            state: self.clone(),
            token,
        }
    }

    pub fn storage(&self, name: &str) -> Result<&Arc<Storage>, Status> {
        if name.is_empty() {
            return Err(Status::invalid_argument("empty StorageName"));
        }
        self.storages
            .get(name)
            .ok_or_else(|| Status::invalid_argument(format!("storage not found: {name:?}")))
    }

    /// Validate a `Repository` message and map it to a walgit id (no I/O).
    pub fn resolve(&self, repo: Option<&Repository>) -> Result<RepoRef, Status> {
        let repo = repo.ok_or_else(|| Status::invalid_argument("repository not set"))?;
        let storage = self.storage(&repo.storage_name)?.clone();
        let id = repo_id(&repo.relative_path).map_err(|e| match e {
            PathError::Empty => Status::invalid_argument("relative path not set"),
            PathError::Escapes => Status::invalid_argument(format!(
                "relative path escapes root directory: {:?}",
                repo.relative_path
            )),
        })?;
        let object_dir = if repo.git_object_directory.is_empty() {
            None
        } else {
            let q = self
                .quarantines
                .lock()
                .map_err(|_| Status::internal("quarantine registry poisoned"))?;
            let token = &repo.git_object_directory;
            if let Some(rest) = token.strip_prefix("walgit-quarantine/")
                && let Some((owner, _)) = rest.split_once('/')
                && owner != self.instance_name
            {
                return Err(Status::failed_precondition(format!(
                    "quarantine {token:?} belongs to instance {owner:?}, not {:?}: GitLab must \
                     reach the instance that is handling the push",
                    self.instance_name
                )));
            }
            Some(q.get(token).cloned().ok_or_else(|| {
                Status::invalid_argument(format!("unknown object directory: {token:?}"))
            })?)
        };
        Ok(RepoRef {
            storage,
            id,
            relative_path: repo.relative_path.clone(),
            object_dir,
            exec: self.exec.clone(),
        })
    }

    /// Resolve and open an existing repository.
    pub async fn open(&self, repo: Option<&Repository>) -> Result<OpenRepo, Status> {
        let r = self.resolve(repo)?;
        r.open().await
    }
}

impl RepoRef {
    pub async fn open(&self) -> Result<OpenRepo, Status> {
        let handle = self
            .storage
            .registry
            .open(&self.id)
            .await
            .map_err(wal_status)?;
        Ok(OpenRepo {
            r: self.clone(),
            handle,
        })
    }

    /// [`exists`](Self::exists) once no create or removal of this repository is in progress
    /// on this instance. Use it to choose between creating and updating: a half-made
    /// repository of a cancelled create is still there until its clean-up finishes.
    pub async fn exists_settled(&self) -> Result<bool, Status> {
        let _lock = self.storage.lifecycle_lock(&self.id).await;
        self.exists().await
    }

    /// Whether the repository's manifest is in the bucket, like Gitaly checks that the
    /// directory is there: a damaged repository still exists (and can be removed).
    pub async fn exists(&self) -> Result<bool, Status> {
        use prost::Message;
        use walgit_store::ObjectStoreExt;
        let prefixed =
            walgit_store::Prefixed::new(self.storage.store.clone(), self.id.store_prefix());
        let bytes = prefixed
            .get_bytes(walgit_proto::keys::MANIFEST)
            .await
            .map_err(|e| Status::unavailable(format!("checking repository: {e}")))?;
        Ok(match bytes {
            None => false,
            // A create that has not finished (or never will) is not a repository yet; a
            // tombstone is a removed one.
            Some((_, b)) => match walgit_proto::v1::Manifest::decode(b) {
                Ok(m) => !m.pending_create && !m.removed,
                // Damaged: it exists, so it can be reported and removed.
                Err(_) => true,
            },
        })
    }
}

/// An open repository handle.
#[derive(Clone)]
pub struct OpenRepo {
    pub r: RepoRef,
    pub handle: Arc<RepoHandle>,
}

impl OpenRepo {
    /// Run `f` against a freshly synced bare repository (refs and the packs needed to read
    /// objects; plus the request's quarantine, if any). The local copy is pinned until `f`
    /// finishes. Never write into it: see [`crate::write`].
    pub async fn read<T, F, Fut>(&self, f: F) -> Result<T, Status>
    where
        F: FnOnce(GitDir) -> Fut,
        Fut: Future<Output = Result<T, Status>>,
    {
        let guard = self.handle.sync().await.map_err(|e| self.sync_error(e))?;
        let dir = GitDir {
            path: guard.local().path().to_path_buf(),
            object_dir: self.r.object_dir.clone(),
            exec: self.r.exec.clone(),
            live_packs: Some(live_packs(&guard.manifest())),
        };
        let out = f(dir).await;
        drop(guard);
        out
    }

    /// Like [`read`](Self::read) but only refs are guaranteed fresh (no pack download).
    pub async fn read_refs<T, F, Fut>(&self, f: F) -> Result<T, Status>
    where
        F: FnOnce(GitDir) -> Fut,
        Fut: Future<Output = Result<T, Status>>,
    {
        let guard = self
            .handle
            .sync_refs()
            .await
            .map_err(|e| self.sync_error(e))?;
        let dir = GitDir {
            path: guard.local().path().to_path_buf(),
            object_dir: self.r.object_dir.clone(),
            exec: self.r.exec.clone(),
            live_packs: Some(live_packs(&guard.manifest())),
        };
        let out = f(dir).await;
        drop(guard);
        out
    }

    /// A failed sync. `NotFound` means the repository was removed, or removed and created
    /// again (a new incarnation): drop the cached handle so the next open starts from the
    /// bucket and discards a local copy that is not this repository's.
    pub fn sync_error(&self, e: WalError) -> Status {
        if matches!(e, WalError::NotFound) {
            self.r.storage.registry.forget(&self.r.id);
        }
        wal_status(e)
    }
}

/// For the reads behind GitLab's cached repository methods (`HasLocalBranches`,
/// `FindDefaultBranchName`): a damaged repository answers NotFound, which GitLab turns into its
/// fallback (`NoRepository`) instead of failing every page that lists the project. Everything
/// else, backups included, sees DataLoss.
pub fn damaged_as_absent(s: Status) -> Status {
    if s.code() == tonic::Code::DataLoss {
        Status::not_found(s.message().to_owned())
    } else {
        s
    }
}

fn live_packs(m: &walgit_proto::v1::Manifest) -> Arc<Vec<String>> {
    Arc::new(m.packs.iter().map(|p| p.checksum.clone()).collect())
}

/// Map an engine error to the gRPC status Gitaly would return.
pub fn wal_status(e: WalError) -> Status {
    match e {
        WalError::NotFound => Status::not_found("repository not found"),
        // The bucket contradicts itself: an object the manifest references is missing, or the
        // manifest does not decode. DataLoss, never NotFound: gitaly-backup reads NotFound as
        // "nothing to back up" and would skip the repository silently. (The two reads GitLab's
        // project list makes answer NotFound instead: see `damaged_as_absent`.)
        WalError::Store(walgit_store::StoreError::NotFound { key }) => {
            tracing::error!(%key, "repository is damaged: a referenced object is missing");
            Status::data_loss(format!("repository is damaged: {key} is missing"))
        }
        WalError::Coord(walgit_store::coord::CoordError::Decode(e)) => {
            tracing::error!(error = %e, "repository is damaged: an object does not decode");
            Status::data_loss(format!("repository is damaged: {e}"))
        }
        WalError::Coord(walgit_store::coord::CoordError::Store(
            walgit_store::StoreError::NotFound { key },
        )) => {
            tracing::error!(%key, "repository is damaged: a referenced object is missing");
            Status::data_loss(format!("repository is damaged: {key} is missing"))
        }
        WalError::Corrupt(m) => {
            tracing::error!(error = %m, "repository is damaged");
            Status::data_loss(format!("repository is damaged: {m}"))
        }
        WalError::AlreadyExists => Status::already_exists("repository exists already"),
        WalError::RefConflict { name, .. } => {
            Status::failed_precondition(format!("reference update failed: {name}"))
        }
        WalError::Invalid(m) => Status::invalid_argument(m),
        WalError::Git(walgit_git::GitError::InvalidInput(m)) => Status::invalid_argument(m),
        other => Status::internal(other.to_string()),
    }
}

fn random_hex() -> String {
    use std::hash::{BuildHasher, Hasher};
    let mut out = String::new();
    for _ in 0..2 {
        let mut h = std::collections::hash_map::RandomState::new().build_hasher();
        h.write_u128(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos()),
        );
        out.push_str(&format!("{:016x}", h.finish()));
    }
    out
}
