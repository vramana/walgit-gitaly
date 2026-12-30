//! Shared harness: a server on an ephemeral port backed by an in-memory walgit store, plus
//! helpers to create and populate repositories through the real write path.
#![allow(dead_code, clippy::unwrap_used, clippy::expect_used)]

pub mod lossy;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use gitaly_proto::Repository;
use tokio::net::TcpListener;
use walgit_gitaly::AppState;
use walgit_gitaly::state::Storage;

pub const STORAGE: &str = "default";

pub struct TestServer {
    pub url: String,
    pub state: Arc<AppState>,
    _cache: tempfile::TempDir,
}

pub fn walgit_config(cache: &Path) -> walgit_config::Config {
    let mut cfg = walgit_config::Config::default();
    cfg.cache.dir = cache.to_path_buf();
    cfg.store.backend = walgit_config::StoreBackend::Memory;
    cfg.store.bucket = "test".into();
    cfg.wal.batch_window = Duration::ZERO;
    cfg.wal.freshness_ttl = Duration::ZERO;
    cfg.wal.fsck_objects = false;
    cfg.wal.check_connectivity = false;
    cfg.wal.snapshot_every_entries = 0;
    cfg.wal.checkpoint_interval = Duration::ZERO;
    cfg.wal.checkpoint_tail_bytes = walgit_config::ByteSize::b(0);
    cfg
}

/// The subprocess environment for tests: scratch under `dir`, git from the test's `PATH`.
pub fn exec(dir: &Path) -> Arc<walgit_gitaly::exec::Exec> {
    let mut cfg = walgit_gitaly::exec::ProcessConfig::new(dir.join("scratch"));
    cfg.path = std::env::var("PATH").unwrap();
    walgit_gitaly::exec::Exec::new(&cfg, "test").unwrap()
}

pub async fn start() -> TestServer {
    start_with_token(None).await
}

pub async fn start_with_token(token: Option<&str>) -> TestServer {
    start_storage(STORAGE, token).await
}

/// A server whose only storage is named `storage`.
pub async fn start_storage(storage: &str, token: Option<&str>) -> TestServer {
    start_storage_at(storage, token, "127.0.0.1:0").await
}

/// [`start_storage`] listening on `bind` (e.g. `0.0.0.0:0` for a peer in a container).
pub async fn start_storage_at(storage: &str, token: Option<&str>, bind: &str) -> TestServer {
    let cache = tempfile::tempdir().unwrap();
    let store = walgit_store::memory::MemoryStore::shared();
    let storage_cfg = Storage::new(storage, store, walgit_config(cache.path()));
    let mut storages = BTreeMap::new();
    storages.insert(storage.to_owned(), Arc::new(storage_cfg));
    let state = Arc::new(AppState::new(
        "test".into(),
        storages,
        exec(cache.path()),
        token.map(str::to_owned),
        walgit_gitaly::gitlab::Hooks::disabled(),
    ));

    let listener = TcpListener::bind(bind).await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(walgit_gitaly::serve(
        state.clone(),
        listener,
        std::future::pending(),
    ));
    TestServer {
        url: format!("http://{addr}"),
        state,
        _cache: cache,
    }
}

/// A server with one prepared storage; `cache` is kept alive with it.
pub async fn start_with_storage(storage: Storage, cache: tempfile::TempDir) -> TestServer {
    let mut storages = BTreeMap::new();
    storages.insert(storage.name.clone(), Arc::new(storage));
    let state = Arc::new(AppState::new(
        "test".into(),
        storages,
        exec(cache.path()),
        None,
        walgit_gitaly::gitlab::Hooks::disabled(),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(walgit_gitaly::serve(
        state.clone(),
        listener,
        std::future::pending(),
    ));
    TestServer {
        url: format!("http://{addr}"),
        state,
        _cache: cache,
    }
}

/// Another server over `server`'s buckets with an empty cache: a wiped cache volume, or a
/// fresh replica. Repositories are only in the object store until something syncs them.
pub async fn cold(server: &TestServer) -> TestServer {
    let cache = tempfile::tempdir().unwrap();
    let mut storages = BTreeMap::new();
    for (name, s) in &server.state.storages {
        let mut cfg = walgit_config(&cache.path().join(name));
        // Production skips the background prefetch for big repositories; never prefetch here,
        // so refs-only syncs stay without packs.
        cfg.wal.prefetch_packs = false;
        storages.insert(
            name.clone(),
            Arc::new(Storage::new(name.clone(), s.store.clone(), cfg)),
        );
    }
    let state = Arc::new(AppState::new(
        "cold".into(),
        storages,
        exec(cache.path()),
        server.state.auth_token.clone(),
        walgit_gitaly::gitlab::Hooks::disabled(),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(walgit_gitaly::serve(
        state.clone(),
        listener,
        std::future::pending(),
    ));
    TestServer {
        url: format!("http://{addr}"),
        state,
        _cache: cache,
    }
}

/// A server whose GitLab hooks are `hooks` (e.g. `Hooks::recording`).
pub async fn start_with_hooks(hooks: walgit_gitaly::gitlab::Hooks) -> TestServer {
    let cache = tempfile::tempdir().unwrap();
    let store = walgit_store::memory::MemoryStore::shared();
    let storage = Storage::new(STORAGE, store, walgit_config(cache.path()));
    let mut storages = BTreeMap::new();
    storages.insert(STORAGE.to_owned(), Arc::new(storage));
    let state = Arc::new(AppState::new(
        "test".into(),
        storages,
        exec(cache.path()),
        None,
        hooks,
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(walgit_gitaly::serve(
        state.clone(),
        listener,
        std::future::pending(),
    ));
    TestServer {
        url: format!("http://{addr}"),
        state,
        _cache: cache,
    }
}

pub fn repo(relative_path: &str) -> Repository {
    Repository {
        storage_name: STORAGE.into(),
        relative_path: relative_path.into(),
        gl_repository: "project-1".into(),
        gl_project_path: "group/project".into(),
        ..Repository::default()
    }
}

/// [`repo`] on `server`'s first storage (the only one, for [`start_storage`] servers).
pub fn repo_on(server: &TestServer, relative_path: &str) -> Repository {
    let mut r = repo(relative_path);
    if let Some(name) = server.state.storages.keys().next() {
        r.storage_name = name.clone();
    }
    r
}

/// A fresh hashed-style relative path.
pub fn hashed_path(seed: &str) -> String {
    use sha2::Digest;
    let hex = hex::encode(sha2::Sha256::digest(seed.as_bytes()));
    format!("@hashed/{}/{}/{hex}.git", &hex[..2], &hex[2..4])
}

/// Create a repository directly through walgit (independent of RepositoryService).
pub async fn create_repo(server: &TestServer, relative_path: &str) {
    let r = server
        .state
        .resolve(Some(&repo_on(server, relative_path)))
        .unwrap();
    r.storage
        .registry
        .create(&r.id, walgit_git::ObjectFormat::Sha1)
        .await
        .unwrap();
}

/// Build history in a plain local repository with `script` (a shell script run in a fresh
/// non-bare repo with deterministic identity/dates), then publish all of its refs and HEAD into
/// the walgit repository at `relative_path` (created if missing). Returns `git show-ref` output
/// of the source repo as (ref, oid) pairs.
pub async fn seed(server: &TestServer, relative_path: &str, script: &str) -> Vec<(String, String)> {
    let work = tempfile::tempdir().unwrap();
    let dir = work.path();
    let sh = format!("set -e\ngit init -q -b main .\n{script}\n");
    let out = std::process::Command::new("sh")
        .arg("-c")
        .arg(&sh)
        .current_dir(dir)
        .env("GIT_AUTHOR_NAME", "Jane Doe")
        .env("GIT_AUTHOR_EMAIL", "jane@example.com")
        .env("GIT_COMMITTER_NAME", "Jane Doe")
        .env("GIT_COMMITTER_EMAIL", "jane@example.com")
        .env("GIT_AUTHOR_DATE", "2024-01-01T00:00:00Z")
        .env("GIT_COMMITTER_DATE", "2024-01-01T00:00:00Z")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("HOME", dir)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "seed script failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let r = server
        .state
        .resolve(Some(&repo_on(server, relative_path)))
        .unwrap();
    if !r.exists().await.unwrap() {
        create_repo(server, relative_path).await;
    }
    let open = r.open().await.unwrap();

    let refs_out = std::process::Command::new("git")
        .args(["show-ref"])
        .current_dir(dir)
        .output()
        .unwrap();
    let refs: Vec<(String, String)> = String::from_utf8_lossy(&refs_out.stdout)
        .lines()
        .filter_map(|l| l.split_once(' '))
        .map(|(oid, name)| (name.to_owned(), oid.to_owned()))
        .collect();
    let head = std::process::Command::new("git")
        .args(["symbolic-ref", "HEAD"])
        .current_dir(dir)
        .output()
        .unwrap();
    let head = String::from_utf8_lossy(&head.stdout).trim().to_owned();

    // Copy every object into a scratch repo and publish.
    let local = open.handle.local().path().to_path_buf();
    let scratch = walgit_gitaly::write::Scratch::new(&server.state.git_dir(&local))
        .await
        .unwrap();
    let pack = std::process::Command::new("sh")
        .arg("-c")
        .arg("git rev-list --objects --all | git pack-objects --stdout -q")
        .current_dir(dir)
        .output()
        .unwrap();
    let mut child = std::process::Command::new("git")
        .args(["index-pack", "--stdin"])
        .stdout(std::process::Stdio::null())
        .env("GIT_DIR", scratch.path())
        .stdin(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    {
        use std::io::Write;
        child.stdin.take().unwrap().write_all(&pack.stdout).unwrap();
    }
    assert!(child.wait().unwrap().success());

    let updates = refs
        .iter()
        .map(|(name, oid)| walgit_gitaly::write::Update {
            name: name.clone(),
            old: None,
            new: oid.clone(),
        })
        .collect();
    let extra = if head.is_empty() {
        vec![]
    } else {
        vec![walgit_gitaly::write::head_update(&head)]
    };
    walgit_gitaly::write::publish(&open, Some(&scratch), updates, extra)
        .await
        .unwrap();
    refs
}

/// Standard fixture: a few commits on main, a feature branch, a lightweight and annotated tag.
pub const BASIC: &str = r#"
echo hello > README.md
mkdir -p dir && echo one > dir/a.txt
git add . && git commit -q -m "Initial commit"
echo two >> dir/a.txt
git add . && git commit -q -m "Second commit" -m "With a body."
git checkout -q -b feature
echo feat > feature.txt
git add . && git commit -q -m "Feature commit"
git checkout -q main
echo three > b.txt
git add . && git commit -q -m "Third commit"
git tag v1.0.0 HEAD~1
git tag -a v1.1.0 -m "Release 1.1.0" HEAD
"#;

/// A store whose deletes take `delay` each (S3 deletes one object per request): widens the
/// window in which a repository removal overlaps other work.
pub struct SlowDeletes {
    pub inner: walgit_store::DynStore,
    pub delay: Duration,
}

#[async_trait::async_trait]
impl walgit_store::ObjectStore for SlowDeletes {
    fn backend(&self) -> &'static str {
        "slow-deletes"
    }
    async fn get(
        &self,
        key: &str,
        opts: walgit_store::GetOptions,
    ) -> walgit_store::Result<walgit_store::GetResult> {
        self.inner.get(key, opts).await
    }
    async fn head(&self, key: &str) -> walgit_store::Result<Option<walgit_store::ObjectMeta>> {
        self.inner.head(key).await
    }
    async fn put(
        &self,
        key: &str,
        body: walgit_store::PutBody,
        opts: walgit_store::PutOptions,
    ) -> walgit_store::Result<walgit_store::ObjectMeta> {
        self.inner.put(key, body, opts).await
    }
    async fn delete(
        &self,
        key: &str,
        if_version: Option<walgit_store::Version>,
    ) -> walgit_store::Result<()> {
        tokio::time::sleep(self.delay).await;
        self.inner.delete(key, if_version).await
    }
    fn list(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> futures::stream::BoxStream<'static, walgit_store::Result<walgit_store::ObjectMeta>> {
        self.inner.list(prefix, start_after)
    }
    async fn list_prefixes(&self, prefix: &str) -> walgit_store::Result<Vec<String>> {
        self.inner.list_prefixes(prefix).await
    }
}
