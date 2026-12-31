//! An object store that fails a chosen write in the ways a real one can (see `Fault`).
#![allow(dead_code)]

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use futures::stream::BoxStream;
use walgit_store::{
    DynStore, GetOptions, GetResult, ObjectMeta, ObjectStore, PutBody, PutOptions, StoreError,
    Version,
};

#[derive(Clone, Copy, Debug)]
pub enum Fault {
    LandedThen500,
    LandedThen412,
    NotLanded,
    /// Reported as written, never stored (a store that lies; for testing safety nets).
    Swallowed,
    /// Reported failed at once (a timeout), but the request reaches the bucket later and is
    /// applied then, conditions evaluated at that moment.
    Delayed,
    /// Never answers: the request stays stuck with everything it holds (nothing it would clean
    /// up on failure runs), as when its process is killed.
    Hang,
}

/// How late a `Fault::Delayed` request lands.
pub const DELAY_MS: u64 = 250;

pub const FAULTS: [Fault; 3] = [Fault::LandedThen500, Fault::LandedThen412, Fault::NotLanded];

/// An object store that numbers writes while armed and fails the chosen one.
pub struct Lossy {
    inner: DynStore,
    armed: AtomicBool,
    writes: AtomicUsize,
    target: Mutex<Option<(usize, Fault)>>,
    log: Mutex<Vec<String>>,
}

impl Lossy {
    pub fn new(inner: DynStore) -> Arc<Self> {
        Arc::new(Lossy {
            inner,
            armed: AtomicBool::new(false),
            writes: AtomicUsize::new(0),
            target: Mutex::new(None),
            log: Mutex::new(Vec::new()),
        })
    }

    pub fn arm(&self, target: Option<(usize, Fault)>) {
        *self.target.lock().unwrap() = target;
        self.writes.store(0, Ordering::SeqCst);
        self.log.lock().unwrap().clear();
        self.armed.store(true, Ordering::SeqCst);
    }

    /// How many writes were seen since `arm`.
    pub fn writes_seen(&self) -> usize {
        self.writes.load(Ordering::SeqCst)
    }

    pub fn disarm(&self) -> Vec<String> {
        self.armed.store(false, Ordering::SeqCst);
        self.log.lock().unwrap().clone()
    }

    /// The fault for this write, if it is the chosen one.
    fn next(&self, what: String) -> Option<Fault> {
        if !self.armed.load(Ordering::SeqCst) {
            return None;
        }
        let n = self.writes.fetch_add(1, Ordering::SeqCst);
        self.log.lock().unwrap().push(what);
        match *self.target.lock().unwrap() {
            Some((t, f)) if t == n => Some(f),
            _ => None,
        }
    }
}

fn lost(key: &str) -> StoreError {
    StoreError::Retryable(anyhow::anyhow!("injected: response lost for {key}"))
}

#[async_trait::async_trait]
impl ObjectStore for Lossy {
    fn backend(&self) -> &'static str {
        "lossy"
    }
    async fn get(&self, key: &str, opts: GetOptions) -> walgit_store::Result<GetResult> {
        self.inner.get(key, opts).await
    }
    async fn head(&self, key: &str) -> walgit_store::Result<Option<ObjectMeta>> {
        self.inner.head(key).await
    }
    async fn put(
        &self,
        key: &str,
        body: PutBody,
        opts: PutOptions,
    ) -> walgit_store::Result<ObjectMeta> {
        match self.next(format!("put {key} {:?}", opts.mode)) {
            None => self.inner.put(key, body, opts).await,
            Some(Fault::NotLanded) => Err(lost(key)),
            Some(Fault::Hang) => std::future::pending().await,
            Some(Fault::Delayed) => {
                let (inner, key2) = (self.inner.clone(), key.to_owned());
                tokio::spawn(async move {
                    tokio::time::sleep(std::time::Duration::from_millis(DELAY_MS)).await;
                    let _ = inner.put(&key2, body, opts).await;
                });
                Err(lost(key))
            }
            Some(Fault::Swallowed) => Ok(ObjectMeta {
                key: key.into(),
                size: 0,
                version: Version::new("swallowed"),
            }),
            Some(Fault::LandedThen500) => {
                self.inner.put(key, body, opts).await?;
                Err(lost(key))
            }
            Some(Fault::LandedThen412) => {
                self.inner.put(key, body, opts).await?;
                Err(StoreError::PreconditionFailed {
                    key: key.into(),
                    current: self.inner.head(key).await?.map(|m| m.version),
                })
            }
        }
    }
    async fn delete(&self, key: &str, if_version: Option<Version>) -> walgit_store::Result<()> {
        match self.next(format!("delete {key}")) {
            None => self.inner.delete(key, if_version).await,
            Some(Fault::NotLanded) => Err(lost(key)),
            Some(Fault::Hang) => std::future::pending().await,
            Some(Fault::Delayed) => {
                let (inner, key2) = (self.inner.clone(), key.to_owned());
                tokio::spawn(async move {
                    tokio::time::sleep(std::time::Duration::from_millis(DELAY_MS)).await;
                    let _ = inner.delete(&key2, if_version).await;
                });
                Err(lost(key))
            }
            Some(Fault::Swallowed) => Ok(()),
            Some(Fault::LandedThen500 | Fault::LandedThen412) => {
                self.inner.delete(key, if_version).await?;
                Err(lost(key))
            }
        }
    }
    fn list(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> BoxStream<'static, walgit_store::Result<ObjectMeta>> {
        self.inner.list(prefix, start_after)
    }
    async fn list_prefixes(&self, prefix: &str) -> walgit_store::Result<Vec<String>> {
        self.inner.list_prefixes(prefix).await
    }
}
