//! `gitaly.InternalGitaly`: storage-wide walks.
//!
//! The only RPC the GitLab inventory lists is `ScanPoolMetadata` (the `gitlab:pool_repositories`
//! rake tasks; the Ruby client actually fails before sending it, see docs/RPC_INVENTORY.md).
//! It is implemented together with `WalkRepos`, which it is built on in Gitaly:
//!
//! * `WalkRepos` lists the storage's walgit repositories (`Registry::list`) and maps each id
//!   back to the relative path GitLab used: `<kind>/<hex><suffix>` →
//!   `@<kind>/<hex[0..2]>/<hex[2..4]>/<hex><suffix>.git` (`@hashed`, `@pools`, `@snippets`, …).
//!   Ids of the form `path/<sha256(relative_path)>` (legacy or non-hashed paths) cannot be
//!   reversed and are skipped. `modification_time` is the manifest's `updated_at` (the last
//!   published change), the closest analogue of a directory mtime.
//! * `ScanPoolMetadata` reports, for every listed repository linked to an object pool (see
//!   `object_pool_service`), the member's relative path and the pool's.
//!
//! `StorePoolMetadata`, `ListPoolMetadata` and `ListPoolUpstreams` (Gitaly-internal pool
//! bookkeeping) stay `UNIMPLEMENTED`.

use std::sync::Arc;

use gitaly_proto::internal_gitaly_server::InternalGitaly;
use gitaly_proto::{
    ScanPoolMetadataRequest, ScanPoolMetadataResponse, WalkReposRequest, WalkReposResponse,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::codegen::BoxStream;
use tonic::{Request, Response, Status};
use walgit_git::RepoId;
use walgit_store::Prefixed;

use crate::state::{AppState, Storage, wal_status};

pub struct Service {
    state: Arc<AppState>,
}

impl Service {
    pub fn new(state: Arc<AppState>) -> Self {
        Self { state }
    }
}

/// The relative path GitLab used for `id`, when the mapping in `repo_path` can be reversed.
pub fn relative_path(id: &RepoId) -> Option<String> {
    if id.owner() == "path" {
        return None;
    }
    let name = id.name();
    let (a, b) = (name.get(..2)?, name.get(2..4)?);
    if !name.bytes().take(4).all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    Some(format!("@{}/{a}/{b}/{name}.git", id.owner()))
}

/// Listed repositories of `storage` with a reversible relative path.
async fn walk(storage: &Storage) -> Result<Vec<(RepoId, String)>, Status> {
    let ids = storage.registry.list().await.map_err(wal_status)?;
    Ok(ids
        .into_iter()
        .filter_map(|id| {
            let path = relative_path(&id);
            if path.is_none() {
                tracing::debug!(repo = %id, "skipping repository without a reversible path");
            }
            Some(id.clone()).zip(path)
        })
        .collect())
}

#[tonic::async_trait]
impl InternalGitaly for Service {
    async fn walk_repos(
        &self,
        request: Request<WalkReposRequest>,
    ) -> Result<Response<BoxStream<WalkReposResponse>>, Status> {
        let req = request.into_inner();
        let storage = self.state.storage(&req.storage_name)?.clone();
        let (tx, rx) = mpsc::channel(16);
        tokio::spawn(async move {
            let repos = match walk(&storage).await {
                Ok(r) => r,
                Err(e) => {
                    let _ = tx.send(Err(e)).await;
                    return;
                }
            };
            for (id, relative_path) in repos {
                let prefixed = Prefixed::new(storage.store.clone(), id.store_prefix());
                let manifest = walgit_store::coord::get_message::<walgit_proto::v1::Manifest>(
                    &prefixed,
                    walgit_proto::keys::MANIFEST,
                )
                .await;
                let modification_time = match manifest {
                    Ok(Some((_, m))) if !m.pending_create && !m.removed => m.updated_at,
                    // Deleted since the listing, or a create that has not finished.
                    Ok(_) => continue,
                    Err(e) => {
                        let _ = tx
                            .send(Err(Status::internal(format!("reading manifest: {e}"))))
                            .await;
                        return;
                    }
                };
                let msg = WalkReposResponse {
                    relative_path,
                    modification_time,
                };
                if tx.send(Ok(msg)).await.is_err() {
                    return;
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn scan_pool_metadata(
        &self,
        request: Request<ScanPoolMetadataRequest>,
    ) -> Result<Response<BoxStream<ScanPoolMetadataResponse>>, Status> {
        let req = request.into_inner();
        let storage = self
            .state
            .storage(&req.storage_name)
            .map_err(|e| Status::invalid_argument(format!("get storage: {}", e.message())))?
            .clone();
        let (tx, rx) = mpsc::channel(16);
        tokio::spawn(async move {
            let repos = match walk(&storage).await {
                Ok(r) => r,
                Err(e) => {
                    let _ = tx.send(Err(e)).await;
                    return;
                }
            };
            for (id, relative_path) in repos {
                // The repository's own objects (its incarnation's subtree, for newer ones).
                let root = Prefixed::new(storage.store.clone(), id.store_prefix());
                let prefixed = match walgit_store::coord::get_message::<walgit_proto::v1::Manifest>(
                    &root,
                    walgit_proto::keys::MANIFEST,
                )
                .await
                {
                    Ok(Some((_, m))) if !m.pending_create && !m.removed => {
                        walgit_wal::repo_store(&storage.store, &id, &m)
                    }
                    _ => continue,
                };
                let link = walgit_store::ObjectStoreExt::get_bytes(
                    &prefixed,
                    crate::object_pool_service::POOL_LINK_KEY,
                )
                .await;
                let pool_disk_path = match link {
                    Ok(Some((_, body))) => String::from_utf8_lossy(&body).trim().to_owned(),
                    Ok(None) => continue,
                    Err(e) => {
                        let _ = tx
                            .send(Err(Status::internal(format!("reading pool link: {e}"))))
                            .await;
                        return;
                    }
                };
                if pool_disk_path.is_empty() {
                    continue;
                }
                let msg = ScanPoolMetadataResponse {
                    relative_path,
                    pool_disk_path,
                    is_upstream: false,
                };
                if tx.send(Ok(msg)).await.is_err() {
                    return;
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::repo_path::repo_id;

    #[test]
    fn reverses_hashed_paths() {
        let hex = "6b86b273ff34fce19d6b804eff5a3f5747ada4eaa22f1d49c01e52ddb7875b4b";
        for p in [
            format!("@hashed/6b/86/{hex}.git"),
            format!("@hashed/6b/86/{hex}.wiki.git"),
            format!("@pools/6b/86/{hex}.git"),
            format!("@snippets/6b/86/{hex}.git"),
        ] {
            assert_eq!(relative_path(&repo_id(&p).unwrap()).as_deref(), Some(&*p));
        }
        assert_eq!(relative_path(&repo_id("group/project.git").unwrap()), None);
    }
}
