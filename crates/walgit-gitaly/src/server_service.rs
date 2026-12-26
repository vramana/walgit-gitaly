//! `gitaly.ServerService`: the health and identity RPCs GitLab calls before anything else.

use gitaly_proto::server_info_response::StorageStatus;
use gitaly_proto::server_service_server::ServerService;
use gitaly_proto::{
    DiskStatisticsRequest, DiskStatisticsResponse, ReadinessCheckRequest, ReadinessCheckResponse,
    ServerInfoRequest, ServerInfoResponse, ServerSignatureRequest, ServerSignatureResponse,
    disk_statistics_response, readiness_check_response,
};
use tonic::{Request, Response, Status};

use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::state::AppState;

pub struct Server {
    storages: Vec<String>,
    /// Storage name → its walgit cache directory (the only local disk a storage uses).
    cache_dirs: Vec<(String, PathBuf)>,
    git_version: String,
}

impl Server {
    pub fn new(state: Arc<AppState>) -> Self {
        Self {
            storages: state.storages.keys().cloned().collect(),
            cache_dirs: state
                .storages
                .iter()
                .map(|(name, s)| (name.clone(), s.walgit.cache.dir.clone()))
                .collect(),
            git_version: state.exec.git.version.clone(),
        }
    }
}

/// `(available, used)` bytes of the filesystem holding `dir`, like Gitaly's `statfs`-based
/// figures (`Bavail * Bsize`, `(Blocks - Bfree) * Bsize`); zeros when it cannot be read.
fn disk_usage(dir: &Path) -> (i64, i64) {
    match rustix::fs::statvfs(dir) {
        Ok(st) => {
            let bsize = st.f_frsize;
            let available = st.f_bavail.saturating_mul(bsize);
            let used = st.f_blocks.saturating_sub(st.f_bfree).saturating_mul(bsize);
            (
                i64::try_from(available).unwrap_or(i64::MAX),
                i64::try_from(used).unwrap_or(i64::MAX),
            )
        }
        Err(e) => {
            tracing::warn!(dir = %dir.display(), error = %e, "statvfs on cache dir failed");
            (0, 0)
        }
    }
}

#[tonic::async_trait]
impl ServerService for Server {
    async fn server_info(
        &self,
        _request: Request<ServerInfoRequest>,
    ) -> Result<Response<ServerInfoResponse>, Status> {
        let storage_statuses = self
            .storages
            .iter()
            .map(|name| StorageStatus {
                storage_name: name.clone(),
                readable: true,
                writeable: true,
                fs_type: "walgit".into(),
                filesystem_id: format!("walgit:{name}"),
                replication_factor: 1,
            })
            .collect();
        Ok(Response::new(ServerInfoResponse {
            server_version: crate::SERVER_VERSION.into(),
            git_version: self.git_version.clone(),
            storage_statuses,
        }))
    }

    async fn disk_statistics(
        &self,
        _request: Request<DiskStatisticsRequest>,
    ) -> Result<Response<DiskStatisticsResponse>, Status> {
        // Object storage has no meaningful "available" figure; what can run out on this host is
        // the walgit cache disk, so that is what GitLab's admin page shows.
        let storage_statuses = self
            .cache_dirs
            .iter()
            .map(|(name, dir)| {
                let (available, used) = disk_usage(dir);
                disk_statistics_response::StorageStatus {
                    storage_name: name.clone(),
                    available,
                    used,
                }
            })
            .collect();
        Ok(Response::new(DiskStatisticsResponse { storage_statuses }))
    }

    async fn readiness_check(
        &self,
        _request: Request<ReadinessCheckRequest>,
    ) -> Result<Response<ReadinessCheckResponse>, Status> {
        Ok(Response::new(ReadinessCheckResponse {
            result: Some(readiness_check_response::Result::OkResponse(
                readiness_check_response::Ok {},
            )),
        }))
    }

    async fn server_signature(
        &self,
        _request: Request<ServerSignatureRequest>,
    ) -> Result<Response<ServerSignatureResponse>, Status> {
        // Empty key = commits created by this server are unsigned.
        Ok(Response::new(ServerSignatureResponse {
            public_key: Vec::new(),
        }))
    }
}
