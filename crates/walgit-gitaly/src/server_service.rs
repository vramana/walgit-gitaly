//! `gitaly.ServerService`: the health and identity RPCs GitLab calls before anything else.

use gitaly_proto::server_info_response::StorageStatus;
use gitaly_proto::server_service_server::ServerService;
use gitaly_proto::{
    DiskStatisticsRequest, DiskStatisticsResponse, ReadinessCheckRequest, ReadinessCheckResponse,
    ServerInfoRequest, ServerInfoResponse, ServerSignatureRequest, ServerSignatureResponse,
    disk_statistics_response, readiness_check_response,
};
use tonic::{Request, Response, Status};

use crate::config::Config;

pub struct Server {
    storages: Vec<String>,
    git_version: String,
}

impl Server {
    pub fn new(config: &Config) -> Self {
        Self {
            storages: config.storages.iter().map(|s| s.name.clone()).collect(),
            git_version: detect_git_version(),
        }
    }
}

/// `git version 2.47.1` -> `2.47.1`; empty if git is missing.
fn detect_git_version() -> String {
    std::process::Command::new("git")
        .arg("--version")
        .output()
        .ok()
        .and_then(|out| String::from_utf8(out.stdout).ok())
        .and_then(|s| s.trim().strip_prefix("git version ").map(str::to_owned))
        .unwrap_or_default()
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
        // Object storage has no meaningful "available" figure; report zeros until we
        // decide what GitLab's admin page should show (bucket usage? cache disk?).
        let storage_statuses = self
            .storages
            .iter()
            .map(|name| disk_statistics_response::StorageStatus {
                storage_name: name.clone(),
                available: 0,
                used: 0,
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
