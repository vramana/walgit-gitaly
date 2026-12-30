//! A Gitaly-compatible gRPC server backed by walgit.
//!
//! GitLab talks to this process exactly as it would talk to an external Gitaly. Any RPC not
//! implemented returns `UNIMPLEMENTED`, and every call is logged with its full method path so
//! running GitLab against this server shows what is missing (see docs/PLAN.md).

mod analysis_service;
pub mod auth;
mod blob_service;
mod cleanup_service;
pub mod commit_parse;
mod commit_service;
mod commit_service_languages;
mod commit_service_log;
pub mod commit_service_parse;
mod commit_service_tree;
mod commit_service_util;
pub mod config;
mod conflicts_resolve;
mod conflicts_service;
mod diff_service;
pub mod exec;
pub mod git;
pub mod gitlab;
mod internal_gitaly;
mod object_pool_service;
mod operation_common;
mod operation_patch;
mod operation_service;
mod operation_tree;
mod pack_receive;
mod pack_upload;
mod praefect_info_service;
mod ref_service;
pub mod remote_gitaly;
mod remote_service;
pub mod repo_path;
mod repository_import;
mod repository_license;
mod repository_read;
mod repository_replicate;
mod repository_service;
mod repository_util;
mod server_service;
pub mod sidecar;
pub mod sidechannel;
mod smarthttp_service;
mod ssh_service;
pub mod state;
mod verify;
pub mod write;

use std::future::Future;
use std::sync::Arc;

use gitaly_proto::analysis_service_server::AnalysisServiceServer;
use gitaly_proto::blob_service_server::BlobServiceServer;
use gitaly_proto::cleanup_service_server::CleanupServiceServer;
use gitaly_proto::commit_service_server::CommitServiceServer;
use gitaly_proto::conflicts_service_server::ConflictsServiceServer;
use gitaly_proto::diff_service_server::DiffServiceServer;
use gitaly_proto::internal_gitaly_server::InternalGitalyServer;
use gitaly_proto::object_pool_service_server::ObjectPoolServiceServer;
use gitaly_proto::operation_service_server::OperationServiceServer;
use gitaly_proto::praefect_info_service_server::PraefectInfoServiceServer;
use gitaly_proto::ref_service_server::RefServiceServer;
use gitaly_proto::remote_service_server::RemoteServiceServer;
use gitaly_proto::repository_service_server::RepositoryServiceServer;
use gitaly_proto::server_service_server::ServerServiceServer;
use gitaly_proto::smart_http_service_server::SmartHttpServiceServer;
use gitaly_proto::ssh_service_server::SshServiceServer;
use tokio::net::TcpListener;
use tower_http::trace::TraceLayer;

pub use config::Config;
pub use state::AppState;

/// Reported to GitLab as the Gitaly server version.
pub const SERVER_VERSION: &str = concat!(env!("CARGO_PKG_VERSION"), "-walgit");

/// Serve the Gitaly API on an already-bound listener until `shutdown` resolves.
pub async fn serve(
    state: Arc<AppState>,
    listener: TcpListener,
    shutdown: impl Future<Output = ()> + Send,
) -> anyhow::Result<()> {
    let (health_reporter, health) = tonic_health::server::health_reporter();
    health_reporter
        .set_service_status("", tonic_health::ServingStatus::Serving)
        .await;

    tonic::transport::Server::builder()
        .layer(TraceLayer::new_for_grpc())
        .layer(auth::AuthLayer::new(state.auth_token.as_deref()))
        .add_service(health)
        .add_service(ServerServiceServer::new(server_service::Server::new(
            state.clone(),
        )))
        .add_service(RepositoryServiceServer::new(
            repository_service::Service::new(state.clone()),
        ))
        .add_service(RefServiceServer::new(ref_service::Service::new(
            state.clone(),
        )))
        .add_service(CommitServiceServer::new(commit_service::Service::new(
            state.clone(),
        )))
        .add_service(BlobServiceServer::new(blob_service::Service::new(
            state.clone(),
        )))
        .add_service(DiffServiceServer::new(diff_service::Service::new(
            state.clone(),
        )))
        .add_service(OperationServiceServer::new(
            operation_service::Service::new(state.clone()),
        ))
        .add_service(ConflictsServiceServer::new(
            conflicts_service::Service::new(state.clone()),
        ))
        .add_service(SmartHttpServiceServer::new(
            smarthttp_service::Service::new(state.clone()),
        ))
        .add_service(SshServiceServer::new(ssh_service::Service::new(
            state.clone(),
        )))
        .add_service(RemoteServiceServer::new(remote_service::Service::new(
            state.clone(),
        )))
        .add_service(ObjectPoolServiceServer::new(
            object_pool_service::Service::new(state.clone()),
        ))
        .add_service(CleanupServiceServer::new(cleanup_service::Service::new(
            state.clone(),
        )))
        .add_service(AnalysisServiceServer::new(analysis_service::Service::new(
            state.clone(),
        )))
        .add_service(PraefectInfoServiceServer::new(
            praefect_info_service::Service::new(state.clone()),
        ))
        .add_service(InternalGitalyServer::new(internal_gitaly::Service::new(
            state.clone(),
        )))
        .serve_with_incoming_shutdown(sidechannel::incoming(listener), shutdown)
        .await?;
    Ok(())
}
