//! A Gitaly-compatible gRPC server backed by walgit.
//!
//! GitLab talks to this process exactly as it would talk to an external Gitaly. Services are
//! added one at a time; any RPC not registered here returns `UNIMPLEMENTED`, and every call is
//! logged with its full method path so running GitLab against this server shows what to build
//! next (see docs/PLAN.md).

pub mod config;
mod server_service;

use std::future::Future;

use gitaly_proto::server_service_server::ServerServiceServer;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tower_http::trace::TraceLayer;

pub use config::Config;

/// Reported to GitLab as the Gitaly server version.
pub const SERVER_VERSION: &str = concat!(env!("CARGO_PKG_VERSION"), "-walgit");

/// Serve the Gitaly API on an already-bound listener until `shutdown` resolves.
pub async fn serve(
    config: Config,
    listener: TcpListener,
    shutdown: impl Future<Output = ()> + Send,
) -> anyhow::Result<()> {
    tonic::transport::Server::builder()
        .layer(TraceLayer::new_for_grpc())
        .add_service(ServerServiceServer::new(server_service::Server::new(
            &config,
        )))
        .serve_with_incoming_shutdown(TcpListenerStream::new(listener), shutdown)
        .await?;
    Ok(())
}
