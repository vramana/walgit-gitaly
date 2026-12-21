use std::path::PathBuf;

use clap::Parser;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;
use walgit_gitaly::Config;

#[derive(Parser)]
#[command(version, about = "Gitaly-compatible gRPC server backed by walgit")]
struct Args {
    /// Path to the TOML config file.
    #[arg(
        long,
        env = "WALGIT_GITALY_CONFIG",
        default_value = "walgit-gitaly.toml"
    )]
    config: PathBuf,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info,tower_http=debug")),
        )
        .init();

    let args = Args::parse();
    let config = Config::load(&args.config)?;
    let listener = TcpListener::bind(config.listen_addr).await?;
    tracing::info!(addr = %config.listen_addr, version = walgit_gitaly::SERVER_VERSION, "listening");

    walgit_gitaly::serve(config, listener, async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await
}
