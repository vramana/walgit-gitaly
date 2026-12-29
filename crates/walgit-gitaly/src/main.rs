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

fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let config = Config::load(&args.config)?;

    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::new(&config.log_filter))
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stdout()))
        .init();

    // walgit records a writer identity in every manifest and lease. It reads it once from the
    // environment, so set it from the config before anything (any thread) can read it.
    let identity = format!("{}/{}", config.instance_name, std::process::id());
    // SAFETY: single-threaded here: the async runtime and every other thread start below.
    unsafe {
        std::env::set_var("WALGIT_INSTANCE_NAME", &config.instance_name);
        std::env::set_var("WALGIT_INSTANCE_ID", std::process::id().to_string());
    }
    anyhow::ensure!(
        walgit_store::coord::instance_id() == identity,
        "walgit instance identity was fixed before configuration"
    );

    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(run(config, identity))
}

async fn run(config: Config, identity: String) -> anyhow::Result<()> {
    let listener = TcpListener::bind(config.listen_addr).await?;
    let state = std::sync::Arc::new(walgit_gitaly::AppState::from_config(&config).await?);
    tracing::info!(
        addr = %config.listen_addr,
        version = walgit_gitaly::SERVER_VERSION,
        instance = %identity,
        git = %state.exec.git_bin.display(),
        git_version = %state.exec.git.version,
        scratch_dir = %state.exec.scratch_dir.display(),
        "listening"
    );
    walgit_gitaly::serve(state, listener, async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await
}
