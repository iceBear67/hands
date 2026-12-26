mod acp;
mod backend;
mod config;
mod left;
mod local_right;
mod mcp_bridge;
mod mcp_left;
mod mcp_right;
mod mux;
mod right;

use anyhow::Result;
use clap::Parser;
use tracing_subscriber::EnvFilter;

use crate::config::{Cli, Command};

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn")),
        )
        .init();

    let cli = Cli::parse();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    let res = rt.block_on(async move {
        match cli.command {
            Command::Left(args) => left::run(args).await,
            Command::Right => right::run().await,
            Command::McpBridge(args) => mcp_bridge::run(args).await,
        }
    });

    // `tokio::io::stdin()` runs a blocking read thread that cannot be cancelled when
    // the remote/SSH side exits while stdin is still open; shut down the runtime
    // without blocking on that thread so the process exits promptly after cleanup.
    rt.shutdown_background();
    res
}
