mod acp;
mod backend;
mod config;
mod left;
mod mcp_bridge;
mod mcp_right;
mod mux;
mod right;

use anyhow::Result;
use clap::Parser;
use tracing_subscriber::EnvFilter;

use crate::config::{Cli, Command};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn")),
        )
        .init();

    let cli = Cli::parse();
    match cli.command {
        Command::Left(args) => left::run(args).await,
        Command::Right => right::run().await,
        Command::McpBridge(args) => mcp_bridge::run(args).await,
    }
}
