use anyhow::{Context, Result};
use tokio::io::{AsyncWriteExt, copy};
use tokio::net::UnixStream;

use crate::config::McpBridgeArgs;

pub async fn run(args: McpBridgeArgs) -> Result<()> {
    let mut stream = UnixStream::connect(&args.socket).await.with_context(|| {
        format!(
            "failed to connect mcp-bridge socket {}",
            args.socket.display()
        )
    })?;

    stream
        .write_all(args.route.as_bytes())
        .await
        .context("failed to write route header to socket")?;
    stream
        .write_all(b"\n")
        .await
        .context("failed to write route newline to socket")?;
    stream
        .flush()
        .await
        .context("failed to flush route header to socket")?;

    let (mut sock_r, mut sock_w) = stream.into_split();
    let mut stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();

    let in_task = async {
        let res = copy(&mut stdin, &mut sock_w).await;
        let _ = sock_w.shutdown().await;
        res
    };

    let out_task = async {
        let res = copy(&mut sock_r, &mut stdout).await;
        let _ = stdout.flush().await;
        res
    };

    tokio::select! {
        r = out_task => {
            r.context("mcp-bridge socket-to-stdout copy failed")?;
        }
        r = in_task => {
            r.context("mcp-bridge stdin-to-socket copy failed")?;
        }
    }

    Ok(())
}
