use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use tokio::io::{AsyncWriteExt, copy, copy_bidirectional};
use tokio::net::UnixListener;
use tokio::process::Command;
use yamux::Mode as YamuxMode;

use crate::mcp_right::{self, RightMcpServer};
use crate::mux::{
    ControlResponse, InitRequest, InitResponse, MuxOpener, StreamHeader, read_json_line,
    read_line_unbuffered, start_mux, write_json_line,
};

struct SocketGuard(PathBuf);

impl Drop for SocketGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

struct DirGuard(Option<PathBuf>);

impl Drop for DirGuard {
    fn drop(&mut self) {
        if let Some(dir) = &self.0 {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

struct ProcessGroupGuard {
    pid: Option<u32>,
}

impl Drop for ProcessGroupGuard {
    fn drop(&mut self) {
        #[cfg(unix)]
        if let Some(pid) = self.pid {
            unsafe {
                libc::kill(-(pid as libc::pid_t), libc::SIGKILL);
            }
        }
    }
}

fn resolve_target_cwd(raw: Option<&str>) -> Result<PathBuf> {
    let Some(raw) = raw.filter(|s| !s.trim().is_empty()) else {
        return std::env::current_dir().context("failed to read remote current directory");
    };

    let expanded = if raw == "~" {
        dirs::home_dir().unwrap_or_else(|| PathBuf::from("/tmp"))
    } else if let Some(rest) = raw.strip_prefix("~/") {
        dirs::home_dir()
            .unwrap_or_else(|| PathBuf::from("/tmp"))
            .join(rest)
    } else {
        PathBuf::from(raw)
    };

    let abs = if expanded.is_absolute() {
        expanded
    } else {
        std::env::current_dir()?.join(expanded)
    };

    Ok(std::fs::canonicalize(&abs).unwrap_or(abs))
}

fn bind_private_socket(path: &Path) -> Result<(UnixListener, SocketGuard)> {
    let _ = std::fs::remove_file(path);
    let listener = UnixListener::bind(path)
        .with_context(|| format!("failed to bind Unix socket {}", path.display()))?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
        .with_context(|| format!("failed to set 0600 permissions on {}", path.display()))?;
    Ok((listener, SocketGuard(path.to_path_buf())))
}

fn spawn_right_uds_router(listener: UnixListener, opener: MuxOpener) {
    tokio::spawn(async move {
        loop {
            let (mut uds, _) = match listener.accept().await {
                Ok(pair) => pair,
                Err(err) => {
                    tracing::debug!("right UDS listener closed: {err}");
                    break;
                }
            };
            let opener = opener.clone();
            tokio::spawn(async move {
                let route_line = match read_line_unbuffered(&mut uds).await {
                    Ok(line) => line,
                    Err(err) => {
                        tracing::error!("failed reading route from right UDS client: {err:#}");
                        return;
                    }
                };
                let Some(route_id) = route_line.strip_prefix("left:") else {
                    tracing::error!("invalid route `{route_line}` on right UDS (expected left:<id>)");
                    return;
                };
                let mut mux_stream = match opener
                    .open_stream(&StreamHeader::McpLeft {
                        route: route_id.to_string(),
                    })
                    .await
                {
                    Ok(s) => s,
                    Err(err) => {
                        tracing::error!(
                            route = route_id,
                            "failed opening mcp_left yamux stream: {err:#}"
                        );
                        return;
                    }
                };
                if let Err(err) = copy_bidirectional(&mut uds, &mut mux_stream).await {
                    tracing::debug!(route = route_id, "mcp_left bridge ended: {err}");
                }
            });
        }
    });
}

pub async fn run() -> Result<()> {
    let io = tokio::io::join(tokio::io::stdin(), tokio::io::stdout());
    let mut mux = start_mux(io, YamuxMode::Server);

    let mut ctrl_stream = mux
        .inbound
        .recv()
        .await
        .ok_or_else(|| anyhow!("yamux connection closed before control handshake"))?;

    let header: StreamHeader = read_json_line(&mut ctrl_stream).await?;
    if !matches!(header, StreamHeader::Control) {
        bail!("expected control stream header first, got {header:?}");
    }

    let init_req: InitRequest = read_json_line(&mut ctrl_stream).await?;
    let remote_bin = std::env::current_exe()
        .context("failed to determine right-hand executable path")?
        .to_string_lossy()
        .to_string();

    match init_req {
        InitRequest::Local {
            server_name,
            remote_cwd,
            tools,
            shell,
        } => {
            let resolved_cwd = resolve_target_cwd(remote_cwd.as_deref())?;
            let resp = ControlResponse::Ok(InitResponse {
                remote_bin,
                remote_socket: None,
                resolved_cwd: resolved_cwd.to_string_lossy().to_string(),
            });
            write_json_line(&mut ctrl_stream, &resp).await?;
            let _ = ctrl_stream.shutdown().await;

            let server = RightMcpServer::new(server_name, resolved_cwd, shell, tools);
            while let Some(mut stream) = mux.inbound.recv().await {
                let server = server.clone();
                tokio::spawn(async move {
                    match read_json_line::<_, StreamHeader>(&mut stream).await {
                        Ok(StreamHeader::McpRight) => {
                            if let Err(err) = mcp_right::serve_stream(server, stream).await {
                                tracing::debug!("mcp_right stream finished with error: {err:#}");
                            }
                        }
                        Ok(other) => {
                            tracing::error!("unexpected stream header in local mode: {other:?}");
                        }
                        Err(err) => {
                            tracing::debug!("failed reading inbound stream header: {err:#}");
                        }
                    }
                });
            }
            Ok(())
        }
        InitRequest::Remote {
            command,
            args,
            env,
            cwd,
            attach_dir,
        } => {
            let _attach_guard = DirGuard(attach_dir.map(PathBuf::from));
            let resolved_cwd = match resolve_target_cwd(cwd.as_deref()) {
                Ok(p) => p,
                Err(err) => {
                    let _ = write_json_line(
                        &mut ctrl_stream,
                        &ControlResponse::Error {
                            message: format!("{err:#}"),
                        },
                    )
                    .await;
                    return Err(err);
                }
            };

            let sock_path = PathBuf::from(format!("/tmp/hand-right-{}.sock", std::process::id()));
            let (listener, _sock_guard) = match bind_private_socket(&sock_path) {
                Ok(pair) => pair,
                Err(err) => {
                    let _ = write_json_line(
                        &mut ctrl_stream,
                        &ControlResponse::Error {
                            message: format!("{err:#}"),
                        },
                    )
                    .await;
                    return Err(err);
                }
            };

            let mut cmd = Command::new(&command);
            cmd.args(&args)
                .current_dir(&resolved_cwd)
                .envs(env)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::inherit())
                .kill_on_drop(true);
            #[cfg(unix)]
            cmd.process_group(0);

            let mut child = match cmd.spawn() {
                Ok(c) => c,
                Err(err) => {
                    let msg = format!(
                        "failed to spawn remote agent `{command}` in {}: {err}",
                        resolved_cwd.display()
                    );
                    let _ = write_json_line(
                        &mut ctrl_stream,
                        &ControlResponse::Error {
                            message: msg.clone(),
                        },
                    )
                    .await;
                    bail!("{msg}");
                }
            };

            let _pg_guard = ProcessGroupGuard { pid: child.id() };
            let mut agent_stdin = child.stdin.take().expect("agent stdin piped");
            let mut agent_stdout = child.stdout.take().expect("agent stdout piped");

            spawn_right_uds_router(listener, mux.opener.clone());

            let resp = ControlResponse::Ok(InitResponse {
                remote_bin,
                remote_socket: Some(sock_path.to_string_lossy().to_string()),
                resolved_cwd: resolved_cwd.to_string_lossy().to_string(),
            });
            write_json_line(&mut ctrl_stream, &resp).await?;
            let _ = ctrl_stream.shutdown().await;

            // Wait for the ACP stream from left hand.
            let acp_stream = loop {
                let Some(mut stream) = mux.inbound.recv().await else {
                    return Ok(());
                };
                match read_json_line::<_, StreamHeader>(&mut stream).await {
                    Ok(StreamHeader::Acp) => break stream,
                    Ok(other) => {
                        tracing::error!("unexpected stream header in remote mode: {other:?}");
                    }
                    Err(err) => {
                        tracing::error!("failed reading inbound stream header: {err:#}");
                    }
                }
            };

            let (mut acp_r, mut acp_w) = tokio::io::split(acp_stream);
            let to_agent = async {
                let res = copy(&mut acp_r, &mut agent_stdin).await;
                let _ = agent_stdin.shutdown().await;
                res
            };
            let from_agent = async {
                let res = copy(&mut agent_stdout, &mut acp_w).await;
                let _ = acp_w.shutdown().await;
                res
            };

            let exit_res: Result<()> = tokio::select! {
                _ = to_agent => Ok(()),
                res = from_agent => {
                    if let Err(err) = res {
                        Err(anyhow!("failed forwarding remote agent `{command}` stdout: {err}"))
                    } else {
                        match tokio::time::timeout(Duration::from_secs(2), child.wait()).await {
                            Ok(Ok(status)) if !status.success() => {
                                Err(anyhow!("remote agent `{command}` exited unexpectedly ({status})"))
                            }
                            Ok(Ok(_)) => {
                                Err(anyhow!("remote agent `{command}` closed stdout unexpectedly"))
                            }
                            Ok(Err(err)) => {
                                Err(anyhow!("failed waiting for remote agent `{command}`: {err}"))
                            }
                            Err(_) => {
                                Err(anyhow!("remote agent `{command}` closed stdout unexpectedly"))
                            }
                        }
                    }
                }
                status = child.wait() => {
                    match status {
                        Ok(s) if !s.success() => {
                            Err(anyhow!("remote agent `{command}` exited unexpectedly ({s})"))
                        }
                        Ok(_) => {
                            Err(anyhow!("remote agent `{command}` exited unexpectedly (status 0)"))
                        }
                        Err(err) => {
                            Err(anyhow!("failed waiting for remote agent `{command}`: {err}"))
                        }
                    }
                }
                _ = async {
                    while mux.inbound.recv().await.is_some() {}
                } => Ok(()),
            };

            let _ = child.kill().await;
            exit_res
        }
    }
}
