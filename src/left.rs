use std::collections::HashMap;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::str::FromStr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use agent_client_protocol_schema::v1::{HttpHeader, McpServer, McpServerHttp, McpServerSse, McpServerStdio};
use anyhow::{Context, Result, anyhow, bail};
use futures::StreamExt;
use http::{HeaderName, HeaderValue};
use rmcp::RoleClient;
use rmcp::RoleServer;
use rmcp::transport::async_rw::AsyncRwTransport;
use rmcp::transport::streamable_http_client::{
    StreamableHttpClientTransport, StreamableHttpClientTransportConfig,
};
use rmcp::transport::Transport;
use sse_stream::SseByteStream;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader, copy_bidirectional};
use tokio::net::UnixListener;
use tokio::process::Command;
use tokio::sync::oneshot;
use yamux::Mode as YamuxMode;

use crate::acp::{AcpProxyExit, AcpProxyMode, LeftMcpEntry, LeftMcpRegistry, run_acp_proxy};
use crate::backend::{ResolvedAttachment, connect_backend, ensure_right_hand};
use crate::config::{LeftArgs, Mode, load_left_config};
use crate::mcp_left::{self, LeftHandMcpServer};
use crate::mux::{
    ControlResponse, InitRequest, MuxOpener, MuxStream, StreamHeader, read_json_line,
    read_line_unbuffered, start_mux, write_json_line,
};

struct SocketGuard(PathBuf);

impl Drop for SocketGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn bind_private_socket(path: &Path) -> Result<(UnixListener, SocketGuard)> {
    let _ = std::fs::remove_file(path);
    let listener = UnixListener::bind(path)
        .with_context(|| format!("failed to bind Unix socket {}", path.display()))?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
        .with_context(|| format!("failed to set 0600 permissions on {}", path.display()))?;
    Ok((listener, SocketGuard(path.to_path_buf())))
}

fn spawn_left_uds_router(listener: UnixListener, opener: MuxOpener) {
    tokio::spawn(async move {
        loop {
            let (mut uds, _) = match listener.accept().await {
                Ok(pair) => pair,
                Err(err) => {
                    tracing::debug!("left UDS listener closed: {err}");
                    break;
                }
            };
            let opener = opener.clone();
            tokio::spawn(async move {
                let route_line = match read_line_unbuffered(&mut uds).await {
                    Ok(line) => line,
                    Err(err) => {
                        tracing::error!("failed reading route from left UDS client: {err:#}");
                        return;
                    }
                };
                if route_line != "right" {
                    tracing::error!("unexpected route `{route_line}` on left UDS (expected `right`)");
                    return;
                }
                let mut mux_stream = match opener.open_stream(&StreamHeader::McpRight).await {
                    Ok(s) => s,
                    Err(err) => {
                        tracing::error!("failed opening mcp_right yamux stream: {err:#}");
                        return;
                    }
                };
                if let Err(err) = copy_bidirectional(&mut uds, &mut mux_stream).await {
                    tracing::debug!("mcp_right bridge ended: {err}");
                }
            });
        }
    });
}

pub(crate) fn parse_headers(headers: &[HttpHeader]) -> Result<HashMap<HeaderName, HeaderValue>> {
    let mut map = HashMap::with_capacity(headers.len());
    for h in headers {
        let name = HeaderName::from_str(&h.name)
            .with_context(|| format!("invalid HTTP header name `{}`", h.name))?;
        let val = HeaderValue::from_str(&h.value)
            .with_context(|| format!("invalid HTTP header value for `{}`", h.name))?;
        map.insert(name, val);
    }
    Ok(map)
}

async fn bridge_host_mcp_stdio(cfg: McpServerStdio, mut stream: MuxStream) -> Result<()> {
    let mut cmd = Command::new(&cfg.command);
    cmd.args(&cfg.args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    for env in &cfg.env {
        cmd.env(&env.name, &env.value);
    }

    let mut child = cmd.spawn().with_context(|| {
        format!(
            "failed to spawn host stdio MCP server `{}` ({})",
            cfg.name,
            cfg.command.display()
        )
    })?;

    let stdin = child.stdin.take().expect("mcp stdio stdin piped");
    let stdout = child.stdout.take().expect("mcp stdio stdout piped");
    let mut child_io = tokio::io::join(stdout, stdin);

    let _ = copy_bidirectional(&mut stream, &mut child_io).await;
    let _ = child.kill().await;
    Ok(())
}

async fn bridge_host_mcp_http(cfg: McpServerHttp, stream: MuxStream) -> Result<()> {
    let custom_headers = parse_headers(&cfg.headers)?;
    let http_cfg = StreamableHttpClientTransportConfig::with_uri(cfg.url.clone())
        .custom_headers(custom_headers);
    let mut client_transport = StreamableHttpClientTransport::from_config(http_cfg);

    let (r, w) = tokio::io::split(stream);
    let mut server_transport = AsyncRwTransport::<RoleServer, _, _>::new(r, w);

    loop {
        tokio::select! {
            from_agent = Transport::<RoleServer>::receive(&mut server_transport) => {
                match from_agent {
                    Some(client_msg) => {
                        let send_fut = Transport::<RoleClient>::send(&mut client_transport, client_msg);
                        tokio::spawn(async move {
                            if let Err(err) = send_fut.await {
                                tracing::error!("failed forwarding MCP message to HTTP server: {err}");
                            }
                        });
                    }
                    None => break,
                }
            }
            from_http = Transport::<RoleClient>::receive(&mut client_transport) => {
                match from_http {
                    Some(server_msg) => {
                        let send_fut = Transport::<RoleServer>::send(&mut server_transport, server_msg);
                        if let Err(err) = send_fut.await {
                            tracing::debug!("failed writing MCP response back to remote agent: {err}");
                            break;
                        }
                    }
                    None => break,
                }
            }
        }
    }

    let _ = Transport::<RoleClient>::close(&mut client_transport).await;
    let _ = Transport::<RoleServer>::close(&mut server_transport).await;
    Ok(())
}

pub(crate) async fn bridge_host_mcp_sse<S>(cfg: McpServerSse, stream: S) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let headers = parse_headers(&cfg.headers)?;
    let client = reqwest::Client::new();

    let mut req = client
        .get(&cfg.url)
        .header(reqwest::header::ACCEPT, "text/event-stream");
    for (k, v) in &headers {
        req = req.header(k, v);
    }

    let resp = req
        .send()
        .await
        .with_context(|| format!("failed connecting to host SSE MCP server `{}`", cfg.url))?
        .error_for_status()
        .with_context(|| format!("host SSE MCP server `{}` returned HTTP error", cfg.url))?;

    let mut sse = SseByteStream::new(resp.bytes_stream());
    let base_url = reqwest::Url::parse(&cfg.url)
        .with_context(|| format!("invalid SSE MCP server URL `{}`", cfg.url))?;

    let post_url = loop {
        let Some(item) = sse.next().await else {
            bail!("SSE stream from `{}` closed before sending `endpoint` event", cfg.url);
        };
        let event = item.context("SSE decode error while waiting for endpoint event")?;
        if event.event.as_deref() == Some("endpoint") {
            let endpoint_data = event
                .data
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| anyhow!("empty `endpoint` event from SSE MCP server"))?;
            break base_url
                .join(endpoint_data)
                .with_context(|| format!("failed resolving SSE endpoint `{endpoint_data}`"))?;
        }
    };

    let (r, mut w) = tokio::io::split(stream);
    let mut reader = BufReader::new(r);

    let post_client = client.clone();
    let post_headers = headers.clone();
    let agent_to_sse = async {
        let mut line = String::new();
        loop {
            line.clear();
            let n = reader.read_line(&mut line).await?;
            if n == 0 {
                return Ok::<(), anyhow::Error>(());
            }
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let mut post = post_client
                .post(post_url.clone())
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(trimmed.to_string());
            for (k, v) in &post_headers {
                post = post.header(k, v);
            }
            let res = post.send().await.with_context(|| {
                format!("failed posting JSON-RPC message to SSE endpoint `{post_url}`")
            })?;
            if !res.status().is_success() {
                let status = res.status();
                let body = res.text().await.unwrap_or_default();
                bail!("SSE endpoint `{post_url}` returned {status}: {body}");
            }
        }
    };

    let sse_to_agent = async {
        while let Some(item) = sse.next().await {
            let event = item.context("SSE decode error")?;
            let is_message = matches!(event.event.as_deref(), None | Some("message"));
            if !is_message {
                continue;
            }
            if let Some(data) = event.data {
                let trimmed = data.trim();
                if trimmed.is_empty() {
                    continue;
                }
                w.write_all(trimmed.as_bytes()).await?;
                w.write_all(b"\n").await?;
                w.flush().await?;
            }
        }
        Ok::<(), anyhow::Error>(())
    };

    tokio::select! {
        res = agent_to_sse => res,
        res = sse_to_agent => res,
    }
}

async fn handle_host_mcp_stream(registry: LeftMcpRegistry, mut stream: MuxStream) {
    let header = match read_json_line::<_, StreamHeader>(&mut stream).await {
        Ok(h) => h,
        Err(err) => {
            tracing::error!("failed reading inbound stream header on left hand: {err:#}");
            return;
        }
    };

    let StreamHeader::McpLeft { route } = header else {
        tracing::error!("unexpected inbound stream header on left hand: {header:?}");
        return;
    };

    let Some(entry) = registry.get(&route) else {
        tracing::error!(route = %route, "unknown host MCP route requested by right hand");
        return;
    };

    let result = match entry {
        LeftMcpEntry::Host(server) => match server {
            McpServer::Stdio(cfg) => bridge_host_mcp_stdio(cfg, stream).await,
            McpServer::Http(cfg) => bridge_host_mcp_http(cfg, stream).await,
            McpServer::Sse(cfg) => bridge_host_mcp_sse(cfg, stream).await,
            other => Err(anyhow!("unsupported host MCP server transport: {other:?}")),
        },
        LeftMcpEntry::Hand {
            server_name,
            host_servers,
        } => {
            let server = LeftHandMcpServer::new(server_name, host_servers);
            mcp_left::serve_stream(server, stream).await
        }
    };

    if let Err(err) = result {
        tracing::error!(route = %route, "host MCP bridge failed: {err:#}");
    }
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

fn format_attached_files_prompt(attachments: &[ResolvedAttachment]) -> Option<String> {
    if attachments.is_empty() {
        return None;
    }
    let mut text = String::from(
        "Attached files and directories for this session (accessible directly on the filesystem):\n",
    );
    for item in attachments {
        let kind = if item.is_dir { "directory" } else { "file" };
        text.push_str("- [");
        text.push_str(kind);
        text.push_str("] ");
        text.push_str(&item.path);
        text.push('\n');
    }
    Some(text)
}

async fn drain_remote_stderr(stderr_task: tokio::task::JoinHandle<()>) {
    let _ = tokio::time::timeout(Duration::from_millis(200), stderr_task).await;
}

async fn recv_right_closed(
    right_closed: &mut oneshot::Receiver<anyhow::Error>,
    wait: Duration,
) -> Option<anyhow::Error> {
    tokio::time::timeout(wait, right_closed)
        .await
        .ok()
        .and_then(|r| r.ok())
}

async fn wait_remote_disconnect(
    mux_closed: &mut oneshot::Receiver<Result<()>>,
    right_closed: &mut oneshot::Receiver<anyhow::Error>,
) -> anyhow::Error {
    tokio::select! {
        res = &mut *right_closed => match res {
            Ok(err) => err,
            Err(_) => anyhow!("remote backend stream closed unexpectedly"),
        },
        res = &mut *mux_closed => {
            if let Some(err) = recv_right_closed(right_closed, Duration::from_millis(500)).await {
                return err;
            }
            match res {
                Ok(Err(err)) => err.context("multiplexed connection to remote hand failed"),
                Ok(Ok(())) => anyhow!("multiplexed connection to remote hand closed unexpectedly"),
                Err(_) => anyhow!("multiplexed connection driver stopped unexpectedly"),
            }
        }
    }
}

async fn describe_local_agent_exit(
    command: &str,
    child: &mut tokio::process::Child,
) -> anyhow::Error {
    match tokio::time::timeout(Duration::from_secs(2), child.wait()).await {
        Ok(Ok(status)) => anyhow!("local agent `{command}` exited unexpectedly ({status})"),
        Ok(Err(err)) => anyhow!("local agent `{command}` closed stdout and wait failed: {err}"),
        Err(_) => anyhow!("local agent `{command}` closed stdout unexpectedly"),
    }
}

pub async fn run(args: LeftArgs) -> Result<()> {
    let cfg = load_left_config(&args)?;

    let backend = connect_backend(&cfg.backend).await?;
    let remote_bin_path = ensure_right_hand(backend.as_ref(), &cfg.provision).await?;

    let (resolved_attachments, remote_attach_dir) = match cfg.mode {
        Mode::Local => {
            let list = cfg
                .attachments
                .iter()
                .map(|a| ResolvedAttachment {
                    path: a.local_path.to_string_lossy().to_string(),
                    is_dir: a.is_dir,
                })
                .collect();
            (list, None)
        }
        Mode::Remote => {
            if cfg.attachments.is_empty() {
                (Vec::new(), None)
            } else {
                let nanos = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .expect("system clock before UNIX_EPOCH")
                    .as_nanos();
                let dir = format!("/tmp/bb-hands-attach-{}-{nanos:x}", std::process::id());
                let uploaded = backend
                    .upload_attachments(&cfg.attachments, &dir)
                    .await
                    .context("failed to upload attached files to remote host")?;
                (uploaded, Some(dir))
            }
        }
    };
    let attached_prompt = format_attached_files_prompt(&resolved_attachments);

    let right_stream = backend.spawn_right(&remote_bin_path).await?;
    let mut right_closed = right_stream.closed;

    // Forward remote right-hand stderr to local stderr with [right] prefix.
    let stderr_reader = right_stream.stderr;
    let stderr_task = tokio::spawn(async move {
        let mut reader = BufReader::new(stderr_reader);
        let mut line = String::new();
        loop {
            line.clear();
            match reader.read_line(&mut line).await {
                Ok(0) | Err(_) => break,
                Ok(_) => {
                    let trimmed = line.trim_end_matches(['\r', '\n']);
                    eprintln!("[right] {trimmed}");
                }
            }
        }
    });

    let mut mux = start_mux(right_stream.io, YamuxMode::Client);

    let init_req = match cfg.mode {
        Mode::Local => InitRequest::Local {
            server_name: cfg.remote_mcp.server_name.clone(),
            remote_cwd: cfg.agent.cwd.clone(),
            tools: cfg.remote_mcp.tools.clone(),
            shell: cfg.remote_mcp.shell.clone(),
        },
        Mode::Remote => InitRequest::Remote {
            command: cfg.agent.command.clone(),
            args: cfg.agent.args.clone(),
            env: cfg.agent.env.clone(),
            cwd: cfg.agent.cwd.clone(),
            attach_dir: remote_attach_dir,
        },
    };

    let ctrl_resp: ControlResponse = match async {
        let mut ctrl_stream = mux
            .opener
            .open_stream(&StreamHeader::Control)
            .await
            .context("failed to open control stream to right hand")?;
        write_json_line(&mut ctrl_stream, &init_req).await?;
        let resp: ControlResponse = read_json_line(&mut ctrl_stream)
            .await
            .context("failed reading control response from right hand")?;
        let _ = ctrl_stream.shutdown().await;
        Ok::<_, anyhow::Error>(resp)
    }
    .await
    {
        Ok(resp) => resp,
        Err(err) => {
            let err =
                match recv_right_closed(&mut right_closed, Duration::from_millis(500)).await {
                    Some(cause) => err.context(format!("{cause:#}")),
                    None => err,
                };
            drain_remote_stderr(stderr_task).await;
            return Err(err);
        }
    };

    let init_resp = match ctrl_resp {
        ControlResponse::Ok(resp) => resp,
        ControlResponse::Error { message } => {
            drain_remote_stderr(stderr_task).await;
            bail!("right hand initialization failed: {message}");
        }
    };

    match cfg.mode {
        Mode::Local => {
            let sock_path = PathBuf::from(format!("/tmp/hand-left-{}.sock", std::process::id()));
            let (listener, _sock_guard) = bind_private_socket(&sock_path)?;
            spawn_left_uds_router(listener, mux.opener.clone());

            let local_exe = std::env::current_exe()
                .context("failed to determine local hand executable path")?;

            let mut cmd = Command::new(&cfg.agent.command);
            cmd.args(&cfg.agent.args)
                .envs(cfg.agent.env.iter().map(|(k, v)| (k, v)))
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::inherit())
                .kill_on_drop(true);

            let mut child = cmd.spawn().with_context(|| {
                format!("failed to spawn local agent `{}`", cfg.agent.command)
            })?;

            let agent_stdin = child.stdin.take().expect("local agent stdin piped");
            let agent_stdout = child.stdout.take().expect("local agent stdout piped");

            let proxy = run_acp_proxy(
                tokio::io::stdin(),
                tokio::io::stdout(),
                agent_stdout,
                agent_stdin,
                cfg.agent.strip_client_capabilities,
                attached_prompt,
                AcpProxyMode::Local {
                    local_exe,
                    left_socket: sock_path.to_string_lossy().to_string(),
                    remote_server_name: cfg.remote_mcp.server_name,
                },
            );

            let mut mux_closed = mux.closed;
            let res = tokio::select! {
                r = proxy => match r {
                    Ok(AcpProxyExit::ClientClosed) => Ok(()),
                    Ok(AcpProxyExit::AgentClosed) => {
                        Err(describe_local_agent_exit(&cfg.agent.command, &mut child).await)
                    }
                    Err(err) => Err(err),
                },
                err = wait_remote_disconnect(&mut mux_closed, &mut right_closed) => Err(err),
                _ = wait_for_shutdown_signal() => Ok(()),
            };
            let _ = child.kill().await;
            if res.is_err() {
                drain_remote_stderr(stderr_task).await;
            }
            res
        }
        Mode::Remote => {
            let remote_socket = init_resp.remote_socket.ok_or_else(|| {
                anyhow!("right hand did not return remote_socket in remote mode")
            })?;
            let registry = LeftMcpRegistry::default();

            let reg_clone = registry.clone();
            tokio::spawn(async move {
                while let Some(stream) = mux.inbound.recv().await {
                    let reg = reg_clone.clone();
                    tokio::spawn(handle_host_mcp_stream(reg, stream));
                }
            });

            let acp_stream = match mux.opener.open_stream(&StreamHeader::Acp).await {
                Ok(s) => s,
                Err(err) => {
                    let err = match recv_right_closed(&mut right_closed, Duration::from_millis(500))
                        .await
                    {
                        Some(cause) => err.context(format!(
                            "failed opening ACP stream to right hand ({cause:#})"
                        )),
                        None => err.context("failed opening ACP stream to right hand"),
                    };
                    drain_remote_stderr(stderr_task).await;
                    return Err(err);
                }
            };
            let (acp_r, acp_w) = tokio::io::split(acp_stream);

            let target_cwd = cfg.agent.cwd.as_ref().map(|_| init_resp.resolved_cwd);

            let proxy = run_acp_proxy(
                tokio::io::stdin(),
                tokio::io::stdout(),
                acp_r,
                acp_w,
                cfg.agent.strip_client_capabilities,
                attached_prompt,
                AcpProxyMode::Remote {
                    remote_bin: PathBuf::from(init_resp.remote_bin),
                    remote_socket,
                    target_cwd,
                    hand_server_name: cfg.remote_mcp.server_name,
                    registry,
                },
            );

            enum RemoteOutcome {
                Proxy(Result<AcpProxyExit>),
                Disconnected(anyhow::Error),
                Shutdown,
            }

            let mut mux_closed = mux.closed;
            let outcome = tokio::select! {
                r = proxy => RemoteOutcome::Proxy(r),
                err = wait_remote_disconnect(&mut mux_closed, &mut right_closed) => {
                    RemoteOutcome::Disconnected(err)
                }
                _ = wait_for_shutdown_signal() => RemoteOutcome::Shutdown,
            };
            let res = match outcome {
                RemoteOutcome::Shutdown => Ok(()),
                RemoteOutcome::Disconnected(err) => Err(err),
                RemoteOutcome::Proxy(Ok(AcpProxyExit::ClientClosed)) => Ok(()),
                RemoteOutcome::Proxy(Ok(AcpProxyExit::AgentClosed)) => {
                    match recv_right_closed(&mut right_closed, Duration::from_millis(500)).await {
                        Some(err) => Err(err),
                        None => {
                            match tokio::time::timeout(Duration::from_millis(200), &mut mux_closed)
                                .await
                            {
                                Ok(Ok(Err(err))) => Err(err.context(
                                    "remote ACP stream closed due to yamux error",
                                )),
                                _ => Err(anyhow!(
                                    "remote ACP agent closed connection unexpectedly"
                                )),
                            }
                        }
                    }
                }
                RemoteOutcome::Proxy(Err(err)) => {
                    match recv_right_closed(&mut right_closed, Duration::from_millis(500)).await {
                        Some(cause) => Err(err.context(format!("{cause:#}"))),
                        None => Err(err),
                    }
                }
            };
            if res.is_err() {
                drain_remote_stderr(stderr_task).await;
            }
            res
        }
    }
}
