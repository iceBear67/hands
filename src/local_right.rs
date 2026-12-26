use std::collections::VecDeque;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, Implementation,
    ListToolsResult, PaginatedRequestParams, ServerCapabilities, ServerConfig,
};
use rmcp::service::{
    Peer, RequestContext, RoleClient, RoleServer, RunningService, ServiceError, serve_client,
    serve_server,
};
use rmcp::{ErrorData as McpError, ServerHandler};
use tokio::io::AsyncWriteExt;
use tokio::net::UnixListener;
use tokio::sync::{mpsc, oneshot, watch};
use tokio_util::sync::CancellationToken;
use yamux::Mode as YamuxMode;

use crate::backend::{Backend, connect_backend, ensure_right_hand};
use crate::config::LeftConfig;
use crate::left::{
    drain_remote_stderr, recv_right_closed, spawn_remote_stderr_forwarder, wait_remote_disconnect,
};
use crate::mux::{
    ControlResponse, InitRequest, MuxOpener, MuxStream, StreamHeader, read_json_line,
    read_line_unbuffered, start_mux, write_json_line,
};

const MAX_RECONNECT_HISTORY: usize = 16;

#[derive(Debug, Clone)]
struct ReconnectAttemptError {
    attempt: usize,
    error: String,
}

#[derive(Debug, Clone)]
struct ReconnectReport {
    generation: u64,
    disconnect_error: String,
    attempts_taken: usize,
    max_attempts: usize,
    retry_errors: Vec<ReconnectAttemptError>,
    resolved_cwd: String,
}

#[derive(Clone)]
struct ActiveRight {
    generation: u64,
    peer: Peer<RoleClient>,
}

#[derive(Clone)]
enum LinkState {
    Connected(ActiveRight),
    Reconnecting { generation: u64 },
    Failed(Arc<anyhow::Error>),
}

struct ReconnectHistory {
    events: VecDeque<ReconnectReport>,
    last_reported_gen: u64,
}

struct LocalRightConn {
    mcp_client: Option<RunningService<RoleClient, ()>>,
    _mux_opener: Option<MuxOpener>,
    _mux_inbound: Option<mpsc::UnboundedReceiver<MuxStream>>,
    _backend: Option<Box<dyn Backend>>,
    mux_closed: oneshot::Receiver<Result<()>>,
    right_closed: oneshot::Receiver<anyhow::Error>,
    stderr_task: Option<tokio::task::JoinHandle<()>>,
    resolved_cwd: String,
}

impl LocalRightConn {
    async fn teardown(mut self) {
        if let Some(mut client) = self.mcp_client.take() {
            let _ = client.close_with_timeout(Duration::from_millis(200)).await;
        }
        drop(self._mux_opener.take());
        drop(self._mux_inbound.take());
        drop(self._backend.take());
        if let Some(task) = self.stderr_task.take() {
            drain_remote_stderr(task).await;
        }
    }
}

impl Drop for LocalRightConn {
    fn drop(&mut self) {
        if let Some(task) = self.stderr_task.take() {
            task.abort();
        }
    }
}

async fn connect_local_right(
    cfg: &LeftConfig,
    remote_cwd: Option<String>,
) -> Result<LocalRightConn> {
    let backend = connect_backend(&cfg.backend).await?;
    let remote_bin_path = ensure_right_hand(backend.as_ref(), &cfg.provision).await?;
    let right_stream = backend.spawn_right(&remote_bin_path).await?;
    let mut right_closed = right_stream.closed;
    let stderr_task = spawn_remote_stderr_forwarder(right_stream.stderr);

    let mux = start_mux(right_stream.io, YamuxMode::Client);
    let init_req = InitRequest::Local {
        server_name: cfg.remote_mcp.server_name.clone(),
        remote_cwd,
        tools: cfg.remote_mcp.tools.clone(),
        shell: cfg.remote_mcp.shell.clone(),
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

    let mcp_client = match async {
        let mcp_stream = mux
            .opener
            .open_stream(&StreamHeader::McpRight)
            .await
            .context("failed to open mcp_right stream to right hand")?;
        serve_client((), mcp_stream)
            .await
            .map_err(|e| anyhow!("failed to initialize right MCP client: {e}"))
    }
    .await
    {
        Ok(client) => client,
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

    Ok(LocalRightConn {
        mcp_client: Some(mcp_client),
        _mux_opener: Some(mux.opener),
        _mux_inbound: Some(mux.inbound),
        _backend: Some(backend),
        mux_closed: mux.closed,
        right_closed,
        stderr_task: Some(stderr_task),
        resolved_cwd: init_resp.resolved_cwd,
    })
}

#[derive(Clone)]
pub struct LocalRightHandle {
    state_rx: watch::Receiver<LinkState>,
    history: Arc<Mutex<ReconnectHistory>>,
    current_cwd: Arc<RwLock<Option<String>>>,
    transport_err_tx: mpsc::UnboundedSender<(u64, String)>,
}

impl LocalRightHandle {
    fn notify_transport_error(&self, generation: u64, detail: String) {
        let _ = self.transport_err_tx.send((generation, detail));
    }

    async fn wait_after_disconnect(
        &self,
        failed_gen: u64,
        ct: &CancellationToken,
    ) -> std::result::Result<ActiveRight, McpError> {
        let mut rx = self.state_rx.clone();
        loop {
            let state = rx.borrow_and_update().clone();
            match state {
                LinkState::Connected(active) if active.generation > failed_gen => {
                    return Ok(active);
                }
                LinkState::Failed(err) => {
                    return Err(McpError::internal_error(format!("{err:#}"), None));
                }
                _ => {}
            }

            tokio::select! {
                res = rx.changed() => {
                    if res.is_err() {
                        return Err(McpError::internal_error(
                            "remote connection supervisor stopped",
                            None,
                        ));
                    }
                }
                _ = ct.cancelled() => {
                    return Err(McpError::internal_error("request cancelled", None));
                }
            }
        }
    }

    fn take_unreported_reports(&self, current_gen: u64) -> Vec<ReconnectReport> {
        let mut hist = self.history.lock().expect("reconnect history lock poisoned");
        if current_gen <= hist.last_reported_gen {
            return Vec::new();
        }
        let reports: Vec<ReconnectReport> = hist
            .events
            .iter()
            .filter(|r| r.generation > hist.last_reported_gen && r.generation <= current_gen)
            .cloned()
            .collect();
        hist.last_reported_gen = current_gen;
        reports
    }

    fn reports_since(&self, failed_gen: u64, new_gen: u64) -> Vec<ReconnectReport> {
        let mut hist = self.history.lock().expect("reconnect history lock poisoned");
        let reports: Vec<ReconnectReport> = hist
            .events
            .iter()
            .filter(|r| r.generation > failed_gen && r.generation <= new_gen)
            .cloned()
            .collect();
        if new_gen > hist.last_reported_gen {
            hist.last_reported_gen = new_gen;
        }
        reports
    }

    fn update_cwd(&self, new_cwd: String) {
        *self
            .current_cwd
            .write()
            .expect("current_cwd lock poisoned") = Some(new_cwd);
    }
}

pub struct LocalRightSupervisor {
    cfg: LeftConfig,
    conn: Option<LocalRightConn>,
    generation: u64,
    state_tx: watch::Sender<LinkState>,
    history: Arc<Mutex<ReconnectHistory>>,
    current_cwd: Arc<RwLock<Option<String>>>,
    transport_err_rx: mpsc::UnboundedReceiver<(u64, String)>,
}

impl LocalRightSupervisor {
    pub async fn connect_initial(cfg: LeftConfig) -> Result<(Self, LocalRightHandle)> {
        let conn = connect_local_right(&cfg, cfg.agent.cwd.clone()).await?;
        let peer = conn
            .mcp_client
            .as_ref()
            .expect("initial conn holds mcp_client")
            .peer()
            .clone();
        let resolved_cwd = conn.resolved_cwd.clone();

        let (state_tx, state_rx) = watch::channel(LinkState::Connected(ActiveRight {
            generation: 1,
            peer,
        }));
        let history = Arc::new(Mutex::new(ReconnectHistory {
            events: VecDeque::new(),
            last_reported_gen: 1,
        }));
        let current_cwd = Arc::new(RwLock::new(Some(resolved_cwd)));
        let (transport_err_tx, transport_err_rx) = mpsc::unbounded_channel();

        let handle = LocalRightHandle {
            state_rx,
            history: Arc::clone(&history),
            current_cwd: Arc::clone(&current_cwd),
            transport_err_tx,
        };
        let supervisor = Self {
            cfg,
            conn: Some(conn),
            generation: 1,
            state_tx,
            history,
            current_cwd,
            transport_err_rx,
        };
        Ok((supervisor, handle))
    }

    pub async fn run_until_fatal(mut self) -> anyhow::Error {
        loop {
            let mut conn = self
                .conn
                .take()
                .expect("LocalRightSupervisor missing active connection");
            let active_gen = self.generation;

            let disconnect_err = loop {
                tokio::select! {
                    err = wait_remote_disconnect(&mut conn.mux_closed, &mut conn.right_closed) => {
                        break err;
                    }
                    msg = self.transport_err_rx.recv() => {
                        match msg {
                            Some((err_gen, detail)) if err_gen == active_gen => {
                                let err = match recv_right_closed(
                                    &mut conn.right_closed,
                                    Duration::from_millis(500),
                                )
                                .await
                                {
                                    Some(cause) => cause,
                                    None => anyhow!("remote MCP transport error: {detail}"),
                                };
                                break err;
                            }
                            Some(_) => continue,
                            None => {
                                // Only wait on remote disconnect if all proxy handles were dropped.
                                break wait_remote_disconnect(
                                    &mut conn.mux_closed,
                                    &mut conn.right_closed,
                                )
                                .await;
                            }
                        }
                    }
                }
            };

            let _ = self.state_tx.send(LinkState::Reconnecting {
                generation: active_gen,
            });
            conn.teardown().await;

            let max_attempts = self.cfg.reconnect.max_attempts;
            if max_attempts == 0 {
                let fatal = Arc::new(disconnect_err);
                let _ = self.state_tx.send(LinkState::Failed(Arc::clone(&fatal)));
                return anyhow!("{fatal:#}");
            }

            tracing::warn!(
                generation = active_gen,
                max_attempts,
                "remote connection lost ({disconnect_err:#}); starting auto-reconnect"
            );

            let mut retry_errors = Vec::new();
            let mut delay_ms = self.cfg.reconnect.initial_delay_ms;
            let max_delay_ms = self.cfg.reconnect.max_delay_ms;
            let mut reconnected = None;

            for attempt in 1..=max_attempts {
                if delay_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
                let desired_cwd = self
                    .current_cwd
                    .read()
                    .expect("current_cwd lock poisoned")
                    .clone();
                tracing::warn!(
                    attempt,
                    max_attempts,
                    "auto-reconnect attempt {attempt}/{max_attempts}"
                );
                match connect_local_right(&self.cfg, desired_cwd).await {
                    Ok(new_conn) => {
                        reconnected = Some((attempt, new_conn));
                        break;
                    }
                    Err(err) => {
                        let err_str = format!("{err:#}");
                        tracing::warn!(
                            attempt,
                            max_attempts,
                            "auto-reconnect attempt {attempt}/{max_attempts} failed: {err_str}"
                        );
                        retry_errors.push(ReconnectAttemptError {
                            attempt,
                            error: err_str,
                        });
                        delay_ms = delay_ms.saturating_mul(2).min(max_delay_ms);
                    }
                }
            }

            match reconnected {
                Some((attempts_taken, new_conn)) => {
                    let new_gen = active_gen + 1;
                    self.generation = new_gen;
                    let resolved_cwd = new_conn.resolved_cwd.clone();
                    *self
                        .current_cwd
                        .write()
                        .expect("current_cwd lock poisoned") = Some(resolved_cwd.clone());

                    let report = ReconnectReport {
                        generation: new_gen,
                        disconnect_error: format!("{disconnect_err:#}"),
                        attempts_taken,
                        max_attempts,
                        retry_errors,
                        resolved_cwd,
                    };
                    {
                        let mut hist = self.history.lock().expect("reconnect history lock poisoned");
                        if hist.events.len() >= MAX_RECONNECT_HISTORY {
                            hist.events.pop_front();
                        }
                        hist.events.push_back(report);
                    }

                    let peer = new_conn
                        .mcp_client
                        .as_ref()
                        .expect("reconnected conn holds mcp_client")
                        .peer()
                        .clone();
                    self.conn = Some(new_conn);
                    let _ = self.state_tx.send(LinkState::Connected(ActiveRight {
                        generation: new_gen,
                        peer,
                    }));
                    tracing::warn!(
                        generation = new_gen,
                        attempts_taken,
                        "auto-reconnect succeeded"
                    );
                }
                None => {
                    let mut msg = format!(
                        "remote connection lost ({disconnect_err:#}); auto-reconnect failed after {max_attempts} attempt(s):"
                    );
                    for item in &retry_errors {
                        msg.push_str(&format!("\n- attempt {}: {}", item.attempt, item.error));
                    }
                    let fatal = Arc::new(anyhow!(msg));
                    let _ = self.state_tx.send(LinkState::Failed(Arc::clone(&fatal)));
                    return anyhow!("{fatal:#}");
                }
            }
        }
    }
}

fn format_reconnect_tool_error(
    tool_name: &str,
    interrupted_inflight: bool,
    reports: &[ReconnectReport],
) -> String {
    let mut out = if interrupted_inflight {
        format!(
            "remote tool `{tool_name}` failed due to network disconnect and was not re-executed; connection has been automatically reconnected.\n"
        )
    } else {
        format!(
            "remote tool `{tool_name}` was not executed because the remote connection disconnected and automatically reconnected.\n"
        )
    };

    for (idx, report) in reports.iter().enumerate() {
        if reports.len() > 1 {
            out.push_str(&format!("[reconnect event {}]\n", idx + 1));
        }
        out.push_str(&format!("disconnect error: {}\n", report.disconnect_error));
        out.push_str(&format!(
            "reconnect: succeeded on attempt {}/{} (working directory: {})\n",
            report.attempts_taken, report.max_attempts, report.resolved_cwd
        ));
        if !report.retry_errors.is_empty() {
            out.push_str("retry errors:\n");
            for item in &report.retry_errors {
                out.push_str(&format!("- attempt {}: {}\n", item.attempt, item.error));
            }
        }
    }

    if interrupted_inflight {
        out.push_str(
            "The previous remote execution state may be incomplete; verify remote state if needed and retry the tool call.",
        );
    } else {
        out.push_str(
            "The remote connection is now restored (any previous remote background processes may have terminated); please retry the tool call.",
        );
    }
    out
}

#[derive(Clone)]
struct LocalRightMcpProxy {
    handle: LocalRightHandle,
}

impl ServerHandler for LocalRightMcpProxy {
    fn get_info(&self) -> ServerConfig {
        let mut cfg = ServerConfig::default();
        cfg.capabilities = ServerCapabilities::builder().enable_tools().build();
        let mut info = Implementation::default();
        info.name = "bb-hands-right".to_string();
        info.version = env!("CARGO_PKG_VERSION").to_string();
        cfg.server_info = info;
        cfg
    }

    async fn list_tools(
        &self,
        request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> std::result::Result<ListToolsResult, McpError> {
        loop {
            let state = self.handle.state_rx.borrow().clone();
            match state {
                LinkState::Connected(active) => {
                    let call = tokio::select! {
                        res = active.peer.list_tools(request.clone()) => res,
                        _ = context.ct.cancelled() => {
                            return Err(McpError::internal_error("request cancelled", None));
                        }
                    };
                    match call {
                        Ok(res) => return Ok(res),
                        Err(ServiceError::McpError(err)) => return Err(err),
                        Err(err) => {
                            self.handle
                                .notify_transport_error(active.generation, err.to_string());
                            let _ = self
                                .handle
                                .wait_after_disconnect(active.generation, &context.ct)
                                .await?;
                        }
                    }
                }
                LinkState::Reconnecting { generation } => {
                    let _ = self
                        .handle
                        .wait_after_disconnect(generation, &context.ct)
                        .await?;
                }
                LinkState::Failed(err) => {
                    return Err(McpError::internal_error(format!("{err:#}"), None));
                }
            }
        }
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> std::result::Result<CallToolResponse, McpError> {
        let tool_name = request.name.to_string();
        let state = self.handle.state_rx.borrow().clone();

        match state {
            LinkState::Failed(err) => Err(McpError::internal_error(format!("{err:#}"), None)),
            LinkState::Reconnecting { generation } => {
                let new_active = self
                    .handle
                    .wait_after_disconnect(generation, &context.ct)
                    .await?;
                let reports = self.handle.reports_since(generation, new_active.generation);
                let text = format_reconnect_tool_error(&tool_name, false, &reports);
                Ok(CallToolResult::error(vec![ContentBlock::text(text)]).into())
            }
            LinkState::Connected(active) => {
                let unreported = self.handle.take_unreported_reports(active.generation);
                if !unreported.is_empty() {
                    let text = format_reconnect_tool_error(&tool_name, false, &unreported);
                    return Ok(CallToolResult::error(vec![ContentBlock::text(text)]).into());
                }

                let call = tokio::select! {
                    res = active.peer.call_tool(request) => res,
                    _ = context.ct.cancelled() => {
                        return Err(McpError::internal_error("request cancelled", None));
                    }
                };

                match call {
                    Ok(result) => {
                        if tool_name == "set_cwd" && result.is_error != Some(true) {
                            if let Some(new_cwd) = result
                                .content
                                .first()
                                .and_then(|c| c.as_text())
                                .and_then(|t| t.text.strip_prefix("working directory set to "))
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                            {
                                self.handle.update_cwd(new_cwd.to_string());
                            }
                        }
                        Ok(result.into())
                    }
                    Err(ServiceError::McpError(err)) => Err(err),
                    Err(err) => {
                        self.handle
                            .notify_transport_error(active.generation, err.to_string());
                        let new_active = self
                            .handle
                            .wait_after_disconnect(active.generation, &context.ct)
                            .await?;
                        let reports = self
                            .handle
                            .reports_since(active.generation, new_active.generation);
                        let text = format_reconnect_tool_error(&tool_name, true, &reports);
                        Ok(CallToolResult::error(vec![ContentBlock::text(text)]).into())
                    }
                }
            }
        }
    }
}

pub fn spawn_local_mcp_uds_router(listener: UnixListener, handle: LocalRightHandle) {
    tokio::spawn(async move {
        loop {
            let (mut uds, _) = match listener.accept().await {
                Ok(pair) => pair,
                Err(err) => {
                    tracing::debug!("left UDS listener closed: {err}");
                    break;
                }
            };
            let handle = handle.clone();
            tokio::spawn(async move {
                let route_line = match read_line_unbuffered(&mut uds).await {
                    Ok(line) => line,
                    Err(err) => {
                        tracing::error!("failed reading route from left UDS client: {err:#}");
                        return;
                    }
                };
                if route_line != "right" {
                    tracing::error!(
                        "unexpected route `{route_line}` on left UDS (expected `right`)"
                    );
                    return;
                }
                let proxy = LocalRightMcpProxy { handle };
                match serve_server(proxy, uds).await {
                    Ok(running) => {
                        if let Err(err) = running.waiting().await {
                            tracing::debug!("local right MCP proxy finished with error: {err}");
                        }
                    }
                    Err(err) => {
                        tracing::debug!("local right MCP proxy initialization failed: {err}");
                    }
                }
            });
        }
    });
}
