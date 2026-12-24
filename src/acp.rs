use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use agent_client_protocol_schema::v1::{
    ContentBlock, FileSystemCapabilities, InitializeRequest, McpServer, McpServerStdio,
    SystemPrompt,
};
use anyhow::{Context, Result};
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};

#[derive(Clone, Default)]
pub struct LeftMcpRegistry {
    next_id: Arc<AtomicU64>,
    servers: Arc<RwLock<HashMap<String, McpServer>>>,
}

impl LeftMcpRegistry {
    pub fn register(&self, server: McpServer) -> (String, String) {
        let name = mcp_server_name(&server).to_string();
        let seq = self.next_id.fetch_add(1, Ordering::Relaxed) + 1;
        let sanitized: String = name
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        let route_id = format!("{seq}-{sanitized}");
        self.servers
            .write()
            .expect("LeftMcpRegistry lock poisoned")
            .insert(route_id.clone(), server);
        (route_id, name)
    }

    pub fn get(&self, route_id: &str) -> Option<McpServer> {
        self.servers
            .read()
            .expect("LeftMcpRegistry lock poisoned")
            .get(route_id)
            .cloned()
    }
}

fn mcp_server_name(server: &McpServer) -> &str {
    match server {
        McpServer::Http(s) => &s.name,
        McpServer::Sse(s) => &s.name,
        McpServer::Stdio(s) => &s.name,
        _ => "mcp",
    }
}

pub enum AcpProxyMode {
    Local {
        local_exe: PathBuf,
        left_socket: String,
        remote_server_name: String,
    },
    Remote {
        remote_bin: PathBuf,
        remote_socket: String,
        target_cwd: Option<String>,
        registry: LeftMcpRegistry,
    },
}

fn is_session_setup_method(method: &str) -> bool {
    matches!(
        method,
        "session/new" | "session/load" | "session/fork" | "session/resume"
    )
}

fn rewrite_client_message(
    line: &str,
    strip_client_capabilities: bool,
    attached_prompt: Option<&str>,
    mode: &AcpProxyMode,
) -> Result<String> {
    let mut msg: Value = match serde_json::from_str(line) {
        Ok(v) => v,
        Err(_) => return Ok(line.to_string()),
    };

    let Some(method) = msg.get("method").and_then(Value::as_str).map(str::to_string) else {
        return Ok(line.to_string());
    };

    if method == "initialize" && strip_client_capabilities {
        if let Some(params) = msg.get("params") {
            let mut req: InitializeRequest = serde_json::from_value(params.clone())
                .context("failed to parse ACP initialize params")?;
            req.client_capabilities.fs = FileSystemCapabilities::new();
            req.client_capabilities.terminal = false;
            msg["params"] = serde_json::to_value(req)
                .context("failed to serialize rewritten ACP initialize params")?;
            return serde_json::to_string(&msg).context("failed to serialize ACP message");
        }
        return Ok(line.to_string());
    }

    if is_session_setup_method(&method) {
        let Some(params_obj) = msg.get_mut("params").and_then(Value::as_object_mut) else {
            return Ok(line.to_string());
        };

        match mode {
            AcpProxyMode::Local {
                local_exe,
                left_socket,
                remote_server_name,
            } => {
                let injected = McpServer::Stdio(McpServerStdio::new(
                    remote_server_name.clone(),
                    local_exe.clone(),
                ).args(vec![
                    "mcp-bridge".to_string(),
                    "--socket".to_string(),
                    left_socket.clone(),
                    "--route".to_string(),
                    "right".to_string(),
                ]));
                let injected_val = serde_json::to_value(injected)
                    .context("failed to serialize injected right-hand McpServer")?;
                let list = params_obj
                    .entry("mcpServers".to_string())
                    .or_insert_with(|| Value::Array(Vec::new()));
                if let Some(arr) = list.as_array_mut() {
                    arr.push(injected_val);
                } else {
                    *list = Value::Array(vec![injected_val]);
                }
            }
            AcpProxyMode::Remote {
                remote_bin,
                remote_socket,
                target_cwd,
                registry,
            } => {
                if let Some(cwd) = target_cwd {
                    params_obj.insert("cwd".to_string(), Value::String(cwd.clone()));
                }

                if let Some(servers_val) = params_obj.get_mut("mcpServers") {
                    if let Some(arr) = servers_val.as_array() {
                        let mut rewritten = Vec::with_capacity(arr.len());
                        for item in arr {
                            let server: McpServer = serde_json::from_value(item.clone())
                                .context("failed to parse host McpServer in session setup")?;
                            let (route_id, orig_name) = registry.register(server);
                            let bridged = McpServer::Stdio(
                                McpServerStdio::new(orig_name, remote_bin.clone()).args(vec![
                                    "mcp-bridge".to_string(),
                                    "--socket".to_string(),
                                    remote_socket.clone(),
                                    "--route".to_string(),
                                    format!("left:{route_id}"),
                                ]),
                            );
                            rewritten.push(
                                serde_json::to_value(bridged)
                                    .context("failed to serialize rewritten host McpServer")?,
                            );
                        }
                        *servers_val = Value::Array(rewritten);
                    }
                }
            }
        }

        if let Some(prompt_text) = attached_prompt {
            let system_prompt = match params_obj.get("systemPrompt") {
                Some(existing) if !existing.is_null() => {
                    let mut sp: SystemPrompt = serde_json::from_value(existing.clone())
                        .context("failed to parse existing ACP systemPrompt")?;
                    sp.content.push(ContentBlock::from(prompt_text));
                    sp
                }
                _ => SystemPrompt::new(vec![ContentBlock::from(prompt_text)]),
            };
            params_obj.insert(
                "systemPrompt".to_string(),
                serde_json::to_value(system_prompt)
                    .context("failed to serialize ACP systemPrompt")?,
            );
        }

        return serde_json::to_string(&msg).context("failed to serialize rewritten ACP message");
    }

    Ok(line.to_string())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcpProxyExit {
    ClientClosed,
    AgentClosed,
}

pub async fn run_acp_proxy<CR, CW, AR, AW>(
    client_in: CR,
    mut client_out: CW,
    agent_in: AR,
    mut agent_out: AW,
    strip_client_capabilities: bool,
    attached_prompt: Option<String>,
    mode: AcpProxyMode,
) -> Result<AcpProxyExit>
where
    CR: AsyncRead + Unpin + Send,
    CW: AsyncWrite + Unpin + Send,
    AR: AsyncRead + Unpin + Send,
    AW: AsyncWrite + Unpin + Send,
{
    let client_to_agent = async {
        let mut reader = BufReader::new(client_in);
        let mut line = String::new();
        loop {
            line.clear();
            let n = reader
                .read_line(&mut line)
                .await
                .context("failed reading ACP message from client")?;
            if n == 0 {
                let _ = agent_out.shutdown().await;
                return Ok::<AcpProxyExit, anyhow::Error>(AcpProxyExit::ClientClosed);
            }
            let trimmed = line.trim_end_matches(['\r', '\n']);
            if trimmed.is_empty() {
                continue;
            }
            let out_line = rewrite_client_message(
                trimmed,
                strip_client_capabilities,
                attached_prompt.as_deref(),
                &mode,
            )?;
            agent_out
                .write_all(out_line.as_bytes())
                .await
                .context("failed writing ACP message to agent")?;
            agent_out
                .write_all(b"\n")
                .await
                .context("failed writing ACP newline to agent")?;
            agent_out
                .flush()
                .await
                .context("failed flushing ACP message to agent")?;
        }
    };

    let agent_to_client = async {
        let mut reader = BufReader::new(agent_in);
        let mut line = String::new();
        loop {
            line.clear();
            let n = reader
                .read_line(&mut line)
                .await
                .context("failed reading ACP message from agent")?;
            if n == 0 {
                let _ = client_out.flush().await;
                return Ok::<AcpProxyExit, anyhow::Error>(AcpProxyExit::AgentClosed);
            }
            client_out
                .write_all(line.as_bytes())
                .await
                .context("failed writing ACP message to client")?;
            client_out
                .flush()
                .await
                .context("failed flushing ACP message to client")?;
        }
    };

    tokio::select! {
        res = client_to_agent => res,
        res = agent_to_client => res,
    }
}
