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

#[derive(Clone)]
pub enum LeftMcpEntry {
    Host(McpServer),
    Hand {
        server_name: String,
        host_servers: Vec<McpServer>,
    },
}

#[derive(Clone, Default)]
pub struct LeftMcpRegistry {
    next_id: Arc<AtomicU64>,
    entries: Arc<RwLock<HashMap<String, LeftMcpEntry>>>,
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
        self.entries
            .write()
            .expect("LeftMcpRegistry lock poisoned")
            .insert(route_id.clone(), LeftMcpEntry::Host(server));
        (route_id, name)
    }

    pub fn register_hand(&self, server_name: String, host_servers: Vec<McpServer>) -> String {
        let seq = self.next_id.fetch_add(1, Ordering::Relaxed) + 1;
        let route_id = format!("hand-{seq}");
        self.entries
            .write()
            .expect("LeftMcpRegistry lock poisoned")
            .insert(
                route_id.clone(),
                LeftMcpEntry::Hand {
                    server_name,
                    host_servers,
                },
            );
        route_id
    }

    pub fn get(&self, route_id: &str) -> Option<LeftMcpEntry> {
        self.entries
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
        hand_server_name: String,
        registry: LeftMcpRegistry,
    },
}

fn pick_unique_server_name(base: &str, existing: &[String]) -> String {
    if !existing.iter().any(|n| n == base) {
        return base.to_string();
    }
    let mut suffix = 1u64;
    loop {
        let candidate = format!("{base}-{suffix}");
        if !existing.iter().any(|n| n == &candidate) {
            return candidate;
        }
        suffix += 1;
    }
}

fn format_mcp_prompt(mcp_names: &[String], list_tools_server: &str) -> String {
    let mut text = String::from("MCP servers provided by hand for this session:\n");
    for name in mcp_names {
        text.push_str("- ");
        text.push_str(name);
        text.push('\n');
    }
    text.push_str("\nCall the `list_tools` tool on the `");
    text.push_str(list_tools_server);
    text.push_str("` MCP server to list all available tools and their descriptions.\n");
    text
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

        let (injected_mcp_names, list_tools_server) = match mode {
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
                (vec![remote_server_name.clone()], remote_server_name.clone())
            }
            AcpProxyMode::Remote {
                remote_bin,
                remote_socket,
                target_cwd,
                hand_server_name,
                registry,
            } => {
                if let Some(cwd) = target_cwd {
                    params_obj.insert("cwd".to_string(), Value::String(cwd.clone()));
                }

                let mut host_servers = Vec::new();
                let mut injected_names = Vec::new();
                let mut rewritten = Vec::new();

                if let Some(servers_val) = params_obj.get("mcpServers") {
                    if let Some(arr) = servers_val.as_array() {
                        host_servers.reserve(arr.len());
                        injected_names.reserve(arr.len() + 1);
                        rewritten.reserve(arr.len() + 1);
                        for item in arr {
                            let server: McpServer = serde_json::from_value(item.clone())
                                .context("failed to parse host McpServer in session setup")?;
                            host_servers.push(server.clone());
                            let (route_id, orig_name) = registry.register(server);
                            injected_names.push(orig_name.clone());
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
                    }
                }

                let actual_hand_name = pick_unique_server_name(hand_server_name, &injected_names);
                let hand_route_id = registry.register_hand(actual_hand_name.clone(), host_servers);
                let hand_server = McpServer::Stdio(
                    McpServerStdio::new(actual_hand_name.clone(), remote_bin.clone()).args(vec![
                        "mcp-bridge".to_string(),
                        "--socket".to_string(),
                        remote_socket.clone(),
                        "--route".to_string(),
                        format!("left:{hand_route_id}"),
                    ]),
                );
                rewritten.push(
                    serde_json::to_value(hand_server)
                        .context("failed to serialize injected hand McpServer")?,
                );
                injected_names.push(actual_hand_name.clone());
                params_obj.insert("mcpServers".to_string(), Value::Array(rewritten));

                (injected_names, actual_hand_name)
            }
        };

        let mcp_prompt = format_mcp_prompt(&injected_mcp_names, &list_tools_server);
        let prompt_text = match attached_prompt {
            Some(attached) => format!("{attached}\n{mcp_prompt}"),
            None => mcp_prompt,
        };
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
