use std::process::Stdio;
use std::time::Duration;

use agent_client_protocol_schema::v1::McpServer;
use anyhow::{Context, Result, anyhow};
use futures::future::try_join_all;
use rmcp::handler::server::common::schema_for_type;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, Implementation,
    ListToolsResult, PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool,
};
use rmcp::service::{RequestContext, RoleServer, serve_client, serve_server};
use rmcp::transport::streamable_http_client::{
    StreamableHttpClientTransport, StreamableHttpClientTransportConfig,
};
use rmcp::{ErrorData as McpError, ServerHandler};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use tokio::process::Command;

use crate::mux::MuxStream;

const HOST_LIST_TOOLS_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Deserialize, JsonSchema)]
struct ListToolsArgs {}

pub fn format_tools_by_server(groups: &[(&str, &[Tool])]) -> String {
    let mut out = String::new();
    for (idx, (server_name, tools)) in groups.iter().enumerate() {
        if idx > 0 {
            out.push('\n');
        }
        out.push('[');
        out.push_str(server_name);
        out.push_str("]\n");
        if tools.is_empty() {
            out.push_str("(no tools)\n");
            continue;
        }
        for tool in *tools {
            let desc = tool.description.as_deref().map(str::trim).unwrap_or("");
            out.push_str("- ");
            out.push_str(tool.name.as_ref());
            if !desc.is_empty() {
                out.push_str(": ");
                out.push_str(desc);
            }
            out.push('\n');
        }
    }
    out
}

#[derive(Debug, Clone)]
pub struct LeftHandMcpServer {
    server_name: String,
    host_servers: Vec<McpServer>,
}

impl LeftHandMcpServer {
    pub fn new(server_name: String, host_servers: Vec<McpServer>) -> Self {
        Self {
            server_name,
            host_servers,
        }
    }

    fn build_tool_list(&self) -> Vec<Tool> {
        vec![Tool::new(
            "list_tools",
            "List all tools provided by hand-injected and bridged MCP servers",
            schema_for_type::<ListToolsArgs>(),
        )]
    }

    async fn exec_list_tools(&self) -> Result<String> {
        let mut groups = try_join_all(self.host_servers.iter().map(list_host_server_tools)).await?;
        groups.push((self.server_name.clone(), self.build_tool_list()));

        let refs: Vec<(&str, &[Tool])> = groups
            .iter()
            .map(|(name, tools)| (name.as_str(), tools.as_slice()))
            .collect();
        Ok(format_tools_by_server(&refs))
    }
}

async fn list_host_server_tools(server: &McpServer) -> Result<(String, Vec<Tool>)> {
    match server {
        McpServer::Stdio(cfg) => {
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

            let res = tokio::time::timeout(HOST_LIST_TOOLS_TIMEOUT, async {
                let running = serve_client((), (stdout, stdin)).await.map_err(|err| {
                    anyhow!(
                        "failed to initialize host stdio MCP server `{}`: {err}",
                        cfg.name
                    )
                })?;
                let tools = running.peer().list_all_tools().await.map_err(|err| {
                    anyhow!(
                        "failed to list tools from host stdio MCP server `{}`: {err}",
                        cfg.name
                    )
                })?;
                let _ = running.cancel().await;
                Ok::<Vec<Tool>, anyhow::Error>(tools)
            })
            .await;

            let _ = child.kill().await;
            let _ = child.wait().await;

            let tools = res.map_err(|_| {
                anyhow!(
                    "timed out listing tools from host stdio MCP server `{}` after {}s",
                    cfg.name,
                    HOST_LIST_TOOLS_TIMEOUT.as_secs()
                )
            })??;
            Ok((cfg.name.clone(), tools))
        }
        McpServer::Http(cfg) => {
            let custom_headers = crate::left::parse_headers(&cfg.headers)?;
            let http_cfg = StreamableHttpClientTransportConfig::with_uri(cfg.url.clone())
                .custom_headers(custom_headers);
            let transport = StreamableHttpClientTransport::from_config(http_cfg);

            let tools = tokio::time::timeout(HOST_LIST_TOOLS_TIMEOUT, async {
                let running = serve_client((), transport).await.map_err(|err| {
                    anyhow!(
                        "failed to initialize host HTTP MCP server `{}` ({}): {err}",
                        cfg.name,
                        cfg.url
                    )
                })?;
                let tools = running.peer().list_all_tools().await.map_err(|err| {
                    anyhow!(
                        "failed to list tools from host HTTP MCP server `{}` ({}): {err}",
                        cfg.name,
                        cfg.url
                    )
                })?;
                let _ = running.cancel().await;
                Ok::<Vec<Tool>, anyhow::Error>(tools)
            })
            .await
            .map_err(|_| {
                anyhow!(
                    "timed out listing tools from host HTTP MCP server `{}` ({}) after {}s",
                    cfg.name,
                    cfg.url,
                    HOST_LIST_TOOLS_TIMEOUT.as_secs()
                )
            })??;
            Ok((cfg.name.clone(), tools))
        }
        McpServer::Sse(cfg) => {
            let (client_io, server_io) = tokio::io::duplex(64 * 1024);
            let bridge_cfg = cfg.clone();
            let mut bridge_handle =
                tokio::spawn(async move { crate::left::bridge_host_mcp_sse(bridge_cfg, server_io).await });

            let query_res = tokio::time::timeout(HOST_LIST_TOOLS_TIMEOUT, async {
                let running = serve_client((), client_io).await.map_err(|err| {
                    anyhow!(
                        "failed to initialize host SSE MCP server `{}` ({}): {err}",
                        cfg.name,
                        cfg.url
                    )
                })?;
                let tools = running.peer().list_all_tools().await.map_err(|err| {
                    anyhow!(
                        "failed to list tools from host SSE MCP server `{}` ({}): {err}",
                        cfg.name,
                        cfg.url
                    )
                })?;
                let _ = running.cancel().await;
                Ok::<Vec<Tool>, anyhow::Error>(tools)
            })
            .await;

            match query_res {
                Ok(Ok(tools)) => {
                    bridge_handle.abort();
                    Ok((cfg.name.clone(), tools))
                }
                Ok(Err(client_err)) => {
                    if let Ok(Ok(Err(bridge_err))) =
                        tokio::time::timeout(Duration::from_millis(200), &mut bridge_handle).await
                    {
                        return Err(bridge_err.context(format!(
                            "failed listing tools from host SSE MCP server `{}`",
                            cfg.name
                        )));
                    }
                    bridge_handle.abort();
                    Err(client_err)
                }
                Err(_) => {
                    bridge_handle.abort();
                    Err(anyhow!(
                        "timed out listing tools from host SSE MCP server `{}` ({}) after {}s",
                        cfg.name,
                        cfg.url,
                        HOST_LIST_TOOLS_TIMEOUT.as_secs()
                    ))
                }
            }
        }
        other => Err(anyhow!("unsupported host MCP server transport: {other:?}")),
    }
}

impl ServerHandler for LeftHandMcpServer {
    fn get_info(&self) -> ServerConfig {
        let mut cfg = ServerConfig::default();
        cfg.capabilities = ServerCapabilities::builder().enable_tools().build();
        let mut info = Implementation::default();
        info.name = "bb-hands-left".to_string();
        info.version = env!("CARGO_PKG_VERSION").to_string();
        cfg.server_info = info;
        cfg
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> std::result::Result<ListToolsResult, McpError> {
        let mut result = ListToolsResult::default();
        result.tools = self.build_tool_list();
        Ok(result)
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> std::result::Result<CallToolResponse, McpError> {
        let name = request.name.as_ref();
        if name != "list_tools" {
            return Err(McpError::invalid_params(
                format!("unknown tool `{name}`"),
                None,
            ));
        }

        let val = Value::Object(request.arguments.unwrap_or_default());
        let _args: ListToolsArgs =
            serde_json::from_value(val).map_err(|e| McpError::invalid_params(e.to_string(), None))?;

        let response = match self.exec_list_tools().await {
            Ok(text) => CallToolResult::success(vec![ContentBlock::text(text)]).into(),
            Err(err) => CallToolResult::error(vec![ContentBlock::text(format!("{err:#}"))]).into(),
        };
        Ok(response)
    }
}

pub async fn serve_stream(server: LeftHandMcpServer, stream: MuxStream) -> Result<()> {
    let running = serve_server(server, stream)
        .await
        .map_err(|e| anyhow!("left hand MCP server initialization failed: {e}"))?;
    let _ = running
        .waiting()
        .await
        .map_err(|e| anyhow!("left hand MCP server failed: {e}"))?;
    Ok(())
}
