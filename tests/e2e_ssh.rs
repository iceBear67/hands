use std::collections::HashMap;
use std::convert::Infallible;
use std::net::TcpListener;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command as StdCommand, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event, Sse};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures::StreamExt;
use futures::channel::mpsc as futures_mpsc;
use futures::stream::Stream;
use rmcp::handler::server::common::schema_for_type;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, Implementation,
    ListToolsResult, PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool,
};
use rmcp::service::{RequestContext, RoleServer};
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use rmcp::{ErrorData as McpError, ServerHandler};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command as TokioCommand;

fn hand_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_hand"))
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().expect("local addr").port()
}

fn current_user() -> String {
    std::env::var("USER")
        .or_else(|_| std::env::var("LOGNAME"))
        .expect("USER env var")
}

struct TestSshd {
    _dir: TempDir,
    port: u16,
    client_key: PathBuf,
    known_hosts: PathBuf,
    child: Child,
}

impl TestSshd {
    async fn start() -> Self {
        let dir = TempDir::new().expect("create sshd tempdir");
        let port = free_port();
        let host_key = dir.path().join("host_ed25519");
        let client_key = dir.path().join("client_ed25519");

        for key_path in [&host_key, &client_key] {
            let status = StdCommand::new("ssh-keygen")
                .args(["-q", "-t", "ed25519", "-N", "", "-f"])
                .arg(key_path)
                .status()
                .expect("run ssh-keygen");
            assert!(status.success(), "ssh-keygen failed");
        }

        let client_pub =
            std::fs::read_to_string(dir.path().join("client_ed25519.pub")).expect("read client pub");
        let auth_keys = dir.path().join("authorized_keys");
        std::fs::write(&auth_keys, client_pub).expect("write authorized_keys");

        let host_pub =
            std::fs::read_to_string(dir.path().join("host_ed25519.pub")).expect("read host pub");
        let known_hosts = dir.path().join("known_hosts");
        std::fs::write(&known_hosts, format!("[127.0.0.1]:{port} {host_pub}"))
            .expect("write known_hosts");

        let sftp_server = if Path::new("/usr/lib/ssh/sftp-server").exists() {
            "/usr/lib/ssh/sftp-server"
        } else if Path::new("/usr/lib/openssh/sftp-server").exists() {
            "/usr/lib/openssh/sftp-server"
        } else {
            panic!("could not locate sftp-server binary");
        };

        let sshd_config_path = dir.path().join("sshd_config");
        let pid_file = dir.path().join("sshd.pid");
        let sshd_config = format!(
            "Port {port}\n\
             ListenAddress 127.0.0.1\n\
             HostKey {}\n\
             AuthorizedKeysFile {}\n\
             PidFile {}\n\
             Subsystem sftp {sftp_server}\n\
             UsePAM no\n\
             StrictModes no\n\
             PasswordAuthentication no\n\
             KbdInteractiveAuthentication no\n\
             PubkeyAuthentication yes\n\
             AllowTcpForwarding yes\n\
             PrintMotd no\n\
             LogLevel ERROR\n",
            host_key.display(),
            auth_keys.display(),
            pid_file.display()
        );
        std::fs::write(&sshd_config_path, sshd_config).expect("write sshd_config");

        let child = StdCommand::new("/usr/bin/sshd")
            .args(["-D", "-e", "-f"])
            .arg(&sshd_config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn /usr/bin/sshd");

        for _ in 0..50 {
            if tokio::net::TcpStream::connect(("127.0.0.1", port))
                .await
                .is_ok()
            {
                return Self {
                    _dir: dir,
                    port,
                    client_key,
                    known_hosts,
                    child,
                };
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("sshd failed to start listening on port {port}");
    }

    fn write_ssh_config(&self, path: &Path, extra_blocks: &str) {
        let user = current_user();
        let content = format!(
            "Host testbox\n\
               HostName 127.0.0.1\n\
               Port {}\n\
               User {user}\n\
               IdentityFile {}\n\
               IdentitiesOnly yes\n\
               IdentityAgent none\n\
               UserKnownHostsFile {}\n\
               StrictHostKeyChecking yes\n\
             {extra_blocks}\n",
            self.port,
            self.client_key.display(),
            self.known_hosts.display()
        );
        std::fs::write(path, content).expect("write ssh_config");
    }
}

impl Drop for TestSshd {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

async fn send_json_line(
    stdin: &mut tokio::process::ChildStdin,
    val: &Value,
) {
    let mut s = serde_json::to_string(val).unwrap();
    s.push('\n');
    stdin.write_all(s.as_bytes()).await.unwrap();
    stdin.flush().await.unwrap();
}

async fn recv_json_line(
    reader: &mut BufReader<tokio::process::ChildStdout>,
) -> Value {
    let mut line = String::new();
    let n = tokio::time::timeout(Duration::from_secs(20), reader.read_line(&mut line))
        .await
        .expect("timed out waiting for ACP response")
        .expect("read line");
    assert!(n > 0, "unexpected EOF waiting for ACP response");
    serde_json::from_str(line.trim()).unwrap_or_else(|e| panic!("invalid JSON `{line}`: {e}"))
}

// Python ACP agent used for real IPC testing:
// - Returns received initialize params (to assert clientCapabilities stripping)
// - On session/new / session/load / session/fork / session/resume, records cwd & mcpServers & env
// - On custom method `test/mcp_call`, spawns the specified stdio McpServer from session setup,
//   runs MCP initialize + notifications/initialized + tools/list + tools/call, and returns the results.
const ACP_AGENT_SCRIPT: &str = r#"
import json
import os
import subprocess
import sys

state = {
    "cwd": os.getcwd(),
    "env": {k: os.environ.get(k) for k in ["STATIC_VAR", "PASS_VAR", "CLI_VAR"]},
    "sessions": {},
    "mcp_servers": {},
}

def call_mcp_stdio(server_cfg, calls):
    env = os.environ.copy()
    for item in server_cfg.get("env", []):
        env[item["name"]] = item["value"]
    proc = subprocess.Popen(
        [server_cfg["command"]] + server_cfg.get("args", []),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    def send(obj):
        proc.stdin.write(json.dumps(obj) + "\n")
        proc.stdin.flush()
    def recv():
        while True:
            line = proc.stdout.readline()
            if not line:
                err = proc.stderr.read()
                raise RuntimeError(f"MCP EOF; stderr={err}")
            line = line.strip()
            if not line:
                continue
            return json.loads(line)

    send({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-03-26",
            "capabilities": {},
            "clientInfo": {"name": "test-acp-agent", "version": "0.1.0"},
        },
    })
    init_resp = recv()
    send({"jsonrpc": "2.0", "method": "notifications/initialized"})

    send({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}})
    tools_resp = recv()

    call_results = []
    req_id = 10
    for c in calls:
        send({
            "jsonrpc": "2.0",
            "id": req_id,
            "method": "tools/call",
            "params": {"name": c["name"], "arguments": c.get("arguments", {})},
        })
        resp = recv()
        call_results.append(resp)
        req_id += 1

    proc.stdin.close()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
    return {"init": init_resp, "tools": tools_resp, "calls": call_results}

for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    method = msg.get("method")
    req_id = msg.get("id")
    params = msg.get("params", {})

    if method == "initialize":
        resp = {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "receivedParams": params,
                "agentCwd": state["cwd"],
                "agentEnv": state["env"],
            },
        }
    elif method in ("session/new", "session/load", "session/fork", "session/resume"):
        for s in params.get("mcpServers", []):
            state["mcp_servers"][s["name"]] = s
        resp = {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "method": method,
                "receivedCwd": params.get("cwd"),
                "mcpServers": params.get("mcpServers", []),
                "systemPrompt": params.get("systemPrompt"),
            },
        }
    elif method == "test/read_file":
        with open(params["path"], "r", encoding="utf-8") as f:
            content = f.read()
        resp = {"jsonrpc": "2.0", "id": req_id, "result": {"content": content}}
    elif method == "test/mcp_call":
        srv = state["mcp_servers"][params["server"]]
        out = call_mcp_stdio(srv, params.get("calls", []))
        resp = {"jsonrpc": "2.0", "id": req_id, "result": out}
    else:
        resp = {"jsonrpc": "2.0", "id": req_id, "result": {"echoMethod": method}}

    sys.stdout.write(json.dumps(resp) + "\n")
    sys.stdout.flush()
"#;

// Real host stdio MCP server (Python) for remote-mode testing
const HOST_STDIO_MCP_SCRIPT: &str = r#"
import json
import os
import sys

for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    method = msg.get("method")
    req_id = msg.get("id")
    if method == "initialize":
        resp = {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": "2025-03-26",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "host-stdio-mcp", "version": "1.0.0"},
            },
        }
    elif method == "notifications/initialized":
        continue
    elif method == "tools/list":
        resp = {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "tools": [{
                    "name": "host_stdio_echo",
                    "description": "Echo message with MCP_CUSTOM_ENV",
                    "inputSchema": {"type": "object", "properties": {"msg": {"type": "string"}}},
                }]
            },
        }
    elif method == "tools/call":
        args = msg["params"].get("arguments", {})
        val = f"{args.get('msg', '')}:{os.environ.get('MCP_CUSTOM_ENV', '')}"
        resp = {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {"content": [{"type": "text", "text": val}], "isError": False},
        }
    else:
        continue
    sys.stdout.write(json.dumps(resp) + "\n")
    sys.stdout.flush()
"#;

#[derive(Clone)]
struct TestHttpMcpServer;

#[derive(Debug, Deserialize, JsonSchema)]
struct AddArgs {
    a: i64,
    b: i64,
}

impl ServerHandler for TestHttpMcpServer {
    fn get_info(&self) -> ServerConfig {
        let mut cfg = ServerConfig::default();
        cfg.capabilities = ServerCapabilities::builder().enable_tools().build();
        let mut info = Implementation::default();
        info.name = "host-http-mcp".to_string();
        info.version = "1.0.0".to_string();
        cfg.server_info = info;
        cfg
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, McpError> {
        let mut res = ListToolsResult::default();
        res.tools = vec![Tool::new(
            "host_http_add",
            "Add two integers on host HTTP MCP server",
            schema_for_type::<AddArgs>(),
        )];
        Ok(res)
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, McpError> {
        if request.name.as_ref() != "host_http_add" {
            return Err(McpError::invalid_params("unknown tool", None));
        }
        let args: AddArgs =
            serde_json::from_value(Value::Object(request.arguments.unwrap_or_default()))
                .map_err(|e| McpError::invalid_params(e.to_string(), None))?;
        Ok(CallToolResult::success(vec![ContentBlock::text(format!("{}", args.a + args.b))]).into())
    }
}

async fn start_host_http_mcp_server() -> (String, tokio::task::JoinHandle<()>) {
    let service = StreamableHttpService::new(
        || Ok(TestHttpMcpServer),
        Arc::new(LocalSessionManager::default()),
        StreamableHttpServerConfig::default(),
    );

    let router = Router::new()
        .nest_service("/mcp", service)
        .layer(axum::middleware::from_fn(
            |req: axum::extract::Request, next: axum::middleware::Next| async move {
                let auth = req
                    .headers()
                    .get("x-test-auth")
                    .and_then(|v| v.to_str().ok());
                if auth != Some("secret-http-token") {
                    return axum::response::IntoResponse::into_response((
                        StatusCode::UNAUTHORIZED,
                        "missing X-Test-Auth header",
                    ));
                }
                next.run(req).await
            },
        ));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind http mcp");
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (format!("http://{addr}/mcp"), handle)
}

#[derive(Clone)]
struct SseState {
    sessions: Arc<tokio::sync::Mutex<HashMap<String, futures_mpsc::UnboundedSender<String>>>>,
}

async fn sse_handler(
    headers: HeaderMap,
    State(state): State<SseState>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, StatusCode> {
    let token = headers.get("x-sse-token").and_then(|v| v.to_str().ok());
    if token != Some("secret-sse-token") {
        return Err(StatusCode::UNAUTHORIZED);
    }

    let (tx, rx) = futures_mpsc::unbounded::<String>();
    let session_id = "sess-1".to_string();
    state
        .sessions
        .lock()
        .await
        .insert(session_id.clone(), tx);

    let endpoint_event = futures::stream::once(async move {
        Ok::<Event, Infallible>(
            Event::default()
                .event("endpoint")
                .data(format!("/message?session={session_id}")),
        )
    });
    let msg_stream = rx.map(|data| Ok::<Event, Infallible>(Event::default().event("message").data(data)));
    Ok(Sse::new(endpoint_event.chain(msg_stream)))
}

async fn sse_post_handler(
    headers: HeaderMap,
    State(state): State<SseState>,
    Json(msg): Json<Value>,
) -> StatusCode {
    let token = headers.get("x-sse-token").and_then(|v| v.to_str().ok());
    if token != Some("secret-sse-token") {
        return StatusCode::UNAUTHORIZED;
    }

    let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
    let id = msg.get("id").cloned();
    let reply = match method {
        "initialize" => Some(json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "protocolVersion": "2024-11-05",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "host-sse-mcp", "version": "1.0.0"}
            }
        })),
        "tools/list" => Some(json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "tools": [{
                    "name": "host_sse_greet",
                    "description": "Greet via legacy SSE",
                    "inputSchema": {"type": "object", "properties": {"who": {"type": "string"}}}
                }]
            }
        })),
        "tools/call" => {
            let who = msg["params"]["arguments"]["who"]
                .as_str()
                .unwrap_or("world");
            Some(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "content": [{"type": "text", "text": format!("hello-sse-{who}")}],
                    "isError": false
                }
            }))
        }
        _ => None,
    };

    if let Some(r) = reply {
        if let Some(tx) = state.sessions.lock().await.get("sess-1") {
            let _ = tx.unbounded_send(serde_json::to_string(&r).unwrap());
        }
    }
    StatusCode::ACCEPTED
}

async fn start_host_sse_mcp_server() -> (String, tokio::task::JoinHandle<()>) {
    let state = SseState {
        sessions: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
    };
    let router = Router::new()
        .route("/sse", get(sse_handler))
        .route("/message", post(sse_post_handler))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind sse mcp");
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (format!("http://{addr}/sse"), handle)
}

#[tokio::test]
async fn test_local_mode_e2e_provision_and_right_mcp_tools() {
    let sshd = TestSshd::start().await;
    let work = TempDir::new().unwrap();
    let remote_cache = work.path().join("remote-cache");
    let remote_workspace = work.path().join("remote-ws");
    std::fs::create_dir_all(&remote_workspace).unwrap();

    // Seed .gitignore and .git directory in remote workspace to verify grep & glob respect them
    std::fs::write(remote_workspace.join(".gitignore"), "ignored.txt\n").unwrap();
    std::fs::write(remote_workspace.join("ignored.txt"), "needle_secret\n").unwrap();
    std::fs::create_dir_all(remote_workspace.join(".git")).unwrap();
    std::fs::write(remote_workspace.join(".git/HEAD"), "needle_git_internal\n").unwrap();

    let agent_script = work.path().join("acp_agent.py");
    std::fs::write(&agent_script, ACP_AGENT_SCRIPT).unwrap();

    let ssh_cfg = work.path().join("ssh_config");
    sshd.write_ssh_config(&ssh_cfg, "");

    let profile_path = work.path().join("local-profile.toml");
    std::fs::write(
        &profile_path,
        format!(
            r#"
mode = "local"

[provision]
remote_cache_dir = "{}"

[agent]
command = "python3"
args = ["-u", "{}"]
cwd = "{}"
strip_client_capabilities = true
env_passthrough = ["PASS_VAR"]

[agent.env]
STATIC_VAR = "from_profile"

[remote_mcp]
server_name = "remote_tools"
shell = ["/bin/sh", "-c"]
tools = ["read", "write", "edit", "grep", "glob", "bash"]
"#,
            remote_cache.display(),
            agent_script.display(),
            remote_workspace.display()
        ),
    )
    .unwrap();

    let mut child = TokioCommand::new(hand_bin())
        .args([
            "left",
            "--profile",
            profile_path.to_str().unwrap(),
            "--ssh-config",
            ssh_cfg.to_str().unwrap(),
            "--env",
            "CLI_VAR=from_cli",
            "ssh://testbox",
        ])
        .env("PASS_VAR", "from_passthrough")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn hand left");

    let left_pid = child.id().unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());

    // 1. Verify initialize strips fs & terminal capabilities and passes env vars
    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": 1,
                "clientCapabilities": {
                    "fs": { "readTextFile": true, "writeTextFile": true },
                    "terminal": true
                }
            }
        }),
    )
    .await;
    let init_resp = recv_json_line(&mut stdout).await;
    let caps = &init_resp["result"]["receivedParams"]["clientCapabilities"];
    assert_eq!(caps["fs"]["readTextFile"], json!(false));
    assert_eq!(caps["fs"]["writeTextFile"], json!(false));
    assert_eq!(caps["terminal"], json!(false));
    assert_eq!(init_resp["result"]["agentEnv"]["STATIC_VAR"], json!("from_profile"));
    assert_eq!(init_resp["result"]["agentEnv"]["PASS_VAR"], json!("from_passthrough"));
    assert_eq!(init_resp["result"]["agentEnv"]["CLI_VAR"], json!("from_cli"));

    // 2. Verify session/new preserves existing mcpServers and appends right-hand MCP server
    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "session/new",
            "params": {
                "cwd": "/local/ignored",
                "mcpServers": [
                    { "name": "existing_local", "command": "/bin/true", "args": [], "env": [] }
                ]
            }
        }),
    )
    .await;
    let sess_resp = recv_json_line(&mut stdout).await;
    let servers = sess_resp["result"]["mcpServers"].as_array().unwrap();
    assert_eq!(servers.len(), 2);
    assert_eq!(servers[0]["name"], json!("existing_local"));
    assert_eq!(servers[1]["name"], json!("remote_tools"));

    let sp = &sess_resp["result"]["systemPrompt"];
    assert_eq!(sp["mode"], json!("append"));
    let sp_text = sp["content"][0]["text"].as_str().unwrap();
    assert!(sp_text.contains("- remote_tools\n"), "sp_text={sp_text}");
    assert!(!sp_text.contains("- existing_local\n"), "sp_text={sp_text}");
    assert!(sp_text.contains("list_tools"), "sp_text={sp_text}");
    assert!(sp_text.contains("`remote_tools`"), "sp_text={sp_text}");

    // Verify provisioned right-hand binary exists in remote_cache
    let entries: Vec<_> = std::fs::read_dir(&remote_cache)
        .unwrap()
        .filter_map(|e| e.ok())
        .collect();
    assert_eq!(entries.len(), 1, "expected exactly 1 provisioned hand-<hash> binary");
    let provisioned_path = entries[0].path();
    let provisioned_ino = std::fs::metadata(&provisioned_path).unwrap().ino();

    // 3. Exercise all 6 right-hand MCP tools + list_tools end-to-end through mcp-bridge -> UDS -> yamux -> SSH -> hand right
    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "test/mcp_call",
            "params": {
                "server": "remote_tools",
                "calls": [
                    { "name": "write", "arguments": { "path": "sub/hello.txt", "content": "alpha\nbeta\ngamma\nbeta\n" } },
                    { "name": "read", "arguments": { "path": "sub/hello.txt", "offset": 2, "limit": 2 } },
                    { "name": "edit", "arguments": { "path": "sub/hello.txt", "old_string": "beta", "new_string": "BETA" } },
                    { "name": "edit", "arguments": { "path": "sub/hello.txt", "old_string": "beta", "new_string": "BETA", "replace_all": true } },
                    { "name": "edit", "arguments": { "path": "sub/hello.txt", "old_string": "gamma", "new_string": "needle_found" } },
                    { "name": "grep", "arguments": { "pattern": "NEEDLE", "case_insensitive": true } },
                    { "name": "glob", "arguments": { "pattern": "**/*.txt" } },
                    { "name": "bash", "arguments": { "command": "pwd && echo ok_bash" } },
                    { "name": "bash", "arguments": { "command": "sleep 5", "timeout_secs": 1 } },
                    { "name": "list_tools", "arguments": {} }
                ]
            }
        }),
    )
    .await;
    let mcp_resp = recv_json_line(&mut stdout).await;
    let tools = mcp_resp["result"]["tools"]["result"]["tools"]
        .as_array()
        .unwrap();
    let tool_names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
    assert_eq!(
        tool_names,
        vec!["read", "write", "edit", "grep", "glob", "bash", "list_tools"]
    );

    let calls = mcp_resp["result"]["calls"].as_array().unwrap();
    // write
    assert_eq!(calls[0]["result"]["isError"], json!(false));
    // read offset=2 limit=2
    assert_eq!(
        calls[1]["result"]["content"][0]["text"].as_str().unwrap(),
        "2\tbeta\n3\tgamma\n"
    );
    // edit non-unique without replace_all -> error
    assert_eq!(calls[2]["result"]["isError"], json!(true));
    // edit replace_all -> success
    assert_eq!(calls[3]["result"]["isError"], json!(false));
    // edit single -> success
    assert_eq!(calls[4]["result"]["isError"], json!(false));
    // grep respects .gitignore (ignored.txt skipped!) and skips .git/
    let grep_text = calls[5]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(grep_text.contains("sub/hello.txt:3:needle_found"), "grep={grep_text}");
    assert!(!grep_text.contains("ignored.txt"), "grep leaked gitignored file: {grep_text}");
    assert!(!grep_text.contains(".git"), "grep traversed .git directory: {grep_text}");
    // glob respects .gitignore
    let glob_text = calls[6]["result"]["content"][0]["text"].as_str().unwrap();
    assert_eq!(glob_text.trim(), "sub/hello.txt");
    // bash returns exit_code 0, workspace pwd, and stdout
    let bash_text = calls[7]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(bash_text.contains("exit_code: 0"), "bash={bash_text}");
    assert!(bash_text.contains("ok_bash"), "bash={bash_text}");
    assert!(
        bash_text.contains(remote_workspace.to_str().unwrap()),
        "bash cwd mismatch: {bash_text}"
    );
    // bash timeout kills process group and reports error
    assert_eq!(calls[8]["result"]["isError"], json!(true));
    assert!(
        calls[8]["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("timed out")
    );
    // list_tools returns all enabled tools grouped under server_name
    assert_eq!(calls[9]["result"]["isError"], json!(false));
    let list_text = calls[9]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(list_text.starts_with("[remote_tools]\n"), "list_text={list_text}");
    for expected in [
        "- read: ",
        "- write: ",
        "- edit: ",
        "- grep: ",
        "- glob: ",
        "- bash: ",
        "- list_tools: ",
    ] {
        assert!(list_text.contains(expected), "missing `{expected}` in:\n{list_text}");
    }

    // 4. Close client stdin -> clean exit & socket cleanup
    drop(stdin);
    let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .expect("hand left did not exit after stdin EOF")
        .expect("wait hand left");
    assert!(status.success(), "hand left exited with {status}");
    assert!(
        !PathBuf::from(format!("/tmp/hand-left-{left_pid}.sock")).exists(),
        "left UDS socket was not cleaned up"
    );

    // 5. Second run must reuse cached remote binary without re-uploading (same inode)
    let mut child2 = TokioCommand::new(hand_bin())
        .args([
            "left",
            "--profile",
            profile_path.to_str().unwrap(),
            "--ssh-config",
            ssh_cfg.to_str().unwrap(),
            "testbox",
        ])
        .env("PASS_VAR", "from_passthrough")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn second hand left");

    let mut stdin2 = child2.stdin.take().unwrap();
    let mut stdout2 = BufReader::new(child2.stdout.take().unwrap());
    send_json_line(
        &mut stdin2,
        &json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}}),
    )
    .await;
    let _ = recv_json_line(&mut stdout2).await;
    drop(stdin2);
    let status2 = tokio::time::timeout(Duration::from_secs(10), child2.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(status2.success());
    assert_eq!(
        std::fs::metadata(&provisioned_path).unwrap().ino(),
        provisioned_ino,
        "cached right-hand binary was unexpectedly re-uploaded"
    );
}

#[tokio::test]
async fn test_remote_mode_e2e_host_mcp_stdio_http_sse() {
    let sshd = TestSshd::start().await;
    let work = TempDir::new().unwrap();
    let remote_cache = work.path().join("remote-cache");
    let remote_workspace = work.path().join("remote-agent-cwd");
    std::fs::create_dir_all(&remote_workspace).unwrap();

    let agent_script = work.path().join("remote_acp_agent.py");
    std::fs::write(&agent_script, ACP_AGENT_SCRIPT).unwrap();

    let host_stdio_script = work.path().join("host_stdio_mcp.py");
    std::fs::write(&host_stdio_script, HOST_STDIO_MCP_SCRIPT).unwrap();

    let (http_mcp_url, http_handle) = start_host_http_mcp_server().await;
    let (sse_mcp_url, sse_handle) = start_host_sse_mcp_server().await;

    let ssh_cfg = work.path().join("ssh_config");
    sshd.write_ssh_config(&ssh_cfg, "");

    let profile_path = work.path().join("remote-profile.toml");
    std::fs::write(
        &profile_path,
        format!(
            r#"
mode = "remote"

[provision]
remote_cache_dir = "{}"

[backend]
type = "ssh"
target = "testbox"
ssh_config = "{}"

[agent]
command = "python3"
args = ["-u", "{}"]
cwd = "{}"
env_passthrough = ["PASS_VAR"]

[agent.env]
STATIC_VAR = "remote_static_val"
"#,
            remote_cache.display(),
            ssh_cfg.display(),
            agent_script.display(),
            remote_workspace.display()
        ),
    )
    .unwrap();

    let mut child = TokioCommand::new(hand_bin())
        .args([
            "left",
            "--profile",
            profile_path.to_str().unwrap(),
            "--env",
            "CLI_VAR=remote_cli_val",
        ])
        .env("PASS_VAR", "remote_pass_val")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn hand left (remote mode)");

    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());

    // 1. initialize: verify capabilities stripped AND remote agent received cwd + env vars
    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": 1,
                "clientCapabilities": {
                    "fs": { "readTextFile": true, "writeTextFile": true },
                    "terminal": true
                }
            }
        }),
    )
    .await;
    let init_resp = recv_json_line(&mut stdout).await;
    let caps = &init_resp["result"]["receivedParams"]["clientCapabilities"];
    assert_eq!(caps["fs"]["readTextFile"], json!(false));
    assert_eq!(caps["fs"]["writeTextFile"], json!(false));
    assert_eq!(caps["terminal"], json!(false));
    assert_eq!(
        init_resp["result"]["agentCwd"],
        json!(std::fs::canonicalize(&remote_workspace).unwrap().to_str().unwrap())
    );
    assert_eq!(init_resp["result"]["agentEnv"]["STATIC_VAR"], json!("remote_static_val"));
    assert_eq!(init_resp["result"]["agentEnv"]["PASS_VAR"], json!("remote_pass_val"));
    assert_eq!(init_resp["result"]["agentEnv"]["CLI_VAR"], json!("remote_cli_val"));

    // 2. session/new with Stdio, Streamable HTTP, and Legacy SSE host MCP servers
    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "session/new",
            "params": {
                "cwd": "/should/be/overwritten",
                "mcpServers": [
                    {
                        "name": "host_stdio",
                        "command": "python3",
                        "args": ["-u", host_stdio_script.to_str().unwrap()],
                        "env": [{ "name": "MCP_CUSTOM_ENV", "value": "stdio_env_ok" }]
                    },
                    {
                        "type": "http",
                        "name": "host_http",
                        "url": http_mcp_url,
                        "headers": [{ "name": "X-Test-Auth", "value": "secret-http-token" }]
                    },
                    {
                        "type": "sse",
                        "name": "host_sse",
                        "url": sse_mcp_url,
                        "headers": [{ "name": "X-Sse-Token", "value": "secret-sse-token" }]
                    }
                ]
            }
        }),
    )
    .await;
    let sess_resp = recv_json_line(&mut stdout).await;
    assert_eq!(
        sess_resp["result"]["receivedCwd"],
        json!(std::fs::canonicalize(&remote_workspace).unwrap().to_str().unwrap())
    );
    let rewritten = sess_resp["result"]["mcpServers"].as_array().unwrap();
    assert_eq!(rewritten.len(), 4);
    for (srv, expected_name) in rewritten
        .iter()
        .zip(["host_stdio", "host_http", "host_sse", "remote"])
    {
        assert_eq!(srv["name"], json!(expected_name));
        assert!(srv["command"].as_str().unwrap().contains("hand-"));
        assert_eq!(srv["args"][0], json!("mcp-bridge"));
        assert!(srv["args"][4].as_str().unwrap().starts_with("left:"));
    }

    let sp = &sess_resp["result"]["systemPrompt"];
    assert_eq!(sp["mode"], json!("append"));
    let sp_text = sp["content"][0]["text"].as_str().unwrap();
    for expected in [
        "- host_stdio\n",
        "- host_http\n",
        "- host_sse\n",
        "- remote\n",
        "list_tools",
        "`remote`",
    ] {
        assert!(sp_text.contains(expected), "missing `{expected}` in:\n{sp_text}");
    }

    // 3. Call host stdio MCP server from remote agent through reverse yamux stream
    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "test/mcp_call",
            "params": {
                "server": "host_stdio",
                "calls": [{ "name": "host_stdio_echo", "arguments": { "msg": "ping" } }]
            }
        }),
    )
    .await;
    let stdio_resp = recv_json_line(&mut stdout).await;
    assert_eq!(
        stdio_resp["result"]["calls"][0]["result"]["content"][0]["text"],
        json!("ping:stdio_env_ok")
    );

    // 4. Call host Streamable HTTP MCP server from remote agent through reverse yamux stream
    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "test/mcp_call",
            "params": {
                "server": "host_http",
                "calls": [{ "name": "host_http_add", "arguments": { "a": 19, "b": 23 } }]
            }
        }),
    )
    .await;
    let http_resp = recv_json_line(&mut stdout).await;
    assert_eq!(
        http_resp["result"]["calls"][0]["result"]["content"][0]["text"],
        json!("42")
    );

    // 5. Call host legacy HTTP+SSE MCP server from remote agent through reverse yamux stream
    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "test/mcp_call",
            "params": {
                "server": "host_sse",
                "calls": [{ "name": "host_sse_greet", "arguments": { "who": "bb-hands" } }]
            }
        }),
    )
    .await;
    let sse_resp = recv_json_line(&mut stdout).await;
    assert_eq!(
        sse_resp["result"]["calls"][0]["result"]["content"][0]["text"],
        json!("hello-sse-bb-hands")
    );

    // 5b. Call list_tools on the injected `remote` MCP server to aggregate all bridged host servers
    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 55,
            "method": "test/mcp_call",
            "params": {
                "server": "remote",
                "calls": [{ "name": "list_tools", "arguments": {} }]
            }
        }),
    )
    .await;
    let list_resp = recv_json_line(&mut stdout).await;
    assert_eq!(list_resp["result"]["calls"][0]["result"]["isError"], json!(false));
    let list_text = list_resp["result"]["calls"][0]["result"]["content"][0]["text"]
        .as_str()
        .unwrap();
    for expected in [
        "[host_stdio]\n- host_stdio_echo: Echo message with MCP_CUSTOM_ENV",
        "[host_http]\n- host_http_add: Add two integers on host HTTP MCP server",
        "[host_sse]\n- host_sse_greet: Greet via legacy SSE",
        "[remote]\n- list_tools: ",
    ] {
        assert!(list_text.contains(expected), "missing `{expected}` in:\n{list_text}");
    }

    // 6. Verify session/resume also rewrites cwd, mcpServers, and scopes list_tools to the resumed session
    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "session/resume",
            "params": {
                "sessionId": "s-1",
                "cwd": "/other",
                "mcpServers": [
                    {
                        "name": "host_stdio_2",
                        "command": "python3",
                        "args": ["-u", host_stdio_script.to_str().unwrap()],
                        "env": []
                    }
                ]
            }
        }),
    )
    .await;
    let resume_resp = recv_json_line(&mut stdout).await;
    assert_eq!(
        resume_resp["result"]["receivedCwd"],
        json!(std::fs::canonicalize(&remote_workspace).unwrap().to_str().unwrap())
    );
    let resume_servers = resume_resp["result"]["mcpServers"].as_array().unwrap();
    assert_eq!(resume_servers.len(), 2);
    assert_eq!(resume_servers[0]["name"], json!("host_stdio_2"));
    assert_eq!(resume_servers[0]["args"][0], json!("mcp-bridge"));
    assert_eq!(resume_servers[1]["name"], json!("remote"));
    assert_eq!(resume_servers[1]["args"][0], json!("mcp-bridge"));

    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "test/mcp_call",
            "params": {
                "server": "remote",
                "calls": [{ "name": "list_tools", "arguments": {} }]
            }
        }),
    )
    .await;
    let resume_list_resp = recv_json_line(&mut stdout).await;
    assert_eq!(
        resume_list_resp["result"]["calls"][0]["result"]["isError"],
        json!(false)
    );
    let resume_list_text = resume_list_resp["result"]["calls"][0]["result"]["content"][0]["text"]
        .as_str()
        .unwrap();
    assert!(
        resume_list_text.contains("[host_stdio_2]\n- host_stdio_echo:"),
        "resume_list_text={resume_list_text}"
    );
    assert!(
        resume_list_text.contains("[remote]\n- list_tools:"),
        "resume_list_text={resume_list_text}"
    );
    assert!(
        !resume_list_text.contains("[host_http]") && !resume_list_text.contains("[host_sse]"),
        "resumed session list_tools leaked previous session servers:\n{resume_list_text}"
    );

    drop(stdin);
    let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .expect("hand left (remote) did not exit after stdin EOF")
        .expect("wait hand left");
    assert!(status.success(), "hand left exited with {status}");

    http_handle.abort();
    sse_handle.abort();
}

#[tokio::test]
async fn test_ssh_proxy_command_proxy_jump_and_fail_fast_checks() {
    let sshd_jump = TestSshd::start().await;
    let sshd_target = TestSshd::start().await;
    let work = TempDir::new().unwrap();
    let remote_cache = work.path().join("remote-cache");

    let agent_script = work.path().join("acp_agent.py");
    std::fs::write(&agent_script, ACP_AGENT_SCRIPT).unwrap();

    let user = current_user();
    let ssh_cfg = work.path().join("ssh_config");
    let combined_known_hosts = work.path().join("known_hosts_combined");
    let kh1 = std::fs::read_to_string(&sshd_jump.known_hosts).unwrap();
    let kh2 = std::fs::read_to_string(&sshd_target.known_hosts).unwrap();
    std::fs::write(&combined_known_hosts, format!("{kh1}{kh2}")).unwrap();

    let empty_known_hosts = work.path().join("known_hosts_empty");
    std::fs::write(&empty_known_hosts, "").unwrap();

    std::fs::write(
        &ssh_cfg,
        format!(
            "Host jumpbox\n\
               HostName 127.0.0.1\n\
               Port {}\n\
               User {user}\n\
               IdentityFile {}\n\
               IdentitiesOnly yes\n\
               IdentityAgent none\n\
               UserKnownHostsFile {}\n\
               StrictHostKeyChecking yes\n\
             \n\
             Host via_proxycmd\n\
               HostName 127.0.0.1\n\
               Port {}\n\
               User {user}\n\
               IdentityFile {}\n\
               IdentitiesOnly yes\n\
               IdentityAgent none\n\
               UserKnownHostsFile {}\n\
               ProxyCommand nc %h %p\n\
             \n\
             Host via_proxyjump\n\
               HostName 127.0.0.1\n\
               Port {}\n\
               User {user}\n\
               IdentityFile {}\n\
               IdentitiesOnly yes\n\
               IdentityAgent none\n\
               UserKnownHostsFile {}\n\
               ProxyJump jumpbox\n\
             \n\
             Host bad_hostkey\n\
               HostName 127.0.0.1\n\
               Port {}\n\
               User {user}\n\
               IdentityFile {}\n\
               IdentitiesOnly yes\n\
               IdentityAgent none\n\
               UserKnownHostsFile {}\n\
               StrictHostKeyChecking yes\n",
            sshd_jump.port,
            sshd_jump.client_key.display(),
            combined_known_hosts.display(),
            sshd_target.port,
            sshd_target.client_key.display(),
            combined_known_hosts.display(),
            sshd_target.port,
            sshd_target.client_key.display(),
            combined_known_hosts.display(),
            sshd_target.port,
            sshd_target.client_key.display(),
            empty_known_hosts.display(),
        ),
    )
    .unwrap();

    let profile_path = work.path().join("profile.toml");
    std::fs::write(
        &profile_path,
        format!(
            r#"
mode = "local"

[provision]
remote_cache_dir = "{}"

[agent]
command = "python3"
args = ["-u", "{}"]
"#,
            remote_cache.display(),
            agent_script.display(),
        ),
    )
    .unwrap();

    // 1. Unknown host key must fail fast
    let bad_out = TokioCommand::new(hand_bin())
        .args([
            "left",
            "--profile",
            profile_path.to_str().unwrap(),
            "--ssh-config",
            ssh_cfg.to_str().unwrap(),
            "bad_hostkey",
        ])
        .stdin(Stdio::null())
        .output()
        .await
        .unwrap();
    assert!(!bad_out.status.success(), "strict_host_key should reject unknown host");

    // 2. Missing env_passthrough must fail fast
    let missing_env_profile = work.path().join("missing-env.toml");
    std::fs::write(
        &missing_env_profile,
        r#"
mode = "local"
[agent]
command = "true"
env_passthrough = ["BB_HANDS_DEFINITELY_UNSET_VAR_12345"]
"#,
    )
    .unwrap();
    let env_out = TokioCommand::new(hand_bin())
        .args([
            "left",
            "--profile",
            missing_env_profile.to_str().unwrap(),
            "--ssh-config",
            ssh_cfg.to_str().unwrap(),
            "via_proxycmd",
        ])
        .env_remove("BB_HANDS_DEFINITELY_UNSET_VAR_12345")
        .stdin(Stdio::null())
        .output()
        .await
        .unwrap();
    assert!(!env_out.status.success(), "missing env_passthrough should fail fast");

    // 3. ProxyCommand works end-to-end
    for target in ["via_proxycmd", "via_proxyjump"] {
        let mut child = TokioCommand::new(hand_bin())
            .args([
                "left",
                "--profile",
                profile_path.to_str().unwrap(),
                "--ssh-config",
                ssh_cfg.to_str().unwrap(),
                target,
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap_or_else(|e| panic!("spawn hand left for {target}: {e}"));

        let mut stdin = child.stdin.take().unwrap();
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        send_json_line(
            &mut stdin,
            &json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}}),
        )
        .await;
        let resp = recv_json_line(&mut stdout).await;
        assert_eq!(resp["id"], json!(1), "handshake failed for {target}");
        drop(stdin);
        let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
            .await
            .unwrap()
            .unwrap();
        assert!(status.success(), "{target} exited with {status}");
    }
}

#[tokio::test]
async fn test_ssh_agent_profile_name_tool_filter_and_cli_overrides() {
    let sshd = TestSshd::start().await;
    let work = TempDir::new().unwrap();
    let fake_home = work.path().join("home");
    let profiles_dir = fake_home.join(".config/bb-hands/profiles");
    std::fs::create_dir_all(&profiles_dir).unwrap();
    std::fs::create_dir_all(fake_home.join(".ssh")).unwrap();
    std::fs::copy(&sshd.known_hosts, fake_home.join(".ssh/known_hosts")).unwrap();

    let remote_cache = work.path().join("cache-agent");
    let agent_script = work.path().join("acp_agent.py");
    std::fs::write(&agent_script, ACP_AGENT_SCRIPT).unwrap();

    // Start a real ssh-agent on a temporary Unix socket and load the client key
    let agent_sock = work.path().join("ssh-agent.sock");
    let mut ssh_agent = StdCommand::new("ssh-agent")
        .args(["-D", "-a"])
        .arg(&agent_sock)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn ssh-agent");

    for _ in 0..40 {
        if agent_sock.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(agent_sock.exists(), "ssh-agent socket was not created");

    let add_status = StdCommand::new("ssh-add")
        .arg(&sshd.client_key)
        .env("SSH_AUTH_SOCK", &agent_sock)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("run ssh-add");
    assert!(add_status.success(), "ssh-add failed");

    // Profile stored by bare name under $HOME/.config/bb-hands/profiles/agenttest.toml
    // with strip_client_capabilities = false and subset of tools
    std::fs::write(
        profiles_dir.join("agenttest.toml"),
        format!(
            r#"
mode = "local"

[agent]
command = "python3"
args = ["-u", "{}"]
strip_client_capabilities = false

[remote_mcp]
server_name = "limited"
tools = ["read", "bash"]
"#,
            agent_script.display()
        ),
    )
    .unwrap();

    let mut child = TokioCommand::new(hand_bin())
        .args([
            "left",
            "--profile",
            "agenttest",
            "--port",
            &sshd.port.to_string(),
            "--user",
            &current_user(),
            "--remote-cache-dir",
            remote_cache.to_str().unwrap(),
            "--remote-binary",
            hand_bin().to_str().unwrap(),
            "ssh://127.0.0.1",
        ])
        .env("HOME", &fake_home)
        .env("SSH_AUTH_SOCK", &agent_sock)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn hand left via ssh-agent");

    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());

    // 1. Verify strip_client_capabilities = false preserves client capabilities
    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": 1,
                "clientCapabilities": {
                    "fs": { "readTextFile": true, "writeTextFile": true },
                    "terminal": true
                }
            }
        }),
    )
    .await;
    let init_resp = recv_json_line(&mut stdout).await;
    let caps = &init_resp["result"]["receivedParams"]["clientCapabilities"];
    assert_eq!(caps["fs"]["readTextFile"], json!(true));
    assert_eq!(caps["fs"]["writeTextFile"], json!(true));
    assert_eq!(caps["terminal"], json!(true));

    // 2. session/new + verify only `read`, `bash`, and built-in `list_tools` are listed, and calling disabled `write` fails
    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "session/new",
            "params": { "cwd": "/tmp", "mcpServers": [] }
        }),
    )
    .await;
    let sess_resp = recv_json_line(&mut stdout).await;
    let sp_text = sess_resp["result"]["systemPrompt"]["content"][0]["text"]
        .as_str()
        .unwrap();
    assert!(sp_text.contains("- limited\n"), "sp_text={sp_text}");
    assert!(sp_text.contains("list_tools"), "sp_text={sp_text}");

    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "test/mcp_call",
            "params": {
                "server": "limited",
                "calls": [
                    { "name": "bash", "arguments": { "command": "echo agent_auth_ok" } },
                    { "name": "write", "arguments": { "path": "nope.txt", "content": "x" } },
                    { "name": "list_tools", "arguments": {} }
                ]
            }
        }),
    )
    .await;
    let mcp_resp = recv_json_line(&mut stdout).await;
    let tools = mcp_resp["result"]["tools"]["result"]["tools"]
        .as_array()
        .unwrap();
    let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
    assert_eq!(names, vec!["read", "bash", "list_tools"]);

    let calls = mcp_resp["result"]["calls"].as_array().unwrap();
    assert!(
        calls[0]["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("agent_auth_ok")
    );
    assert!(
        calls[1].get("error").is_some(),
        "disabled tool `write` should return JSON-RPC error, got: {}",
        calls[1]
    );
    assert_eq!(calls[2]["result"]["isError"], json!(false));
    let limited_list = calls[2]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(limited_list.starts_with("[limited]\n"), "limited_list={limited_list}");
    assert!(limited_list.contains("- read: "), "limited_list={limited_list}");
    assert!(limited_list.contains("- bash: "), "limited_list={limited_list}");
    assert!(limited_list.contains("- list_tools: "), "limited_list={limited_list}");
    assert!(
        !limited_list.contains("- write:") && !limited_list.contains("- edit:"),
        "disabled tools appeared in list_tools:\n{limited_list}"
    );

    drop(stdin);
    let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(status.success());

    let _ = ssh_agent.kill();
    let _ = ssh_agent.wait();
}

fn parse_attached_entries(prompt_text: &str) -> Vec<(String, String)> {
    let mut entries = Vec::new();
    for line in prompt_text.lines() {
        if let Some(rest) = line.strip_prefix("- [file] ") {
            entries.push(("file".to_string(), rest.to_string()));
        } else if let Some(rest) = line.strip_prefix("- [directory] ") {
            entries.push(("directory".to_string(), rest.to_string()));
        }
    }
    entries
}

#[tokio::test]
async fn test_attach_local_mode_system_prompt_without_transfer() {
    let sshd = TestSshd::start().await;
    let work = TempDir::new().unwrap();
    let remote_cache = work.path().join("remote-cache");

    let notes_file = work.path().join("notes.md");
    std::fs::write(&notes_file, "local notes content").unwrap();

    let real_target = work.path().join("underlying.txt");
    std::fs::write(&real_target, "via symlink content").unwrap();
    let alias_link = work.path().join("alias.md");
    std::os::unix::fs::symlink(&real_target, &alias_link).unwrap();

    let bundle_dir = work.path().join("bundle");
    std::fs::create_dir_all(bundle_dir.join("sub")).unwrap();
    std::fs::write(bundle_dir.join("sub/data.txt"), "nested local data").unwrap();

    let agent_script = work.path().join("acp_agent.py");
    std::fs::write(&agent_script, ACP_AGENT_SCRIPT).unwrap();

    let ssh_cfg = work.path().join("ssh_config");
    sshd.write_ssh_config(&ssh_cfg, "");

    let profile_path = work.path().join("local-attach.toml");
    std::fs::write(
        &profile_path,
        format!(
            r#"
mode = "local"

[provision]
remote_cache_dir = "{}"

[agent]
command = "python3"
args = ["-u", "{}"]
"#,
            remote_cache.display(),
            agent_script.display(),
        ),
    )
    .unwrap();

    let mut child = TokioCommand::new(hand_bin())
        .args([
            "left",
            "--profile",
            profile_path.to_str().unwrap(),
            "--ssh-config",
            ssh_cfg.to_str().unwrap(),
            "--attach",
            notes_file.to_str().unwrap(),
            "--attach",
            alias_link.to_str().unwrap(),
            "--attach",
            bundle_dir.to_str().unwrap(),
            "testbox",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn hand left (local attach)");

    let left_pid = child.id().unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());

    // 1. session/new without systemPrompt -> mode=append with attached paths (no SFTP upload)
    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "session/new",
            "params": { "cwd": "/tmp", "mcpServers": [] }
        }),
    )
    .await;
    let resp = recv_json_line(&mut stdout).await;
    let sp = &resp["result"]["systemPrompt"];
    assert_eq!(sp["mode"], json!("append"));
    let blocks = sp["content"].as_array().unwrap();
    assert_eq!(blocks.len(), 1);
    let prompt_text = blocks[0]["text"].as_str().unwrap();
    let entries = parse_attached_entries(prompt_text);
    assert_eq!(entries.len(), 3, "prompt_text={prompt_text}");
    assert_eq!(entries[0], ("file".to_string(), notes_file.to_string_lossy().to_string()));
    // Symlink filename is preserved rather than replaced by underlying target name
    assert_eq!(entries[1], ("file".to_string(), alias_link.to_string_lossy().to_string()));
    assert_eq!(entries[2], ("directory".to_string(), bundle_dir.to_string_lossy().to_string()));
    assert!(prompt_text.contains("- remote\n"), "prompt_text={prompt_text}");
    assert!(prompt_text.contains("list_tools"), "prompt_text={prompt_text}");

    // Verify no /tmp/bb-hands-attach-<left_pid>-* directory was created in local mode
    let attach_prefix = format!("bb-hands-attach-{left_pid}-");
    let leaked: Vec<_> = std::fs::read_dir("/tmp")
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().starts_with(&attach_prefix))
        .collect();
    assert!(leaked.is_empty(), "local mode must not upload attachments to remote tmp");

    // 2. Local agent can directly read all attached paths from systemPrompt
    for (req_id, path, expected) in [
        (2, entries[0].1.clone(), "local notes content"),
        (3, entries[1].1.clone(), "via symlink content"),
        (4, format!("{}/sub/data.txt", entries[2].1), "nested local data"),
    ] {
        send_json_line(
            &mut stdin,
            &json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "method": "test/read_file",
                "params": { "path": path }
            }),
        )
        .await;
        let r = recv_json_line(&mut stdout).await;
        assert_eq!(r["result"]["content"], json!(expected));
    }

    // 3. Existing systemPrompt (append and override) preserves mode & appends block
    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "session/load",
            "params": {
                "sessionId": "s-1",
                "cwd": "/tmp",
                "mcpServers": [],
                "systemPrompt": {
                    "mode": "append",
                    "content": [{ "type": "text", "text": "client append prompt" }]
                }
            }
        }),
    )
    .await;
    let load_resp = recv_json_line(&mut stdout).await;
    assert_eq!(load_resp["result"]["systemPrompt"]["mode"], json!("append"));
    let load_blocks = load_resp["result"]["systemPrompt"]["content"].as_array().unwrap();
    assert_eq!(load_blocks.len(), 2);
    assert_eq!(load_blocks[0]["text"], json!("client append prompt"));
    assert!(load_blocks[1]["text"].as_str().unwrap().contains("notes.md"));

    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "session/resume",
            "params": {
                "sessionId": "s-1",
                "cwd": "/tmp",
                "mcpServers": [],
                "systemPrompt": {
                    "mode": "override",
                    "content": [{ "type": "text", "text": "client override prompt" }]
                }
            }
        }),
    )
    .await;
    let resume_resp = recv_json_line(&mut stdout).await;
    assert_eq!(resume_resp["result"]["systemPrompt"]["mode"], json!("override"));
    let resume_blocks = resume_resp["result"]["systemPrompt"]["content"].as_array().unwrap();
    assert_eq!(resume_blocks.len(), 2);
    assert_eq!(resume_blocks[0]["text"], json!("client override prompt"));
    assert!(resume_blocks[1]["text"].as_str().unwrap().contains("alias.md"));

    drop(stdin);
    let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(status.success());
}

#[tokio::test]
async fn test_attach_remote_mode_sftp_transfer_and_cleanup() {
    let sshd = TestSshd::start().await;
    let work = TempDir::new().unwrap();
    let remote_cache = work.path().join("remote-cache");
    let remote_workspace = work.path().join("remote-ws");
    std::fs::create_dir_all(&remote_workspace).unwrap();

    // Prepare single file, nested directory, and two distinct files with the same filename
    let report_file = work.path().join("report.txt");
    std::fs::write(&report_file, "remote report body").unwrap();

    let configs_dir = work.path().join("configs");
    std::fs::create_dir_all(configs_dir.join("nested")).unwrap();
    std::fs::write(configs_dir.join("app.toml"), "key = \"val\"\n").unwrap();
    std::fs::write(configs_dir.join("nested/deep.txt"), "deep remote content").unwrap();

    let dup_dir_a = work.path().join("dir_a");
    let dup_dir_b = work.path().join("dir_b");
    std::fs::create_dir_all(&dup_dir_a).unwrap();
    std::fs::create_dir_all(&dup_dir_b).unwrap();
    let dup_a = dup_dir_a.join("dup.txt");
    let dup_b = dup_dir_b.join("dup.txt");
    std::fs::write(&dup_a, "content from A").unwrap();
    std::fs::write(&dup_b, "content from B").unwrap();

    let agent_script = work.path().join("remote_acp_agent.py");
    std::fs::write(&agent_script, ACP_AGENT_SCRIPT).unwrap();

    let ssh_cfg = work.path().join("ssh_config");
    sshd.write_ssh_config(&ssh_cfg, "");

    let profile_path = work.path().join("remote-attach.toml");
    std::fs::write(
        &profile_path,
        format!(
            r#"
mode = "remote"

[provision]
remote_cache_dir = "{}"

[backend]
type = "ssh"
target = "testbox"
ssh_config = "{}"

[agent]
command = "python3"
args = ["-u", "{}"]
cwd = "{}"
"#,
            remote_cache.display(),
            ssh_cfg.display(),
            agent_script.display(),
            remote_workspace.display(),
        ),
    )
    .unwrap();

    let mut child = TokioCommand::new(hand_bin())
        .args([
            "left",
            "--profile",
            profile_path.to_str().unwrap(),
            "--attach",
            report_file.to_str().unwrap(),
            "--attach",
            configs_dir.to_str().unwrap(),
            "--attach",
            dup_a.to_str().unwrap(),
            "--attach",
            dup_b.to_str().unwrap(),
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn hand left (remote attach)");

    let left_pid = child.id().unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());

    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "session/new",
            "params": { "cwd": "/ignored", "mcpServers": [] }
        }),
    )
    .await;
    let resp = recv_json_line(&mut stdout).await;
    let sp = &resp["result"]["systemPrompt"];
    assert_eq!(sp["mode"], json!("append"));
    let prompt_text = sp["content"][0]["text"].as_str().unwrap();
    let entries = parse_attached_entries(prompt_text);
    assert_eq!(entries.len(), 4, "prompt_text={prompt_text}");

    let attach_prefix = format!("/tmp/bb-hands-attach-{left_pid}-");
    for (_, path) in &entries {
        assert!(
            path.starts_with(&attach_prefix),
            "expected remote path under {attach_prefix}, got {path}"
        );
    }

    assert_eq!(entries[0].0, "file");
    assert_eq!(Path::new(&entries[0].1).file_name().unwrap(), "report.txt");
    assert_ne!(entries[0].1, report_file.to_string_lossy());

    assert_eq!(entries[1].0, "directory");
    assert_eq!(Path::new(&entries[1].1).file_name().unwrap(), "configs");
    assert_ne!(entries[1].1, configs_dir.to_string_lossy());

    assert_eq!(entries[2].0, "file");
    assert_eq!(Path::new(&entries[2].1).file_name().unwrap(), "dup.txt");
    assert_eq!(entries[3].0, "file");
    assert_eq!(Path::new(&entries[3].1).file_name().unwrap(), "dup.txt");
    assert_ne!(entries[2].1, entries[3].1, "duplicate filenames must not overwrite each other");

    let remote_attach_root = Path::new(&entries[0].1).parent().unwrap().to_path_buf();
    assert!(remote_attach_root.exists());

    // Remote agent reads all transferred files at the remote paths from systemPrompt
    for (req_id, path, expected) in [
        (2, entries[0].1.clone(), "remote report body"),
        (3, format!("{}/app.toml", entries[1].1), "key = \"val\"\n"),
        (4, format!("{}/nested/deep.txt", entries[1].1), "deep remote content"),
        (5, entries[2].1.clone(), "content from A"),
        (6, entries[3].1.clone(), "content from B"),
    ] {
        send_json_line(
            &mut stdin,
            &json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "method": "test/read_file",
                "params": { "path": path }
            }),
        )
        .await;
        let r = recv_json_line(&mut stdout).await;
        assert_eq!(r["result"]["content"], json!(expected));
    }

    // session/fork with existing systemPrompt merges cleanly
    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "session/fork",
            "params": {
                "sessionId": "s-1",
                "cwd": "/ignored",
                "mcpServers": [],
                "systemPrompt": {
                    "mode": "append",
                    "content": [{ "type": "text", "text": "existing fork prompt" }]
                }
            }
        }),
    )
    .await;
    let fork_resp = recv_json_line(&mut stdout).await;
    let fork_blocks = fork_resp["result"]["systemPrompt"]["content"].as_array().unwrap();
    assert_eq!(fork_blocks.len(), 2);
    assert_eq!(fork_blocks[0]["text"], json!("existing fork prompt"));
    assert!(fork_blocks[1]["text"].as_str().unwrap().contains("report.txt"));

    drop(stdin);
    let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(status.success());

    // Wait briefly for remote hand right to exit and drop DirGuard
    for _ in 0..40 {
        if !remote_attach_root.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        !remote_attach_root.exists(),
        "remote attach directory {} was not cleaned up on exit",
        remote_attach_root.display()
    );
}

#[tokio::test]
async fn test_attach_missing_path_fails_fast() {
    let work = TempDir::new().unwrap();
    let profile_path = work.path().join("profile.toml");
    std::fs::write(
        &profile_path,
        r#"
mode = "local"
[agent]
command = "true"
"#,
    )
    .unwrap();

    let missing = work.path().join("does-not-exist.txt");
    let out = TokioCommand::new(hand_bin())
        .args([
            "left",
            "--profile",
            profile_path.to_str().unwrap(),
            "--attach",
            missing.to_str().unwrap(),
            "dummy-host",
        ])
        .stdin(Stdio::null())
        .output()
        .await
        .unwrap();

    assert!(!out.status.success(), "missing --attach path must fail fast");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("does-not-exist.txt"),
        "expected stderr to mention missing path, got: {stderr}"
    );
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ProxyAction {
    Forward,
    Blackhole,
    Drop,
}

struct ControllableTcpProxy {
    port: u16,
    state_tx: tokio::sync::watch::Sender<ProxyAction>,
    dropped_count: Arc<AtomicUsize>,
    forwarded_count: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

impl ControllableTcpProxy {
    async fn start(upstream_port: u16) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind tcp proxy");
        let port = listener.local_addr().unwrap().port();
        let (state_tx, state_rx) = tokio::sync::watch::channel(ProxyAction::Forward);
        let dropped_count = Arc::new(AtomicUsize::new(0));
        let forwarded_count = Arc::new(AtomicUsize::new(0));
        let dropped_c = Arc::clone(&dropped_count);
        let forwarded_c = Arc::clone(&forwarded_count);

        let task = tokio::spawn(async move {
            loop {
                let Ok((client, _)) = listener.accept().await else {
                    break;
                };
                let rx = state_rx.clone();
                let dropped_c = Arc::clone(&dropped_c);
                let forwarded_c = Arc::clone(&forwarded_c);
                tokio::spawn(async move {
                    if *rx.borrow() == ProxyAction::Drop {
                        dropped_c.fetch_add(1, Ordering::SeqCst);
                        return;
                    }
                    forwarded_c.fetch_add(1, Ordering::SeqCst);
                    let Ok(upstream) = tokio::net::TcpStream::connect(("127.0.0.1", upstream_port))
                        .await
                    else {
                        return;
                    };
                    let _ = client.set_nodelay(true);
                    let _ = upstream.set_nodelay(true);

                    let (c_r, c_w) = client.into_split();
                    let (u_r, u_w) = upstream.into_split();

                    async fn relay(
                        mut reader: tokio::net::tcp::OwnedReadHalf,
                        mut writer: tokio::net::tcp::OwnedWriteHalf,
                        mut state: tokio::sync::watch::Receiver<ProxyAction>,
                    ) {
                        let mut buf = vec![0u8; 16 * 1024];
                        loop {
                            let action = *state.borrow_and_update();
                            match action {
                                ProxyAction::Drop => break,
                                ProxyAction::Blackhole => {
                                    if state.changed().await.is_err() {
                                        break;
                                    }
                                    continue;
                                }
                                ProxyAction::Forward => {}
                            }

                            let read_n = tokio::select! {
                                r = reader.read(&mut buf) => match r {
                                    Ok(0) | Err(_) => break,
                                    Ok(n) => n,
                                },
                                changed = state.changed() => {
                                    if changed.is_err() {
                                        break;
                                    }
                                    continue;
                                }
                            };

                            loop {
                                let current = *state.borrow_and_update();
                                match current {
                                    ProxyAction::Drop => return,
                                    ProxyAction::Blackhole => {
                                        if state.changed().await.is_err() {
                                            return;
                                        }
                                    }
                                    ProxyAction::Forward => break,
                                }
                            }

                            let write_res = tokio::select! {
                                w = writer.write_all(&buf[..read_n]) => w,
                                changed = state.changed() => {
                                    if changed.is_err() {
                                        return;
                                    }
                                    if *state.borrow_and_update() == ProxyAction::Drop {
                                        return;
                                    }
                                    continue;
                                }
                            };
                            if write_res.is_err() {
                                break;
                            }
                        }
                    }

                    let rx1 = rx.clone();
                    let rx2 = rx.clone();
                    let mut rx3 = rx;
                    tokio::select! {
                        _ = relay(c_r, u_w, rx1) => {}
                        _ = relay(u_r, c_w, rx2) => {}
                        _ = async {
                            loop {
                                if *rx3.borrow_and_update() == ProxyAction::Drop {
                                    break;
                                }
                                if rx3.changed().await.is_err() {
                                    break;
                                }
                            }
                        } => {}
                    }
                });
            }
        });

        Self {
            port,
            state_tx,
            dropped_count,
            forwarded_count,
            task,
        }
    }

    fn set_action(&self, action: ProxyAction) {
        let _ = self.state_tx.send(action);
    }

    async fn wait_for_dropped(&self, min: usize, timeout: Duration) {
        let deadline = tokio::time::Instant::now() + timeout;
        while self.dropped_count.load(Ordering::SeqCst) < min {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for proxy dropped_count >= {min} (got {})",
                self.dropped_count.load(Ordering::SeqCst)
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn wait_for_forwarded(&self, min: usize, timeout: Duration) {
        let deadline = tokio::time::Instant::now() + timeout;
        while self.forwarded_count.load(Ordering::SeqCst) < min {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for proxy forwarded_count >= {min} (got {})",
                self.forwarded_count.load(Ordering::SeqCst)
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

impl Drop for ControllableTcpProxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn write_proxy_ssh_config(
    sshd: &TestSshd,
    work_dir: &Path,
    proxy_port: u16,
    extra_directives: &str,
) -> PathBuf {
    let host_pub = std::fs::read_to_string(sshd._dir.path().join("host_ed25519.pub"))
        .expect("read host pub");
    let known_hosts = work_dir.join(format!("known_hosts_proxy_{proxy_port}"));
    std::fs::write(&known_hosts, format!("[127.0.0.1]:{proxy_port} {host_pub}"))
        .expect("write proxy known_hosts");

    let ssh_cfg = work_dir.join(format!("ssh_config_proxy_{proxy_port}"));
    let user = current_user();
    let content = format!(
        "Host flakybox\n\
           HostName 127.0.0.1\n\
           Port {proxy_port}\n\
           User {user}\n\
           IdentityFile {}\n\
           IdentitiesOnly yes\n\
           IdentityAgent none\n\
           UserKnownHostsFile {}\n\
           StrictHostKeyChecking yes\n\
           {extra_directives}\n",
        sshd.client_key.display(),
        known_hosts.display(),
    );
    std::fs::write(&ssh_cfg, content).expect("write proxy ssh_config");
    ssh_cfg
}

#[tokio::test]
async fn test_local_mode_flaky_stall_survives_and_blackhole_exits_nonzero() {
    let sshd = TestSshd::start().await;
    let proxy = ControllableTcpProxy::start(sshd.port).await;
    let work = TempDir::new().unwrap();
    let remote_cache = work.path().join("remote-cache");
    let remote_workspace = work.path().join("remote-ws");
    std::fs::create_dir_all(&remote_workspace).unwrap();

    let agent_script = work.path().join("acp_agent.py");
    std::fs::write(&agent_script, ACP_AGENT_SCRIPT).unwrap();

    let ssh_cfg = write_proxy_ssh_config(
        &sshd,
        work.path(),
        proxy.port,
        "ServerAliveInterval 1\nServerAliveCountMax 2\nConnectTimeout 1",
    );

    let profile_path = work.path().join("local-flaky.toml");
    std::fs::write(
        &profile_path,
        format!(
            r#"
mode = "local"

[provision]
remote_cache_dir = "{}"

[agent]
command = "python3"
args = ["-u", "{}"]
cwd = "{}"

[remote_mcp]
server_name = "remote_tools"
shell = ["/bin/sh", "-c"]
tools = ["bash"]
"#,
            remote_cache.display(),
            agent_script.display(),
            remote_workspace.display(),
        ),
    )
    .unwrap();

    let mut child = TokioCommand::new(hand_bin())
        .args([
            "left",
            "--profile",
            profile_path.to_str().unwrap(),
            "--ssh-config",
            ssh_cfg.to_str().unwrap(),
            "flakybox",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn hand left (local flaky)");

    let left_pid = child.id().unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let mut stderr = child.stderr.take().unwrap();

    send_json_line(
        &mut stdin,
        &json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}}),
    )
    .await;
    let _ = recv_json_line(&mut stdout).await;

    send_json_line(
        &mut stdin,
        &json!({"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": {"cwd": "/tmp", "mcpServers": []}}),
    )
    .await;
    let _ = recv_json_line(&mut stdout).await;

    // 1. Transient flaky blackhole shorter than keepalive budget -> session must survive
    proxy.set_action(ProxyAction::Blackhole);
    tokio::time::sleep(Duration::from_millis(1200)).await;
    proxy.set_action(ProxyAction::Forward);

    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "test/mcp_call",
            "params": {
                "server": "remote_tools",
                "calls": [{ "name": "bash", "arguments": { "command": "echo survived_jitter" } }]
            }
        }),
    )
    .await;
    let mcp_resp = recv_json_line(&mut stdout).await;
    assert!(
        mcp_resp["result"]["calls"][0]["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("survived_jitter"),
        "expected session to survive brief jitter, got: {mcp_resp}"
    );

    // 2. Permanent blackhole while client stdin stays open -> left hand retries and then exits non-zero
    proxy.set_action(ProxyAction::Blackhole);
    let status = tokio::time::timeout(Duration::from_secs(20), child.wait())
        .await
        .expect("local mode hand left hung after SSH blackhole")
        .expect("wait hand left");

    let mut stderr_buf = Vec::new();
    let _ = stderr.read_to_end(&mut stderr_buf).await;
    let stderr_text = String::from_utf8_lossy(&stderr_buf);

    assert!(
        !status.success(),
        "local mode hand left must exit non-zero on SSH blackhole; stderr={stderr_text}"
    );
    assert!(
        stderr_text.contains("SSH") && stderr_text.to_ascii_lowercase().contains("timeout"),
        "expected SSH timeout reason on stderr, got: {stderr_text}"
    );
    assert!(
        !PathBuf::from(format!("/tmp/hand-left-{left_pid}.sock")).exists(),
        "left UDS socket was not cleaned up after SSH disconnect"
    );

    drop(stdin);
}

#[tokio::test]
async fn test_remote_mode_abrupt_drop_and_blackhole_exit_nonzero_with_reason() {
    let sshd = TestSshd::start().await;
    let work = TempDir::new().unwrap();
    let remote_cache = work.path().join("remote-cache");
    let remote_workspace = work.path().join("remote-ws");
    std::fs::create_dir_all(&remote_workspace).unwrap();

    let agent_script = work.path().join("remote_agent.py");
    std::fs::write(&agent_script, ACP_AGENT_SCRIPT).unwrap();

    for (label, action, expected_substr) in [
        ("abrupt_drop", ProxyAction::Drop, "ssh"),
        ("blackhole", ProxyAction::Blackhole, "timeout"),
    ] {
        let proxy = ControllableTcpProxy::start(sshd.port).await;
        let ssh_cfg = write_proxy_ssh_config(
            &sshd,
            work.path(),
            proxy.port,
            "ServerAliveInterval 1\nServerAliveCountMax 2",
        );

        let profile_path = work.path().join(format!("remote-{label}.toml"));
        std::fs::write(
            &profile_path,
            format!(
                r#"
mode = "remote"

[provision]
remote_cache_dir = "{}"

[backend]
type = "ssh"
target = "flakybox"
ssh_config = "{}"

[agent]
command = "python3"
args = ["-u", "{}"]
cwd = "{}"
"#,
                remote_cache.display(),
                ssh_cfg.display(),
                agent_script.display(),
                remote_workspace.display(),
            ),
        )
        .unwrap();

        let mut child = TokioCommand::new(hand_bin())
            .args(["left", "--profile", profile_path.to_str().unwrap()])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap_or_else(|e| panic!("spawn hand left ({label}): {e}"));

        let mut stdin = child.stdin.take().unwrap();
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        let mut stderr = child.stderr.take().unwrap();

        send_json_line(
            &mut stdin,
            &json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}}),
        )
        .await;
        let resp = recv_json_line(&mut stdout).await;
        assert_eq!(resp["id"], json!(1));

        // Trigger network failure while client stdin remains open
        proxy.set_action(action);

        let status = tokio::time::timeout(Duration::from_secs(12), child.wait())
            .await
            .unwrap_or_else(|_| panic!("remote mode hand left hung on {label}"))
            .expect("wait hand left");

        let mut stderr_buf = Vec::new();
        let _ = stderr.read_to_end(&mut stderr_buf).await;
        let stderr_text = String::from_utf8_lossy(&stderr_buf);

        assert!(
            !status.success(),
            "remote mode hand left must exit non-zero on {label}; stderr={stderr_text}"
        );
        assert!(
            stderr_text.to_ascii_lowercase().contains(expected_substr),
            "expected stderr for {label} to contain `{expected_substr}`, got: {stderr_text}"
        );

        drop(stdin);
    }
}

#[tokio::test]
async fn test_remote_mode_agent_crash_exits_nonzero_with_status() {
    let sshd = TestSshd::start().await;
    let work = TempDir::new().unwrap();
    let remote_cache = work.path().join("remote-cache");
    let remote_workspace = work.path().join("remote-ws");
    std::fs::create_dir_all(&remote_workspace).unwrap();

    let crashing_agent = work.path().join("crash_agent.py");
    std::fs::write(
        &crashing_agent,
        r#"
import json
import sys

for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    if msg.get("method") == "initialize":
        sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": msg.get("id"), "result": {"ok": True}}) + "\n")
        sys.stdout.flush()
    elif msg.get("method") == "test/crash":
        sys.stderr.write("remote agent fatal boom\n")
        sys.stderr.flush()
        sys.exit(42)
"#,
    )
    .unwrap();

    let ssh_cfg = work.path().join("ssh_config");
    sshd.write_ssh_config(&ssh_cfg, "");

    let profile_path = work.path().join("remote-crash.toml");
    std::fs::write(
        &profile_path,
        format!(
            r#"
mode = "remote"

[provision]
remote_cache_dir = "{}"

[backend]
type = "ssh"
target = "testbox"
ssh_config = "{}"

[agent]
command = "python3"
args = ["-u", "{}"]
cwd = "{}"
"#,
                remote_cache.display(),
                ssh_cfg.display(),
                crashing_agent.display(),
                remote_workspace.display(),
            ),
    )
    .unwrap();

    let mut child = TokioCommand::new(hand_bin())
        .args(["left", "--profile", profile_path.to_str().unwrap()])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn hand left (remote crash)");

    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let mut stderr = child.stderr.take().unwrap();

    send_json_line(
        &mut stdin,
        &json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}}),
    )
    .await;
    let resp = recv_json_line(&mut stdout).await;
    assert_eq!(resp["result"]["ok"], json!(true));

    send_json_line(
        &mut stdin,
        &json!({"jsonrpc": "2.0", "id": 2, "method": "test/crash", "params": {}}),
    )
    .await;

    let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .expect("hand left hung after remote agent crash")
        .expect("wait hand left");

    let mut stderr_buf = Vec::new();
    let _ = stderr.read_to_end(&mut stderr_buf).await;
    let stderr_text = String::from_utf8_lossy(&stderr_buf);

    assert!(
        !status.success(),
        "hand left must exit non-zero when remote agent crashes; stderr={stderr_text}"
    );
    assert!(
        stderr_text.contains("42") || stderr_text.contains("remote agent fatal boom"),
        "expected remote agent crash details on stderr, got: {stderr_text}"
    );

    drop(stdin);
}

#[tokio::test]
async fn test_ssh_connect_timeout_on_blackhole_server() {
    // Real TCP listener that accepts connections and never sends an SSH banner
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind blackhole listener");
    let blackhole_port = listener.local_addr().unwrap().port();
    let hold_task = tokio::spawn(async move {
        let mut sockets = Vec::new();
        while let Ok((sock, _)) = listener.accept().await {
            sockets.push(sock);
        }
    });

    let work = TempDir::new().unwrap();
    let ssh_cfg = work.path().join("ssh_config_blackhole");
    std::fs::write(
        &ssh_cfg,
        format!(
            "Host hungbox\n\
               HostName 127.0.0.1\n\
               Port {blackhole_port}\n\
               User {}\n\
               StrictHostKeyChecking no\n\
               IdentityAgent none\n\
               ConnectTimeout 2\n",
            current_user()
        ),
    )
    .unwrap();

    let profile_path = work.path().join("profile.toml");
    std::fs::write(
        &profile_path,
        r#"
mode = "local"
[agent]
command = "true"
"#,
    )
    .unwrap();

    let out = tokio::time::timeout(
        Duration::from_secs(10),
        TokioCommand::new(hand_bin())
            .args([
                "left",
                "--profile",
                profile_path.to_str().unwrap(),
                "--ssh-config",
                ssh_cfg.to_str().unwrap(),
                "hungbox",
            ])
            .stdin(Stdio::null())
            .output(),
    )
    .await
    .expect("hand left hung instead of honoring ConnectTimeout")
    .expect("run hand left");

    hold_task.abort();

    assert!(!out.status.success(), "blackhole connect must fail");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("timed out"),
        "expected ConnectTimeout error message on stderr, got: {stderr}"
    );
}

#[tokio::test]
async fn test_remote_mode_list_tools_empty_and_name_collision() {
    let sshd = TestSshd::start().await;
    let work = TempDir::new().unwrap();
    let remote_cache = work.path().join("remote-cache");
    let remote_workspace = work.path().join("remote-ws");
    std::fs::create_dir_all(&remote_workspace).unwrap();

    let agent_script = work.path().join("remote_agent.py");
    std::fs::write(&agent_script, ACP_AGENT_SCRIPT).unwrap();

    let host_stdio_script = work.path().join("host_stdio_mcp.py");
    std::fs::write(&host_stdio_script, HOST_STDIO_MCP_SCRIPT).unwrap();

    let ssh_cfg = work.path().join("ssh_config");
    sshd.write_ssh_config(&ssh_cfg, "");

    let profile_path = work.path().join("remote-list-tools.toml");
    std::fs::write(
        &profile_path,
        format!(
            r#"
mode = "remote"

[provision]
remote_cache_dir = "{}"

[backend]
type = "ssh"
target = "testbox"
ssh_config = "{}"

[agent]
command = "python3"
args = ["-u", "{}"]
cwd = "{}"
"#,
            remote_cache.display(),
            ssh_cfg.display(),
            agent_script.display(),
            remote_workspace.display(),
        ),
    )
    .unwrap();

    let mut child = TokioCommand::new(hand_bin())
        .args(["left", "--profile", profile_path.to_str().unwrap()])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn hand left (remote list_tools edge cases)");

    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());

    // 1. Empty mcpServers + existing override systemPrompt
    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "session/new",
            "params": {
                "cwd": "/ignored",
                "mcpServers": [],
                "systemPrompt": {
                    "mode": "override",
                    "content": [{ "type": "text", "text": "custom system prompt" }]
                }
            }
        }),
    )
    .await;
    let empty_sess = recv_json_line(&mut stdout).await;
    let empty_servers = empty_sess["result"]["mcpServers"].as_array().unwrap();
    assert_eq!(empty_servers.len(), 1);
    assert_eq!(empty_servers[0]["name"], json!("remote"));

    let empty_sp = &empty_sess["result"]["systemPrompt"];
    assert_eq!(empty_sp["mode"], json!("override"));
    let empty_blocks = empty_sp["content"].as_array().unwrap();
    assert_eq!(empty_blocks.len(), 2);
    assert_eq!(empty_blocks[0]["text"], json!("custom system prompt"));
    let appended = empty_blocks[1]["text"].as_str().unwrap();
    assert!(appended.contains("- remote\n"), "appended={appended}");
    assert!(appended.contains("`remote`"), "appended={appended}");
    assert!(appended.contains("list_tools"), "appended={appended}");

    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "test/mcp_call",
            "params": {
                "server": "remote",
                "calls": [{ "name": "list_tools", "arguments": {} }]
            }
        }),
    )
    .await;
    let empty_list = recv_json_line(&mut stdout).await;
    assert_eq!(empty_list["result"]["calls"][0]["result"]["isError"], json!(false));
    let empty_list_text = empty_list["result"]["calls"][0]["result"]["content"][0]["text"]
        .as_str()
        .unwrap();
    assert!(
        empty_list_text.starts_with("[remote]\n- list_tools:"),
        "empty_list_text={empty_list_text}"
    );

    // 2. Host MCP server already named "remote" -> hand MCP server disambiguates to "remote-1"
    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "session/load",
            "params": {
                "sessionId": "s-collision",
                "cwd": "/ignored",
                "mcpServers": [
                    {
                        "name": "remote",
                        "command": "python3",
                        "args": ["-u", host_stdio_script.to_str().unwrap()],
                        "env": []
                    }
                ]
            }
        }),
    )
    .await;
    let coll_sess = recv_json_line(&mut stdout).await;
    let coll_servers = coll_sess["result"]["mcpServers"].as_array().unwrap();
    assert_eq!(coll_servers.len(), 2);
    assert_eq!(coll_servers[0]["name"], json!("remote"));
    assert_eq!(coll_servers[1]["name"], json!("remote-1"));

    let coll_sp_text = coll_sess["result"]["systemPrompt"]["content"][0]["text"]
        .as_str()
        .unwrap();
    assert!(coll_sp_text.contains("- remote\n"), "coll_sp_text={coll_sp_text}");
    assert!(coll_sp_text.contains("- remote-1\n"), "coll_sp_text={coll_sp_text}");
    assert!(coll_sp_text.contains("`remote-1`"), "coll_sp_text={coll_sp_text}");

    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "test/mcp_call",
            "params": {
                "server": "remote-1",
                "calls": [{ "name": "list_tools", "arguments": {} }]
            }
        }),
    )
    .await;
    let coll_list = recv_json_line(&mut stdout).await;
    assert_eq!(coll_list["result"]["calls"][0]["result"]["isError"], json!(false));
    let coll_list_text = coll_list["result"]["calls"][0]["result"]["content"][0]["text"]
        .as_str()
        .unwrap();
    assert!(
        coll_list_text.contains("[remote]\n- host_stdio_echo:"),
        "coll_list_text={coll_list_text}"
    );
    assert!(
        coll_list_text.contains("[remote-1]\n- list_tools:"),
        "coll_list_text={coll_list_text}"
    );

    drop(stdin);
    let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .expect("hand left did not exit")
        .expect("wait hand left");
    assert!(status.success(), "hand left exited with {status}");
}

#[tokio::test]
async fn test_local_mode_set_cwd_updates_all_right_mcp_tools_and_validates_errors() {
    let sshd = TestSshd::start().await;
    let work = TempDir::new().unwrap();
    let remote_cache = work.path().join("remote-cache");

    let initial_dir = work.path().join("initial-dir");
    let spaced_dir = work.path().join("dir with space");
    let nested_dir = spaced_dir.join("nested");
    let sibling_dir = spaced_dir.join("sibling");
    let target_dir = work.path().join("target-dir");
    let symlink_dir = work.path().join("link-to-target");

    std::fs::create_dir_all(&initial_dir).unwrap();
    std::fs::create_dir_all(&nested_dir).unwrap();
    std::fs::create_dir_all(&sibling_dir).unwrap();
    std::fs::create_dir_all(&target_dir).unwrap();
    std::os::unix::fs::symlink(&target_dir, &symlink_dir).unwrap();

    // Seed a distinct file in initial_dir so grep/glob verify we switched away from it
    std::fs::write(initial_dir.join("old.txt"), "initial_only_marker\n").unwrap();

    let canonical_spaced = std::fs::canonicalize(&spaced_dir).unwrap();
    let canonical_nested = std::fs::canonicalize(&nested_dir).unwrap();
    let canonical_sibling = std::fs::canonicalize(&sibling_dir).unwrap();
    let canonical_target = std::fs::canonicalize(&target_dir).unwrap();
    let canonical_home = std::fs::canonicalize(std::env::var("HOME").expect("HOME env")).unwrap();

    let agent_script = work.path().join("acp_agent.py");
    std::fs::write(&agent_script, ACP_AGENT_SCRIPT).unwrap();

    let ssh_cfg = work.path().join("ssh_config");
    sshd.write_ssh_config(&ssh_cfg, "");

    // Profile omits [remote_mcp].tools to verify default_tools() includes set_cwd
    let profile_path = work.path().join("local-set-cwd.toml");
    std::fs::write(
        &profile_path,
        format!(
            r#"
mode = "local"

[provision]
remote_cache_dir = "{}"

[agent]
command = "python3"
args = ["-u", "{}"]
cwd = "{}"

[remote_mcp]
server_name = "remote"
shell = ["/bin/sh", "-c"]
"#,
            remote_cache.display(),
            agent_script.display(),
            initial_dir.display()
        ),
    )
    .unwrap();

    let mut child = TokioCommand::new(hand_bin())
        .args([
            "left",
            "--profile",
            profile_path.to_str().unwrap(),
            "--ssh-config",
            ssh_cfg.to_str().unwrap(),
            "ssh://testbox",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn hand left for set_cwd test");

    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());

    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "session/new",
            "params": { "cwd": "/local/ignored", "mcpServers": [] }
        }),
    )
    .await;
    let _sess_resp = recv_json_line(&mut stdout).await;

    // 1. Verify default tools include set_cwd, exercise path forms, all tools, and error handling
    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "test/mcp_call",
            "params": {
                "server": "remote",
                "calls": [
                    { "name": "list_tools", "arguments": {} },
                    { "name": "set_cwd", "arguments": { "path": spaced_dir.to_str().unwrap() } },
                    { "name": "set_cwd", "arguments": { "path": "nested" } },
                    { "name": "set_cwd", "arguments": { "path": "../sibling" } },
                    { "name": "set_cwd", "arguments": { "path": symlink_dir.to_str().unwrap() } },
                    { "name": "set_cwd", "arguments": { "path": "~" } },
                    { "name": "set_cwd", "arguments": { "path": "~/." } },
                    { "name": "set_cwd", "arguments": { "path": target_dir.to_str().unwrap() } },
                    { "name": "write", "arguments": { "path": "note.txt", "content": "before_token\n" } },
                    { "name": "edit", "arguments": { "path": "note.txt", "old_string": "before_token", "new_string": "after_token" } },
                    { "name": "read", "arguments": { "path": "note.txt" } },
                    { "name": "grep", "arguments": { "pattern": "token" } },
                    { "name": "glob", "arguments": { "pattern": "*.txt" } },
                    { "name": "bash", "arguments": { "command": "pwd" } },
                    { "name": "set_cwd", "arguments": { "path": "" } },
                    { "name": "set_cwd", "arguments": { "path": "   " } },
                    { "name": "set_cwd", "arguments": { "path": "missing-dir" } },
                    { "name": "set_cwd", "arguments": { "path": "note.txt" } },
                    { "name": "bash", "arguments": { "command": "pwd" } }
                ]
            }
        }),
    )
    .await;
    let resp = recv_json_line(&mut stdout).await;

    let tools = resp["result"]["tools"]["result"]["tools"]
        .as_array()
        .unwrap();
    let tool_names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
    assert_eq!(
        tool_names,
        vec![
            "read",
            "write",
            "edit",
            "grep",
            "glob",
            "bash",
            "set_cwd",
            "list_tools"
        ]
    );

    let calls = resp["result"]["calls"].as_array().unwrap();
    let text_at = |idx: usize| calls[idx]["result"]["content"][0]["text"].as_str().unwrap();

    // list_tools includes set_cwd
    assert_eq!(calls[0]["result"]["isError"], json!(false));
    assert!(
        text_at(0).contains("- set_cwd: "),
        "list_tools missing set_cwd: {}",
        text_at(0)
    );

    // Absolute path with spaces
    assert_eq!(calls[1]["result"]["isError"], json!(false));
    assert_eq!(
        text_at(1),
        format!("working directory set to {}", canonical_spaced.display())
    );

    // Relative child directory
    assert_eq!(calls[2]["result"]["isError"], json!(false));
    assert_eq!(
        text_at(2),
        format!("working directory set to {}", canonical_nested.display())
    );

    // Relative parent traversal
    assert_eq!(calls[3]["result"]["isError"], json!(false));
    assert_eq!(
        text_at(3),
        format!("working directory set to {}", canonical_sibling.display())
    );

    // Symlink resolves to canonical target directory
    assert_eq!(calls[4]["result"]["isError"], json!(false));
    assert_eq!(
        text_at(4),
        format!("working directory set to {}", canonical_target.display())
    );

    // ~ and ~/. expand to HOME
    assert_eq!(calls[5]["result"]["isError"], json!(false));
    assert_eq!(
        text_at(5),
        format!("working directory set to {}", canonical_home.display())
    );
    assert_eq!(calls[6]["result"]["isError"], json!(false));
    assert_eq!(
        text_at(6),
        format!("working directory set to {}", canonical_home.display())
    );

    // Switch back to target_dir and verify write/edit/read/grep/glob/bash
    assert_eq!(calls[7]["result"]["isError"], json!(false));
    assert_eq!(calls[8]["result"]["isError"], json!(false));
    assert_eq!(calls[9]["result"]["isError"], json!(false));
    assert_eq!(calls[10]["result"]["isError"], json!(false));
    assert_eq!(text_at(10), "1\tafter_token\n");
    assert_eq!(
        std::fs::read_to_string(target_dir.join("note.txt")).unwrap(),
        "after_token\n"
    );

    assert_eq!(calls[11]["result"]["isError"], json!(false));
    assert_eq!(text_at(11), "note.txt:1:after_token");

    assert_eq!(calls[12]["result"]["isError"], json!(false));
    assert_eq!(text_at(12), "note.txt");

    assert_eq!(calls[13]["result"]["isError"], json!(false));
    assert!(
        text_at(13).contains(&canonical_target.display().to_string()),
        "bash pwd mismatch: {}",
        text_at(13)
    );

    // Invalid set_cwd inputs fail fast without mutating cwd
    for idx in [14usize, 15, 16, 17] {
        assert_eq!(
            calls[idx]["result"]["isError"],
            json!(true),
            "expected error for call {idx}: {}",
            calls[idx]
        );
    }
    assert!(text_at(17).contains("not a directory"), "text={}", text_at(17));

    assert_eq!(calls[18]["result"]["isError"], json!(false));
    assert!(
        text_at(18).contains(&canonical_target.display().to_string()),
        "cwd changed after failed set_cwd calls: {}",
        text_at(18)
    );

    // 2. Verify updated cwd persists across a brand-new mcp-bridge / McpRight stream
    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "test/mcp_call",
            "params": {
                "server": "remote",
                "calls": [
                    { "name": "bash", "arguments": { "command": "pwd" } },
                    { "name": "read", "arguments": { "path": "note.txt" } }
                ]
            }
        }),
    )
    .await;
    let second_resp = recv_json_line(&mut stdout).await;
    let second_calls = second_resp["result"]["calls"].as_array().unwrap();
    assert_eq!(second_calls[0]["result"]["isError"], json!(false));
    assert!(
        second_calls[0]["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains(&canonical_target.display().to_string()),
        "cwd did not persist across mcp-bridge streams: {}",
        second_calls[0]
    );
    assert_eq!(second_calls[1]["result"]["isError"], json!(false));
    assert_eq!(
        second_calls[1]["result"]["content"][0]["text"]
            .as_str()
            .unwrap(),
        "1\tafter_token\n"
    );

    drop(stdin);
    let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .expect("hand left did not exit")
        .expect("wait hand left");
    assert!(status.success(), "hand left exited with {status}");

    // 3. Verify explicit [remote_mcp].tools allowlist without set_cwd rejects set_cwd
    let restricted_profile = work.path().join("local-restricted-tools.toml");
    std::fs::write(
        &restricted_profile,
        format!(
            r#"
mode = "local"

[provision]
remote_cache_dir = "{}"

[agent]
command = "python3"
args = ["-u", "{}"]
cwd = "{}"

[remote_mcp]
server_name = "restricted"
tools = ["read", "bash"]
"#,
            remote_cache.display(),
            agent_script.display(),
            initial_dir.display()
        ),
    )
    .unwrap();

    let mut restricted_child = TokioCommand::new(hand_bin())
        .args([
            "left",
            "--profile",
            restricted_profile.to_str().unwrap(),
            "--ssh-config",
            ssh_cfg.to_str().unwrap(),
            "ssh://testbox",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn hand left for restricted tools test");

    let mut r_stdin = restricted_child.stdin.take().unwrap();
    let mut r_stdout = BufReader::new(restricted_child.stdout.take().unwrap());

    send_json_line(
        &mut r_stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "session/new",
            "params": { "cwd": "/local/ignored", "mcpServers": [] }
        }),
    )
    .await;
    let _ = recv_json_line(&mut r_stdout).await;

    send_json_line(
        &mut r_stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "test/mcp_call",
            "params": {
                "server": "restricted",
                "calls": [
                    { "name": "set_cwd", "arguments": { "path": target_dir.to_str().unwrap() } }
                ]
            }
        }),
    )
    .await;
    let r_resp = recv_json_line(&mut r_stdout).await;
    let r_tools: Vec<&str> = r_resp["result"]["tools"]["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert_eq!(r_tools, vec!["read", "bash", "list_tools"]);
    assert!(
        r_resp["result"]["calls"][0].get("error").is_some(),
        "disabled set_cwd should return JSON-RPC error, got: {}",
        r_resp["result"]["calls"][0]
    );

    drop(r_stdin);
    let r_status = tokio::time::timeout(Duration::from_secs(10), restricted_child.wait())
        .await
        .expect("restricted hand left did not exit")
        .expect("wait restricted hand left");
    assert!(r_status.success(), "restricted hand left exited with {r_status}");
}

// Persistent-MCP Python ACP agent that keeps one `hand mcp-bridge` subprocess alive across calls
const PERSISTENT_MCP_AGENT_SCRIPT: &str = r#"
import json
import os
import subprocess
import sys

state = {
    "mcp_servers": {},
    "open_proc": None,
    "next_mcp_id": 1,
}

def mcp_send(obj):
    proc = state["open_proc"]
    proc.stdin.write(json.dumps(obj) + "\n")
    proc.stdin.flush()

def mcp_recv():
    proc = state["open_proc"]
    while True:
        line = proc.stdout.readline()
        if not line:
            err = proc.stderr.read()
            return {"eof": True, "stderr": err}
        line = line.strip()
        if not line:
            continue
        return json.loads(line)

def next_id():
    i = state["next_mcp_id"]
    state["next_mcp_id"] += 1
    return i

for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    method = msg.get("method")
    req_id = msg.get("id")
    params = msg.get("params", {})

    if method == "initialize":
        resp = {"jsonrpc": "2.0", "id": req_id, "result": {"ok": True}}
    elif method in ("session/new", "session/load", "session/fork", "session/resume"):
        for s in params.get("mcpServers", []):
            state["mcp_servers"][s["name"]] = s
        resp = {"jsonrpc": "2.0", "id": req_id, "result": {"mcpServers": params.get("mcpServers", [])}}
    elif method == "test/mcp_open":
        srv = state["mcp_servers"][params["server"]]
        env = os.environ.copy()
        for item in srv.get("env", []):
            env[item["name"]] = item["value"]
        state["open_proc"] = subprocess.Popen(
            [srv["command"]] + srv.get("args", []),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        mcp_send({
            "jsonrpc": "2.0",
            "id": next_id(),
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": {"name": "persistent-test-agent", "version": "0.1.0"},
            },
        })
        init_resp = mcp_recv()
        mcp_send({"jsonrpc": "2.0", "method": "notifications/initialized"})
        resp = {"jsonrpc": "2.0", "id": req_id, "result": init_resp}
    elif method == "test/mcp_list_tools":
        mcp_send({"jsonrpc": "2.0", "id": next_id(), "method": "tools/list", "params": {}})
        resp = {"jsonrpc": "2.0", "id": req_id, "result": mcp_recv()}
    elif method == "test/mcp_call":
        mcp_send({
            "jsonrpc": "2.0",
            "id": next_id(),
            "method": "tools/call",
            "params": {"name": params["name"], "arguments": params.get("arguments", {})},
        })
        resp = {"jsonrpc": "2.0", "id": req_id, "result": mcp_recv()}
    elif method == "test/mcp_close":
        proc = state["open_proc"]
        state["open_proc"] = None
        if proc is not None:
            proc.stdin.close()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        resp = {"jsonrpc": "2.0", "id": req_id, "result": {"closed": True}}
    else:
        resp = {"jsonrpc": "2.0", "id": req_id, "result": {"echoMethod": method}}

    sys.stdout.write(json.dumps(resp) + "\n")
    sys.stdout.flush()
"#;

#[tokio::test]
async fn test_local_mode_auto_reconnect_inflight_and_cwd_preserved() {
    let sshd = TestSshd::start().await;
    let proxy = ControllableTcpProxy::start(sshd.port).await;
    let work = TempDir::new().unwrap();
    let remote_cache = work.path().join("remote-cache");
    let remote_workspace = work.path().join("remote-ws");
    let sub_dir = remote_workspace.join("sub_project");
    std::fs::create_dir_all(&sub_dir).unwrap();
    let canonical_sub = std::fs::canonicalize(&sub_dir).unwrap();
    let marker = work.path().join("inflight.started");

    let agent_script = work.path().join("persistent_agent.py");
    std::fs::write(&agent_script, PERSISTENT_MCP_AGENT_SCRIPT).unwrap();

    let ssh_cfg = write_proxy_ssh_config(
        &sshd,
        work.path(),
        proxy.port,
        "ServerAliveInterval 1\nServerAliveCountMax 2\nConnectTimeout 1",
    );

    let profile_path = work.path().join("local-reconnect-inflight.toml");
    std::fs::write(
        &profile_path,
        format!(
            r#"
mode = "local"

[provision]
remote_cache_dir = "{}"

[agent]
command = "python3"
args = ["-u", "{}"]
cwd = "{}"

[remote_mcp]
server_name = "remote_tools"
shell = ["/bin/sh", "-c"]
tools = ["bash", "set_cwd", "read"]

[reconnect]
max_attempts = 3
initial_delay_ms = 200
max_delay_ms = 500
"#,
            remote_cache.display(),
            agent_script.display(),
            remote_workspace.display(),
        ),
    )
    .unwrap();

    let mut child = TokioCommand::new(hand_bin())
        .args([
            "left",
            "--profile",
            profile_path.to_str().unwrap(),
            "--ssh-config",
            ssh_cfg.to_str().unwrap(),
            "flakybox",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn hand left (reconnect inflight)");

    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());

    send_json_line(
        &mut stdin,
        &json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}}),
    )
    .await;
    let _ = recv_json_line(&mut stdout).await;

    send_json_line(
        &mut stdin,
        &json!({"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": {"cwd": "/tmp", "mcpServers": []}}),
    )
    .await;
    let _ = recv_json_line(&mut stdout).await;

    // Open ONE persistent hand mcp-bridge process
    send_json_line(
        &mut stdin,
        &json!({"jsonrpc": "2.0", "id": 3, "method": "test/mcp_open", "params": {"server": "remote_tools"}}),
    )
    .await;
    let open_resp = recv_json_line(&mut stdout).await;
    assert_eq!(open_resp["result"]["result"]["serverInfo"]["name"], json!("bb-hands-right"));

    // Change cwd to sub_project before disconnect
    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "test/mcp_call",
            "params": { "name": "set_cwd", "arguments": { "path": sub_dir.to_str().unwrap() } }
        }),
    )
    .await;
    let cwd_resp = recv_json_line(&mut stdout).await;
    assert_eq!(cwd_resp["result"]["result"]["isError"], json!(false));

    // Launch an in-flight bash command that signals when it starts running on hand right
    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "test/mcp_call",
            "params": {
                "name": "bash",
                "arguments": {
                    "command": format!("touch '{}' && sleep 15 && echo should_not_complete", marker.display())
                }
            }
        }),
    )
    .await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !marker.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for remote bash command to start"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Drop the SSH connection while the tool call is in flight; let attempt 1 fail, then allow attempt 2
    proxy.set_action(ProxyAction::Drop);
    proxy.wait_for_dropped(1, Duration::from_secs(10)).await;
    proxy.set_action(ProxyAction::Forward);

    // The in-flight tool call must return a structured MCP tool error AFTER auto-reconnect succeeds
    let inflight_resp = recv_json_line(&mut stdout).await;
    assert!(
        inflight_resp["result"].get("eof").is_none(),
        "persistent mcp-bridge unexpectedly hit EOF during reconnect: {inflight_resp}"
    );
    assert_eq!(
        inflight_resp["result"]["result"]["isError"],
        json!(true),
        "expected interrupted tool call to return isError=true, got: {inflight_resp}"
    );
    let err_text = inflight_resp["result"]["result"]["content"][0]["text"]
        .as_str()
        .expect("error text");
    assert!(
        err_text.contains("bash")
            && err_text.contains("network disconnect")
            && err_text.contains("attempt 1")
            && err_text.contains("succeeded on attempt 2/3")
            && err_text.contains(&canonical_sub.display().to_string()),
        "unexpected reconnect error report: {err_text}"
    );

    // Subsequent tool call on the SAME persistent mcp-bridge must succeed with preserved cwd
    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "test/mcp_call",
            "params": { "name": "bash", "arguments": { "command": "pwd && echo recovered_ok" } }
        }),
    )
    .await;
    let recovered_resp = recv_json_line(&mut stdout).await;
    assert_eq!(
        recovered_resp["result"]["result"]["isError"],
        json!(false),
        "expected post-reconnect tool call to succeed, got: {recovered_resp}"
    );
    let recovered_text = recovered_resp["result"]["result"]["content"][0]["text"]
        .as_str()
        .expect("recovered text");
    assert!(
        recovered_text.contains(&canonical_sub.display().to_string())
            && recovered_text.contains("recovered_ok"),
        "expected restored cwd and command output, got: {recovered_text}"
    );

    send_json_line(
        &mut stdin,
        &json!({"jsonrpc": "2.0", "id": 7, "method": "test/mcp_close", "params": {}}),
    )
    .await;
    let _ = recv_json_line(&mut stdout).await;

    drop(stdin);
    let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .expect("hand left did not exit after client closed")
        .expect("wait hand left");
    assert!(status.success(), "hand left exited with {status}");
}

#[tokio::test]
async fn test_local_mode_auto_reconnect_idle_disconnect_reports_on_next_tool_call() {
    let sshd = TestSshd::start().await;
    let proxy = ControllableTcpProxy::start(sshd.port).await;
    let work = TempDir::new().unwrap();
    let remote_cache = work.path().join("remote-cache");
    let remote_workspace = work.path().join("remote-ws");
    std::fs::create_dir_all(&remote_workspace).unwrap();

    let agent_script = work.path().join("persistent_agent.py");
    std::fs::write(&agent_script, PERSISTENT_MCP_AGENT_SCRIPT).unwrap();

    let ssh_cfg = write_proxy_ssh_config(
        &sshd,
        work.path(),
        proxy.port,
        "ServerAliveInterval 1\nServerAliveCountMax 2\nConnectTimeout 1",
    );

    let profile_path = work.path().join("local-reconnect-idle.toml");
    std::fs::write(
        &profile_path,
        format!(
            r#"
mode = "local"

[provision]
remote_cache_dir = "{}"

[agent]
command = "python3"
args = ["-u", "{}"]
cwd = "{}"

[remote_mcp]
server_name = "remote_tools"
shell = ["/bin/sh", "-c"]
tools = ["bash"]

[reconnect]
max_attempts = 3
initial_delay_ms = 150
max_delay_ms = 400
"#,
            remote_cache.display(),
            agent_script.display(),
            remote_workspace.display(),
        ),
    )
    .unwrap();

    let mut child = TokioCommand::new(hand_bin())
        .args([
            "left",
            "--profile",
            profile_path.to_str().unwrap(),
            "--ssh-config",
            ssh_cfg.to_str().unwrap(),
            "flakybox",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn hand left (reconnect idle)");

    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());

    send_json_line(
        &mut stdin,
        &json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}}),
    )
    .await;
    let _ = recv_json_line(&mut stdout).await;

    send_json_line(
        &mut stdin,
        &json!({"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": {"cwd": "/tmp", "mcpServers": []}}),
    )
    .await;
    let _ = recv_json_line(&mut stdout).await;

    send_json_line(
        &mut stdin,
        &json!({"jsonrpc": "2.0", "id": 3, "method": "test/mcp_open", "params": {"server": "remote_tools"}}),
    )
    .await;
    let _ = recv_json_line(&mut stdout).await;

    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "test/mcp_call",
            "params": { "name": "bash", "arguments": { "command": "echo before_idle_drop" } }
        }),
    )
    .await;
    let first_resp = recv_json_line(&mut stdout).await;
    assert_eq!(first_resp["result"]["result"]["isError"], json!(false));

    // Disconnect while completely idle; fail attempt 1, allow attempt 2 to reconnect
    proxy.set_action(ProxyAction::Drop);
    proxy.wait_for_dropped(1, Duration::from_secs(10)).await;
    proxy.set_action(ProxyAction::Forward);
    proxy.wait_for_forwarded(2, Duration::from_secs(10)).await;

    // tools/list waits for reconnect if still finalizing and must succeed without consuming the report
    send_json_line(
        &mut stdin,
        &json!({"jsonrpc": "2.0", "id": 5, "method": "test/mcp_list_tools", "params": {}}),
    )
    .await;
    let list_resp = recv_json_line(&mut stdout).await;
    let listed_tools: Vec<&str> = list_resp["result"]["result"]["tools"]
        .as_array()
        .expect("tools array")
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert_eq!(listed_tools, vec!["bash", "list_tools"]);

    // First tools/call after idle auto-reconnect reports disconnect + retry details as tool failure
    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "test/mcp_call",
            "params": { "name": "bash", "arguments": { "command": "echo after_idle_drop" } }
        }),
    )
    .await;
    let notice_resp = recv_json_line(&mut stdout).await;
    assert_eq!(
        notice_resp["result"]["result"]["isError"],
        json!(true),
        "expected first tool call after idle reconnect to report isError=true, got: {notice_resp}"
    );
    let notice_text = notice_resp["result"]["result"]["content"][0]["text"]
        .as_str()
        .expect("notice text");
    assert!(
        notice_text.contains("was not executed")
            && notice_text.contains("attempt 1")
            && notice_text.contains("succeeded on attempt 2/3"),
        "unexpected idle reconnect notice: {notice_text}"
    );

    // Retry of the tool call executes normally on the reconnected session
    send_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "test/mcp_call",
            "params": { "name": "bash", "arguments": { "command": "echo after_idle_drop" } }
        }),
    )
    .await;
    let retry_resp = recv_json_line(&mut stdout).await;
    assert_eq!(retry_resp["result"]["result"]["isError"], json!(false));
    assert!(
        retry_resp["result"]["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("after_idle_drop"),
        "expected retry call output, got: {retry_resp}"
    );

    send_json_line(
        &mut stdin,
        &json!({"jsonrpc": "2.0", "id": 8, "method": "test/mcp_close", "params": {}}),
    )
    .await;
    let _ = recv_json_line(&mut stdout).await;

    drop(stdin);
    let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .expect("hand left did not exit")
        .expect("wait hand left");
    assert!(status.success(), "hand left exited with {status}");
}

#[tokio::test]
async fn test_local_mode_auto_reconnect_exhausted_and_disabled_abort() {
    let sshd = TestSshd::start().await;
    let work = TempDir::new().unwrap();
    let remote_cache = work.path().join("remote-cache");
    let remote_workspace = work.path().join("remote-ws");
    std::fs::create_dir_all(&remote_workspace).unwrap();

    let agent_script = work.path().join("persistent_agent.py");
    std::fs::write(&agent_script, PERSISTENT_MCP_AGENT_SCRIPT).unwrap();

    // 1. Retries exhausted while tool call is in-flight -> abort non-zero with old behavior
    {
        let proxy = ControllableTcpProxy::start(sshd.port).await;
        let marker = work.path().join("exhausted.started");
        let ssh_cfg = write_proxy_ssh_config(
            &sshd,
            work.path(),
            proxy.port,
            "ServerAliveInterval 1\nServerAliveCountMax 2\nConnectTimeout 1",
        );

        let profile_path = work.path().join("local-reconnect-exhausted.toml");
        std::fs::write(
            &profile_path,
            format!(
                r#"
mode = "local"

[provision]
remote_cache_dir = "{}"

[agent]
command = "python3"
args = ["-u", "{}"]
cwd = "{}"

[remote_mcp]
server_name = "remote_tools"
shell = ["/bin/sh", "-c"]
tools = ["bash"]

[reconnect]
max_attempts = 2
initial_delay_ms = 100
max_delay_ms = 200
"#,
                remote_cache.display(),
                agent_script.display(),
                remote_workspace.display(),
            ),
        )
        .unwrap();

        let mut child = TokioCommand::new(hand_bin())
            .args([
                "left",
                "--profile",
                profile_path.to_str().unwrap(),
                "--ssh-config",
                ssh_cfg.to_str().unwrap(),
                "flakybox",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn hand left (reconnect exhausted)");

        let left_pid = child.id().unwrap();
        let mut stdin = child.stdin.take().unwrap();
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        let mut stderr = child.stderr.take().unwrap();

        send_json_line(
            &mut stdin,
            &json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}}),
        )
        .await;
        let _ = recv_json_line(&mut stdout).await;
        send_json_line(
            &mut stdin,
            &json!({"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": {"cwd": "/tmp", "mcpServers": []}}),
        )
        .await;
        let _ = recv_json_line(&mut stdout).await;
        send_json_line(
            &mut stdin,
            &json!({"jsonrpc": "2.0", "id": 3, "method": "test/mcp_open", "params": {"server": "remote_tools"}}),
        )
        .await;
        let _ = recv_json_line(&mut stdout).await;

        send_json_line(
            &mut stdin,
            &json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "test/mcp_call",
                "params": {
                    "name": "bash",
                    "arguments": { "command": format!("touch '{}' && sleep 15", marker.display()) }
                }
            }),
        )
        .await;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while !marker.exists() {
            assert!(tokio::time::Instant::now() < deadline, "command did not start");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // Permanent drop -> 2 retries fail -> hand left aborts non-zero
        proxy.set_action(ProxyAction::Drop);
        let status = tokio::time::timeout(Duration::from_secs(15), child.wait())
            .await
            .expect("hand left hung after reconnect exhaustion")
            .expect("wait hand left");

        let mut stderr_buf = Vec::new();
        let _ = stderr.read_to_end(&mut stderr_buf).await;
        let stderr_text = String::from_utf8_lossy(&stderr_buf);

        assert!(!status.success(), "expected non-zero exit; stderr={stderr_text}");
        assert!(
            proxy.dropped_count.load(Ordering::SeqCst) >= 2,
            "expected at least 2 retry attempts against proxy"
        );
        assert!(
            stderr_text.contains("auto-reconnect failed after 2 attempt(s)")
                && stderr_text.contains("attempt 1")
                && stderr_text.contains("attempt 2"),
            "expected retry failure details on stderr, got: {stderr_text}"
        );
        assert!(
            !PathBuf::from(format!("/tmp/hand-left-{left_pid}.sock")).exists(),
            "left UDS socket was not cleaned up on reconnect abort"
        );
        drop(stdin);
    }

    // 2. max_attempts = 0 disables auto-reconnect and aborts immediately without retry
    {
        let proxy = ControllableTcpProxy::start(sshd.port).await;
        let ssh_cfg = write_proxy_ssh_config(
            &sshd,
            work.path(),
            proxy.port,
            "ServerAliveInterval 1\nServerAliveCountMax 2\nConnectTimeout 1",
        );

        let profile_path = work.path().join("local-reconnect-disabled.toml");
        std::fs::write(
            &profile_path,
            format!(
                r#"
mode = "local"

[provision]
remote_cache_dir = "{}"

[agent]
command = "python3"
args = ["-u", "{}"]
cwd = "{}"

[reconnect]
max_attempts = 0
"#,
                remote_cache.display(),
                agent_script.display(),
                remote_workspace.display(),
            ),
        )
        .unwrap();

        let mut child = TokioCommand::new(hand_bin())
            .args([
                "left",
                "--profile",
                profile_path.to_str().unwrap(),
                "--ssh-config",
                ssh_cfg.to_str().unwrap(),
                "flakybox",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn hand left (reconnect disabled)");

        let mut stdin = child.stdin.take().unwrap();
        let mut stdout = BufReader::new(child.stdout.take().unwrap());

        send_json_line(
            &mut stdin,
            &json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}}),
        )
        .await;
        let _ = recv_json_line(&mut stdout).await;

        proxy.set_action(ProxyAction::Drop);
        let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
            .await
            .expect("hand left hung with max_attempts = 0")
            .expect("wait hand left");
        assert!(!status.success(), "expected non-zero exit when reconnect disabled");
        assert_eq!(
            proxy.dropped_count.load(Ordering::SeqCst),
            0,
            "expected zero reconnect attempts when max_attempts = 0"
        );
        drop(stdin);
    }

    // 3. Invalid [reconnect] config (max_delay_ms < initial_delay_ms) fails fast
    {
        let bad_profile = work.path().join("local-reconnect-invalid.toml");
        std::fs::write(
            &bad_profile,
            r#"
mode = "local"

[backend]
type = "ssh"
target = "127.0.0.1"

[agent]
command = "true"

[reconnect]
max_attempts = 3
initial_delay_ms = 1000
max_delay_ms = 500
"#,
        )
        .unwrap();

        let out = TokioCommand::new(hand_bin())
            .args(["left", "--profile", bad_profile.to_str().unwrap()])
            .stdin(Stdio::null())
            .output()
            .await
            .expect("run hand left with invalid reconnect config");
        assert!(!out.status.success(), "invalid reconnect config must fail fast");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("max_delay_ms"),
            "expected max_delay_ms error, got: {stderr}"
        );
    }
}
