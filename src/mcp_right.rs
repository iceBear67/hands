use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use grep_regex::RegexMatcherBuilder;
use grep_searcher::sinks::UTF8;
use grep_searcher::{BinaryDetection, SearcherBuilder};
use ignore::WalkBuilder;
use ignore::overrides::OverrideBuilder;
use rmcp::handler::server::common::schema_for_type;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, Implementation,
    ListToolsResult, PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool,
};
use rmcp::service::{RequestContext, RoleServer, serve_server};
use rmcp::{ErrorData as McpError, ServerHandler};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::Value;
use tokio::io::AsyncReadExt;
use tokio::process::Command;

use crate::mux::MuxStream;

#[derive(Debug, Clone)]
pub struct RightMcpServer {
    server_name: String,
    root_cwd: Arc<RwLock<PathBuf>>,
    shell: Vec<String>,
    enabled_tools: HashSet<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
struct ReadArgs {
    /// File path (absolute or relative to the target working directory)
    path: String,
    /// 1-based starting line number
    offset: Option<usize>,
    /// Maximum number of lines to return
    limit: Option<usize>,
}

#[derive(Debug, Deserialize, JsonSchema)]
struct WriteArgs {
    /// File path (absolute or relative to the target working directory)
    path: String,
    /// Full UTF-8 file content to write
    content: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
struct EditArgs {
    /// File path (absolute or relative to the target working directory)
    path: String,
    /// Exact substring to replace
    old_string: String,
    /// Replacement substring
    new_string: String,
    /// Replace all occurrences when true; otherwise requires a unique match
    replace_all: Option<bool>,
}

#[derive(Debug, Deserialize, JsonSchema)]
struct GrepArgs {
    /// Regular expression pattern to search for
    pattern: String,
    /// File or directory path to search (defaults to target working directory)
    path: Option<String>,
    /// Optional glob filter for file paths (e.g. "*.rs")
    glob: Option<String>,
    /// Perform case-insensitive search when true
    case_insensitive: Option<bool>,
    /// Maximum number of matching lines to return (default 200)
    max_results: Option<usize>,
}

#[derive(Debug, Deserialize, JsonSchema)]
struct GlobArgs {
    /// Glob pattern to match file paths (e.g. "**/*.rs")
    pattern: String,
    /// Directory to search in (defaults to target working directory)
    path: Option<String>,
    /// Maximum number of matching paths to return (default 500)
    max_results: Option<usize>,
}

#[derive(Debug, Deserialize, JsonSchema)]
struct BashArgs {
    /// Shell command string to execute
    command: String,
    /// Working directory (defaults to target working directory)
    cwd: Option<String>,
    /// Timeout in seconds (default 120)
    timeout_secs: Option<u64>,
}

#[derive(Debug, Deserialize, JsonSchema)]
struct SetCwdArgs {
    /// New working directory path (absolute, ~-prefixed, or relative to the current working directory)
    path: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
struct ListToolsArgs {}

fn resolve_path_from(base: &Path, raw: &str) -> PathBuf {
    let p = Path::new(raw);
    if p.is_absolute() {
        p.to_path_buf()
    } else {
        base.join(p)
    }
}

impl RightMcpServer {
    pub fn new(
        server_name: String,
        root_cwd: PathBuf,
        shell: Vec<String>,
        tools: Vec<String>,
    ) -> Self {
        Self {
            server_name,
            root_cwd: Arc::new(RwLock::new(root_cwd)),
            shell,
            enabled_tools: tools.into_iter().collect(),
        }
    }

    fn current_cwd(&self) -> PathBuf {
        self.root_cwd
            .read()
            .expect("RightMcpServer root_cwd lock poisoned")
            .clone()
    }

    fn resolve_path(&self, raw: &str) -> PathBuf {
        resolve_path_from(&self.current_cwd(), raw)
    }

    fn build_tool_list(&self) -> Vec<Tool> {
        let mut tools = Vec::new();
        if self.enabled_tools.contains("read") {
            tools.push(Tool::new(
                "read",
                "Read a UTF-8 text file with line numbers, optional 1-based offset and line limit",
                schema_for_type::<ReadArgs>(),
            ));
        }
        if self.enabled_tools.contains("write") {
            tools.push(Tool::new(
                "write",
                "Write full UTF-8 content to a file, creating parent directories if needed",
                schema_for_type::<WriteArgs>(),
            ));
        }
        if self.enabled_tools.contains("edit") {
            tools.push(Tool::new(
                "edit",
                "Replace an exact substring in a file (must be unique unless replace_all is true)",
                schema_for_type::<EditArgs>(),
            ));
        }
        if self.enabled_tools.contains("grep") {
            tools.push(Tool::new(
                "grep",
                "Search files using a regular expression while respecting .gitignore",
                schema_for_type::<GrepArgs>(),
            ));
        }
        if self.enabled_tools.contains("glob") {
            tools.push(Tool::new(
                "glob",
                "Find files matching a glob pattern while respecting .gitignore",
                schema_for_type::<GlobArgs>(),
            ));
        }
        if self.enabled_tools.contains("bash") {
            tools.push(Tool::new(
                "bash",
                "Execute a command in the target environment shell",
                schema_for_type::<BashArgs>(),
            ));
        }
        if self.enabled_tools.contains("set_cwd") {
            tools.push(Tool::new(
                "set_cwd",
                "Change the working directory for subsequent remote file and shell tool calls",
                schema_for_type::<SetCwdArgs>(),
            ));
        }
        tools.push(Tool::new(
            "list_tools",
            "List all tools provided by hand-injected and bridged MCP servers",
            schema_for_type::<ListToolsArgs>(),
        ));
        tools
    }

    fn exec_list_tools(&self) -> String {
        let tools = self.build_tool_list();
        crate::mcp_left::format_tools_by_server(&[(self.server_name.as_str(), tools.as_slice())])
    }

    async fn exec_read(&self, args: ReadArgs) -> Result<String> {
        let path = self.resolve_path(&args.path);
        let content = tokio::fs::read_to_string(&path)
            .await
            .with_context(|| format!("failed to read {}", path.display()))?;
        let start = args.offset.unwrap_or(1).max(1);
        let limit = args.limit.unwrap_or(usize::MAX);
        let mut out = String::new();
        for (idx, line) in content.lines().enumerate() {
            let line_no = idx + 1;
            if line_no < start {
                continue;
            }
            if line_no - start >= limit {
                break;
            }
            use std::fmt::Write;
            let _ = writeln!(&mut out, "{line_no}\t{line}");
        }
        Ok(out)
    }

    async fn exec_write(&self, args: WriteArgs) -> Result<String> {
        let path = self.resolve_path(&args.path);
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                tokio::fs::create_dir_all(parent)
                    .await
                    .with_context(|| format!("failed to create directory {}", parent.display()))?;
            }
        }
        tokio::fs::write(&path, args.content.as_bytes())
            .await
            .with_context(|| format!("failed to write {}", path.display()))?;
        Ok(format!(
            "wrote {} bytes to {}",
            args.content.len(),
            path.display()
        ))
    }

    async fn exec_edit(&self, args: EditArgs) -> Result<String> {
        if args.old_string.is_empty() {
            return Err(anyhow!("old_string must not be empty"));
        }
        let path = self.resolve_path(&args.path);
        let content = tokio::fs::read_to_string(&path)
            .await
            .with_context(|| format!("failed to read {}", path.display()))?;

        let matches = content.matches(&args.old_string).count();
        if matches == 0 {
            return Err(anyhow!(
                "old_string not found in {}",
                path.display()
            ));
        }
        let replace_all = args.replace_all.unwrap_or(false);
        if !replace_all && matches > 1 {
            return Err(anyhow!(
                "old_string matched {matches} times in {}; provide more context or set replace_all = true",
                path.display()
            ));
        }

        let updated = if replace_all {
            content.replace(&args.old_string, &args.new_string)
        } else {
            content.replacen(&args.old_string, &args.new_string, 1)
        };
        tokio::fs::write(&path, updated.as_bytes())
            .await
            .with_context(|| format!("failed to write {}", path.display()))?;

        Ok(format!(
            "replaced {matches} occurrence(s) in {}",
            path.display()
        ))
    }

    async fn exec_grep(&self, args: GrepArgs) -> Result<String> {
        let root_cwd = self.current_cwd();
        let target = args
            .path
            .as_deref()
            .map(|p| resolve_path_from(&root_cwd, p))
            .unwrap_or_else(|| root_cwd.clone());
        let max_results = args.max_results.unwrap_or(200);
        let case_insensitive = args.case_insensitive.unwrap_or(false);
        let pattern = args.pattern;
        let glob_filter = args.glob;

        tokio::task::spawn_blocking(move || -> Result<String> {
            let matcher = RegexMatcherBuilder::new()
                .case_insensitive(case_insensitive)
                .build(&pattern)
                .with_context(|| format!("invalid regex pattern `{pattern}`"))?;

            let mut searcher = SearcherBuilder::new()
                .binary_detection(BinaryDetection::quit(b'\x00'))
                .line_number(true)
                .build();

            let mut results = Vec::new();
            let mut truncated = false;

            let mut search_file = |file_path: &Path| -> bool {
                if results.len() >= max_results {
                    truncated = true;
                    return true;
                }
                let display = file_path
                    .strip_prefix(&root_cwd)
                    .unwrap_or(file_path)
                    .display()
                    .to_string();
                let _ = searcher.search_path(
                    &matcher,
                    file_path,
                    UTF8(|line_no, line| {
                        if results.len() >= max_results {
                            truncated = true;
                            return Ok(false);
                        }
                        let trimmed = line.trim_end_matches(['\r', '\n']);
                        results.push(format!("{display}:{line_no}:{trimmed}"));
                        Ok(true)
                    }),
                );
                truncated
            };

            if target.is_file() {
                search_file(&target);
            } else {
                let glob_matcher = match &glob_filter {
                    Some(g) => {
                        let mut ob = OverrideBuilder::new(&target);
                        ob.add(g).with_context(|| format!("invalid glob `{g}`"))?;
                        Some(ob.build()?)
                    }
                    None => None,
                };
                let mut builder = WalkBuilder::new(&target);
                builder
                    .hidden(false)
                    .require_git(false)
                    .filter_entry(|e| e.file_name() != ".git");
                for entry in builder.build() {
                    let Ok(entry) = entry else {
                        continue;
                    };
                    if !entry.file_type().is_some_and(|ft| ft.is_file()) {
                        continue;
                    }
                    if let Some(ov) = &glob_matcher {
                        if ov.matched(entry.path(), false).is_ignore() {
                            continue;
                        }
                    }
                    if search_file(entry.path()) {
                        break;
                    }
                }
            }

            let mut out = results.join("\n");
            if truncated {
                if !out.is_empty() {
                    out.push('\n');
                }
                out.push_str(&format!("[truncated at {max_results} results]"));
            }
            Ok(out)
        })
        .await
        .context("grep task panicked")?
    }

    async fn exec_glob(&self, args: GlobArgs) -> Result<String> {
        let root_cwd = self.current_cwd();
        let base = args
            .path
            .as_deref()
            .map(|p| resolve_path_from(&root_cwd, p))
            .unwrap_or_else(|| root_cwd.clone());
        let max_results = args.max_results.unwrap_or(500);
        let pattern = args.pattern;

        tokio::task::spawn_blocking(move || -> Result<String> {
            let mut ob = OverrideBuilder::new(&base);
            ob.add(&pattern)
                .with_context(|| format!("invalid glob pattern `{pattern}`"))?;
            let overrides = ob.build()?;

            let mut builder = WalkBuilder::new(&base);
            builder
                .hidden(false)
                .require_git(false)
                .filter_entry(|e| e.file_name() != ".git");

            let mut matches = Vec::new();
            let mut truncated = false;
            for entry in builder.build() {
                let Ok(entry) = entry else {
                    continue;
                };
                if !entry.file_type().is_some_and(|ft| ft.is_file()) {
                    continue;
                }
                if overrides.matched(entry.path(), false).is_ignore() {
                    continue;
                }
                if matches.len() >= max_results {
                    truncated = true;
                    break;
                }
                let rel = entry
                    .path()
                    .strip_prefix(&root_cwd)
                    .unwrap_or_else(|_| entry.path());
                matches.push(rel.display().to_string());
            }
            matches.sort();
            let mut out = matches.join("\n");
            if truncated {
                if !out.is_empty() {
                    out.push('\n');
                }
                out.push_str(&format!("[truncated at {max_results} results]"));
            }
            Ok(out)
        })
        .await
        .context("glob task panicked")?
    }

    async fn exec_bash(&self, args: BashArgs) -> Result<String> {
        let root_cwd = self.current_cwd();
        let cwd = args
            .cwd
            .as_deref()
            .map(|p| resolve_path_from(&root_cwd, p))
            .unwrap_or(root_cwd);
        let timeout = Duration::from_secs(args.timeout_secs.unwrap_or(120).max(1));

        let (prog, rest) = self
            .shell
            .split_first()
            .ok_or_else(|| anyhow!("configured shell is empty"))?;

        let mut cmd = Command::new(prog);
        cmd.args(rest)
            .arg(&args.command)
            .current_dir(&cwd)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        #[cfg(unix)]
        cmd.process_group(0);

        let mut child = cmd
            .spawn()
            .with_context(|| format!("failed to spawn shell `{prog}`"))?;

        let pid = child.id();
        let mut stdout = child.stdout.take().expect("stdout piped");
        let mut stderr = child.stderr.take().expect("stderr piped");

        let out_handle = tokio::spawn(async move {
            let mut buf = Vec::new();
            let _ = stdout.read_to_end(&mut buf).await;
            buf
        });
        let err_handle = tokio::spawn(async move {
            let mut buf = Vec::new();
            let _ = stderr.read_to_end(&mut buf).await;
            buf
        });

        let status = match tokio::time::timeout(timeout, child.wait()).await {
            Ok(res) => res.context("failed waiting for shell process")?,
            Err(_) => {
                #[cfg(unix)]
                if let Some(p) = pid {
                    unsafe {
                        libc::kill(-(p as libc::pid_t), libc::SIGKILL);
                    }
                }
                let _ = child.kill().await;
                let _ = child.wait().await;
                let out_bytes = out_handle.await.unwrap_or_default();
                let err_bytes = err_handle.await.unwrap_or_default();
                return Err(anyhow!(
                    "command timed out after {}s\nstdout:\n{}\nstderr:\n{}",
                    timeout.as_secs(),
                    String::from_utf8_lossy(&out_bytes),
                    String::from_utf8_lossy(&err_bytes)
                ));
            }
        };

        let out_bytes = out_handle.await.unwrap_or_default();
        let err_bytes = err_handle.await.unwrap_or_default();

        let exit_code = status.code().unwrap_or(-1);
        let stdout_str = String::from_utf8_lossy(&out_bytes);
        let stderr_str = String::from_utf8_lossy(&err_bytes);

        let mut text = format!("exit_code: {exit_code}\n");
        if !stdout_str.is_empty() {
            text.push_str("stdout:\n");
            text.push_str(&stdout_str);
            if !stdout_str.ends_with('\n') {
                text.push('\n');
            }
        }
        if !stderr_str.is_empty() {
            text.push_str("stderr:\n");
            text.push_str(&stderr_str);
            if !stderr_str.ends_with('\n') {
                text.push('\n');
            }
        }
        Ok(text)
    }

    async fn exec_set_cwd(&self, args: SetCwdArgs) -> Result<String> {
        if args.path.trim().is_empty() {
            return Err(anyhow!("path must not be empty"));
        }

        let expanded = if args.path == "~" {
            dirs::home_dir().ok_or_else(|| anyhow!("HOME directory is not available"))?
        } else if let Some(rest) = args.path.strip_prefix("~/") {
            dirs::home_dir()
                .ok_or_else(|| anyhow!("HOME directory is not available"))?
                .join(rest)
        } else {
            PathBuf::from(&args.path)
        };

        let candidate = if expanded.is_absolute() {
            expanded
        } else {
            self.current_cwd().join(expanded)
        };

        let meta = tokio::fs::metadata(&candidate)
            .await
            .with_context(|| format!("failed to access directory `{}`", candidate.display()))?;
        if !meta.is_dir() {
            return Err(anyhow!("path `{}` is not a directory", candidate.display()));
        }

        let canonical = tokio::fs::canonicalize(&candidate).await.with_context(|| {
            format!("failed to canonicalize directory `{}`", candidate.display())
        })?;

        *self
            .root_cwd
            .write()
            .expect("RightMcpServer root_cwd lock poisoned") = canonical.clone();

        Ok(format!("working directory set to {}", canonical.display()))
    }
}

fn parse_tool_args<T: for<'de> Deserialize<'de>>(
    args: Option<rmcp::model::JsonObject>,
) -> std::result::Result<T, McpError> {
    let val = Value::Object(args.unwrap_or_default());
    serde_json::from_value(val).map_err(|e| McpError::invalid_params(e.to_string(), None))
}

fn ok_or_tool_error(res: Result<String>) -> CallToolResponse {
    match res {
        Ok(text) => CallToolResult::success(vec![ContentBlock::text(text)]).into(),
        Err(err) => CallToolResult::error(vec![ContentBlock::text(format!("{err:#}"))]).into(),
    }
}

impl ServerHandler for RightMcpServer {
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
        if name == "list_tools" {
            let _args: ListToolsArgs = parse_tool_args(request.arguments)?;
            return Ok(ok_or_tool_error(Ok(self.exec_list_tools())));
        }
        if !self.enabled_tools.contains(name) {
            return Err(McpError::invalid_params(
                format!("tool `{name}` is not enabled"),
                None,
            ));
        }

        let response = match name {
            "read" => ok_or_tool_error(self.exec_read(parse_tool_args(request.arguments)?).await),
            "write" => ok_or_tool_error(self.exec_write(parse_tool_args(request.arguments)?).await),
            "edit" => ok_or_tool_error(self.exec_edit(parse_tool_args(request.arguments)?).await),
            "grep" => ok_or_tool_error(self.exec_grep(parse_tool_args(request.arguments)?).await),
            "glob" => ok_or_tool_error(self.exec_glob(parse_tool_args(request.arguments)?).await),
            "bash" => ok_or_tool_error(self.exec_bash(parse_tool_args(request.arguments)?).await),
            "set_cwd" => {
                ok_or_tool_error(self.exec_set_cwd(parse_tool_args(request.arguments)?).await)
            }
            _ => {
                return Err(McpError::invalid_params(
                    format!("unknown tool `{name}`"),
                    None,
                ));
            }
        };

        Ok(response)
    }
}

pub async fn serve_stream(server: RightMcpServer, stream: MuxStream) -> Result<()> {
    let running = serve_server(server, stream)
        .await
        .map_err(|e| anyhow!("right MCP server initialization failed: {e}"))?;
    let _ = running
        .waiting()
        .await
        .map_err(|e| anyhow!("right MCP server failed: {e}"))?;
    Ok(())
}
