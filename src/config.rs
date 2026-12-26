use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, bail};
use clap::{Args, Parser, Subcommand, ValueEnum};
use serde::Deserialize;

#[derive(Debug, Parser)]
#[command(name = "hand", about = "Dual-hand ACP/MCP bridge for remote environments")]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Start the local left hand as an ACP server over stdio
    Left(LeftArgs),
    /// Start the remote right hand (invoked by the left hand over the backend)
    Right,
    /// Bridge stdio MCP traffic to a local hand Unix Domain Socket
    McpBridge(McpBridgeArgs),
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum BackendKind {
    Ssh,
    Docker,
}

#[derive(Debug, Args)]
pub struct LeftArgs {
    /// Profile file path or profile name under ~/.config/bb-hands/profiles/<name>.toml
    #[arg(long)]
    pub profile: String,

    /// Optional target (e.g. devbox, user@host, ssh://user@host:22, docker://container)
    pub target: Option<String>,

    /// Explicit backend type override
    #[arg(long, value_enum)]
    pub backend: Option<BackendKind>,

    /// Target working directory override
    #[arg(long)]
    pub cwd: Option<String>,

    /// Extra environment variable for the agent (KEY=VALUE, repeatable)
    #[arg(long = "env", value_name = "KEY=VALUE")]
    pub envs: Vec<String>,

    /// Attach a local file or directory for the agent to read (repeatable)
    #[arg(long = "attach", value_name = "PATH")]
    pub attachments: Vec<PathBuf>,

    /// Prebuilt target-platform hand binary path
    #[arg(long)]
    pub remote_binary: Option<PathBuf>,

    /// Remote cache directory for provisioned hand binaries
    #[arg(long)]
    pub remote_cache_dir: Option<String>,

    /// SSH port override
    #[arg(long)]
    pub port: Option<u16>,

    /// SSH / Docker user override
    #[arg(long)]
    pub user: Option<String>,

    /// SSH private key path override
    #[arg(long)]
    pub identity: Option<PathBuf>,

    /// SSH config file path override
    #[arg(long)]
    pub ssh_config: Option<PathBuf>,

    /// Docker Engine address override
    #[arg(long)]
    pub docker_host: Option<String>,
}

#[derive(Debug, Args)]
pub struct McpBridgeArgs {
    /// Unix Domain Socket path created by hand left or hand right
    #[arg(long)]
    pub socket: PathBuf,

    /// Stream route identifier (e.g. "right" or "left:<route_id>")
    #[arg(long)]
    pub route: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    Local,
    Remote,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ProfileFile {
    pub mode: Mode,
    #[serde(default)]
    pub provision: ProvisionFile,
    pub backend: Option<BackendFile>,
    pub agent: AgentFile,
    #[serde(default)]
    pub remote_mcp: RemoteMcpFile,
    #[serde(default)]
    pub reconnect: ReconnectFile,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ReconnectFile {
    #[serde(default = "default_reconnect_max_attempts")]
    pub max_attempts: usize,
    #[serde(default = "default_reconnect_initial_delay_ms")]
    pub initial_delay_ms: u64,
    #[serde(default = "default_reconnect_max_delay_ms")]
    pub max_delay_ms: u64,
}

impl Default for ReconnectFile {
    fn default() -> Self {
        Self {
            max_attempts: default_reconnect_max_attempts(),
            initial_delay_ms: default_reconnect_initial_delay_ms(),
            max_delay_ms: default_reconnect_max_delay_ms(),
        }
    }
}

fn default_reconnect_max_attempts() -> usize {
    3
}

fn default_reconnect_initial_delay_ms() -> u64 {
    500
}

fn default_reconnect_max_delay_ms() -> u64 {
    5000
}

#[derive(Debug, Clone, Deserialize)]
pub struct ProvisionFile {
    #[serde(default = "default_remote_cache_dir")]
    pub remote_cache_dir: String,
    #[serde(default)]
    pub remote_binary: String,
}

impl Default for ProvisionFile {
    fn default() -> Self {
        Self {
            remote_cache_dir: default_remote_cache_dir(),
            remote_binary: String::new(),
        }
    }
}

fn default_remote_cache_dir() -> String {
    "~/.cache/bb-hands".to_string()
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum BackendFile {
    Ssh {
        target: Option<String>,
        port: Option<u16>,
        user: Option<String>,
        identity_file: Option<String>,
        ssh_config: Option<String>,
        #[serde(default = "default_true")]
        strict_host_key: bool,
    },
    #[allow(dead_code)]
    Docker {
        container: Option<String>,
        docker_host: Option<String>,
        user: Option<String>,
    },
}

#[derive(Debug, Clone, Deserialize)]
pub struct AgentFile {
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    pub cwd: Option<String>,
    #[serde(default = "default_true")]
    pub strip_client_capabilities: bool,
    #[serde(default)]
    pub env_passthrough: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RemoteMcpFile {
    #[serde(default = "default_server_name")]
    pub server_name: String,
    #[serde(default = "default_shell")]
    pub shell: Vec<String>,
    #[serde(default = "default_tools")]
    pub tools: Vec<String>,
}

impl Default for RemoteMcpFile {
    fn default() -> Self {
        Self {
            server_name: default_server_name(),
            shell: default_shell(),
            tools: default_tools(),
        }
    }
}

fn default_true() -> bool {
    true
}

fn default_server_name() -> String {
    "remote".to_string()
}

fn default_shell() -> Vec<String> {
    vec!["/bin/bash".to_string(), "-c".to_string()]
}

fn default_tools() -> Vec<String> {
    vec![
        "read".to_string(),
        "write".to_string(),
        "edit".to_string(),
        "grep".to_string(),
        "glob".to_string(),
        "bash".to_string(),
        "set_cwd".to_string(),
    ]
}

#[derive(Debug, Clone)]
pub struct AttachmentSpec {
    pub local_path: PathBuf,
    pub file_name: String,
    pub is_dir: bool,
}

#[derive(Debug, Clone)]
pub struct LeftConfig {
    pub mode: Mode,
    pub provision: ProvisionConfig,
    pub backend: BackendConfig,
    pub agent: AgentConfig,
    pub remote_mcp: RemoteMcpConfig,
    pub reconnect: ReconnectConfig,
    pub attachments: Vec<AttachmentSpec>,
}

#[derive(Debug, Clone)]
pub struct ReconnectConfig {
    pub max_attempts: usize,
    pub initial_delay_ms: u64,
    pub max_delay_ms: u64,
}

#[derive(Debug, Clone)]
pub struct ProvisionConfig {
    pub remote_cache_dir: String,
    pub remote_binary: Option<PathBuf>,
}

#[derive(Debug, Clone)]
pub enum BackendConfig {
    Ssh(SshConfigSpec),
    Docker,
}

#[derive(Debug, Clone)]
pub struct SshConfigSpec {
    pub target: String,
    pub port: Option<u16>,
    pub user: Option<String>,
    pub identity_file: Option<PathBuf>,
    pub ssh_config: Option<PathBuf>,
    pub strict_host_key: bool,
}

#[derive(Debug, Clone)]
pub struct AgentConfig {
    pub command: String,
    pub args: Vec<String>,
    pub cwd: Option<String>,
    pub strip_client_capabilities: bool,
    pub env: Vec<(String, String)>,
}

#[derive(Debug, Clone)]
pub struct RemoteMcpConfig {
    pub server_name: String,
    pub shell: Vec<String>,
    pub tools: Vec<String>,
}

pub fn expand_local_tilde(input: &str) -> Result<PathBuf> {
    if input == "~" {
        return dirs::home_dir().ok_or_else(|| anyhow!("HOME directory is not available"));
    }
    if let Some(rest) = input.strip_prefix("~/") {
        let home = dirs::home_dir().ok_or_else(|| anyhow!("HOME directory is not available"))?;
        return Ok(home.join(rest));
    }
    Ok(PathBuf::from(input))
}

fn resolve_profile_path(spec: &str) -> Result<PathBuf> {
    if spec.contains('/') || spec.contains('\\') || spec.ends_with(".toml") {
        return expand_local_tilde(spec);
    }
    let home = dirs::home_dir().ok_or_else(|| anyhow!("HOME directory is not available"))?;
    Ok(home
        .join(".config")
        .join("bb-hands")
        .join("profiles")
        .join(format!("{spec}.toml")))
}

fn parse_env_pair(raw: &str) -> Result<(String, String)> {
    let (k, v) = raw
        .split_once('=')
        .ok_or_else(|| anyhow!("invalid --env entry `{raw}`: expected KEY=VALUE"))?;
    if k.is_empty() {
        bail!("invalid --env entry `{raw}`: key cannot be empty");
    }
    Ok((k.to_string(), v.to_string()))
}

fn resolve_attachment(raw: &Path) -> Result<AttachmentSpec> {
    let raw_str = raw
        .to_str()
        .ok_or_else(|| anyhow!("attachment path is not valid UTF-8: {}", raw.display()))?;
    if raw_str.trim().is_empty() {
        bail!("attachment path cannot be empty");
    }

    let expanded = expand_local_tilde(raw_str)?;
    let mut abs: PathBuf = std::path::absolute(&expanded)
        .with_context(|| format!("failed to resolve attachment path `{}`", raw.display()))?
        .components()
        .collect();

    if abs.file_name().is_none() {
        abs = std::fs::canonicalize(&abs)
            .with_context(|| format!("failed to resolve attachment path `{}`", raw.display()))?;
    }

    let file_name = abs
        .file_name()
        .ok_or_else(|| anyhow!("attachment path `{}` has no file name", raw.display()))?
        .to_str()
        .ok_or_else(|| {
            anyhow!(
                "attachment path `{}` has a non-UTF-8 file name",
                raw.display()
            )
        })?
        .to_string();

    let meta = std::fs::metadata(&abs).with_context(|| {
        format!(
            "attachment path `{}` does not exist or is not accessible",
            abs.display()
        )
    })?;
    let is_dir = if meta.is_dir() {
        true
    } else if meta.is_file() {
        false
    } else {
        bail!(
            "attachment path `{}` is neither a regular file nor a directory",
            abs.display()
        );
    };

    Ok(AttachmentSpec {
        local_path: abs,
        file_name,
        is_dir,
    })
}

struct ParsedSshTarget {
    host: String,
    user: Option<String>,
    port: Option<u16>,
}

fn parse_ssh_target(raw: &str) -> Result<ParsedSshTarget> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("SSH target cannot be empty");
    }

    let (user, host_port) = match trimmed.rsplit_once('@') {
        Some((u, rest)) => {
            if u.is_empty() {
                bail!("empty user in SSH target `{raw}`");
            }
            (Some(u.to_string()), rest)
        }
        None => (None, trimmed),
    };

    if host_port.starts_with('[') {
        let end = host_port
            .find(']')
            .ok_or_else(|| anyhow!("unclosed IPv6 bracket in SSH target `{raw}`"))?;
        let host = host_port[1..end].to_string();
        let rest = &host_port[end + 1..];
        let port = if let Some(p) = rest.strip_prefix(':') {
            Some(
                p.parse::<u16>()
                    .with_context(|| format!("invalid port in SSH target `{raw}`"))?,
            )
        } else if rest.is_empty() {
            None
        } else {
            bail!("unexpected trailing characters in SSH target `{raw}`");
        };
        return Ok(ParsedSshTarget { host, user, port });
    }

    let (host, port) = match host_port.rsplit_once(':') {
        Some((h, p)) if !h.contains(':') => (
            h.to_string(),
            Some(
                p.parse::<u16>()
                    .with_context(|| format!("invalid port in SSH target `{raw}`"))?,
            ),
        ),
        _ => (host_port.to_string(), None),
    };

    if host.is_empty() {
        bail!("empty host in SSH target `{raw}`");
    }

    Ok(ParsedSshTarget { host, user, port })
}

pub fn load_left_config(args: &LeftArgs) -> Result<LeftConfig> {
    let profile_path = resolve_profile_path(&args.profile)?;
    let raw = std::fs::read_to_string(&profile_path)
        .with_context(|| format!("failed to read profile {}", profile_path.display()))?;
    let profile: ProfileFile = toml::from_str(&raw)
        .with_context(|| format!("failed to parse profile {}", profile_path.display()))?;

    let remote_cache_dir = args
        .remote_cache_dir
        .clone()
        .unwrap_or(profile.provision.remote_cache_dir);

    let remote_binary = match &args.remote_binary {
        Some(p) => Some(expand_local_tilde(&p.to_string_lossy())?),
        None if !profile.provision.remote_binary.trim().is_empty() => {
            Some(expand_local_tilde(profile.provision.remote_binary.trim())?)
        }
        None => None,
    };

    let (uri_kind, stripped_target) = match args.target.as_deref() {
        Some(t) if t.starts_with("ssh://") => {
            (Some(BackendKind::Ssh), Some(t["ssh://".len()..].to_string()))
        }
        Some(t) if t.starts_with("docker://") => (
            Some(BackendKind::Docker),
            Some(t["docker://".len()..].to_string()),
        ),
        Some(t) => (None, Some(t.to_string())),
        None => (None, None),
    };

    if let (Some(u), Some(cli_b)) = (uri_kind, args.backend) {
        if std::mem::discriminant(&u) != std::mem::discriminant(&cli_b) {
            bail!("target URI backend disagrees with --backend flag");
        }
    }

    let profile_kind = profile.backend.as_ref().map(|b| match b {
        BackendFile::Ssh { .. } => BackendKind::Ssh,
        BackendFile::Docker { .. } => BackendKind::Docker,
    });

    let backend_kind = uri_kind
        .or(args.backend)
        .or(profile_kind)
        .unwrap_or(BackendKind::Ssh);

    let backend = match backend_kind {
        BackendKind::Docker => BackendConfig::Docker,
        BackendKind::Ssh => {
            let (p_target, p_port, p_user, p_identity, p_ssh_config, p_strict) =
                match profile.backend {
                    Some(BackendFile::Ssh {
                        target,
                        port,
                        user,
                        identity_file,
                        ssh_config,
                        strict_host_key,
                    }) => (
                        target,
                        port,
                        user,
                        identity_file,
                        ssh_config,
                        strict_host_key,
                    ),
                    _ => (None, None, None, None, None, true),
                };

            let raw_target = stripped_target
                .or(p_target)
                .ok_or_else(|| anyhow!("missing SSH target: provide <target> or [backend].target"))?;
            let parsed = parse_ssh_target(&raw_target)?;

            let port = args.port.or(parsed.port).or(p_port);
            let user = args.user.clone().or(parsed.user).or(p_user);
            let identity_file = match &args.identity {
                Some(p) => Some(expand_local_tilde(&p.to_string_lossy())?),
                None => match p_identity {
                    Some(s) if !s.trim().is_empty() => Some(expand_local_tilde(s.trim())?),
                    _ => None,
                },
            };
            let ssh_config = match &args.ssh_config {
                Some(p) => Some(expand_local_tilde(&p.to_string_lossy())?),
                None => match p_ssh_config {
                    Some(s) if !s.trim().is_empty() => Some(expand_local_tilde(s.trim())?),
                    _ => None,
                },
            };

            BackendConfig::Ssh(SshConfigSpec {
                target: parsed.host,
                port,
                user,
                identity_file,
                ssh_config,
                strict_host_key: p_strict,
            })
        }
    };

    let mut env_map = profile.agent.env;
    for key in &profile.agent.env_passthrough {
        let val = std::env::var(key).with_context(|| {
            format!("required env_passthrough variable `{key}` is not set in local environment")
        })?;
        env_map.insert(key.clone(), val);
    }
    for pair in &args.envs {
        let (k, v) = parse_env_pair(pair)?;
        env_map.insert(k, v);
    }

    if profile.agent.command.trim().is_empty() {
        bail!("[agent].command cannot be empty");
    }
    if profile.remote_mcp.shell.is_empty() {
        bail!("[remote_mcp].shell cannot be empty");
    }
    if profile.reconnect.max_attempts > 0
        && profile.reconnect.max_delay_ms < profile.reconnect.initial_delay_ms
    {
        bail!(
            "[reconnect].max_delay_ms ({}) must be >= initial_delay_ms ({})",
            profile.reconnect.max_delay_ms,
            profile.reconnect.initial_delay_ms
        );
    }

    let cwd = args.cwd.clone().or(profile.agent.cwd);

    let mut attachments = Vec::with_capacity(args.attachments.len());
    for raw in &args.attachments {
        attachments.push(resolve_attachment(raw)?);
    }

    Ok(LeftConfig {
        mode: profile.mode,
        provision: ProvisionConfig {
            remote_cache_dir,
            remote_binary,
        },
        backend,
        agent: AgentConfig {
            command: profile.agent.command,
            args: profile.agent.args,
            cwd,
            strip_client_capabilities: profile.agent.strip_client_capabilities,
            env: env_map.into_iter().collect(),
        },
        remote_mcp: RemoteMcpConfig {
            server_name: profile.remote_mcp.server_name,
            shell: profile.remote_mcp.shell,
            tools: profile.remote_mcp.tools,
        },
        reconnect: ReconnectConfig {
            max_attempts: profile.reconnect.max_attempts,
            initial_delay_ms: profile.reconnect.initial_delay_ms,
            max_delay_ms: profile.reconnect.max_delay_ms,
        },
        attachments,
    })
}

pub fn expand_path_if_present(path: &Path) -> Result<PathBuf> {
    expand_local_tilde(&path.to_string_lossy())
}
