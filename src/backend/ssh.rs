use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::BufReader;
#[cfg(unix)]
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use russh::client::{self, AuthResult, Handle};
use russh::keys::agent::client::AgentClient;
use russh::keys::agent::AgentIdentity;
use russh::keys::{
    PrivateKeyWithHashAlg, PublicKey, PublicKeyOrCertificate, check_known_hosts_path,
    load_public_key, load_secret_key,
};
use russh::ChannelMsg;
use russh_sftp::client::SftpSession;
use russh_sftp::protocol::FileAttributes;
use ssh2_config::{HostQuery, ParseRule, SshConfig, StrictHostKeyChecking};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::{Child, Command};
use tokio::sync::{Mutex as AsyncMutex, oneshot, watch};

use crate::backend::{
    Backend, ProbeInfo, ResolvedAttachment, RightStream, parse_probe_output, probe_shell_command,
    shell_quote,
};
use crate::config::{AttachmentSpec, SshConfigSpec, expand_local_tilde, expand_path_if_present};

const DEFAULT_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
const DEFAULT_KEEPALIVE_MAX: usize = 3;
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone)]
struct DisconnectState {
    tx: watch::Sender<Option<String>>,
    shutting_down: Arc<AtomicBool>,
}

impl DisconnectState {
    fn new() -> Self {
        let (tx, _rx) = watch::channel(None);
        Self {
            tx,
            shutting_down: Arc::new(AtomicBool::new(false)),
        }
    }

    fn mark_shutting_down(&self) {
        self.shutting_down.store(true, Ordering::Relaxed);
    }

    fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::Relaxed)
    }

    fn record(&self, reason: String) {
        self.tx.send_if_modified(|slot| {
            if slot.is_none() {
                *slot = Some(reason);
                true
            } else {
                false
            }
        });
    }

    fn current(&self) -> Option<String> {
        self.tx.borrow().clone()
    }

    fn subscribe(&self) -> watch::Receiver<Option<String>> {
        self.tx.subscribe()
    }
}

struct AbortOnDrop {
    handles: Vec<tokio::task::AbortHandle>,
    disconnect: DisconnectState,
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.disconnect.mark_shutting_down();
        for handle in &self.handles {
            handle.abort();
        }
    }
}

struct SshClientHandler {
    label: String,
    known_host_names: Vec<String>,
    port: u16,
    strict_host_key: bool,
    known_hosts_files: Vec<PathBuf>,
    disconnect: DisconnectState,
}

impl client::Handler for SshClientHandler {
    type Error = anyhow::Error;

    async fn check_server_key(
        &mut self,
        server_public_key: &PublicKeyOrCertificate,
    ) -> Result<bool, Self::Error> {
        if !self.strict_host_key {
            return Ok(true);
        }

        let pubkey: PublicKey = match server_public_key {
            PublicKeyOrCertificate::PublicKey { key, .. } => key.clone(),
            PublicKeyOrCertificate::Certificate(cert) => cert.public_key().clone().into(),
        };

        for kh_file in &self.known_hosts_files {
            if !kh_file.exists() {
                continue;
            }
            for host in &self.known_host_names {
                match check_known_hosts_path(host, self.port, &pubkey, kh_file) {
                    Ok(true) => return Ok(true),
                    Ok(false) => continue,
                    Err(russh::keys::Error::KeyChanged { line }) => {
                        bail!(
                            "host key mismatch for `{host}` (port {}) at {}:{}",
                            self.port,
                            kh_file.display(),
                            line
                        );
                    }
                    Err(err) => {
                        return Err(anyhow!(
                            "failed checking known_hosts {}: {err}",
                            kh_file.display()
                        ));
                    }
                }
            }
        }

        bail!(
            "host key for `{}` (port {}) not found in known_hosts ({:?}); add it to known_hosts or set strict_host_key = false",
            self.known_host_names.first().map(String::as_str).unwrap_or(""),
            self.port,
            self.known_hosts_files
        )
    }

    async fn disconnected(
        &mut self,
        reason: client::DisconnectReason<Self::Error>,
    ) -> Result<(), Self::Error> {
        match reason {
            client::DisconnectReason::ReceivedDisconnect(info) => {
                let msg = info.message.trim();
                let detail = if msg.is_empty() {
                    format!(
                        "SSH server `{}` disconnected ({:?})",
                        self.label, info.reason_code
                    )
                } else {
                    format!(
                        "SSH server `{}` disconnected ({:?}): {msg}",
                        self.label, info.reason_code
                    )
                };
                if !self.disconnect.is_shutting_down() {
                    tracing::warn!("{detail}");
                }
                self.disconnect.record(detail);
                Ok(())
            }
            client::DisconnectReason::Error(err) => {
                let detail = format!("SSH connection to `{}` lost: {err:#}", self.label);
                if !self.disconnect.is_shutting_down() {
                    tracing::warn!("{detail}");
                }
                self.disconnect.record(detail);
                Err(err)
            }
        }
    }
}

struct ConnectedSession {
    label: String,
    handle: Handle<SshClientHandler>,
    jump_sessions: Vec<ConnectedSession>,
    proxy_children: Vec<(String, Child)>,
}

pub struct SshBackend {
    session: AsyncMutex<Option<ConnectedSession>>,
    disconnect: DisconnectState,
    monitors: std::sync::Mutex<Option<AbortOnDrop>>,
}

fn build_russh_config(params: &ssh2_config::HostParams) -> Arc<client::Config> {
    let keepalive_interval = params
        .server_alive_interval
        .filter(|d| !d.is_zero())
        .unwrap_or(DEFAULT_KEEPALIVE_INTERVAL);
    let keepalive_max = params
        .server_alive_count_max
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_KEEPALIVE_MAX);
    let max_ticks = u32::try_from(keepalive_max)
        .unwrap_or(u32::MAX)
        .saturating_add(1);
    let grace = keepalive_interval.min(Duration::from_secs(5));
    let inactivity_timeout = keepalive_interval
        .saturating_mul(max_ticks)
        .saturating_add(grace);

    let mut russh_cfg = client::Config::default();
    russh_cfg.keepalive_interval = Some(keepalive_interval);
    russh_cfg.keepalive_max = keepalive_max;
    russh_cfg.inactivity_timeout = Some(inactivity_timeout);
    russh_cfg.nodelay = true;
    Arc::new(russh_cfg)
}

fn resolve_connect_timeout(params: &ssh2_config::HostParams) -> Duration {
    params
        .connect_timeout
        .filter(|d| !d.is_zero())
        .unwrap_or(DEFAULT_CONNECT_TIMEOUT)
}

fn collect_session_parts(
    session: ConnectedSession,
    handles: &mut Vec<(String, Handle<SshClientHandler>)>,
    proxies: &mut Vec<(String, Child)>,
) {
    for jump in session.jump_sessions {
        collect_session_parts(jump, handles, proxies);
    }
    proxies.extend(session.proxy_children);
    handles.push((session.label, session.handle));
}

fn spawn_session_monitors(session: ConnectedSession, disconnect: DisconnectState) -> AbortOnDrop {
    let mut handles = Vec::new();
    let mut proxies = Vec::new();
    collect_session_parts(session, &mut handles, &mut proxies);

    let mut abort_handles = Vec::with_capacity(handles.len() + proxies.len());

    for (label, handle) in handles {
        let disc = disconnect.clone();
        let task = tokio::spawn(async move {
            match handle.await {
                Ok(()) => {
                    disc.record(format!("SSH session `{label}` closed"));
                }
                Err(err) => {
                    disc.record(format!("SSH connection to `{label}` lost: {err:#}"));
                }
            }
        });
        abort_handles.push(task.abort_handle());
    }

    for (label, mut child) in proxies {
        let disc = disconnect.clone();
        let task = tokio::spawn(async move {
            match child.wait().await {
                Ok(status) => {
                    disc.record(format!(
                        "SSH ProxyCommand for `{label}` exited ({status})"
                    ));
                }
                Err(err) => {
                    disc.record(format!(
                        "SSH ProxyCommand for `{label}` failed: {err}"
                    ));
                }
            }
        });
        abort_handles.push(task.abort_handle());
    }

    AbortOnDrop {
        handles: abort_handles,
        disconnect,
    }
}

fn load_ssh_config(custom_path: Option<&Path>) -> Result<SshConfig> {
    let path = match custom_path {
        Some(p) => {
            if !p.exists() {
                bail!("specified ssh_config does not exist: {}", p.display());
            }
            p.to_path_buf()
        }
        None => {
            let Some(home) = dirs::home_dir() else {
                return Ok(SshConfig::default());
            };
            let default_path = home.join(".ssh").join("config");
            if !default_path.exists() {
                return Ok(SshConfig::default());
            }
            default_path
        }
    };

    let file = File::open(&path)
        .with_context(|| format!("failed to open ssh_config {}", path.display()))?;
    let mut reader = BufReader::new(file);
    SshConfig::default()
        .parse(&mut reader, ParseRule::ALLOW_UNKNOWN_FIELDS)
        .with_context(|| format!("failed to parse ssh_config {}", path.display()))
}

fn current_username() -> String {
    std::env::var("USER")
        .or_else(|_| std::env::var("LOGNAME"))
        .unwrap_or_else(|_| "root".to_string())
}

fn expand_proxy_command(template: &str, host: &str, port: u16, user: &str) -> String {
    let mut out = String::with_capacity(template.len() + 32);
    let mut chars = template.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '%' {
            match chars.next() {
                Some('h') => out.push_str(host),
                Some('p') => out.push_str(&port.to_string()),
                Some('r') => out.push_str(user),
                Some('%') => out.push('%'),
                Some(other) => {
                    out.push('%');
                    out.push(other);
                }
                None => out.push('%'),
            }
        } else {
            out.push(c);
        }
    }
    out
}

fn parse_jump_entry(entry: &str) -> SshConfigSpec {
    let (user, rest) = match entry.rsplit_once('@') {
        Some((u, r)) if !u.is_empty() => (Some(u.to_string()), r),
        _ => (None, entry),
    };
    let (host, port) = if rest.starts_with('[') {
        if let Some(end) = rest.find(']') {
            let h = &rest[1..end];
            let p = rest[end + 1..]
                .strip_prefix(':')
                .and_then(|s| s.parse::<u16>().ok());
            (h.to_string(), p)
        } else {
            (rest.to_string(), None)
        }
    } else if let Some((h, p)) = rest.rsplit_once(':') {
        if !h.contains(':') {
            (h.to_string(), p.parse::<u16>().ok())
        } else {
            (rest.to_string(), None)
        }
    } else {
        (rest.to_string(), None)
    };

    SshConfigSpec {
        target: host,
        port,
        user,
        identity_file: None,
        ssh_config: None,
        strict_host_key: true,
    }
}

fn connect_recursive<'a>(
    spec: &'a SshConfigSpec,
    ssh_config: &'a SshConfig,
    disconnect: DisconnectState,
    depth: usize,
) -> Pin<Box<dyn std::future::Future<Output = Result<ConnectedSession>> + Send + 'a>> {
    Box::pin(async move {
        if depth > 8 {
            bail!("ProxyJump nesting depth exceeded maximum limit");
        }

        let mut query = HostQuery::new(&spec.target);
        if let Some(u) = &spec.user {
            query = query.user(u);
        }
        let params = ssh_config.query_with(&query);

        let hostname = params
            .host_name
            .clone()
            .unwrap_or_else(|| spec.target.clone());
        let port = spec.port.or(params.port).unwrap_or(22);
        let user = spec
            .user
            .clone()
            .or(params.user.clone())
            .unwrap_or_else(current_username);
        let label = format!("{hostname}:{port}");

        let strict_host_key = if !spec.strict_host_key {
            false
        } else {
            !matches!(params.strict_host_key_checking, Some(StrictHostKeyChecking::No))
        };

        let mut known_hosts_files = Vec::new();
        if let Some(files) = &params.user_known_hosts_file {
            for f in files {
                if f == "none" || f == "/dev/null" {
                    continue;
                }
                known_hosts_files.push(expand_local_tilde(f)?);
            }
        }
        if known_hosts_files.is_empty() {
            if let Some(home) = dirs::home_dir() {
                known_hosts_files.push(home.join(".ssh").join("known_hosts"));
            }
        }

        let mut known_host_names = Vec::new();
        if let Some(alias) = &params.host_key_alias {
            known_host_names.push(alias.clone());
        }
        if !known_host_names.contains(&hostname) {
            known_host_names.push(hostname.clone());
        }
        if !known_host_names.contains(&spec.target) {
            known_host_names.push(spec.target.clone());
        }

        let handler = SshClientHandler {
            label: label.clone(),
            known_host_names,
            port,
            strict_host_key,
            known_hosts_files,
            disconnect: disconnect.clone(),
        };

        let russh_cfg = build_russh_config(&params);
        let connect_timeout = resolve_connect_timeout(&params);

        let mut jump_sessions = Vec::new();
        let mut proxy_children = Vec::new();

        let proxy_cmd = params
            .proxy_command
            .as_deref()
            .filter(|s| !s.is_empty() && *s != "none");
        let proxy_jumps: Vec<String> = params
            .proxy_jump
            .clone()
            .unwrap_or_default()
            .into_iter()
            .filter(|s| !s.is_empty() && s != "none")
            .collect();

        let handle = if let Some(cmd_template) = proxy_cmd {
            let expanded = expand_proxy_command(cmd_template, &hostname, port, &user);
            let mut child = Command::new("sh")
                .arg("-c")
                .arg(&expanded)
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::inherit())
                .kill_on_drop(true)
                .spawn()
                .with_context(|| format!("failed to spawn ProxyCommand `{expanded}`"))?;

            let stdin = child
                .stdin
                .take()
                .ok_or_else(|| anyhow!("failed to open ProxyCommand stdin"))?;
            let stdout = child
                .stdout
                .take()
                .ok_or_else(|| anyhow!("failed to open ProxyCommand stdout"))?;
            proxy_children.push((label.clone(), child));

            let stream = tokio::io::join(stdout, stdin);
            tokio::time::timeout(connect_timeout, async {
                let mut h = client::connect_stream(russh_cfg, stream, handler)
                    .await
                    .with_context(|| {
                        format!("SSH handshake failed over ProxyCommand `{expanded}`")
                    })?;
                authenticate_handle(&mut h, &user, spec, &params)
                    .await
                    .with_context(|| {
                        format!("SSH authentication failed for {user}@{hostname}:{port}")
                    })?;
                Ok::<_, anyhow::Error>(h)
            })
            .await
            .map_err(|_| {
                anyhow!(
                    "SSH connection to {hostname}:{port} over ProxyCommand `{expanded}` timed out after {}s",
                    connect_timeout.as_secs()
                )
            })??
        } else if !proxy_jumps.is_empty() {
            let mut current_jump: Option<ConnectedSession> = None;
            for jump_entry in &proxy_jumps {
                let mut jump_spec = parse_jump_entry(jump_entry);
                jump_spec.strict_host_key = spec.strict_host_key;
                if let Some(prev) = current_jump.take() {
                    let j_params = ssh_config.query(&jump_spec.target);
                    let j_host = j_params
                        .host_name
                        .clone()
                        .unwrap_or_else(|| jump_spec.target.clone());
                    let j_port = jump_spec.port.or(j_params.port).unwrap_or(22);
                    let j_label = format!("{j_host}:{j_port}");
                    let j_cfg = build_russh_config(&j_params);
                    let j_timeout = resolve_connect_timeout(&j_params);
                    let jump_user = jump_spec
                        .user
                        .clone()
                        .or(j_params.user.clone())
                        .unwrap_or_else(current_username);
                    let j_handler = SshClientHandler {
                        label: j_label.clone(),
                        known_host_names: vec![j_host.clone(), jump_spec.target.clone()],
                        port: j_port,
                        strict_host_key,
                        known_hosts_files: dirs::home_dir()
                            .map(|h| vec![h.join(".ssh").join("known_hosts")])
                            .unwrap_or_default(),
                        disconnect: disconnect.clone(),
                    };
                    let j_handle = tokio::time::timeout(j_timeout, async {
                        let ch = prev
                            .handle
                            .channel_open_direct_tcpip(&j_host, j_port as u32, "127.0.0.1", 0)
                            .await
                            .with_context(|| {
                                format!("failed opening ProxyJump forward to {j_host}:{j_port}")
                            })?;
                        let mut h = client::connect_stream(j_cfg, ch.into_stream(), j_handler)
                            .await
                            .with_context(|| {
                                format!("SSH handshake failed via ProxyJump to {j_host}:{j_port}")
                            })?;
                        authenticate_handle(&mut h, &jump_user, &jump_spec, &j_params)
                            .await
                            .with_context(|| {
                                format!(
                                    "SSH authentication failed for ProxyJump {jump_user}@{j_host}:{j_port}"
                                )
                            })?;
                        Ok::<_, anyhow::Error>(h)
                    })
                    .await
                    .map_err(|_| {
                        anyhow!(
                            "SSH ProxyJump connection to {j_host}:{j_port} timed out after {}s",
                            j_timeout.as_secs()
                        )
                    })??;
                    jump_sessions.push(prev);
                    current_jump = Some(ConnectedSession {
                        label: j_label,
                        handle: j_handle,
                        jump_sessions: Vec::new(),
                        proxy_children: Vec::new(),
                    });
                } else {
                    current_jump = Some(
                        connect_recursive(&jump_spec, ssh_config, disconnect.clone(), depth + 1)
                            .await?,
                    );
                }
            }
            let last_jump = current_jump.expect("proxy_jumps is non-empty");
            let h = tokio::time::timeout(connect_timeout, async {
                let ch = last_jump
                    .handle
                    .channel_open_direct_tcpip(&hostname, port as u32, "127.0.0.1", 0)
                    .await
                    .with_context(|| {
                        format!("failed opening direct-tcpip via ProxyJump to {hostname}:{port}")
                    })?;
                let mut h = client::connect_stream(russh_cfg, ch.into_stream(), handler)
                    .await
                    .with_context(|| {
                        format!("SSH handshake failed via ProxyJump to {hostname}:{port}")
                    })?;
                authenticate_handle(&mut h, &user, spec, &params)
                    .await
                    .with_context(|| {
                        format!("SSH authentication failed for {user}@{hostname}:{port}")
                    })?;
                Ok::<_, anyhow::Error>(h)
            })
            .await
            .map_err(|_| {
                anyhow!(
                    "SSH connection via ProxyJump to {hostname}:{port} timed out after {}s",
                    connect_timeout.as_secs()
                )
            })??;
            jump_sessions.push(last_jump);
            h
        } else {
            tokio::time::timeout(connect_timeout, async {
                let mut h = client::connect(russh_cfg, (hostname.as_str(), port), handler)
                    .await
                    .with_context(|| {
                        format!("failed to connect to SSH server {hostname}:{port}")
                    })?;
                authenticate_handle(&mut h, &user, spec, &params)
                    .await
                    .with_context(|| {
                        format!("SSH authentication failed for {user}@{hostname}:{port}")
                    })?;
                Ok::<_, anyhow::Error>(h)
            })
            .await
            .map_err(|_| {
                anyhow!(
                    "SSH connection to {hostname}:{port} timed out after {}s",
                    connect_timeout.as_secs()
                )
            })??
        };

        Ok(ConnectedSession {
            label,
            handle,
            jump_sessions,
            proxy_children,
        })
    })
}

async fn authenticate_handle(
    handle: &mut Handle<SshClientHandler>,
    user: &str,
    spec: &SshConfigSpec,
    params: &ssh2_config::HostParams,
) -> Result<()> {
    let rsa_hash = handle
        .best_supported_rsa_hash()
        .await
        .ok()
        .flatten()
        .flatten();

    let identities_only = params.identities_only.unwrap_or(false);

    let mut configured_key_paths: Vec<PathBuf> = Vec::new();
    if let Some(p) = &spec.identity_file {
        configured_key_paths.push(expand_path_if_present(p)?);
    }
    if let Some(files) = &params.identity_file {
        for f in files {
            let expanded = expand_path_if_present(f)?;
            if !configured_key_paths.contains(&expanded) {
                configured_key_paths.push(expanded);
            }
        }
    }

    // 1. Try SSH agent unless IdentityAgent is "none"
    let agent_sock = match params.identity_agent.as_deref() {
        Some("none") => None,
        Some("SSH_AUTH_SOCK") | None => std::env::var("SSH_AUTH_SOCK").ok().map(PathBuf::from),
        Some(path) => Some(expand_local_tilde(path)?),
    };

    if let Some(sock_path) = agent_sock {
        if let Ok(mut agent) = AgentClient::connect_uds(&sock_path).await {
            if let Ok(identities) = agent.request_identities().await {
                let allowed_pubkeys: Option<Vec<PublicKey>> = if identities_only
                    && !configured_key_paths.is_empty()
                {
                    let mut pks = Vec::new();
                    for path in &configured_key_paths {
                        let pub_path = PathBuf::from(format!("{}.pub", path.display()));
                        if let Ok(pk) = load_public_key(&pub_path) {
                            pks.push(pk);
                        } else if let Ok(sk) = load_secret_key(path, None) {
                            pks.push(sk.public_key().clone());
                        }
                    }
                    Some(pks)
                } else {
                    None
                };

                for identity in identities {
                    match identity {
                        AgentIdentity::PublicKey { key, .. } => {
                            if let Some(allowed) = &allowed_pubkeys {
                                if !allowed.iter().any(|k| k.key_data() == key.key_data()) {
                                    continue;
                                }
                            }
                            let hash = if key.algorithm().is_rsa() {
                                rsa_hash
                            } else {
                                None
                            };
                            if let Ok(AuthResult::Success) = handle
                                .authenticate_publickey_with(user, key, hash, &mut agent)
                                .await
                            {
                                return Ok(());
                            }
                        }
                        AgentIdentity::Certificate { certificate, .. } => {
                            if allowed_pubkeys.is_some() {
                                continue;
                            }
                            let hash = if certificate.public_key().algorithm().is_rsa() {
                                rsa_hash
                            } else {
                                None
                            };
                            if let Ok(AuthResult::Success) = handle
                                .authenticate_certificate_with(user, certificate, hash, &mut agent)
                                .await
                            {
                                return Ok(());
                            }
                        }
                    }
                }
            }
        }
    }

    // 2. Try private key files
    let mut candidate_keys = configured_key_paths;
    if candidate_keys.is_empty() {
        if let Some(home) = dirs::home_dir() {
            for name in ["id_ed25519", "id_ecdsa", "id_rsa"] {
                let path = home.join(".ssh").join(name);
                if path.exists() {
                    candidate_keys.push(path);
                }
            }
        }
    }

    let mut errors = Vec::new();
    for key_path in candidate_keys {
        if !key_path.exists() {
            errors.push(format!("{}: file does not exist", key_path.display()));
            continue;
        }
        match load_secret_key(&key_path, None) {
            Ok(key) => {
                let hash = if key.algorithm().is_rsa() {
                    rsa_hash
                } else {
                    None
                };
                let key_with_hash = PrivateKeyWithHashAlg::new(Arc::new(key), hash);
                match handle.authenticate_publickey(user, key_with_hash).await {
                    Ok(AuthResult::Success) => return Ok(()),
                    Ok(AuthResult::Failure { .. }) => {
                        errors.push(format!("{}: rejected by server", key_path.display()));
                    }
                    Err(e) => {
                        errors.push(format!("{}: {e}", key_path.display()));
                    }
                }
            }
            Err(e) => {
                errors.push(format!("{}: {e}", key_path.display()));
            }
        }
    }

    bail!(
        "all SSH publickey authentication attempts failed ({})",
        if errors.is_empty() {
            "no agent keys or identity files available".to_string()
        } else {
            errors.join("; ")
        }
    )
}

async fn sftp_upload_file(sftp: &SftpSession, local_path: &Path, remote_path: &str) -> Result<()> {
    let mut local_file = tokio::fs::File::open(local_path)
        .await
        .with_context(|| format!("failed to open attachment file {}", local_path.display()))?;
    let meta = local_file
        .metadata()
        .await
        .with_context(|| format!("failed to read metadata for {}", local_path.display()))?;
    let mut remote_file = sftp
        .create(remote_path)
        .await
        .with_context(|| format!("failed to create remote attachment file `{remote_path}`"))?;

    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = local_file.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        remote_file.write_all(&buf[..n]).await?;
    }
    remote_file.flush().await?;
    remote_file.close().await?;

    #[cfg(unix)]
    {
        let mut attrs = FileAttributes::empty();
        attrs.permissions = Some((meta.permissions().mode() & 0o777) | 0o400);
        sftp.set_metadata(remote_path, attrs)
            .await
            .with_context(|| format!("failed to set permissions on `{remote_path}`"))?;
    }

    Ok(())
}

fn sftp_upload_dir<'a>(
    sftp: &'a SftpSession,
    local_dir: &'a Path,
    remote_dir: &'a str,
    ancestors: &'a mut HashSet<(u64, u64)>,
) -> Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
    Box::pin(async move {
        let meta = tokio::fs::metadata(local_dir)
            .await
            .with_context(|| format!("failed to read metadata for directory {}", local_dir.display()))?;

        #[cfg(unix)]
        let dir_id = (meta.dev(), meta.ino());
        #[cfg(unix)]
        if !ancestors.insert(dir_id) {
            bail!(
                "symlink cycle detected while uploading attachment directory {}",
                local_dir.display()
            );
        }

        sftp.create_dir(remote_dir)
            .await
            .with_context(|| format!("failed to create remote attachment directory `{remote_dir}`"))?;

        #[cfg(unix)]
        {
            let mut attrs = FileAttributes::empty();
            attrs.permissions = Some((meta.permissions().mode() & 0o777) | 0o700);
            sftp.set_metadata(remote_dir, attrs)
                .await
                .with_context(|| format!("failed to set permissions on `{remote_dir}`"))?;
        }

        let mut entries = Vec::new();
        let mut rd = tokio::fs::read_dir(local_dir)
            .await
            .with_context(|| format!("failed to read attachment directory {}", local_dir.display()))?;
        while let Some(entry) = rd.next_entry().await? {
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| anyhow!("non-UTF-8 entry name in attachment directory {}", local_dir.display()))?;
            entries.push((name, entry.path()));
        }
        entries.sort_by(|a, b| a.0.cmp(&b.0));

        let upload_res: Result<()> = async {
            for (name, child_local) in entries {
                let child_remote = format!("{remote_dir}/{name}");
                let child_meta = tokio::fs::metadata(&child_local).await.with_context(|| {
                    format!(
                        "failed to access attached entry {}",
                        child_local.display()
                    )
                })?;
                if child_meta.is_dir() {
                    sftp_upload_dir(sftp, &child_local, &child_remote, ancestors).await?;
                } else if child_meta.is_file() {
                    sftp_upload_file(sftp, &child_local, &child_remote).await?;
                } else {
                    bail!(
                        "unsupported file type in attachment: {}",
                        child_local.display()
                    );
                }
            }
            Ok(())
        }
        .await;

        #[cfg(unix)]
        ancestors.remove(&dir_id);

        upload_res
    })
}

impl SshBackend {
    pub async fn connect(spec: &SshConfigSpec) -> Result<Self> {
        let ssh_config = load_ssh_config(spec.ssh_config.as_deref())?;
        let disconnect = DisconnectState::new();
        let session = connect_recursive(spec, &ssh_config, disconnect.clone(), 0).await?;
        Ok(Self {
            session: AsyncMutex::new(Some(session)),
            disconnect,
            monitors: std::sync::Mutex::new(None),
        })
    }

    fn enrich_error(&self, err: anyhow::Error, context: impl Into<String>) -> anyhow::Error {
        let context = context.into();
        match self.disconnect.current() {
            Some(reason) => err.context(format!("{context} ({reason})")),
            None => err.context(context),
        }
    }

    async fn open_session_channel(
        &self,
        purpose: &str,
    ) -> Result<russh::Channel<russh::client::Msg>> {
        let guard = self.session.lock().await;
        let session = guard
            .as_ref()
            .ok_or_else(|| anyhow!("SSH session is no longer available for {purpose}"))?;
        session
            .handle
            .channel_open_session()
            .await
            .map_err(|e| {
                self.enrich_error(
                    anyhow::Error::from(e),
                    format!("failed to open SSH session channel for {purpose}"),
                )
            })
    }
}

#[async_trait]
impl Backend for SshBackend {
    async fn probe(&self, cache_dir: &str, hash: &str) -> Result<ProbeInfo> {
        let mut channel = self.open_session_channel("probe").await?;

        let cmd = probe_shell_command(cache_dir, hash);
        channel.exec(true, cmd).await.map_err(|e| {
            self.enrich_error(
                anyhow::Error::from(e),
                "failed to execute probe command over SSH",
            )
        })?;

        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let mut exit_status: Option<u32> = None;
        let mut exit_signal: Option<String> = None;
        let mut saw_close = false;

        while let Some(msg) = channel.wait().await {
            match msg {
                ChannelMsg::Data { data } => stdout.extend_from_slice(&data),
                ChannelMsg::ExtendedData { data, ext } if ext == 1 => {
                    stderr.extend_from_slice(&data);
                }
                ChannelMsg::ExitStatus { exit_status: code } => exit_status = Some(code),
                ChannelMsg::ExitSignal {
                    signal_name,
                    error_message,
                    ..
                } => {
                    exit_signal = Some(if error_message.trim().is_empty() {
                        format!("{signal_name:?}")
                    } else {
                        format!("{signal_name:?} ({})", error_message.trim())
                    });
                }
                ChannelMsg::Close => {
                    saw_close = true;
                    break;
                }
                _ => {}
            }
        }

        if !saw_close {
            if let Some(reason) = self.disconnect.current() {
                bail!("SSH connection lost during remote probe: {reason}");
            }
            if stdout.is_empty() {
                bail!("SSH channel closed unexpectedly during remote probe");
            }
        }

        if let Some(sig) = exit_signal {
            bail!("remote probe terminated by signal {sig}");
        }

        if let Some(code) = exit_status {
            if code != 0 {
                bail!(
                    "remote probe failed with exit status {code}: {}",
                    String::from_utf8_lossy(&stderr).trim()
                );
            }
        }

        let stdout_str =
            String::from_utf8(stdout).context("remote probe returned non-UTF-8 output")?;
        parse_probe_output(&stdout_str)
    }

    async fn provision(&self, local_bin: &Path, remote_bin_path: &str) -> Result<()> {
        let channel = self.open_session_channel("SFTP provision").await?;
        channel
            .request_subsystem(true, "sftp")
            .await
            .map_err(|e| {
                self.enrich_error(
                    anyhow::Error::from(e),
                    "failed to request remote SFTP subsystem",
                )
            })?;

        let sftp = SftpSession::new(channel.into_stream())
            .await
            .map_err(|e| {
                self.enrich_error(
                    anyhow::Error::from(e),
                    "failed to initialize SFTP session",
                )
            })?;

        let tmp_remote = format!("{remote_bin_path}.tmp.{}", std::process::id());
        let mut local_file = tokio::fs::File::open(local_bin)
            .await
            .with_context(|| format!("failed to open local binary {}", local_bin.display()))?;
        let mut remote_file = sftp
            .create(&tmp_remote)
            .await
            .map_err(|e| {
                self.enrich_error(
                    anyhow::Error::from(e),
                    format!("failed to create remote temp file `{tmp_remote}`"),
                )
            })?;

        let mut buf = vec![0u8; 64 * 1024];
        loop {
            let n = local_file.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            remote_file.write_all(&buf[..n]).await.map_err(|e| {
                self.enrich_error(
                    anyhow::Error::from(e),
                    format!("failed writing remote temp file `{tmp_remote}`"),
                )
            })?;
        }
        remote_file.flush().await.map_err(|e| {
            self.enrich_error(
                anyhow::Error::from(e),
                format!("failed flushing remote temp file `{tmp_remote}`"),
            )
        })?;
        remote_file.close().await.map_err(|e| {
            self.enrich_error(
                anyhow::Error::from(e),
                format!("failed closing remote temp file `{tmp_remote}`"),
            )
        })?;

        let mut attrs = FileAttributes::empty();
        attrs.permissions = Some(0o755);
        sftp.set_metadata(&tmp_remote, attrs)
            .await
            .map_err(|e| {
                self.enrich_error(
                    anyhow::Error::from(e),
                    format!("failed to chmod 0755 `{tmp_remote}`"),
                )
            })?;

        let renamed = match sftp.posix_rename(&tmp_remote, remote_bin_path).await {
            Ok(true) => Ok(()),
            Ok(false) => sftp
                .rename(&tmp_remote, remote_bin_path)
                .await
                .map_err(anyhow::Error::from),
            Err(e) => Err(anyhow::Error::from(e)),
        };

        if let Err(rename_err) = renamed {
            if sftp.try_exists(remote_bin_path).await.unwrap_or(false) {
                let _ = sftp.remove_file(&tmp_remote).await;
            } else {
                let _ = sftp.remove_file(&tmp_remote).await;
                return Err(self.enrich_error(
                    rename_err,
                    format!("failed to move `{tmp_remote}` into place at `{remote_bin_path}`"),
                ));
            }
        }

        let _ = sftp.close().await;
        Ok(())
    }

    async fn upload_attachments(
        &self,
        attachments: &[AttachmentSpec],
        remote_dir: &str,
    ) -> Result<Vec<ResolvedAttachment>> {
        if attachments.is_empty() {
            return Ok(Vec::new());
        }

        let channel = self
            .open_session_channel("SFTP attachment upload")
            .await?;
        channel
            .request_subsystem(true, "sftp")
            .await
            .map_err(|e| {
                self.enrich_error(
                    anyhow::Error::from(e),
                    "failed to request remote SFTP subsystem for attachments",
                )
            })?;

        let sftp = SftpSession::new(channel.into_stream())
            .await
            .map_err(|e| {
                self.enrich_error(
                    anyhow::Error::from(e),
                    "failed to initialize SFTP session for attachments",
                )
            })?;

        let upload_res: Result<Vec<ResolvedAttachment>> = async {
            sftp.create_dir(remote_dir)
                .await
                .with_context(|| format!("failed to create remote attach root `{remote_dir}`"))?;
            let mut root_attrs = FileAttributes::empty();
            root_attrs.permissions = Some(0o700);
            sftp.set_metadata(remote_dir, root_attrs)
                .await
                .with_context(|| format!("failed to chmod 0700 `{remote_dir}`"))?;

            let mut name_counts: HashMap<&str, usize> = HashMap::new();
            for att in attachments {
                *name_counts.entry(att.file_name.as_str()).or_insert(0) += 1;
            }

            let mut resolved = Vec::with_capacity(attachments.len());
            let mut ancestors = HashSet::new();

            for (idx, att) in attachments.iter().enumerate() {
                let dest = if name_counts[att.file_name.as_str()] > 1 {
                    let parent = format!("{remote_dir}/{}", idx + 1);
                    sftp.create_dir(&parent).await.with_context(|| {
                        format!("failed to create remote attach subdir `{parent}`")
                    })?;
                    let mut sub_attrs = FileAttributes::empty();
                    sub_attrs.permissions = Some(0o700);
                    sftp.set_metadata(&parent, sub_attrs)
                        .await
                        .with_context(|| format!("failed to chmod 0700 `{parent}`"))?;
                    format!("{parent}/{}", att.file_name)
                } else {
                    format!("{remote_dir}/{}", att.file_name)
                };

                if att.is_dir {
                    sftp_upload_dir(&sftp, &att.local_path, &dest, &mut ancestors).await?;
                } else {
                    sftp_upload_file(&sftp, &att.local_path, &dest).await?;
                }

                resolved.push(ResolvedAttachment {
                    path: dest,
                    is_dir: att.is_dir,
                });
            }

            Ok(resolved)
        }
        .await;

        let _ = sftp.close().await;
        upload_res.map_err(|e| self.enrich_error(e, "SFTP attachment upload failed"))
    }

    async fn spawn_right(&self, remote_bin_path: &str) -> Result<RightStream> {
        let channel = self.open_session_channel("hand right").await?;

        let cmd = format!("{} right", shell_quote(remote_bin_path));
        channel.exec(true, cmd).await.map_err(|e| {
            self.enrich_error(
                anyhow::Error::from(e),
                "failed to start remote `hand right` process",
            )
        })?;

        if let Some(session) = self.session.lock().await.take() {
            let guard = spawn_session_monitors(session, self.disconnect.clone());
            *self.monitors.lock().expect("monitors lock poisoned") = Some(guard);
        }

        let (mut read_half, write_half) = channel.split();

        let (mut stdout_tx, stdout_rx) = tokio::io::duplex(256 * 1024);
        let (mut stderr_tx, stderr_rx) = tokio::io::duplex(64 * 1024);
        let (stdin_tx, mut stdin_rx) = tokio::io::duplex(256 * 1024);
        let (closed_tx, closed_rx) = oneshot::channel::<anyhow::Error>();
        let (write_err_tx, mut write_err_rx) = oneshot::channel::<String>();
        let disconnect = self.disconnect.clone();

        tokio::spawn(async move {
            let mut stdout_closed = false;
            let mut saw_close = false;
            let mut exit_status: Option<u32> = None;
            let mut exit_signal: Option<String> = None;

            loop {
                let next_msg = if stdout_closed {
                    match tokio::time::timeout(Duration::from_secs(2), read_half.wait()).await {
                        Ok(msg) => msg,
                        Err(_) => break,
                    }
                } else {
                    read_half.wait().await
                };

                let Some(msg) = next_msg else {
                    break;
                };

                match msg {
                    ChannelMsg::Data { data } => {
                        if !stdout_closed && stdout_tx.write_all(&data).await.is_err() {
                            stdout_closed = true;
                            let _ = stdout_tx.shutdown().await;
                        }
                    }
                    ChannelMsg::ExtendedData { data, ext } if ext == 1 => {
                        let _ = stderr_tx.write_all(&data).await;
                    }
                    ChannelMsg::ExitStatus { exit_status: code } => {
                        exit_status = Some(code);
                    }
                    ChannelMsg::ExitSignal {
                        signal_name,
                        error_message,
                        ..
                    } => {
                        exit_signal = Some(if error_message.trim().is_empty() {
                            format!("{signal_name:?}")
                        } else {
                            format!("{signal_name:?} ({})", error_message.trim())
                        });
                    }
                    ChannelMsg::Eof => {
                        if !stdout_closed {
                            stdout_closed = true;
                            let _ = stdout_tx.shutdown().await;
                        }
                    }
                    ChannelMsg::Close => {
                        saw_close = true;
                        break;
                    }
                    _ => {}
                }
            }

            if !stdout_closed {
                let _ = stdout_tx.shutdown().await;
            }
            let _ = stderr_tx.shutdown().await;

            let mut disc_rx = disconnect.subscribe();
            let ssh_reason = if let Some(reason) = disconnect.current() {
                Some(reason)
            } else if !saw_close {
                let _ = tokio::time::timeout(Duration::from_millis(500), async {
                    while disc_rx.borrow_and_update().is_none() {
                        if disc_rx.changed().await.is_err() {
                            break;
                        }
                    }
                })
                .await;
                disconnect.current()
            } else {
                None
            };

            let close_err = if let Some(reason) = ssh_reason {
                anyhow!("{reason}")
            } else if let Ok(write_err) = write_err_rx.try_recv() {
                anyhow!("SSH channel write failed: {write_err}")
            } else if let Some(sig) = exit_signal {
                anyhow!("remote `hand right` terminated by signal {sig}")
            } else if let Some(code) = exit_status {
                if code != 0 {
                    anyhow!("remote `hand right` exited with status {code}")
                } else {
                    anyhow!("remote `hand right` exited unexpectedly (status 0)")
                }
            } else if !saw_close {
                anyhow!("SSH session channel closed unexpectedly")
            } else {
                anyhow!("remote `hand right` channel closed unexpectedly")
            };

            let _ = closed_tx.send(close_err);
        });

        tokio::spawn(async move {
            let mut buf = vec![0u8; 32 * 1024];
            loop {
                match stdin_rx.read(&mut buf).await {
                    Ok(0) => {
                        let _ = write_half.eof().await;
                        break;
                    }
                    Ok(n) => {
                        if let Err(err) = write_half.data_bytes(buf[..n].to_vec()).await {
                            tracing::warn!(
                                "SSH channel write to remote `hand right` failed: {err}"
                            );
                            let _ = write_err_tx.send(err.to_string());
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
        });

        let io = tokio::io::join(stdout_rx, stdin_tx);
        Ok(RightStream {
            io: Box::new(io),
            stderr: Box::new(stderr_rx),
            closed: closed_rx,
        })
    }
}
