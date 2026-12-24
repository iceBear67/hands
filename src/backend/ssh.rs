use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::BufReader;
#[cfg(unix)]
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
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

use crate::backend::{
    Backend, ProbeInfo, ResolvedAttachment, RightStream, parse_probe_output, probe_shell_command,
    shell_quote,
};
use crate::config::{AttachmentSpec, SshConfigSpec, expand_local_tilde, expand_path_if_present};

struct SshClientHandler {
    known_host_names: Vec<String>,
    port: u16,
    strict_host_key: bool,
    known_hosts_files: Vec<PathBuf>,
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
}

struct ConnectedSession {
    handle: Handle<SshClientHandler>,
    _jump_sessions: Vec<ConnectedSession>,
    _proxy_children: Vec<Child>,
}

pub struct SshBackend {
    session: ConnectedSession,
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
            known_host_names,
            port,
            strict_host_key,
            known_hosts_files,
        };

        let mut russh_cfg = client::Config::default();
        russh_cfg.keepalive_interval = Some(
            params
                .server_alive_interval
                .unwrap_or_else(|| Duration::from_secs(15)),
        );
        russh_cfg.keepalive_max = params.server_alive_count_max.unwrap_or(3);
        russh_cfg.nodelay = true;
        russh_cfg.inactivity_timeout = None;
        let russh_cfg = Arc::new(russh_cfg);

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

        let mut handle = if let Some(cmd_template) = proxy_cmd {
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
            proxy_children.push(child);

            let stream = tokio::io::join(stdout, stdin);
            client::connect_stream(russh_cfg, stream, handler)
                .await
                .with_context(|| format!("SSH handshake failed over ProxyCommand `{expanded}`"))?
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
                    let ch = prev
                        .handle
                        .channel_open_direct_tcpip(&j_host, j_port as u32, "127.0.0.1", 0)
                        .await
                        .with_context(|| {
                            format!("failed opening ProxyJump forward to {j_host}:{j_port}")
                        })?;
                    let jump_user = jump_spec
                        .user
                        .clone()
                        .or(j_params.user.clone())
                        .unwrap_or_else(current_username);
                    let j_handler = SshClientHandler {
                        known_host_names: vec![j_host.clone(), jump_spec.target.clone()],
                        port: j_port,
                        strict_host_key,
                        known_hosts_files: dirs::home_dir()
                            .map(|h| vec![h.join(".ssh").join("known_hosts")])
                            .unwrap_or_default(),
                    };
                    let mut j_handle =
                        client::connect_stream(russh_cfg.clone(), ch.into_stream(), j_handler)
                            .await?;
                    authenticate_handle(&mut j_handle, &jump_user, &jump_spec, &j_params).await?;
                    jump_sessions.push(prev);
                    current_jump = Some(ConnectedSession {
                        handle: j_handle,
                        _jump_sessions: Vec::new(),
                        _proxy_children: Vec::new(),
                    });
                } else {
                    current_jump = Some(connect_recursive(&jump_spec, ssh_config, depth + 1).await?);
                }
            }
            let last_jump = current_jump.expect("proxy_jumps is non-empty");
            let ch = last_jump
                .handle
                .channel_open_direct_tcpip(&hostname, port as u32, "127.0.0.1", 0)
                .await
                .with_context(|| {
                    format!("failed opening direct-tcpip via ProxyJump to {hostname}:{port}")
                })?;
            jump_sessions.push(last_jump);
            client::connect_stream(russh_cfg, ch.into_stream(), handler)
                .await
                .with_context(|| format!("SSH handshake failed via ProxyJump to {hostname}:{port}"))?
        } else {
            client::connect(russh_cfg, (hostname.as_str(), port), handler)
                .await
                .with_context(|| format!("failed to connect to SSH server {hostname}:{port}"))?
        };

        authenticate_handle(&mut handle, &user, spec, &params)
            .await
            .with_context(|| format!("SSH authentication failed for {user}@{hostname}:{port}"))?;

        Ok(ConnectedSession {
            handle,
            _jump_sessions: jump_sessions,
            _proxy_children: proxy_children,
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
        let session = connect_recursive(spec, &ssh_config, 0).await?;
        Ok(Self { session })
    }
}

#[async_trait]
impl Backend for SshBackend {
    async fn probe(&self, cache_dir: &str, hash: &str) -> Result<ProbeInfo> {
        let mut channel = self
            .session
            .handle
            .channel_open_session()
            .await
            .context("failed to open SSH session channel for probe")?;

        let cmd = probe_shell_command(cache_dir, hash);
        channel
            .exec(true, cmd)
            .await
            .context("failed to execute probe command over SSH")?;

        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let mut exit_status: Option<u32> = None;

        while let Some(msg) = channel.wait().await {
            match msg {
                ChannelMsg::Data { data } => stdout.extend_from_slice(&data),
                ChannelMsg::ExtendedData { data, ext } if ext == 1 => {
                    stderr.extend_from_slice(&data);
                }
                ChannelMsg::ExitStatus { exit_status: code } => exit_status = Some(code),
                ChannelMsg::Close => break,
                _ => {}
            }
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
        let channel = self
            .session
            .handle
            .channel_open_session()
            .await
            .context("failed to open SSH session channel for SFTP provision")?;
        channel
            .request_subsystem(true, "sftp")
            .await
            .context("failed to request remote SFTP subsystem")?;

        let sftp = SftpSession::new(channel.into_stream())
            .await
            .context("failed to initialize SFTP session")?;

        let tmp_remote = format!("{remote_bin_path}.tmp.{}", std::process::id());
        let mut local_file = tokio::fs::File::open(local_bin)
            .await
            .with_context(|| format!("failed to open local binary {}", local_bin.display()))?;
        let mut remote_file = sftp
            .create(&tmp_remote)
            .await
            .with_context(|| format!("failed to create remote temp file `{tmp_remote}`"))?;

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

        let mut attrs = FileAttributes::empty();
        attrs.permissions = Some(0o755);
        sftp.set_metadata(&tmp_remote, attrs)
            .await
            .with_context(|| format!("failed to chmod 0755 `{tmp_remote}`"))?;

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
                return Err(rename_err).with_context(|| {
                    format!("failed to move `{tmp_remote}` into place at `{remote_bin_path}`")
                });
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
            .session
            .handle
            .channel_open_session()
            .await
            .context("failed to open SSH session channel for SFTP attachment upload")?;
        channel
            .request_subsystem(true, "sftp")
            .await
            .context("failed to request remote SFTP subsystem for attachments")?;

        let sftp = SftpSession::new(channel.into_stream())
            .await
            .context("failed to initialize SFTP session for attachments")?;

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
                sftp.create_dir(&parent)
                    .await
                    .with_context(|| format!("failed to create remote attach subdir `{parent}`"))?;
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

        let _ = sftp.close().await;
        Ok(resolved)
    }

    async fn spawn_right(&self, remote_bin_path: &str) -> Result<RightStream> {
        let channel = self
            .session
            .handle
            .channel_open_session()
            .await
            .context("failed to open SSH session channel for hand right")?;

        let cmd = format!("{} right", shell_quote(remote_bin_path));
        channel
            .exec(true, cmd)
            .await
            .context("failed to start remote `hand right` process")?;

        let (mut read_half, write_half) = channel.split();

        let (mut stdout_tx, stdout_rx) = tokio::io::duplex(256 * 1024);
        let (mut stderr_tx, stderr_rx) = tokio::io::duplex(64 * 1024);
        let (stdin_tx, mut stdin_rx) = tokio::io::duplex(256 * 1024);

        tokio::spawn(async move {
            while let Some(msg) = read_half.wait().await {
                match msg {
                    ChannelMsg::Data { data } => {
                        if stdout_tx.write_all(&data).await.is_err() {
                            break;
                        }
                    }
                    ChannelMsg::ExtendedData { data, ext } if ext == 1 => {
                        let _ = stderr_tx.write_all(&data).await;
                    }
                    ChannelMsg::Eof | ChannelMsg::Close => break,
                    _ => {}
                }
            }
            let _ = stdout_tx.shutdown().await;
            let _ = stderr_tx.shutdown().await;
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
                        if write_half
                            .data_bytes(buf[..n].to_vec())
                            .await
                            .is_err()
                        {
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
        })
    }
}
