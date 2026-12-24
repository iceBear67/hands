pub mod ssh;

use std::path::Path;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncWrite};

use crate::config::{AttachmentSpec, BackendConfig, ProvisionConfig};

#[derive(Debug, Clone)]
pub struct ResolvedAttachment {
    pub path: String,
    pub is_dir: bool,
}

#[derive(Debug, Clone)]
pub struct ProbeInfo {
    pub os: String,
    pub arch: String,
    pub remote_bin_path: String,
    pub exists: bool,
}

pub trait AsyncReadWrite: AsyncRead + AsyncWrite {}
impl<T: AsyncRead + AsyncWrite + ?Sized> AsyncReadWrite for T {}

pub struct RightStream {
    pub io: Box<dyn AsyncReadWrite + Unpin + Send>,
    pub stderr: Box<dyn AsyncRead + Unpin + Send>,
    pub closed: tokio::sync::oneshot::Receiver<anyhow::Error>,
}

#[async_trait]
pub trait Backend: Send + Sync {
    async fn probe(&self, cache_dir: &str, hash: &str) -> Result<ProbeInfo>;
    async fn provision(&self, local_bin: &Path, remote_bin_path: &str) -> Result<()>;
    async fn upload_attachments(
        &self,
        attachments: &[AttachmentSpec],
        remote_dir: &str,
    ) -> Result<Vec<ResolvedAttachment>>;
    async fn spawn_right(&self, remote_bin_path: &str) -> Result<RightStream>;
}

pub fn shell_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\\''"))
}

pub fn probe_shell_command(cache_dir: &str, hash: &str) -> String {
    format!(
        "sh -c 'case \"$1\" in \"~/\"*) d=\"${{HOME:-/tmp}}/${{1#\\~/}}\";; \"~\") d=\"${{HOME:-/tmp}}\";; *) d=\"$1\";; esac; p=\"$d/hand-$2\"; printf \"%s %s \" \"$(uname -s)\" \"$(uname -m)\"; if [ -x \"$p\" ]; then printf \"OK %s\\n\" \"$p\"; else mkdir -p \"$d\" && printf \"MISSING %s\\n\" \"$p\"; fi' _ {} {}",
        shell_quote(cache_dir),
        shell_quote(hash),
    )
}

pub fn parse_probe_output(stdout: &str) -> Result<ProbeInfo> {
    let line = stdout
        .lines()
        .rev()
        .find(|l| !l.trim().is_empty())
        .ok_or_else(|| anyhow::anyhow!("empty probe output from target environment"))?;

    let mut parts = line.splitn(4, ' ');
    let os = parts
        .next()
        .ok_or_else(|| anyhow::anyhow!("malformed probe output (missing os): `{line}`"))?
        .to_string();
    let arch = parts
        .next()
        .ok_or_else(|| anyhow::anyhow!("malformed probe output (missing arch): `{line}`"))?
        .to_string();
    let status = parts
        .next()
        .ok_or_else(|| anyhow::anyhow!("malformed probe output (missing status): `{line}`"))?;
    let remote_bin_path = parts
        .next()
        .ok_or_else(|| anyhow::anyhow!("malformed probe output (missing path): `{line}`"))?
        .trim()
        .to_string();

    let exists = match status {
        "OK" => true,
        "MISSING" => false,
        other => bail!("unexpected probe status `{other}` in output: `{line}`"),
    };

    if remote_bin_path.is_empty() {
        bail!("empty remote binary path in probe output: `{line}`");
    }

    Ok(ProbeInfo {
        os,
        arch,
        remote_bin_path,
        exists,
    })
}

fn normalize_os(raw: &str) -> String {
    match raw.to_ascii_lowercase().as_str() {
        "darwin" | "macos" => "macos".to_string(),
        "linux" => "linux".to_string(),
        other => other.to_string(),
    }
}

fn normalize_arch(raw: &str) -> String {
    match raw.to_ascii_lowercase().as_str() {
        "x86_64" | "amd64" => "x86_64".to_string(),
        "aarch64" | "arm64" => "aarch64".to_string(),
        other => other.to_string(),
    }
}

fn sha256_prefix16(path: &Path) -> Result<String> {
    use std::io::Read;
    let mut file = std::fs::File::open(path)
        .with_context(|| format!("failed to open binary {}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(16);
    for b in &digest[..8] {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{b:02x}");
    }
    Ok(hex)
}

pub async fn ensure_right_hand(
    backend: &dyn Backend,
    provision: &ProvisionConfig,
) -> Result<String> {
    let (local_bin, is_self_binary) = match &provision.remote_binary {
        Some(path) => (path.clone(), false),
        None => (
            std::env::current_exe().context("failed to determine current executable path")?,
            true,
        ),
    };

    let bin_for_hash = local_bin.clone();
    let hash = tokio::task::spawn_blocking(move || sha256_prefix16(&bin_for_hash))
        .await
        .context("hash task panicked")??;

    let probe = backend
        .probe(&provision.remote_cache_dir, &hash)
        .await
        .context("failed to probe target environment")?;

    if is_self_binary {
        let local_os = normalize_os(std::env::consts::OS);
        let local_arch = normalize_arch(std::env::consts::ARCH);
        let remote_os = normalize_os(&probe.os);
        let remote_arch = normalize_arch(&probe.arch);
        if local_os != remote_os || local_arch != remote_arch {
            bail!(
                "target platform ({}/{}) does not match local binary ({}/{}); specify provision.remote_binary or --remote-binary",
                probe.os,
                probe.arch,
                std::env::consts::OS,
                std::env::consts::ARCH
            );
        }
    }

    if !probe.exists {
        tracing::info!(
            remote_path = %probe.remote_bin_path,
            local_path = %local_bin.display(),
            "provisioning right-hand binary to target environment"
        );
        backend
            .provision(&local_bin, &probe.remote_bin_path)
            .await
            .context("failed to provision right-hand binary")?;
    } else {
        tracing::debug!(
            remote_path = %probe.remote_bin_path,
            "reusing existing right-hand binary"
        );
    }

    Ok(probe.remote_bin_path)
}

pub async fn connect_backend(cfg: &BackendConfig) -> Result<Box<dyn Backend>> {
    match cfg {
        BackendConfig::Ssh(spec) => {
            let backend = ssh::SshBackend::connect(spec).await?;
            Ok(Box::new(backend))
        }
        BackendConfig::Docker => {
            bail!("docker backend is not implemented yet");
        }
    }
}
