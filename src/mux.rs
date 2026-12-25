use std::collections::VecDeque;
use std::task::Poll;

use anyhow::{Context, Result, anyhow, bail};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};
use tokio_util::compat::{Compat, FuturesAsyncReadCompatExt, TokioAsyncReadCompatExt};
use yamux::{Config as YamuxConfig, Connection, Mode as YamuxMode};

pub type MuxStream = Compat<yamux::Stream>;

const MAX_HEADER_LINE_LEN: usize = 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum StreamHeader {
    Control,
    Acp,
    McpRight,
    McpLeft { route: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum InitRequest {
    Local {
        server_name: String,
        remote_cwd: Option<String>,
        tools: Vec<String>,
        shell: Vec<String>,
    },
    Remote {
        command: String,
        args: Vec<String>,
        env: Vec<(String, String)>,
        cwd: Option<String>,
        #[serde(default)]
        attach_dir: Option<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InitResponse {
    pub remote_bin: String,
    pub remote_socket: Option<String>,
    pub resolved_cwd: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ControlResponse {
    Ok(InitResponse),
    Error { message: String },
}

#[derive(Clone)]
pub struct MuxOpener {
    open_tx: mpsc::UnboundedSender<oneshot::Sender<Result<MuxStream>>>,
}

impl MuxOpener {
    pub async fn open_stream(&self, header: &StreamHeader) -> Result<MuxStream> {
        let (tx, rx) = oneshot::channel();
        self.open_tx
            .send(tx)
            .map_err(|_| anyhow!("yamux connection driver has stopped"))?;
        let mut stream = rx
            .await
            .map_err(|_| anyhow!("yamux connection closed while opening stream"))??;
        write_json_line(&mut stream, header).await?;
        Ok(stream)
    }
}

pub struct MuxSession {
    pub opener: MuxOpener,
    pub inbound: mpsc::UnboundedReceiver<MuxStream>,
    pub closed: oneshot::Receiver<Result<()>>,
}

pub fn start_mux<T>(io: T, mode: YamuxMode) -> MuxSession
where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let mut cfg = YamuxConfig::default();
    cfg.set_read_after_close(true);
    let mut conn = Connection::new(io.compat(), cfg, mode);

    let (open_tx, mut open_rx) = mpsc::unbounded_channel::<oneshot::Sender<Result<MuxStream>>>();
    let (inbound_tx, inbound_rx) = mpsc::unbounded_channel::<MuxStream>();
    let (closed_tx, closed_rx) = oneshot::channel::<Result<()>>();

    tokio::spawn(async move {
        let mut pending_opens: VecDeque<oneshot::Sender<Result<MuxStream>>> = VecDeque::new();
        let mut open_rx_closed = false;

        let driver_result: Result<()> = std::future::poll_fn(|cx| {
            loop {
                let mut progressed = false;

                if !open_rx_closed {
                    loop {
                        match open_rx.poll_recv(cx) {
                            Poll::Ready(Some(waiter)) => {
                                pending_opens.push_back(waiter);
                                progressed = true;
                            }
                            Poll::Ready(None) => {
                                open_rx_closed = true;
                                break;
                            }
                            Poll::Pending => break,
                        }
                    }
                }

                while !pending_opens.is_empty() {
                    match conn.poll_new_outbound(cx) {
                        Poll::Ready(Ok(stream)) => {
                            if let Some(waiter) = pending_opens.pop_front() {
                                let _ = waiter.send(Ok(stream.compat()));
                            }
                            progressed = true;
                        }
                        Poll::Ready(Err(err)) => {
                            return Poll::Ready(Err(anyhow!("yamux outbound error: {err}")));
                        }
                        Poll::Pending => break,
                    }
                }

                match conn.poll_next_inbound(cx) {
                    Poll::Ready(Some(Ok(stream))) => {
                        if inbound_tx.send(stream.compat()).is_err() {
                            return Poll::Ready(Ok(()));
                        }
                        progressed = true;
                    }
                    Poll::Ready(Some(Err(err))) => {
                        return Poll::Ready(Err(anyhow!("yamux connection error: {err}")));
                    }
                    Poll::Ready(None) => {
                        return Poll::Ready(Ok(()));
                    }
                    Poll::Pending => {}
                }

                if open_rx_closed && pending_opens.is_empty() && inbound_tx.is_closed() {
                    return Poll::Ready(Ok(()));
                }

                if !progressed {
                    return Poll::Pending;
                }
            }
        })
        .await;

        let err_msg = match &driver_result {
            Ok(()) => "yamux connection closed".to_string(),
            Err(e) => {
                tracing::warn!("yamux driver ended with error: {e:#}");
                e.to_string()
            }
        };

        while let Some(waiter) = pending_opens.pop_front() {
            let _ = waiter.send(Err(anyhow!("{err_msg}")));
        }
        let _ = closed_tx.send(driver_result);
    });

    MuxSession {
        opener: MuxOpener { open_tx },
        inbound: inbound_rx,
        closed: closed_rx,
    }
}

pub async fn write_json_line<W, T>(writer: &mut W, value: &T) -> Result<()>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    let mut bytes = serde_json::to_vec(value).context("failed to serialize JSON line")?;
    bytes.push(b'\n');
    writer
        .write_all(&bytes)
        .await
        .context("failed to write JSON line")?;
    writer.flush().await.context("failed to flush JSON line")?;
    Ok(())
}

/// Reads a single newline-delimited line without over-buffering subsequent bytes on the stream.
pub async fn read_line_unbuffered<R>(reader: &mut R) -> Result<String>
where
    R: AsyncRead + Unpin,
{
    let mut buf = Vec::with_capacity(128);
    let mut byte = [0u8; 1];
    loop {
        let n = reader
            .read(&mut byte)
            .await
            .context("failed reading framed header line")?;
        if n == 0 {
            if buf.is_empty() {
                bail!("unexpected EOF while reading header line");
            }
            break;
        }
        if byte[0] == b'\n' {
            break;
        }
        if buf.len() >= MAX_HEADER_LINE_LEN {
            bail!("header line exceeded maximum length of {MAX_HEADER_LINE_LEN} bytes");
        }
        buf.push(byte[0]);
    }
    if buf.last() == Some(&b'\r') {
        buf.pop();
    }
    String::from_utf8(buf).context("header line is not valid UTF-8")
}

pub async fn read_json_line<R, T>(reader: &mut R) -> Result<T>
where
    R: AsyncRead + Unpin,
    T: DeserializeOwned,
{
    let line = read_line_unbuffered(reader).await?;
    serde_json::from_str(&line).with_context(|| format!("failed to parse JSON line: `{line}`"))
}
