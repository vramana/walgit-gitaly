//! Gitaly's backchannel and sidechannel transport (server side).
//!
//! Workhorse and gitlab-shell dial Gitaly with `gitalyclient.DialSidechannel`, which changes the
//! wire format of the whole TCP connection:
//!
//! ```text
//! client → server   "backchannel"                    11 magic bytes, then a yamux session
//!                   yamux stream (client-opened)     HTTP/2: every gRPC call of this connection
//! server → client   yamux stream (server-opened)     one per sidechannel:
//!                     → "sidechannel" + i64 BE id    (id from `gitaly-sidechannel-id` metadata)
//!                     ← "ok"
//!                     ← request bytes, pkt-line framed without band ("0009hello"), "0000" = EOF
//!                     → raw response bytes, then FIN
//! ```
//!
//! Gitaly also dials a gRPC "backchannel" back over the session for Praefect's transaction
//! votes; that client is lazy and never used without Praefect, so it is not implemented here.
//! Connections that do not start with the magic bytes are plain gRPC (Rails): the peeked bytes
//! are replayed in front of the stream.
//!
//! [`incoming`] replaces tonic's TCP listener stream: it accepts connections, runs the
//! handshake off the accept loop, and yields either kind of connection. Handlers reach the
//! session of their connection through the request extensions ([`Peer`]) and open a
//! sidechannel with [`open`].

use std::collections::VecDeque;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use futures::Stream;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio_util::compat::{Compat, FuturesAsyncReadCompatExt, TokioAsyncReadCompatExt};
use tonic::Status;
use tonic::transport::server::Connected;

/// Sent by a client that wants a multiplexed (backchannel) connection.
pub const BACKCHANNEL_MAGIC: &[u8; 11] = b"backchannel";
/// Sent by the server on each sidechannel stream it opens.
pub const SIDECHANNEL_MAGIC: &[u8; 11] = b"sidechannel";
/// gRPC metadata naming the client's sidechannel waiter.
pub const METADATA_KEY: &str = "gitaly-sidechannel-id";

/// gRPC sets this as the handshake deadline; Gitaly uses the same default.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(120);
/// Gitaly's `sidechannelTimeout`: the client must answer "ok" within this.
const SIDECHANNEL_TIMEOUT: Duration = Duration::from_secs(5);
/// Largest sidechannel frame (`pktline.MaxPktSize`), length prefix included.
const MAX_FRAME: usize = 65520;

type OpenReply = oneshot::Sender<Result<yamux::Stream, yamux::ConnectionError>>;

/// A handle to one multiplexed client connection, used to open streams back to the client.
#[derive(Clone, Debug)]
pub struct Session {
    open: mpsc::UnboundedSender<OpenReply>,
}

impl Session {
    async fn open_stream(&self) -> io::Result<Compat<yamux::Stream>> {
        let (tx, rx) = oneshot::channel();
        self.open
            .send(tx)
            .map_err(|_| io::Error::new(io::ErrorKind::NotConnected, "session closed"))?;
        let stream = rx
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::NotConnected, "session closed"))?
            .map_err(io::Error::other)?;
        Ok(stream.compat())
    }
}

/// Connection info available in every request's extensions.
#[derive(Clone, Debug)]
pub struct Peer {
    pub remote: Option<SocketAddr>,
    /// Set when the client negotiated the backchannel (Workhorse, gitlab-shell).
    pub session: Option<Session>,
}

/// One accepted connection: plain gRPC, or the gRPC stream of a multiplexed session.
pub enum Conn {
    Plain {
        prefix: VecDeque<u8>,
        tcp: TcpStream,
        remote: Option<SocketAddr>,
    },
    Mux {
        stream: Compat<yamux::Stream>,
        session: Session,
        remote: Option<SocketAddr>,
    },
}

impl Connected for Conn {
    type ConnectInfo = Peer;

    fn connect_info(&self) -> Peer {
        match self {
            Conn::Plain { remote, .. } => Peer {
                remote: *remote,
                session: None,
            },
            Conn::Mux {
                session, remote, ..
            } => Peer {
                remote: *remote,
                session: Some(session.clone()),
            },
        }
    }
}

impl AsyncRead for Conn {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Conn::Plain { prefix, tcp, .. } => {
                if !prefix.is_empty() {
                    let n = prefix.len().min(buf.remaining());
                    let bytes: Vec<u8> = prefix.drain(..n).collect();
                    buf.put_slice(&bytes);
                    return Poll::Ready(Ok(()));
                }
                Pin::new(tcp).poll_read(cx, buf)
            }
            Conn::Mux { stream, .. } => Pin::new(stream).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Conn {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Conn::Plain { tcp, .. } => Pin::new(tcp).poll_write(cx, buf),
            Conn::Mux { stream, .. } => Pin::new(stream).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Conn::Plain { tcp, .. } => Pin::new(tcp).poll_flush(cx),
            Conn::Mux { stream, .. } => Pin::new(stream).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Conn::Plain { tcp, .. } => Pin::new(tcp).poll_shutdown(cx),
            Conn::Mux { stream, .. } => Pin::new(stream).poll_shutdown(cx),
        }
    }
}

/// Accept connections from `listener`, performing the backchannel handshake when the client
/// asks for it. The accept loop stops when the returned stream is dropped.
pub fn incoming(listener: TcpListener) -> impl Stream<Item = io::Result<Conn>> + Send + 'static {
    let (tx, rx) = mpsc::channel::<io::Result<Conn>>(64);
    tokio::spawn(async move {
        loop {
            let accepted = tokio::select! {
                () = tx.closed() => return,
                a = listener.accept() => a,
            };
            match accepted {
                Ok((tcp, remote)) => {
                    let tx = tx.clone();
                    tokio::spawn(async move {
                        match tokio::time::timeout(HANDSHAKE_TIMEOUT, handshake(tcp, remote)).await
                        {
                            Ok(Ok(Some(conn))) => {
                                let _ = tx.send(Ok(conn)).await;
                            }
                            Ok(Ok(None)) => {}
                            Ok(Err(e)) => {
                                tracing::debug!(%remote, error = %e, "connection handshake failed");
                            }
                            Err(_) => {
                                tracing::debug!(%remote, "connection handshake timed out");
                            }
                        }
                    });
                }
                Err(e) => {
                    // EMFILE and friends: back off instead of spinning.
                    tracing::warn!(error = %e, "accept failed");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    });
    tokio_stream::wrappers::ReceiverStream::new(rx)
}

/// Peek the magic bytes; plain connections get them replayed, backchannel connections become a
/// yamux session whose first client stream carries gRPC. `None`: the session ended first.
async fn handshake(mut tcp: TcpStream, remote: SocketAddr) -> io::Result<Option<Conn>> {
    let _ = tcp.set_nodelay(true);
    let mut peeked = Vec::with_capacity(BACKCHANNEL_MAGIC.len());
    while peeked.len() < BACKCHANNEL_MAGIC.len() {
        let mut buf = [0u8; 11];
        let want = BACKCHANNEL_MAGIC.len() - peeked.len();
        let n = tcp.read(&mut buf[..want]).await?;
        if n == 0 {
            if peeked.is_empty() {
                return Ok(None);
            }
            break;
        }
        peeked.extend_from_slice(&buf[..n]);
    }
    if peeked.as_slice() != BACKCHANNEL_MAGIC {
        return Ok(Some(Conn::Plain {
            prefix: peeked.into(),
            tcp,
            remote: Some(remote),
        }));
    }

    let mut cfg = yamux::Config::default();
    cfg.set_max_num_streams(256);
    let connection = yamux::Connection::new(tcp.compat(), cfg, yamux::Mode::Server);
    let (open_tx, open_rx) = mpsc::unbounded_channel();
    let (first_tx, first_rx) = oneshot::channel();
    tokio::spawn(drive(connection, first_tx, open_rx, remote));
    match first_rx.await {
        Ok(stream) => Ok(Some(Conn::Mux {
            stream: stream.compat(),
            session: Session { open: open_tx },
            remote: Some(remote),
        })),
        Err(_) => Ok(None),
    }
}

/// Own and poll the yamux connection: hand the first inbound stream to gRPC, open outbound
/// streams on request, and keep frames flowing until the client goes away.
async fn drive(
    mut connection: yamux::Connection<Compat<TcpStream>>,
    first: oneshot::Sender<yamux::Stream>,
    mut open_rx: mpsc::UnboundedReceiver<OpenReply>,
    remote: SocketAddr,
) {
    let mut first = Some(first);
    let mut pending: VecDeque<OpenReply> = VecDeque::new();
    let mut requests_open = true;
    std::future::poll_fn(|cx| {
        while requests_open {
            match open_rx.poll_recv(cx) {
                Poll::Ready(Some(reply)) => pending.push_back(reply),
                Poll::Ready(None) => requests_open = false,
                Poll::Pending => break,
            }
        }
        while !pending.is_empty() {
            match connection.poll_new_outbound(cx) {
                Poll::Ready(result) => {
                    if let Some(reply) = pending.pop_front() {
                        let _ = reply.send(result);
                    }
                }
                Poll::Pending => break,
            }
        }
        loop {
            match connection.poll_next_inbound(cx) {
                Poll::Ready(Some(Ok(stream))) => match first.take() {
                    Some(tx) => {
                        let _ = tx.send(stream);
                    }
                    // Clients only ever open the gRPC stream; anything else is reset.
                    None => drop(stream),
                },
                Poll::Ready(Some(Err(e))) => {
                    tracing::debug!(%remote, error = %e, "multiplexed session failed");
                    return Poll::Ready(());
                }
                Poll::Ready(None) => return Poll::Ready(()),
                Poll::Pending => return Poll::Pending,
            }
        }
    })
    .await;
    for reply in pending {
        let _ = reply.send(Err(yamux::ConnectionError::Closed));
    }
}

/// An established sidechannel: read the client's request with [`SidechannelReader`], write the
/// response raw, then [`SidechannelWriter::close`].
pub struct Sidechannel {
    stream: Compat<yamux::Stream>,
}

impl Sidechannel {
    pub fn split(self) -> (SidechannelReader, SidechannelWriter) {
        let (r, w) = tokio::io::split(self.stream);
        (
            SidechannelReader { inner: r },
            SidechannelWriter { inner: w },
        )
    }
}

/// The client half: pkt-line framed data without a band; a flush packet means EOF.
pub struct SidechannelReader {
    inner: tokio::io::ReadHalf<Compat<yamux::Stream>>,
}

impl SidechannelReader {
    /// The next chunk of request data, `None` at the client's flush (half-close).
    pub async fn read_chunk(&mut self) -> io::Result<Option<Vec<u8>>> {
        let mut header = [0u8; 4];
        self.inner.read_exact(&mut header).await.map_err(|e| {
            if e.kind() == io::ErrorKind::UnexpectedEof {
                io::Error::new(io::ErrorKind::UnexpectedEof, "sidechannel: unexpected EOF")
            } else {
                e
            }
        })?;
        let len = std::str::from_utf8(&header)
            .ok()
            .and_then(|s| usize::from_str_radix(s, 16).ok())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("sidechannel: invalid packet header {header:?}"),
                )
            })?;
        match len {
            0 => Ok(None),
            1..=3 => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("sidechannel: invalid header {len}"),
            )),
            n if n > MAX_FRAME => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("sidechannel: packet too long ({n})"),
            )),
            n => {
                let mut data = vec![0u8; n - 4];
                self.inner.read_exact(&mut data).await?;
                Ok(Some(data))
            }
        }
    }
}

/// The server half: raw bytes to the client.
pub struct SidechannelWriter {
    inner: tokio::io::WriteHalf<Compat<yamux::Stream>>,
}

impl SidechannelWriter {
    /// Flush and half-close (yamux FIN): the client reads EOF.
    pub async fn close(mut self) -> io::Result<()> {
        self.inner.flush().await?;
        self.inner.shutdown().await
    }
}

impl AsyncWrite for SidechannelWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

/// Why a sidechannel could not be opened. `Retryable` maps to `Unavailable` (Workhorse retries
/// the RPC), the rest to `Internal`, as in Gitaly.
#[derive(Debug)]
pub enum OpenError {
    Retryable(String),
    Fatal(String),
}

impl OpenError {
    pub fn message(&self) -> &str {
        match self {
            OpenError::Retryable(m) | OpenError::Fatal(m) => m,
        }
    }
}

/// Open the sidechannel the client registered for this call (Gitaly's `OpenSidechannel`).
pub async fn open<T>(req: &tonic::Request<T>) -> Result<Sidechannel, OpenError> {
    let id = sidechannel_id(req.metadata())?;
    let session = req
        .extensions()
        .get::<Peer>()
        .and_then(|p| p.session.clone())
        .ok_or_else(|| {
            OpenError::Fatal(
                "sidechannel: fail to extract mux session: non-multiplexed connection".into(),
            )
        })?;
    let mut stream = session
        .open_stream()
        .await
        .map_err(|e| OpenError::Retryable(format!("sidechannel: open stream: {e}")))?;
    let handshake =
        async {
            let mut hello = Vec::with_capacity(19);
            hello.extend_from_slice(SIDECHANNEL_MAGIC);
            hello.extend_from_slice(&id.to_be_bytes());
            stream.write_all(&hello).await.map_err(|e| {
                OpenError::Retryable(format!("sidechannel: write magic bytes: {e}"))
            })?;
            stream
                .flush()
                .await
                .map_err(|e| OpenError::Retryable(format!("sidechannel: write stream id: {e}")))?;
            let mut ok = [0u8; 2];
            stream.read_exact(&mut ok).await.map_err(|e| {
                OpenError::Retryable(format!("sidechannel: receive confirmation: {e}"))
            })?;
            if &ok != b"ok" {
                return Err(OpenError::Fatal(format!(
                    "sidechannel: expected ok, got {:?}",
                    String::from_utf8_lossy(&ok)
                )));
            }
            Ok(())
        };
    match tokio::time::timeout(SIDECHANNEL_TIMEOUT, handshake).await {
        Ok(Ok(())) => Ok(Sidechannel { stream }),
        Ok(Err(e)) => Err(e),
        Err(_) => Err(OpenError::Retryable(
            "sidechannel: receive confirmation: i/o timeout".into(),
        )),
    }
}

/// The last `gitaly-sidechannel-id` value; like Gitaly, an unparsable id is 0.
fn sidechannel_id(md: &tonic::metadata::MetadataMap) -> Result<i64, OpenError> {
    let last = md.get_all(METADATA_KEY).iter().next_back().ok_or_else(|| {
        OpenError::Fatal("sidechannel: sidechannel-id not found in incoming metadata".into())
    })?;
    Ok(last
        .to_str()
        .ok()
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or(0))
}

/// Status for a failed [`open`], prefixed with the caller's context (`prefix: ...`).
pub fn open_status(prefix: &str, e: &OpenError, retryable_unavailable: bool) -> Status {
    let msg = format!("{prefix}: {}", e.message());
    match e {
        OpenError::Retryable(_) if retryable_unavailable => Status::unavailable(msg),
        _ => Status::internal(msg),
    }
}
