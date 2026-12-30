//! A client for another Gitaly server, for RPCs that name one in `gitaly-servers` metadata
//! (`ReplicateRepository` from a storage this server does not have).
//!
//! It dials the way Workhorse does (`gitalyclient.DialSidechannel`): the `backchannel` magic, a
//! yamux client session with gRPC on the first stream, and sidechannels accepted on streams the
//! server opens. Every call carries a fresh v2 token for the peer's `token`.
//!
//! [`Remote::upload_pack_url`] puts a smart-HTTP endpoint on loopback in front of the peer's
//! `InfoRefsUploadPack` / `PostUploadPackWithSidechannel`, so a plain `git fetch` can pull from
//! it: git does the negotiation, the peer runs `git upload-pack`.

use std::collections::HashMap;
use std::convert::Infallible;
use std::io::Read;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine;
use bytes::Bytes;
use gitaly_proto::smart_http_service_client::SmartHttpServiceClient;
use gitaly_proto::{InfoRefsRequest, PostUploadPackWithSidechannelRequest, Repository};
use http_body_util::{BodyExt, Full, StreamBody, combinators::BoxBody};
use hyper::body::Frame;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio_util::compat::{Compat, FuturesAsyncReadCompatExt, TokioAsyncReadCompatExt};
use tonic::Status;
use tonic::metadata::MetadataMap;
use tonic::transport::Channel;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// One entry of the `gitaly-servers` metadata.
#[derive(Debug, Clone, serde::Deserialize)]
pub struct ServerInfo {
    pub address: String,
    #[serde(default)]
    pub token: String,
}

/// The peer serving `storage`, from `gitaly-servers` (base64 JSON `{storage: {address, token}}`).
pub fn server_for(md: &MetadataMap, storage: &str) -> Result<ServerInfo, Status> {
    let raw = md
        .get("gitaly-servers")
        .ok_or_else(|| Status::invalid_argument("empty gitaly-servers metadata"))?
        .to_str()
        .map_err(|_| Status::invalid_argument("gitaly-servers metadata is not ASCII"))?;
    let json = base64::engine::general_purpose::STANDARD
        .decode(raw.trim())
        .map_err(|e| Status::invalid_argument(format!("decoding gitaly-servers: {e}")))?;
    let mut servers: HashMap<String, ServerInfo> = serde_json::from_slice(&json)
        .map_err(|e| Status::invalid_argument(format!("parsing gitaly-servers: {e}")))?;
    servers
        .remove(storage)
        .ok_or_else(|| Status::invalid_argument(format!("storage name not found: {storage}")))
}

type SideStream = Compat<yamux::Stream>;

#[derive(Default)]
struct Waiters {
    next: AtomicI64,
    waiting: Mutex<HashMap<i64, oneshot::Sender<SideStream>>>,
}

/// A connection to another Gitaly server.
#[derive(Clone)]
pub struct Remote {
    channel: Channel,
    waiters: Arc<Waiters>,
    token: Arc<str>,
}

impl Remote {
    /// Dial `info.address`: `tcp://host:port` or `unix:/path` (`tls://` is not supported yet).
    pub async fn dial(info: &ServerInfo) -> Result<Self, Status> {
        let unavailable =
            |e: std::io::Error| Status::unavailable(format!("connecting to {}: {e}", info.address));
        let connect = async {
            if let Some(hostport) = info.address.strip_prefix("tcp://") {
                let tcp = tokio::net::TcpStream::connect(hostport).await?;
                tcp.set_nodelay(true)?;
                start(tcp).await
            } else if let Some(path) = info.address.strip_prefix("unix:") {
                let path = path.strip_prefix("//").unwrap_or(path);
                start(tokio::net::UnixStream::connect(path).await?).await
            } else {
                Err(std::io::Error::other("unsupported address scheme"))
            }
        };
        if info.address.starts_with("tls://") {
            return Err(Status::unimplemented(format!(
                "replicating from {}: tls:// Gitaly addresses are not supported",
                info.address
            )));
        }
        let (stream, waiters) = tokio::time::timeout(CONNECT_TIMEOUT, connect)
            .await
            .map_err(|_| Status::unavailable(format!("connecting to {}: timed out", info.address)))?
            .map_err(unavailable)?;
        let slot = Arc::new(Mutex::new(Some(stream)));
        let channel = tonic::transport::Endpoint::from_static("http://gitaly.invalid")
            .connect_with_connector(tower::service_fn(move |_| {
                let s = slot.lock().map(|mut s| s.take()).ok().flatten();
                async move {
                    s.map(hyper_util::rt::TokioIo::new)
                        .ok_or_else(|| std::io::Error::other("multiplexed stream already used"))
                }
            }))
            .await
            .map_err(|e| Status::unavailable(format!("connecting to {}: {e}", info.address)))?;
        Ok(Self {
            channel,
            waiters,
            token: info.token.as_str().into(),
        })
    }

    pub fn channel(&self) -> Channel {
        self.channel.clone()
    }

    /// `msg` with this peer's authorization.
    pub fn request<T>(&self, msg: T) -> tonic::Request<T> {
        let mut req = tonic::Request::new(msg);
        if !self.token.is_empty()
            && let Ok(v) = crate::auth::bearer(&self.token).parse()
        {
            req.metadata_mut().insert("authorization", v);
        }
        req
    }

    /// Serve `repo`'s `git upload-pack` (with `config`, e.g. `uploadpack.allowAnySHA1InWant`)
    /// as smart HTTP on 127.0.0.1 under an unguessable path, until the returned value drops.
    pub async fn upload_pack_url(
        &self,
        repo: Repository,
        config: Vec<String>,
    ) -> Result<Loopback, Status> {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|e| Status::internal(format!("binding loopback for fetch: {e}")))?;
        let addr = listener
            .local_addr()
            .map_err(|e| Status::internal(format!("binding loopback for fetch: {e}")))?;
        let secret = hex::encode(rand_bytes());
        let prefix = format!("/{secret}/repo.git");
        let ctx = Arc::new(Shim {
            remote: self.clone(),
            repo,
            config,
            prefix: prefix.clone(),
        });
        let task = tokio::spawn(async move {
            // Connections live in this task: dropping the Loopback aborts them all.
            let mut conns = tokio::task::JoinSet::new();
            while let Ok((tcp, _)) = listener.accept().await {
                while conns.try_join_next().is_some() {}
                let ctx = ctx.clone();
                conns.spawn(async move {
                    let svc = hyper::service::service_fn(move |req| {
                        let ctx = ctx.clone();
                        async move { Ok::<_, Infallible>(ctx.handle(req).await) }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(hyper_util::rt::TokioIo::new(tcp), svc)
                        .await;
                });
            }
        });
        Ok(Loopback {
            url: format!("http://{addr}{prefix}"),
            task,
        })
    }

    fn register(&self) -> (i64, oneshot::Receiver<SideStream>) {
        let id = self.waiters.next.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        if let Ok(mut w) = self.waiters.waiting.lock() {
            w.insert(id, tx);
        }
        (id, rx)
    }

    fn unregister(&self, id: i64) {
        if let Ok(mut w) = self.waiters.waiting.lock() {
            w.remove(&id);
        }
    }
}

/// A task that is aborted when this is dropped.
struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// A loopback smart-HTTP endpoint; stops serving when dropped.
pub struct Loopback {
    pub url: String,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Loopback {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// 128 bits from the OS-seeded hasher keys: only keeps other local processes from guessing
/// the loopback path while a fetch runs.
fn rand_bytes() -> [u8; 16] {
    use std::hash::{BuildHasher, Hasher};
    let mut out = [0u8; 16];
    for half in out.chunks_mut(8) {
        let mut h = std::collections::hash_map::RandomState::new().build_hasher();
        h.write_u64(0);
        half.copy_from_slice(&h.finish().to_le_bytes());
    }
    out
}

/// Start a backchannel session on `io`; returns the gRPC stream and the sidechannel waiters.
async fn start<S>(mut io: S) -> std::io::Result<(SideStream, Arc<Waiters>)>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    io.write_all(b"backchannel").await?;
    let mut conn =
        yamux::Connection::new(io.compat(), yamux::Config::default(), yamux::Mode::Client);
    let waiters = Arc::new(Waiters::default());
    let (grpc_tx, grpc_rx) = oneshot::channel();
    let w = waiters.clone();
    tokio::spawn(async move {
        let mut grpc_tx = Some(grpc_tx);
        std::future::poll_fn(|cx| {
            if grpc_tx.is_some()
                && let std::task::Poll::Ready(r) = conn.poll_new_outbound(cx)
                && let Some(tx) = grpc_tx.take()
            {
                let _ = tx.send(r);
            }
            loop {
                match conn.poll_next_inbound(cx) {
                    std::task::Poll::Ready(Some(Ok(stream))) => {
                        tokio::spawn(accept_sidechannel(stream.compat(), w.clone()));
                    }
                    std::task::Poll::Ready(_) => return std::task::Poll::Ready(()),
                    std::task::Poll::Pending => return std::task::Poll::Pending,
                }
            }
        })
        .await;
    });
    match grpc_rx.await {
        Ok(Ok(s)) => Ok((s.compat(), waiters)),
        Ok(Err(e)) => Err(std::io::Error::other(format!("opening gRPC stream: {e}"))),
        Err(_) => Err(std::io::Error::other("backchannel session closed")),
    }
}

/// The client side of `sidechannel.ServerHandshaker`: magic, id, then "ok".
async fn accept_sidechannel(mut stream: SideStream, waiters: Arc<Waiters>) {
    let mut magic = [0u8; 11];
    if stream.read_exact(&mut magic).await.is_err() || &magic != b"sidechannel" {
        return;
    }
    let mut id = [0u8; 8];
    if stream.read_exact(&mut id).await.is_err() {
        return;
    }
    let id = i64::from_be_bytes(id);
    let waiter = waiters.waiting.lock().ok().and_then(|mut w| w.remove(&id));
    let Some(waiter) = waiter else {
        return;
    };
    if stream.write_all(b"ok").await.is_err() || stream.flush().await.is_err() {
        return;
    }
    let _ = waiter.send(stream);
}

/// Write `data` as sidechannel pkt-lines (no band), without the closing flush.
async fn write_framed<W: AsyncWrite + Unpin>(w: &mut W, data: &[u8]) -> std::io::Result<()> {
    for chunk in data.chunks(65516) {
        w.write_all(format!("{:04x}", chunk.len() + 4).as_bytes())
            .await?;
        w.write_all(chunk).await?;
    }
    Ok(())
}

type Body = BoxBody<Bytes, std::io::Error>;

struct Shim {
    remote: Remote,
    repo: Repository,
    config: Vec<String>,
    prefix: String,
}

fn reply(status: u16, ctype: &str, body: Body) -> hyper::Response<Body> {
    let mut resp = hyper::Response::new(body);
    *resp.status_mut() = hyper::StatusCode::from_u16(status).unwrap_or(hyper::StatusCode::OK);
    if let Ok(v) = ctype.parse() {
        resp.headers_mut().insert("content-type", v);
    }
    if let Ok(v) = "no-cache".parse() {
        resp.headers_mut().insert("cache-control", v);
    }
    resp
}

fn full(data: Vec<u8>) -> Body {
    Full::new(Bytes::from(data))
        .map_err(|never| match never {})
        .boxed()
}

fn error(status: u16, msg: impl Into<String>) -> hyper::Response<Body> {
    reply(status, "text/plain", full(msg.into().into_bytes()))
}

impl Shim {
    async fn handle(&self, req: hyper::Request<hyper::body::Incoming>) -> hyper::Response<Body> {
        let Some(rest) = req.uri().path().strip_prefix(&self.prefix) else {
            return error(404, "not found");
        };
        let rest = rest.to_owned();
        let query = req.uri().query().unwrap_or_default().to_owned();
        let git_protocol = req
            .headers()
            .get("git-protocol")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_owned();
        let gzip = req
            .headers()
            .get("content-encoding")
            .is_some_and(|v| v.as_bytes() == b"gzip");
        match (rest.as_str(), query.as_str()) {
            ("/info/refs", "service=git-upload-pack") => self.info_refs(git_protocol).await,
            ("/git-upload-pack", _) => {
                let body = match req.into_body().collect().await {
                    Ok(b) => b.to_bytes().to_vec(),
                    Err(e) => return error(400, format!("reading request: {e}")),
                };
                let body = if gzip {
                    let mut out = Vec::new();
                    if let Err(e) = flate2::read::GzDecoder::new(&body[..]).read_to_end(&mut out) {
                        return error(400, format!("decompressing request: {e}"));
                    }
                    out
                } else {
                    body
                };
                self.upload_pack(git_protocol, body).await
            }
            _ => error(404, "not found"),
        }
    }

    async fn info_refs(&self, git_protocol: String) -> hyper::Response<Body> {
        let mut client = SmartHttpServiceClient::new(self.remote.channel());
        let req = self.remote.request(InfoRefsRequest {
            repository: Some(self.repo.clone()),
            git_config_options: self.config.clone(),
            git_protocol,
        });
        let mut stream = match client.info_refs_upload_pack(req).await {
            Ok(s) => s.into_inner(),
            Err(e) => return error(502, e.message().to_owned()),
        };
        let mut out = Vec::new();
        loop {
            match stream.message().await {
                Ok(Some(m)) => out.extend_from_slice(&m.data),
                Ok(None) => break,
                Err(e) => return error(502, e.message().to_owned()),
            }
        }
        reply(
            200,
            "application/x-git-upload-pack-advertisement",
            full(out),
        )
    }

    /// The request goes over a sidechannel; the response streams back as it arrives.
    async fn upload_pack(&self, git_protocol: String, body: Vec<u8>) -> hyper::Response<Body> {
        let (id, side) = self.remote.register();
        let mut req = self.remote.request(PostUploadPackWithSidechannelRequest {
            repository: Some(self.repo.clone()),
            git_config_options: self.config.clone(),
            git_protocol,
        });
        if let Ok(v) = id.to_string().parse() {
            req.metadata_mut().insert("gitaly-sidechannel-id", v);
        }
        let mut client = SmartHttpServiceClient::new(self.remote.channel());
        // Owned by whoever is waiting for it: dropping it cancels the call, which ends the
        // peer's upload-pack.
        let mut rpc = AbortOnDrop(tokio::spawn(async move {
            client.post_upload_pack_with_sidechannel(req).await
        }));
        let stream = tokio::select! {
            s = side => s.ok(),
            r = &mut rpc.0 => {
                self.remote.unregister(id);
                let msg = match r {
                    Ok(Ok(_)) => "upload-pack finished without opening a sidechannel".to_owned(),
                    Ok(Err(e)) => e.message().to_owned(),
                    Err(e) => e.to_string(),
                };
                return error(502, msg);
            }
        };
        self.remote.unregister(id);
        let Some(stream) = stream else {
            return error(502, "sidechannel closed before it was accepted");
        };
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(8);
        // One task owns the sidechannel and the call. The response body owns the task: when
        // git (or the whole ReplicateRepository) goes away mid-transfer, the body is dropped,
        // the task is aborted, and with it the sidechannel and the call.
        let pump = AbortOnDrop(tokio::spawn(async move {
            let (mut rd, mut wr) = tokio::io::split(stream);
            let sent = async {
                write_framed(&mut wr, &body).await?;
                wr.write_all(b"0000").await?;
                wr.flush().await
            };
            if let Err(e) = sent.await {
                let _ = tx.send(Err(e)).await;
                return;
            }
            let mut buf = vec![0u8; 64 * 1024];
            loop {
                match rd.read(&mut buf).await {
                    Ok(0) => break,
                    Ok(n) => {
                        let frame = Frame::data(Bytes::copy_from_slice(&buf[..n]));
                        if tx.send(Ok(frame)).await.is_err() {
                            return;
                        }
                    }
                    Err(e) => {
                        let _ = tx.send(Err(e)).await;
                        return;
                    }
                }
            }
            match (&mut rpc.0).await {
                Ok(Ok(_)) => {}
                Ok(Err(e)) => tracing::warn!(error = %e.message(), "remote upload-pack failed"),
                Err(e) => tracing::warn!(error = %e, "remote upload-pack task failed"),
            }
            drop((rd, wr));
        }));
        let rx = tokio_stream::StreamExt::map(
            tokio_stream::wrappers::ReceiverStream::new(rx),
            move |frame| {
                let _owner = &pump;
                frame
            },
        );
        let body = StreamBody::new(rx).boxed();
        reply(200, "application/x-git-upload-pack-result", body)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gitaly_servers_metadata() {
        let json = r#"{"default":{"address":"tcp://gitaly:8075","token":"secret"}}"#;
        let mut md = MetadataMap::new();
        md.insert(
            "gitaly-servers",
            base64::engine::general_purpose::STANDARD
                .encode(json)
                .parse()
                .unwrap(),
        );
        let info = server_for(&md, "default").unwrap();
        assert_eq!(info.address, "tcp://gitaly:8075");
        assert_eq!(info.token, "secret");
        assert_eq!(
            server_for(&md, "other").unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
        assert_eq!(
            server_for(&MetadataMap::new(), "default")
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
    }
}
