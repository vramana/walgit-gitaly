//! Test clients for the pack RPCs:
//!
//! * [`SideClient`]: dials like Workhorse/gitlab-shell (`gitalyclient.DialSidechannel`): the
//!   `backchannel` magic, a yamux client session, gRPC on the first stream, and a registry that
//!   accepts the server's sidechannel streams (`sidechannel` + id → `ok`).
//! * [`http_shim`]: a tiny Workhorse — smart HTTP in front of the SmartHTTP RPCs — so real
//!   `git clone`/`fetch`/`push` over `http://` run against the server.
//! * [`git_shim`]: a tiny gitlab-shell — the `git://` daemon protocol in front of the SSH RPCs
//!   (full duplex, like an SSH session).
#![allow(dead_code, clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;
use std::convert::Infallible;
use std::io::Read;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use gitaly_proto::smart_http_service_client::SmartHttpServiceClient;
use gitaly_proto::ssh_service_client::SshServiceClient;
use gitaly_proto::{
    InfoRefsRequest, PostReceivePackRequest, PostUploadPackWithSidechannelRequest, Repository,
    SshReceivePackRequest, SshUploadPackWithSidechannelRequest,
};
use http_body_util::{BodyExt, Full};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio_util::compat::{Compat, FuturesAsyncReadCompatExt, TokioAsyncReadCompatExt};
use tonic::transport::Channel;

pub type SideStream = Compat<yamux::Stream>;

#[derive(Default)]
struct Registry {
    next: AtomicI64,
    waiters: Mutex<HashMap<i64, oneshot::Sender<SideStream>>>,
}

/// A gRPC channel over a backchannel session, plus its sidechannel registry.
#[derive(Clone)]
pub struct SideClient {
    pub channel: Channel,
    registry: Arc<Registry>,
}

/// Dial `url` (`http://host:port`) the way `gitalyclient.DialSidechannel` does.
pub async fn dial(url: &str) -> SideClient {
    let addr = url.trim_start_matches("http://").to_owned();
    let mut tcp = TcpStream::connect(&addr).await.unwrap();
    tcp.write_all(b"backchannel").await.unwrap();
    let mut conn =
        yamux::Connection::new(tcp.compat(), yamux::Config::default(), yamux::Mode::Client);
    let registry = Arc::new(Registry::default());
    let (grpc_tx, grpc_rx) = oneshot::channel();
    let reg = registry.clone();
    tokio::spawn(async move {
        let mut grpc_tx = Some(grpc_tx);
        std::future::poll_fn(|cx| {
            if grpc_tx.is_some()
                && let std::task::Poll::Ready(r) = conn.poll_new_outbound(cx)
                && let Some(tx) = grpc_tx.take()
            {
                let _ = tx.send(r.unwrap());
            }
            loop {
                match conn.poll_next_inbound(cx) {
                    std::task::Poll::Ready(Some(Ok(stream))) => {
                        tokio::spawn(accept_sidechannel(stream.compat(), reg.clone()));
                    }
                    std::task::Poll::Ready(_) => return std::task::Poll::Ready(()),
                    std::task::Poll::Pending => return std::task::Poll::Pending,
                }
            }
        })
        .await;
    });
    let stream = grpc_rx.await.unwrap().compat();
    let slot = Arc::new(Mutex::new(Some(stream)));
    let channel = tonic::transport::Endpoint::from_static("http://backchannel.invalid")
        .connect_with_connector(tower::service_fn(move |_| {
            let s = slot.lock().unwrap().take();
            async move {
                s.map(hyper_util::rt::TokioIo::new)
                    .ok_or_else(|| std::io::Error::other("multiplexed stream already used"))
            }
        }))
        .await
        .unwrap();
    SideClient { channel, registry }
}

/// The client side of `sidechannel.ServerHandshaker`: magic, id, then "ok".
async fn accept_sidechannel(mut stream: SideStream, registry: Arc<Registry>) {
    let mut magic = [0u8; 11];
    if stream.read_exact(&mut magic).await.is_err() || &magic != b"sidechannel" {
        return;
    }
    let mut id = [0u8; 8];
    if stream.read_exact(&mut id).await.is_err() {
        return;
    }
    let id = i64::from_be_bytes(id);
    let Some(waiter) = registry.waiters.lock().unwrap().remove(&id) else {
        return;
    };
    stream.write_all(b"ok").await.unwrap();
    stream.flush().await.unwrap();
    let _ = waiter.send(stream);
}

/// Write `data` with sidechannel framing (pkt-lines without band); the caller ends the
/// request with a flush (`0000`, the half-close).
pub async fn write_framed<W: AsyncWrite + Unpin>(w: &mut W, data: &[u8]) {
    for chunk in data.chunks(65516) {
        w.write_all(format!("{:04x}", chunk.len() + 4).as_bytes())
            .await
            .unwrap();
        w.write_all(chunk).await.unwrap();
    }
    w.flush().await.unwrap();
}

impl SideClient {
    /// Register a sidechannel; returns the id for the request metadata and the stream promise.
    pub fn register(&self) -> (i64, oneshot::Receiver<SideStream>) {
        let id = self.registry.next.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        self.registry.waiters.lock().unwrap().insert(id, tx);
        (id, rx)
    }

    pub fn unregister(&self, id: i64) {
        self.registry.waiters.lock().unwrap().remove(&id);
    }

    pub fn request<T>(id: i64, msg: T) -> tonic::Request<T> {
        let mut req = tonic::Request::new(msg);
        req.metadata_mut()
            .insert("gitaly-sidechannel-id", id.to_string().parse().unwrap());
        req
    }

    /// Workhorse's `UploadPack`: the request body over the sidechannel, the response back.
    pub async fn post_upload_pack(
        &self,
        req: PostUploadPackWithSidechannelRequest,
        body: Vec<u8>,
    ) -> (
        Result<gitaly_proto::PostUploadPackWithSidechannelResponse, tonic::Status>,
        Option<Vec<u8>>,
    ) {
        let (id, rx) = self.register();
        let side = tokio::spawn(async move {
            let mut s = rx.await.ok()?;
            write_framed(&mut s, &body).await;
            s.write_all(b"0000").await.ok()?;
            s.flush().await.ok()?;
            let mut out = Vec::new();
            s.read_to_end(&mut out).await.ok()?;
            let _ = s.shutdown().await;
            Some(out)
        });
        let mut client = SmartHttpServiceClient::new(self.channel.clone());
        let resp = client
            .post_upload_pack_with_sidechannel(Self::request(id, req))
            .await
            .map(tonic::Response::into_inner);
        self.unregister(id);
        (resp, side.await.unwrap())
    }
}

/// Copy one sidechannel of an SSH upload-pack: `input` → framed request; side-band response:
/// band 1 → `output`, band 2 → returned stderr.
pub async fn proxy_pktline<R, W>(stream: SideStream, mut input: R, mut output: W) -> Vec<u8>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin,
{
    let (mut rd, mut wr) = tokio::io::split(stream);
    let copier = tokio::spawn(async move {
        let mut buf = vec![0u8; 32 * 1024];
        loop {
            let n = match input.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => n,
            };
            write_framed(&mut wr, &buf[..n]).await;
        }
        let _ = wr.write_all(b"0000").await;
        let _ = wr.flush().await;
        wr
    });
    let mut stderr = Vec::new();
    loop {
        let mut hdr = [0u8; 4];
        if rd.read_exact(&mut hdr).await.is_err() {
            break;
        }
        let len = usize::from_str_radix(std::str::from_utf8(&hdr).unwrap(), 16).unwrap();
        if len < 5 {
            panic!("unexpected packet {hdr:?} on SSH sidechannel");
        }
        let mut data = vec![0u8; len - 4];
        rd.read_exact(&mut data).await.unwrap();
        match data[0] {
            1 => {
                if output.write_all(&data[1..]).await.is_err() {
                    break;
                }
                let _ = output.flush().await;
            }
            2 => stderr.extend_from_slice(&data[1..]),
            b => panic!("unexpected band {b}"),
        }
    }
    copier.abort();
    stderr
}

fn pkt_line(s: &str) -> Vec<u8> {
    let mut v = format!("{:04x}", s.len() + 4).into_bytes();
    v.extend_from_slice(s.as_bytes());
    v
}

/// Run `git` in `dir`, returning (success, stdout, stderr).
pub fn git(dir: &std::path::Path, args: &[&str]) -> (bool, String, String) {
    let out = std::process::Command::new("git")
        .args(args)
        .current_dir(dir)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("HOME", dir)
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_AUTHOR_NAME", "Jane Doe")
        .env("GIT_AUTHOR_EMAIL", "jane@example.com")
        .env("GIT_COMMITTER_NAME", "Jane Doe")
        .env("GIT_COMMITTER_EMAIL", "jane@example.com")
        .env("GIT_AUTHOR_DATE", "2024-02-01T00:00:00Z")
        .env("GIT_COMMITTER_DATE", "2024-02-01T00:00:00Z")
        .output()
        .unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

/// Run git off the async runtime (the shims serve it from the same runtime).
pub async fn git_async(dir: &std::path::Path, args: &[&str]) -> (bool, String, String) {
    let dir = dir.to_path_buf();
    let args: Vec<String> = args.iter().map(|s| (*s).to_owned()).collect();
    tokio::task::spawn_blocking(move || {
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        git(&dir, &args)
    })
    .await
    .unwrap()
}

/// A Workhorse stand-in: smart HTTP for `repo` (any path) over the SmartHTTP RPCs.
/// Returns the base URL to clone from.
pub async fn http_shim(client: SideClient, repo: Repository) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (tcp, _) = listener.accept().await.unwrap();
            let client = client.clone();
            let repo = repo.clone();
            tokio::spawn(async move {
                let svc = hyper::service::service_fn(move |req| {
                    let client = client.clone();
                    let repo = repo.clone();
                    async move { Ok::<_, Infallible>(handle_http(client, repo, req).await) }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(hyper_util::rt::TokioIo::new(tcp), svc)
                    .await;
            });
        }
    });
    format!("http://{addr}/group/project.git")
}

async fn handle_http(
    client: SideClient,
    repo: Repository,
    req: hyper::Request<hyper::body::Incoming>,
) -> hyper::Response<Full<Bytes>> {
    let path = req.uri().path().to_owned();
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
    let body = req.into_body().collect().await.unwrap().to_bytes().to_vec();
    let body = if gzip {
        let mut out = Vec::new();
        flate2::read::GzDecoder::new(&body[..])
            .read_to_end(&mut out)
            .unwrap();
        out
    } else {
        body
    };
    let reply = |status: u16, ctype: &str, body: Vec<u8>| {
        hyper::Response::builder()
            .status(status)
            .header("content-type", ctype)
            .header("cache-control", "no-cache")
            .body(Full::new(Bytes::from(body)))
            .unwrap()
    };
    let mut smart = SmartHttpServiceClient::new(client.channel.clone());
    if path.ends_with("/info/refs") {
        let service = query.trim_start_matches("service=").to_owned();
        let req = InfoRefsRequest {
            repository: Some(repo),
            git_config_options: vec![],
            git_protocol,
        };
        let stream = match service.as_str() {
            "git-upload-pack" => smart.info_refs_upload_pack(req).await,
            _ => smart.info_refs_receive_pack(req).await,
        };
        let mut stream = match stream {
            Ok(s) => s.into_inner(),
            Err(e) => return reply(500, "text/plain", e.message().as_bytes().to_vec()),
        };
        let mut out = Vec::new();
        while let Some(msg) = stream.message().await.unwrap() {
            out.extend_from_slice(&msg.data);
        }
        return reply(200, &format!("application/x-{service}-advertisement"), out);
    }
    if path.ends_with("/git-upload-pack") {
        let (resp, out) = client
            .post_upload_pack(
                PostUploadPackWithSidechannelRequest {
                    repository: Some(repo),
                    git_config_options: vec![],
                    git_protocol,
                },
                body,
            )
            .await;
        return match resp {
            Ok(_) => reply(
                200,
                "application/x-git-upload-pack-result",
                out.unwrap_or_default(),
            ),
            Err(e) => reply(500, "text/plain", e.message().as_bytes().to_vec()),
        };
    }
    if path.ends_with("/git-receive-pack") {
        let first = PostReceivePackRequest {
            repository: Some(repo.clone()),
            gl_id: "user-1".into(),
            gl_username: "jane".into(),
            gl_repository: repo.gl_repository.clone(),
            git_protocol,
            ..Default::default()
        };
        let mut msgs = vec![first];
        for chunk in body.chunks(32 * 1024) {
            msgs.push(PostReceivePackRequest {
                data: chunk.to_vec(),
                ..Default::default()
            });
        }
        let mut stream = match smart.post_receive_pack(tokio_stream::iter(msgs)).await {
            Ok(s) => s.into_inner(),
            Err(e) => return reply(500, "text/plain", e.message().as_bytes().to_vec()),
        };
        let mut out = Vec::new();
        loop {
            match stream.message().await {
                Ok(Some(m)) => out.extend_from_slice(&m.data),
                Ok(None) => break,
                Err(e) => return reply(500, "text/plain", e.message().as_bytes().to_vec()),
            }
        }
        return reply(200, "application/x-git-receive-pack-result", out);
    }
    reply(404, "text/plain", b"not found".to_vec())
}

/// A gitlab-shell stand-in on the `git://` protocol: `git-upload-pack` goes to
/// SSHUploadPackWithSidechannel, `git-receive-pack` to SSHReceivePack. Returns the URL.
/// Everything the server sent on stderr is appended to `stderr_log`.
pub async fn git_shim(
    client: SideClient,
    repo: Repository,
    stderr_log: Arc<Mutex<Vec<u8>>>,
) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (tcp, _) = listener.accept().await.unwrap();
            tokio::spawn(serve_git(
                tcp,
                client.clone(),
                repo.clone(),
                stderr_log.clone(),
            ));
        }
    });
    format!("git://{addr}/group/project.git")
}

async fn serve_git(
    mut tcp: TcpStream,
    client: SideClient,
    repo: Repository,
    stderr_log: Arc<Mutex<Vec<u8>>>,
) {
    let mut hdr = [0u8; 4];
    tcp.read_exact(&mut hdr).await.unwrap();
    let len = usize::from_str_radix(std::str::from_utf8(&hdr).unwrap(), 16).unwrap();
    let mut line = vec![0u8; len - 4];
    tcp.read_exact(&mut line).await.unwrap();
    // "git-upload-pack /path\0host=...\0\0version=2\0"
    let fields: Vec<String> = line
        .split(|&b| b == 0)
        .map(|f| String::from_utf8_lossy(f).into_owned())
        .collect();
    let service = fields[0].split(' ').next().unwrap().to_owned();
    let git_protocol = fields
        .iter()
        .find(|f| f.starts_with("version="))
        .cloned()
        .unwrap_or_default();
    let (rd, mut wr) = tcp.into_split();
    if service == "git-upload-archive" {
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        tx.send(gitaly_proto::SshUploadArchiveRequest {
            repository: Some(repo),
            stdin: vec![],
        })
        .await
        .unwrap();
        let mut rd = rd;
        let pump = tokio::spawn(async move {
            let mut buf = vec![0u8; 32 * 1024];
            loop {
                let n = match rd.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => n,
                };
                if tx
                    .send(gitaly_proto::SshUploadArchiveRequest {
                        repository: None,
                        stdin: buf[..n].to_vec(),
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });
        let mut ssh = SshServiceClient::new(client.channel.clone());
        let mut stream = ssh
            .ssh_upload_archive(tokio_stream::wrappers::ReceiverStream::new(rx))
            .await
            .unwrap()
            .into_inner();
        loop {
            match stream.message().await {
                Ok(Some(m)) => {
                    let _ = wr.write_all(&m.stdout).await;
                    stderr_log.lock().unwrap().extend_from_slice(&m.stderr);
                    if let Some(st) = m.exit_status {
                        stderr_log
                            .lock()
                            .unwrap()
                            .extend_from_slice(format!("exit {}\n", st.value).as_bytes());
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    stderr_log
                        .lock()
                        .unwrap()
                        .extend_from_slice(format!("rpc error: {}\n", e.message()).as_bytes());
                    break;
                }
            }
        }
        pump.abort();
        let _ = wr.shutdown().await;
    } else if service == "git-upload-pack" {
        let (id, rx) = client.register();
        let side = tokio::spawn(async move {
            let stream = rx.await.ok()?;
            let stderr = proxy_pktline(stream, rd, &mut wr).await;
            let _ = wr.shutdown().await;
            Some(stderr)
        });
        let mut ssh = SshServiceClient::new(client.channel.clone());
        let resp = ssh
            .ssh_upload_pack_with_sidechannel(SideClient::request(
                id,
                SshUploadPackWithSidechannelRequest {
                    repository: Some(repo),
                    git_config_options: vec![],
                    git_protocol,
                },
            ))
            .await;
        client.unregister(id);
        if let Some(stderr) = side.await.unwrap() {
            stderr_log.lock().unwrap().extend_from_slice(&stderr);
        }
        if let Err(e) = resp {
            stderr_log
                .lock()
                .unwrap()
                .extend_from_slice(format!("rpc error: {}\n", e.message()).as_bytes());
        }
    } else {
        let first = SshReceivePackRequest {
            repository: Some(repo.clone()),
            gl_id: "user-1".into(),
            gl_username: "jane".into(),
            gl_repository: repo.gl_repository.clone(),
            git_protocol,
            ..Default::default()
        };
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        tx.send(first).await.unwrap();
        let mut rd = rd;
        let pump = tokio::spawn(async move {
            let mut buf = vec![0u8; 32 * 1024];
            loop {
                let n = match rd.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => n,
                };
                if tx
                    .send(SshReceivePackRequest {
                        stdin: buf[..n].to_vec(),
                        ..Default::default()
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });
        let mut ssh = SshServiceClient::new(client.channel.clone());
        let mut stream = ssh
            .ssh_receive_pack(tokio_stream::wrappers::ReceiverStream::new(rx))
            .await
            .unwrap()
            .into_inner();
        loop {
            match stream.message().await {
                Ok(Some(m)) => {
                    if !m.stdout.is_empty() {
                        let _ = wr.write_all(&m.stdout).await;
                    }
                    stderr_log.lock().unwrap().extend_from_slice(&m.stderr);
                    if let Some(st) = m.exit_status {
                        stderr_log
                            .lock()
                            .unwrap()
                            .extend_from_slice(format!("exit {}\n", st.value).as_bytes());
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    stderr_log
                        .lock()
                        .unwrap()
                        .extend_from_slice(format!("rpc error: {}\n", e.message()).as_bytes());
                    break;
                }
            }
        }
        pump.abort();
        let _ = wr.shutdown().await;
    }
}

/// A pkt-line request for upload-pack v2 `ls-refs` (stateless).
pub fn ls_refs_request() -> Vec<u8> {
    let mut v = pkt_line("command=ls-refs\n");
    v.extend_from_slice(&pkt_line("agent=git/test\n"));
    v.extend_from_slice(b"0001");
    v.extend_from_slice(&pkt_line("symrefs\n"));
    v.extend_from_slice(&pkt_line("peel\n"));
    v.extend_from_slice(b"0000");
    v
}

/// What the fake GitLab internal API saw.
#[derive(Default)]
pub struct GitlabLog {
    pub allowed: Vec<serde_json::Value>,
    pub post_receive: Vec<serde_json::Value>,
    /// For each `/allowed`: whether every new object was readable through the quarantine.
    pub quarantine_ok: Vec<bool>,
}

/// A server whose hooks talk to a fake GitLab: `/allowed` refuses changes touching
/// `refs/heads/forbidden` and checks that the pushed objects are visible through the quarantine
/// named in `env`; `/post_receive` answers with a basic message.
pub struct HookedServer {
    pub url: String,
    pub state: Arc<walgit_gitaly::AppState>,
    _cache: tempfile::TempDir,
}

pub async fn start_with_gitlab() -> (HookedServer, Arc<Mutex<GitlabLog>>) {
    use walgit_gitaly::AppState;
    use walgit_gitaly::state::Storage;

    let log = Arc::new(Mutex::new(GitlabLog::default()));
    let state_slot: Arc<Mutex<Option<Arc<AppState>>>> = Arc::new(Mutex::new(None));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let api = format!("http://{}", listener.local_addr().unwrap());
    {
        let log = log.clone();
        let state_slot = state_slot.clone();
        tokio::spawn(async move {
            loop {
                let (tcp, _) = listener.accept().await.unwrap();
                let log = log.clone();
                let state_slot = state_slot.clone();
                tokio::spawn(async move {
                    let svc = hyper::service::service_fn(move |req| {
                        let log = log.clone();
                        let state_slot = state_slot.clone();
                        async move { Ok::<_, Infallible>(fake_gitlab(req, log, state_slot).await) }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(hyper_util::rt::TokioIo::new(tcp), svc)
                        .await;
                });
            }
        });
    }

    let cache = tempfile::tempdir().unwrap();
    let secret = cache.path().join(".gitlab_shell_secret");
    std::fs::write(&secret, "shell-secret\n").unwrap();
    let store = walgit_store::memory::MemoryStore::shared();
    let storage = Storage::new(
        crate::common::STORAGE,
        store,
        crate::common::walgit_config(&cache.path().join("cache")),
    );
    let mut storages = std::collections::BTreeMap::new();
    storages.insert(crate::common::STORAGE.to_owned(), Arc::new(storage));
    let hooks = walgit_gitaly::gitlab::Hooks::new(Some(&walgit_gitaly::config::GitlabConfig {
        url: api,
        secret_file: secret,
    }))
    .unwrap();
    let state = Arc::new(AppState::new(
        "test".into(),
        storages,
        crate::common::exec(cache.path()),
        None,
        hooks,
    ));
    *state_slot.lock().unwrap() = Some(state.clone());
    let grpc = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = grpc.local_addr().unwrap();
    tokio::spawn(walgit_gitaly::serve(
        state.clone(),
        grpc,
        std::future::pending(),
    ));
    (
        HookedServer {
            url: format!("http://{addr}"),
            state,
            _cache: cache,
        },
        log,
    )
}

async fn fake_gitlab(
    req: hyper::Request<hyper::body::Incoming>,
    log: Arc<Mutex<GitlabLog>>,
    state: Arc<Mutex<Option<Arc<walgit_gitaly::AppState>>>>,
) -> hyper::Response<Full<Bytes>> {
    assert!(req.headers().contains_key("gitlab-shell-api-request"));
    let path = req.uri().path().to_owned();
    let body = req.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let respond = |status: u16, v: serde_json::Value| {
        hyper::Response::builder()
            .status(status)
            .header("content-type", "application/json")
            .body(Full::new(Bytes::from(v.to_string())))
            .unwrap()
    };
    match path.as_str() {
        "/api/v4/internal/allowed" => {
            let changes = json["changes"].as_str().unwrap_or_default().to_owned();
            // Look at the new objects through the quarantine, as GitLab's checks do.
            let env: serde_json::Value =
                serde_json::from_str(json["env"].as_str().unwrap_or("{}")).unwrap();
            let token = env["GIT_OBJECT_DIRECTORY_RELATIVE"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            let state = state.lock().unwrap().clone().unwrap();
            let mut repo = crate::common::repo(json["relative_path"].as_str().unwrap());
            repo.git_object_directory = token.clone();
            let mut visible = !token.is_empty();
            if visible {
                let open = state.open(Some(&repo)).await.unwrap();
                for line in changes.lines() {
                    let new = line.split(' ').nth(1).unwrap().to_owned();
                    if new.bytes().all(|b| b == b'0') {
                        continue;
                    }
                    let ok = open
                        .read(|dir| async move {
                            let out = walgit_gitaly::git::run_raw(
                                &dir,
                                ["cat-file", "-e", new.as_str()],
                                None,
                            )
                            .await?;
                            Ok(out.success())
                        })
                        .await
                        .unwrap();
                    visible &= ok;
                }
            }
            let mut l = log.lock().unwrap();
            l.allowed.push(json.clone());
            l.quarantine_ok.push(visible);
            if changes.contains("refs/heads/forbidden") {
                return respond(
                    403,
                    serde_json::json!({
                        "status": false,
                        "message": "You are not allowed to push code to this project."
                    }),
                );
            }
            respond(200, serde_json::json!({ "status": true }))
        }
        "/api/v4/internal/pre_receive" => respond(
            200,
            serde_json::json!({ "reference_counter_increased": true }),
        ),
        "/api/v4/internal/post_receive" => {
            log.lock().unwrap().post_receive.push(json);
            respond(
                200,
                serde_json::json!({
                    "reference_counter_decreased": true,
                    "messages": [
                        { "message": "To create a merge request, visit:\n  http://gitlab.example/mr", "type": "basic" }
                    ]
                }),
            )
        }
        _ => respond(404, serde_json::json!({})),
    }
}
