//! Shared plumbing for `RepositoryService`: request validation the way Gitaly does it, gRPC
//! errors with structured details, and byte/message streaming helpers.

use std::ffi::OsString;
use std::future::Future;
use std::process::Stdio;

use prost::Message;
use tokio::io::AsyncReadExt;
use tokio::process::Command;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::codegen::BoxStream;
use tonic::{Code, Status};

use crate::git::{self, GitDir};
use crate::state::OpenRepo;

/// Gitaly's `streamio.WriteBufferSize`: raw byte streams are cut into messages of this size.
pub const CHUNK: usize = 128 * 1024;

/// Gitaly's `chunk.maxMessageSize`: message-list streams are flushed before exceeding this.
pub const MAX_MESSAGE: usize = 1024 * 1024;

pub type Tx<T> = mpsc::Sender<Result<T, Status>>;

/// A bounded channel whose receiving end is the RPC's response stream.
pub fn channel<T: Send + 'static>() -> (Tx<T>, BoxStream<T>) {
    let (tx, rx) = mpsc::channel(16);
    (tx, Box::pin(ReceiverStream::new(rx)))
}

/// Run `f` against a synced copy of `open` in a background task, keeping the read guard alive
/// while it streams into the returned channel. An error from `f` ends the stream with it.
pub fn spawn_read<T, F, Fut>(open: OpenRepo, f: F) -> BoxStream<T>
where
    T: Send + 'static,
    F: FnOnce(GitDir, Tx<T>) -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), Status>> + Send + 'static,
{
    let (tx, stream) = channel();
    let err_tx = tx.clone();
    tokio::spawn(async move {
        if let Err(e) = open.read(|dir| f(dir, tx)).await {
            let _ = err_tx.send(Err(e)).await;
        }
    });
    stream
}

/// Send `data` as `CHUNK`-sized messages (at least one message when `always_one`).
pub async fn send_bytes<T>(
    tx: &Tx<T>,
    data: &[u8],
    always_one: bool,
    wrap: impl Fn(Vec<u8>) -> T,
) -> Result<(), Status> {
    if data.is_empty() {
        if always_one {
            send(tx, wrap(Vec::new())).await?;
        }
        return Ok(());
    }
    for piece in data.chunks(CHUNK) {
        send(tx, wrap(piece.to_vec())).await?;
    }
    Ok(())
}

pub async fn send<T>(tx: &Tx<T>, msg: T) -> Result<(), Status> {
    tx.send(Ok(msg))
        .await
        .map_err(|_| Status::cancelled("client went away"))
}

/// Spawn `cmd` and stream its stdout in `CHUNK`-sized messages. A non-zero exit becomes
/// `on_error(stderr)`; like Gitaly's buffered stream writer, the final partial chunk is only
/// sent once the command succeeded. `cmd`'s stdin is left as configured by the caller.
pub async fn stream_stdout<T>(
    mut cmd: Command,
    tx: &Tx<T>,
    wrap: impl Fn(Vec<u8>) -> T,
    on_error: impl FnOnce(String) -> Status,
) -> Result<(), Status> {
    cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = cmd
        .spawn()
        .map_err(|e| Status::internal(format!("spawning command: {e}")))?;
    let stderr_task = child.stderr.take().map(|mut err| {
        tokio::spawn(async move {
            let mut buf = Vec::new();
            let _ = err.read_to_end(&mut buf).await;
            buf
        })
    });
    let rest = match child.stdout.take() {
        Some(mut out) => pump(&mut out, tx, &wrap).await?,
        None => Vec::new(),
    };
    let status = child
        .wait()
        .await
        .map_err(|e| Status::internal(format!("waiting for command: {e}")))?;
    let stderr = match stderr_task {
        Some(t) => t.await.unwrap_or_default(),
        None => Vec::new(),
    };
    if !status.success() {
        return Err(on_error(String::from_utf8_lossy(&stderr).trim().to_owned()));
    }
    if !rest.is_empty() {
        send(tx, wrap(rest)).await?;
    }
    Ok(())
}

/// Copy a reader into the stream in `CHUNK`-sized messages; returns the final partial chunk
/// (not sent) for the caller to send once it knows the producer succeeded.
pub async fn pump<T, R: tokio::io::AsyncRead + Unpin>(
    reader: &mut R,
    tx: &Tx<T>,
    wrap: &impl Fn(Vec<u8>) -> T,
) -> Result<Vec<u8>, Status> {
    let mut buf = vec![0u8; CHUNK];
    let mut filled = 0;
    loop {
        let n = reader
            .read(&mut buf[filled..])
            .await
            .map_err(|e| Status::internal(format!("reading output: {e}")))?;
        if n == 0 {
            break;
        }
        filled += n;
        if filled == CHUNK {
            send(tx, wrap(buf[..filled].to_vec())).await?;
            filled = 0;
        }
    }
    buf.truncate(filled);
    Ok(buf)
}

/// Batches messages the way Gitaly's `chunk.Chunker` does: items accumulate until the next one
/// would push the encoded message past [`MAX_MESSAGE`].
pub struct Chunker<I: Message> {
    items: Vec<I>,
    size: usize,
}

impl<I: Message> Default for Chunker<I> {
    fn default() -> Self {
        Self {
            items: Vec::new(),
            size: 0,
        }
    }
}

impl<I: Message> Chunker<I> {
    /// Add `item`; returns a full batch to send when the item did not fit.
    pub fn push(&mut self, item: I) -> Option<Vec<I>> {
        let len = item.encoded_len() + 8;
        let flushed = if self.size + len >= MAX_MESSAGE && !self.items.is_empty() {
            self.size = 0;
            Some(std::mem::take(&mut self.items))
        } else {
            None
        };
        self.size += len;
        self.items.push(item);
        flushed
    }

    pub fn finish(self) -> Vec<I> {
        self.items
    }
}

/// Gitaly's `git.ValidateRevision`.
pub fn validate_revision(rev: &[u8]) -> Result<(), String> {
    if rev.starts_with(b"-") {
        return Err("revision can't start with '-'".into());
    }
    if rev.contains(&0) {
        return Err("revision can't contain NUL".into());
    }
    if rev.is_empty() {
        return Err("empty revision".into());
    }
    if rev
        .iter()
        .any(|b| matches!(b, b' ' | b'\t' | b'\n' | b'\r'))
    {
        return Err("revision can't contain whitespace".into());
    }
    if rev.contains(&b':') {
        return Err("revision can't contain ':'".into());
    }
    if rev.contains(&b'\\') {
        return Err("revision can't contain '\\'".into());
    }
    Ok(())
}

/// `google.rpc.Status`, the payload of `grpc-status-details-bin`.
#[derive(Clone, PartialEq, prost::Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<prost_types::Any>,
}

/// A status carrying one structured Gitaly error detail (`type_name` like
/// `gitaly.GetArchiveError`), as GitLab inspects with `detailed_error`.
pub fn status_with_detail(
    code: Code,
    message: impl Into<String>,
    type_name: &str,
    detail: &impl Message,
) -> Status {
    let message = message.into();
    let rpc = RpcStatus {
        code: code as i32,
        message: message.clone(),
        details: vec![prost_types::Any {
            type_url: format!("type.googleapis.com/{type_name}"),
            value: detail.encode_to_vec(),
        }],
    };
    Status::with_details(code, message, rpc.encode_to_vec().into())
}

/// `sha1` or `sha256`.
pub async fn object_format(dir: &GitDir) -> Result<String, Status> {
    let out = git::run(dir, ["rev-parse", "--show-object-format"]).await?;
    Ok(String::from_utf8_lossy(&out).trim().to_owned())
}

pub fn zero_oid(format: &str) -> String {
    "0".repeat(if format == "sha256" { 64 } else { 40 })
}

pub fn empty_tree(format: &str) -> &'static str {
    if format == "sha256" {
        "6ef19b41225c5369f1c104d45d8d85efa9b057b53b14b4b9b939dd74decc5321"
    } else {
        "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
    }
}

pub fn is_zero_oid(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b == b'0')
}

/// `(name, oid)` of every ref in `dir`, sorted by name.
pub async fn list_refs(dir: &GitDir) -> Result<Vec<(String, String)>, Status> {
    let out = git::run(dir, ["for-each-ref", "--format=%(objectname) %(refname)"]).await?;
    let mut refs: Vec<(String, String)> = String::from_utf8_lossy(&out)
        .lines()
        .filter_map(|l| l.split_once(' '))
        .map(|(oid, name)| (name.to_owned(), oid.to_owned()))
        .collect();
    refs.sort();
    Ok(refs)
}

/// Target of `HEAD` when it is a symbolic ref.
pub async fn head_target(dir: &GitDir) -> Result<Option<String>, Status> {
    let out = git::run_raw(dir, ["symbolic-ref", "-q", "HEAD"], None).await?;
    Ok(out
        .success()
        .then(|| out.stdout_str().trim().to_owned())
        .filter(|s| !s.is_empty()))
}

/// `-c`-free git configuration for a command, through `GIT_CONFIG_COUNT` (keeps credentials
/// out of the process list, like Gitaly's `WithConfigEnv`).
pub fn config_env(cmd: &mut Command, pairs: &[(String, String)]) {
    if pairs.is_empty() {
        return;
    }
    cmd.env("GIT_CONFIG_COUNT", pairs.len().to_string());
    for (i, (k, v)) in pairs.iter().enumerate() {
        cmd.env(format!("GIT_CONFIG_KEY_{i}"), k);
        cmd.env(format!("GIT_CONFIG_VALUE_{i}"), v);
    }
}

/// Collect every message of a client stream (the first one already received).
pub async fn drain<T>(first: T, stream: &mut tonic::Streaming<T>) -> Result<Vec<T>, Status> {
    let mut all = vec![first];
    while let Some(msg) = stream.message().await? {
        all.push(msg);
    }
    Ok(all)
}

/// Bytes → argument (Unix: lossless).
pub fn arg(b: &[u8]) -> OsString {
    git::os_str(b).to_os_string()
}
