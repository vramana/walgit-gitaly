//! Streaming plumbing shared by `BlobService` and `DiffService`: running an RPC body in a task
//! that holds the repository read guard while it feeds a response channel, spawning git with
//! piped output, Gitaly's message chunking, and revision validation.

use std::ffi::OsStr;
use std::future::Future;
use std::process::{ExitStatus, Stdio};

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdout, Command};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Response, Status};

use crate::git::{self, GitDir};
use crate::state::OpenRepo;

/// Gitaly's `streamio.WriteBufferSize`: the largest data payload of one streamed message.
pub const WRITE_BUFFER_SIZE: usize = 128 * 1024;

/// Gitaly's `chunk.maxMessageSize`: batched list responses are flushed below this size.
const MAX_MESSAGE_SIZE: usize = 1024 * 1024;

pub type RespStream<T> = tonic::codegen::BoxStream<T>;

/// Sending half of a server stream.
pub struct Tx<T>(mpsc::Sender<Result<T, Status>>);

impl<T> Tx<T> {
    /// Send one message; fails with `Cancelled` once the client has gone away, which stops the
    /// producing task.
    pub async fn send(&self, msg: T) -> Result<(), Status> {
        self.0
            .send(Ok(msg))
            .await
            .map_err(|_| Status::cancelled("client went away"))
    }
}

/// Run `f` against the synced repository in a background task and stream what it sends. The
/// read guard lives as long as the task; an error from `f` ends the stream with that status.
pub fn spawn<T, F, Fut>(open: OpenRepo, f: F) -> Response<RespStream<T>>
where
    T: Send + Sync + 'static,
    F: FnOnce(GitDir, Tx<T>) -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), Status>> + Send + 'static,
{
    let (tx, rx) = mpsc::channel(16);
    tokio::spawn(async move {
        let errors = tx.clone();
        if let Err(status) = open.read(move |dir| f(dir, Tx(tx))).await {
            let _ = errors.send(Err(status)).await;
        }
    });
    Response::new(Box::pin(ReceiverStream::new(rx)))
}

/// Batches list items into messages below 1 MiB, like Gitaly's `chunk.Chunker`.
pub struct Chunker<T> {
    items: Vec<T>,
    size: usize,
}

impl<T: prost::Message> Chunker<T> {
    pub fn new() -> Self {
        Self {
            items: Vec::new(),
            size: 0,
        }
    }

    /// Add `item`; returns the batch to send first when `item` would overflow the message.
    pub fn push(&mut self, item: T) -> Option<Vec<T>> {
        let len = item.encoded_len();
        let full = if !self.items.is_empty() && len + self.size >= MAX_MESSAGE_SIZE {
            self.size = 0;
            Some(std::mem::take(&mut self.items))
        } else {
            None
        };
        self.items.push(item);
        self.size += len;
        full
    }

    /// The pending batch, if any.
    pub fn flush(&mut self) -> Option<Vec<T>> {
        self.size = 0;
        (!self.items.is_empty()).then(|| std::mem::take(&mut self.items))
    }
}

/// A running git process whose stdout is read incrementally.
pub struct Spawned {
    child: Child,
    pub stdout: BufReader<ChildStdout>,
    stderr: JoinHandle<Vec<u8>>,
}

/// How a [`Spawned`] process ended.
pub struct Exit {
    pub status: ExitStatus,
    pub stderr: String,
}

impl Exit {
    pub fn success(&self) -> bool {
        self.status.success()
    }

    /// `exit status 128`, the way Go reports a failed command.
    pub fn describe(&self) -> String {
        match self.status.code() {
            Some(code) => format!("exit status {code}"),
            None => self.status.to_string(),
        }
    }
}

/// Spawn git in `dir` with `stdin` fed in the background.
pub fn spawn_git<I, S>(dir: &GitDir, args: I, stdin: Option<Vec<u8>>) -> Result<Spawned, Status>
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    spawn_command(git::command(dir, args), stdin)
}

/// Spawn a prepared git command (see [`git::command`]).
pub fn spawn_command(mut cmd: Command, stdin: Option<Vec<u8>>) -> Result<Spawned, Status> {
    cmd.stdin(if stdin.is_some() {
        Stdio::piped()
    } else {
        Stdio::null()
    })
    .stdout(Stdio::piped())
    .stderr(Stdio::piped());
    let mut child = cmd
        .spawn()
        .map_err(|e| Status::internal(format!("spawning git: {e}")))?;
    if let (Some(input), Some(mut pipe)) = (stdin, child.stdin.take()) {
        tokio::spawn(async move {
            let _ = pipe.write_all(&input).await;
        });
    }
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| Status::internal("git stdout not captured"))?;
    let mut err_pipe = child.stderr.take();
    let stderr = tokio::spawn(async move {
        let mut buf = Vec::new();
        if let Some(pipe) = err_pipe.as_mut() {
            let _ = pipe.read_to_end(&mut buf).await;
        }
        buf
    });
    Ok(Spawned {
        child,
        stdout: BufReader::new(stdout),
        stderr,
    })
}

impl Spawned {
    /// Read up to and including `delim`; `None` at end of output.
    pub async fn read_until(&mut self, delim: u8) -> Result<Option<Vec<u8>>, Status> {
        let mut buf = Vec::new();
        let n = self
            .stdout
            .read_until(delim, &mut buf)
            .await
            .map_err(|e| Status::internal(format!("reading git output: {e}")))?;
        Ok((n > 0).then_some(buf))
    }

    /// Read the next line without its trailing newline.
    pub async fn line(&mut self) -> Result<Option<Vec<u8>>, Status> {
        Ok(self.read_until(b'\n').await?.map(|mut l| {
            if l.last() == Some(&b'\n') {
                l.pop();
            }
            l
        }))
    }

    /// Read up to `max` bytes; empty at end of output.
    pub async fn chunk(&mut self, max: usize) -> Result<Vec<u8>, Status> {
        let mut buf = vec![0; max];
        let n = self
            .stdout
            .read(&mut buf)
            .await
            .map_err(|e| Status::internal(format!("reading git output: {e}")))?;
        buf.truncate(n);
        Ok(buf)
    }

    /// Drain the remaining output and wait for the process.
    pub async fn wait(mut self) -> Result<Exit, Status> {
        let _ = tokio::io::copy(&mut self.stdout, &mut tokio::io::sink()).await;
        let status = self
            .child
            .wait()
            .await
            .map_err(|e| Status::internal(format!("waiting for git: {e}")))?;
        let stderr = self.stderr.await.unwrap_or_default();
        Ok(Exit {
            status,
            stderr: String::from_utf8_lossy(&stderr).trim().to_owned(),
        })
    }

    /// Stop the process without looking at its result (the caller has seen enough).
    pub async fn kill(mut self) {
        let _ = self.child.kill().await;
    }
}

/// Port of Gitaly's `git.ValidateRevision`.
pub fn validate_revision(
    rev: &[u8],
    allow_pseudo: bool,
    allow_path_scoped: bool,
) -> Result<(), String> {
    if allow_pseudo {
        const EXACT: [&[u8]; 5] = [
            b"--all",
            b"--not",
            b"--branches",
            b"--tags",
            b"--alternate-refs",
        ];
        const PREFIX: [&[u8]; 3] = [b"--branches=", b"--tags=", b"--glob="];
        if EXACT.contains(&rev) || PREFIX.iter().any(|p| rev.starts_with(p)) {
            return Ok(());
        }
    }
    if rev.starts_with(b"-") {
        return Err("revision can't start with '-'".into());
    }
    if rev.contains(&0) {
        return Err("revision can't contain NUL".into());
    }
    let rev = if allow_path_scoped {
        rev.split(|&b| b == b':').next().unwrap_or_default()
    } else {
        rev
    };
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

/// The repository's object format and hex id length (`git rev-parse --show-object-format`).
pub async fn object_hex_len(dir: &GitDir) -> Result<usize, Status> {
    let out = git::run(dir, ["rev-parse", "--show-object-format"]).await?;
    Ok(match String::from_utf8_lossy(&out).trim() {
        "sha256" => 64,
        _ => 40,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn validates_revisions_like_gitaly() {
        assert!(validate_revision(b"main", false, false).is_ok());
        assert!(validate_revision(b"--all", true, false).is_ok());
        assert_eq!(
            validate_revision(b"--all", false, false).unwrap_err(),
            "revision can't start with '-'"
        );
        assert!(validate_revision(b"main:path with space", false, true).is_ok());
        assert_eq!(
            validate_revision(b"main:x", false, false).unwrap_err(),
            "revision can't contain ':'"
        );
        assert_eq!(
            validate_revision(b"", false, false).unwrap_err(),
            "empty revision"
        );
        assert_eq!(
            validate_revision(b"a b", false, false).unwrap_err(),
            "revision can't contain whitespace"
        );
    }

    #[test]
    fn chunker_flushes_before_overflow() {
        let mut c = Chunker::new();
        let big = gitaly_proto::LfsPointer {
            data: vec![0; 600 * 1024],
            ..Default::default()
        };
        assert!(c.push(big.clone()).is_none());
        let flushed = c.push(big).unwrap();
        assert_eq!(flushed.len(), 1);
        assert_eq!(c.flush().unwrap().len(), 1);
        assert!(c.flush().is_none());
    }
}
