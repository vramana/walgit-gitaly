//! Plumbing shared by the CommitService RPCs: streaming responses, Gitaly's chunker,
//! revision validation, structured error details and streamed git processes.

use std::ffi::OsString;
use std::future::Future;
use std::process::{ExitStatus, Stdio};

use gitaly_proto::GlobalOptions;
use prost::Message;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdout};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;
use tonic::codegen::BoxStream;
use tonic::{Code, Response, Status};

use crate::git::{self, GitDir};
use crate::state::OpenRepo;

/// Gitaly's `streamio` write buffer size: byte payloads are split into chunks of this size.
pub const STREAM_CHUNK: usize = 128 * 1024;

/// Gitaly's `chunk.Chunker` cuts messages before they reach this size.
const MAX_MESSAGE_SIZE: usize = 1024 * 1024;

/// Sending half of a server stream.
pub struct Tx<T>(mpsc::Sender<Result<T, Status>>);

impl<T> Tx<T> {
    pub async fn send(&self, msg: T) -> Result<(), Status> {
        self.0
            .send(Ok(msg))
            .await
            .map_err(|_| Status::cancelled("client went away"))
    }
}

/// Run `f` against the synced repository in a background task, streaming what it sends.
/// The repository stays pinned until `f` finishes; an error ends the stream with that status.
pub fn stream_read<T, F, Fut>(open: OpenRepo, f: F) -> Response<BoxStream<T>>
where
    T: Send + 'static,
    F: FnOnce(GitDir, Tx<T>) -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), Status>> + Send + 'static,
{
    let (tx, rx) = mpsc::channel(8);
    let err_tx = tx.clone();
    tokio::spawn(async move {
        let res = open.read(move |dir| f(dir, Tx(tx))).await;
        if let Err(status) = res {
            let _ = err_tx.send(Err(status)).await;
        }
    });
    Response::new(Box::pin(ReceiverStream::new(rx)))
}

/// Gitaly's `chunk.Chunker`: collect items, cut a message before it reaches ~1 MiB.
pub struct Chunker<T> {
    items: Vec<T>,
    size: usize,
}

impl<T: Message> Chunker<T> {
    pub fn new() -> Self {
        Self {
            items: Vec::new(),
            size: 0,
        }
    }

    /// Add an item; returns a full batch to send first, if the item does not fit.
    pub fn push(&mut self, item: T) -> Option<Vec<T>> {
        let len = item.encoded_len();
        let full = if !self.items.is_empty() && self.size + len >= MAX_MESSAGE_SIZE {
            self.size = 0;
            Some(std::mem::take(&mut self.items))
        } else {
            None
        };
        self.size += len;
        self.items.push(item);
        full
    }

    /// The remaining items, if any.
    pub fn flush(&mut self) -> Option<Vec<T>> {
        self.size = 0;
        (!self.items.is_empty()).then(|| std::mem::take(&mut self.items))
    }
}

/// Options for [`validate_revision`] (Gitaly's `git.ValidateRevision` options).
#[derive(Default, Clone, Copy)]
pub struct RevOpts {
    pub allow_empty: bool,
    pub path_scoped: bool,
    pub pseudo: bool,
}

/// Gitaly's `git.ValidateRevision`. The error message is Gitaly's.
pub fn validate_revision(rev: &[u8], opts: RevOpts) -> Result<(), String> {
    if opts.pseudo {
        let pseudo = [
            &b"--all"[..],
            b"--not",
            b"--branches",
            b"--tags",
            b"--alternate-refs",
        ];
        if pseudo.contains(&rev)
            || rev.starts_with(b"--branches=")
            || rev.starts_with(b"--tags=")
            || rev.starts_with(b"--glob=")
        {
            return Ok(());
        }
    }
    if rev.starts_with(b"-") {
        return Err("revision can't start with '-'".into());
    }
    if rev.contains(&0) {
        return Err("revision can't contain NUL".into());
    }
    let rev = if opts.path_scoped {
        rev.split(|&b| b == b':').next().unwrap_or(rev)
    } else {
        rev
    };
    if !opts.allow_empty && rev.is_empty() {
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

/// [`validate_revision`] as an `InvalidArgument` status.
pub fn check_revision(rev: &[u8], opts: RevOpts) -> Result<(), Status> {
    validate_revision(rev, opts).map_err(Status::invalid_argument)
}

/// `google.rpc.Status`, the payload of `grpc-status-details-bin`.
#[derive(Clone, PartialEq, Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<prost_types::Any>,
}

/// A status carrying one structured Gitaly error detail (`structerr.WithDetail`), e.g.
/// `detailed(Code::NotFound, "...", "gitaly.FindCommitsError", &FindCommitsError::default())`.
pub fn detailed<M: Message>(code: Code, message: &str, type_name: &str, detail: &M) -> Status {
    let any = prost_types::Any {
        type_url: format!("type.googleapis.com/{type_name}"),
        value: detail.encode_to_vec(),
    };
    let status = RpcStatus {
        code: code as i32,
        message: message.to_owned(),
        details: vec![any],
    };
    Status::with_details(code, message, status.encode_to_vec().into())
}

/// Global git options (`gitcmd.ConvertGlobalOptions`), placed before the subcommand.
pub fn global_args(opts: Option<&GlobalOptions>) -> Vec<OsString> {
    match opts {
        Some(o) if o.literal_pathspecs => vec!["--literal-pathspecs".into()],
        _ => Vec::new(),
    }
}

/// `localrepo.GetDefaultBranch`: HEAD's target if it exists, else `main`, `master`, else the
/// first branch; `None` when there are no branches.
pub async fn default_branch(dir: &GitDir) -> Result<Option<String>, Status> {
    let head = git::run_raw(dir, ["symbolic-ref", "--quiet", "HEAD"], None).await?;
    let mut candidates = Vec::new();
    if head.success() {
        let target = head.stdout_str().trim().to_owned();
        if !target.is_empty() {
            candidates.push(target);
        }
    }
    candidates.push("refs/heads/main".into());
    candidates.push("refs/heads/master".into());
    for candidate in candidates {
        if git::rev_parse(dir, candidate.as_bytes()).await?.is_some() {
            return Ok(Some(candidate));
        }
    }
    let first = git::run(
        dir,
        [
            "for-each-ref",
            "--count=1",
            "--format=%(refname)",
            "refs/heads/",
        ],
    )
    .await?;
    let first = String::from_utf8_lossy(&first).trim().to_owned();
    Ok((!first.is_empty()).then_some(first))
}

/// A running git command whose stdout is read incrementally (stderr is collected).
pub struct Spawned {
    child: Child,
    pub stdout: BufReader<ChildStdout>,
    stderr: JoinHandle<Vec<u8>>,
}

impl Spawned {
    /// Spawn `git <args>` in `dir`, optionally feeding `stdin`.
    pub fn new<I, S>(dir: &GitDir, args: I, stdin: Option<Vec<u8>>) -> Result<Self, Status>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<std::ffi::OsStr>,
    {
        let mut cmd = git::command(dir, args);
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
            .ok_or_else(|| Status::internal("git: no stdout"))?;
        let stderr = child.stderr.take();
        let stderr = tokio::spawn(async move {
            let mut buf = Vec::new();
            if let Some(mut s) = stderr {
                let _ = s.read_to_end(&mut buf).await;
            }
            buf
        });
        Ok(Self {
            child,
            stdout: BufReader::new(stdout),
            stderr,
        })
    }

    /// Wait for exit (after draining stdout); returns the status and stderr.
    pub async fn wait(mut self) -> Result<(ExitStatus, String), Status> {
        let mut rest = Vec::new();
        let _ = self.stdout.read_to_end(&mut rest).await;
        let status = self
            .child
            .wait()
            .await
            .map_err(|e| Status::internal(format!("waiting for git: {e}")))?;
        let stderr = self.stderr.await.unwrap_or_default();
        Ok((status, String::from_utf8_lossy(&stderr).into_owned()))
    }
}

/// Read up to `buf.len()` bytes, retrying short reads; returns how many were read.
pub async fn read_full<R: AsyncRead + Unpin>(r: &mut R, buf: &mut [u8]) -> Result<usize, Status> {
    let mut n = 0;
    while n < buf.len() {
        let got = r
            .read(&mut buf[n..])
            .await
            .map_err(|e| Status::internal(format!("reading git output: {e}")))?;
        if got == 0 {
            break;
        }
        n += got;
    }
    Ok(n)
}

/// Lexical `filepath.Join` + `Clean` for repository paths (`""` parts are skipped).
pub fn join_path(parts: &[&[u8]]) -> Vec<u8> {
    let mut joined = Vec::new();
    for p in parts.iter().filter(|p| !p.is_empty()) {
        if !joined.is_empty() {
            joined.push(b'/');
        }
        joined.extend_from_slice(p);
    }
    clean_path(&joined)
}

/// Go's `path.Clean` (empty result is `""` rather than `"."` when the input was empty).
pub fn clean_path(p: &[u8]) -> Vec<u8> {
    if p.is_empty() {
        return Vec::new();
    }
    let rooted = p.starts_with(b"/");
    let mut out: Vec<&[u8]> = Vec::new();
    for comp in p.split(|&b| b == b'/') {
        match comp {
            b"" | b"." => {}
            b".." => {
                if out.last().is_some_and(|c| *c != b"..") {
                    out.pop();
                } else if !rooted {
                    out.push(comp);
                }
            }
            c => out.push(c),
        }
    }
    let mut res = Vec::new();
    if rooted {
        res.push(b'/');
    }
    res.extend(out.join(&b'/'));
    if res.is_empty() {
        res.push(b'.');
    }
    res
}

/// Go's `filepath.IsLocal` for repository paths.
pub fn is_local(p: &[u8]) -> bool {
    if p.is_empty() || p.starts_with(b"/") {
        return false;
    }
    let mut depth: i64 = 0;
    for comp in p.split(|&b| b == b'/') {
        match comp {
            b"" | b"." => {}
            b".." => {
                depth -= 1;
                if depth < 0 {
                    return false;
                }
            }
            _ => depth += 1,
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn revision_validation_matches_gitaly() {
        let none = RevOpts::default();
        assert!(validate_revision(b"main", none).is_ok());
        assert!(validate_revision(b"", none).is_err());
        assert!(validate_revision(b"-x", none).is_err());
        assert!(validate_revision(b"a b", none).is_err());
        assert!(validate_revision(b"a:b", none).is_err());
        let scoped = RevOpts {
            path_scoped: true,
            ..none
        };
        assert!(validate_revision(b"main:a b", scoped).is_ok());
        let pseudo = RevOpts {
            pseudo: true,
            ..none
        };
        assert!(validate_revision(b"--all", pseudo).is_ok());
        assert!(validate_revision(b"--foo", pseudo).is_err());
    }

    #[test]
    fn paths() {
        assert_eq!(join_path(&[b"", b"a"]), b"a");
        assert_eq!(join_path(&[b"dir/", b"a"]), b"dir/a");
        assert_eq!(clean_path(b"a/./b/../c"), b"a/c");
        assert!(is_local(b"a/../b"));
        assert!(!is_local(b"a/../../b"));
        assert!(!is_local(b"/etc"));
    }
}
