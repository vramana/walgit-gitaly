//! `gitaly.AnalysisService`: `CheckBlobsGenerated`, go-enry's generated-file heuristics (see
//! [`generated`]) over each blob's path and first 2048 bytes, like Gitaly.

mod generated;

use std::sync::Arc;

use gitaly_proto::analysis_service_server::AnalysisService;
use gitaly_proto::check_blobs_generated_response::Blob as ResponseBlob;
use gitaly_proto::{CheckBlobsGeneratedRequest, CheckBlobsGeneratedResponse};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::codegen::BoxStream;
use tonic::{Request, Response, Status, Streaming};
use walgit_proto::prost::Message;

use crate::git::{self, GitDir};
use crate::state::{AppState, OpenRepo};

/// Bytes of each blob go-enry gets to look at (Gitaly reads the same amount).
const SNIFF_LEN: usize = 2048;
/// Gitaly's `chunk.Chunker` message budget.
const MAX_MESSAGE_SIZE: usize = 1024 * 1024;

pub struct Service {
    state: Arc<AppState>,
}

impl Service {
    pub fn new(state: Arc<AppState>) -> Self {
        Self { state }
    }
}

#[tonic::async_trait]
impl AnalysisService for Service {
    async fn check_blobs_generated(
        &self,
        request: Request<Streaming<CheckBlobsGeneratedRequest>>,
    ) -> Result<Response<BoxStream<CheckBlobsGeneratedResponse>>, Status> {
        let mut input = request.into_inner();
        let first = input
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("empty request stream"))?;
        let open = self.state.open(first.repository.as_ref()).await?;

        let (tx, rx) = mpsc::channel(4);
        tokio::spawn(async move {
            let err_tx = tx.clone();
            if let Err(status) = run(open, first, input, tx).await {
                let _ = err_tx.send(Err(status)).await;
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}

type Tx = mpsc::Sender<Result<CheckBlobsGeneratedResponse, Status>>;

async fn run(
    open: OpenRepo,
    first: CheckBlobsGeneratedRequest,
    mut input: Streaming<CheckBlobsGeneratedRequest>,
    tx: Tx,
) -> Result<(), Status> {
    open.read(|dir| async move {
        let mut req = first;
        loop {
            validate(&req)
                .map_err(|e| Status::invalid_argument(format!("validating request: {e}")))?;
            check(&dir, &req, &tx).await?;
            match input.message().await? {
                Some(next) => req = next,
                None => return Ok(()),
            }
        }
    })
    .await
}

/// Answer one request message: at least one response message, split at Gitaly's 1 MiB budget.
async fn check(dir: &GitDir, req: &CheckBlobsGeneratedRequest, tx: &Tx) -> Result<(), Status> {
    let revisions: Vec<&[u8]> = req.blobs.iter().map(|b| b.revision.as_slice()).collect();
    let heads = read_heads(dir, &revisions).await?;
    let mut out = CheckBlobsGeneratedResponse::default();
    let mut size = 0;
    for (blob, head) in req.blobs.iter().zip(heads) {
        let item = ResponseBlob {
            revision: blob.revision.clone(),
            generated: generated::is_generated(&String::from_utf8_lossy(&blob.path), &head),
        };
        let len = item.encoded_len();
        if size > 0 && size + len >= MAX_MESSAGE_SIZE {
            send(tx, std::mem::take(&mut out)).await?;
            size = 0;
        }
        out.blobs.push(item);
        size += len;
    }
    send(tx, out).await
}

async fn send(tx: &Tx, msg: CheckBlobsGeneratedResponse) -> Result<(), Status> {
    tx.send(Ok(msg))
        .await
        .map_err(|_| Status::cancelled("client went away"))
}

/// Gitaly's `git.ValidateRevision(rev, AllowPathScopedRevision())` plus non-empty path.
fn validate(req: &CheckBlobsGeneratedRequest) -> Result<(), String> {
    if req.blobs.is_empty() {
        return Err("empty blobs".into());
    }
    for blob in &req.blobs {
        validate_revision(&blob.revision)?;
        if blob.path.is_empty() {
            return Err("empty path".into());
        }
    }
    Ok(())
}

fn validate_revision(rev: &[u8]) -> Result<(), String> {
    if rev.first() == Some(&b'-') {
        return Err("revision can't start with '-'".into());
    }
    if rev.contains(&0) {
        return Err("revision can't contain NUL".into());
    }
    // Path-scoped (`<rev>:<path>`): only the part before the first ':' is checked.
    let rev = rev.split(|b| *b == b':').next().unwrap_or_default();
    if rev.is_empty() {
        return Err("empty revision".into());
    }
    if rev
        .iter()
        .any(|b| matches!(b, b' ' | b'\t' | b'\n' | b'\r'))
    {
        return Err("revision can't contain whitespace".into());
    }
    if rev.contains(&b'\\') {
        return Err("revision can't contain '\\'".into());
    }
    Ok(())
}

/// The first [`SNIFF_LEN`] bytes of each revision's object, through one `cat-file --batch`.
/// A revision that does not resolve is `Internal` ("object not found"), a non-blob is
/// `InvalidArgument`, as in Gitaly.
async fn read_heads(dir: &GitDir, revisions: &[&[u8]]) -> Result<Vec<Vec<u8>>, Status> {
    let mut child = git::command(dir, ["cat-file", "--batch"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .map_err(|e| Status::internal(format!("spawning cat-file: {e}")))?;
    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| Status::internal("cat-file stdin"))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| Status::internal("cat-file stdout"))?;
    let mut input = Vec::new();
    for rev in revisions {
        input.extend_from_slice(rev);
        input.push(b'\n');
    }
    let writer = tokio::spawn(async move {
        let _ = stdin.write_all(&input).await;
    });

    let mut reader = BufReader::new(stdout);
    let mut heads = Vec::with_capacity(revisions.len());
    let mut line = Vec::new();
    for _ in revisions {
        line.clear();
        reader
            .read_until(b'\n', &mut line)
            .await
            .map_err(|e| Status::internal(format!("reading object: {e}")))?;
        let header = String::from_utf8_lossy(&line).trim_end().to_owned();
        let mut parts = header.rsplitn(3, ' ');
        let (size, kind) = match (parts.next(), parts.next(), parts.next()) {
            (Some(size), Some(kind), Some(_oid)) => match size.parse::<u64>() {
                Ok(size) => (size, kind.to_owned()),
                Err(_) => return Err(Status::internal("reading object: object not found")),
            },
            _ => return Err(Status::internal("reading object: object not found")),
        };
        if kind != "blob" {
            return Err(Status::invalid_argument("object is not a blob"));
        }
        let sniff = size.min(SNIFF_LEN as u64);
        let mut body = Vec::with_capacity(sniff as usize);
        (&mut reader)
            .take(sniff)
            .read_to_end(&mut body)
            .await
            .map_err(|e| Status::internal(format!("reading blob content: {e}")))?;
        // The rest must be consumed before the next object's header.
        tokio::io::copy(
            &mut (&mut reader).take(size - sniff),
            &mut tokio::io::sink(),
        )
        .await
        .map_err(|e| Status::internal(format!("discarding remaining blob content: {e}")))?;
        let mut lf = [0u8; 1];
        reader
            .read_exact(&mut lf)
            .await
            .map_err(|e| Status::internal(format!("reading object: {e}")))?;
        heads.push(body);
    }
    drop(reader);
    let _ = writer.await;
    let _ = child.kill().await;
    Ok(heads)
}

#[cfg(test)]
mod tests {
    use super::validate_revision;

    #[test]
    fn revision_validation_matches_gitaly() {
        assert!(validate_revision(b"main").is_ok());
        assert!(validate_revision(b"foo:bar baz").is_ok());
        assert_eq!(validate_revision(b"").unwrap_err(), "empty revision");
        assert_eq!(validate_revision(b":path").unwrap_err(), "empty revision");
        assert_eq!(
            validate_revision(b"not a valid revision").unwrap_err(),
            "revision can't contain whitespace"
        );
        assert!(validate_revision(b"-x").is_err());
        assert!(validate_revision(b"a\\b").is_err());
    }
}
