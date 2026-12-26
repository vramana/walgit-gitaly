//! `gitaly.ConflictsService`: list the conflicts of merging two commits (MR conflict UI) and
//! commit a resolution onto the source branch. Follows Gitaly's `service/conflicts`, built on
//! `git merge-tree` in a scratch quarantine.

use std::sync::Arc;

use gitaly_proto::conflicts_service_server::ConflictsService;
use gitaly_proto::{
    ConflictFile, ConflictFileHeader, ListConflictFilesRequest, ListConflictFilesResponse,
    Repository, ResolveConflictsRequest, ResolveConflictsRequestHeader, ResolveConflictsResponse,
    conflict_file, resolve_conflicts_request,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::codegen::BoxStream;
use tonic::{Code, Request, Response, Status, Streaming};

use crate::conflicts_resolve::{Resolution, ResolveError, resolve};
use crate::git::GitDir;
use crate::operation_common::{
    CommitSpec, ConflictEntry, MergeResult, MergeTreeOpts, RefChange, UpdateError,
    conflicted_files, import_commit, merge_tree, quarantined, read_object, resolve_commit,
    resolve_commit_in, resolve_revision, same_repository, signature_from_request, unknown,
    update_ref_with_hooks, validate_hex, write_blob, write_commit,
};
use crate::operation_tree::{Entry, Kind, read_tree};
use crate::state::{AppState, OpenRepo};
use crate::write::Scratch;

/// Content is batched into responses of at most this many bytes (`streamio.WriteBufferSize`).
const WRITE_BUFFER_SIZE: usize = 128 * 1024;

pub struct Service {
    state: Arc<AppState>,
}

impl Service {
    pub fn new(state: Arc<AppState>) -> Self {
        Self { state }
    }
}

#[tonic::async_trait]
impl ConflictsService for Service {
    async fn list_conflict_files(
        &self,
        request: Request<ListConflictFilesRequest>,
    ) -> Result<Response<BoxStream<ListConflictFilesResponse>>, Status> {
        let req = request.into_inner();
        self.state.resolve(req.repository.as_ref())?;
        if req.our_commit_oid.is_empty() {
            return Err(Status::invalid_argument("empty OurCommitOid"));
        }
        if req.their_commit_oid.is_empty() {
            return Err(Status::invalid_argument("empty TheirCommitOid"));
        }
        let open = self.state.open(req.repository.as_ref()).await?;
        let (tx, rx) = mpsc::channel(4);
        tokio::spawn(async move {
            let sender = tx.clone();
            let result = open
                .read(|dir| async move { list_conflicts(&dir, &req, &sender).await })
                .await;
            if let Err(status) = result {
                let _ = tx.send(Err(status)).await;
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn resolve_conflicts(
        &self,
        request: Request<Streaming<ResolveConflictsRequest>>,
    ) -> Result<Response<ResolveConflictsResponse>, Status> {
        let mut stream = request.into_inner();
        let first = stream.message().await?;
        let header = match first.and_then(|m| m.resolve_conflicts_request_payload) {
            Some(resolve_conflicts_request::ResolveConflictsRequestPayload::Header(h)) => h,
            _ => {
                return Err(Status::invalid_argument(
                    "empty ResolveConflictsRequestHeader",
                ));
            }
        };
        validate_header(&self.state, &header)?;
        match resolve_conflicts(&self.state, &header, stream).await {
            Ok(()) => Ok(Response::new(ResolveConflictsResponse::default())),
            Err(status) => {
                let message = status.message();
                let message = message.strip_prefix("resolve: ").unwrap_or(message).trim();
                let expected = [
                    "Missing resolution for section ID:",
                    "Resolved content has no changes for file",
                    "Missing resolutions for the following files:",
                ];
                if expected.iter().any(|p| message.starts_with(p)) {
                    tracing::error!(error = %message, "ResolveConflicts: unable to resolve conflict");
                    return Ok(Response::new(ResolveConflictsResponse {
                        resolution_error: message.to_owned(),
                    }));
                }
                Err(status)
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// ListConflictFiles
// ---------------------------------------------------------------------------------------------

/// Batches headers and content into responses, flushing whenever the content buffer is full.
struct FilesSender<'a> {
    tx: &'a mpsc::Sender<Result<ListConflictFilesResponse, Status>>,
    files: Vec<ConflictFile>,
    content_len: usize,
}

impl FilesSender<'_> {
    fn add_header(&mut self, header: ConflictFileHeader) {
        self.files.push(ConflictFile {
            conflict_file_payload: Some(conflict_file::ConflictFilePayload::Header(header)),
        });
    }

    async fn add_content(&mut self, mut p: &[u8]) -> Result<(), Status> {
        while !p.is_empty() {
            let n = p.len().min(WRITE_BUFFER_SIZE - self.content_len);
            let chunk = &p[..n];
            match self.files.last_mut() {
                Some(ConflictFile {
                    conflict_file_payload: Some(conflict_file::ConflictFilePayload::Content(c)),
                }) => c.extend_from_slice(chunk),
                _ => self.files.push(ConflictFile {
                    conflict_file_payload: Some(conflict_file::ConflictFilePayload::Content(
                        chunk.to_vec(),
                    )),
                }),
            }
            self.content_len += n;
            p = &p[n..];
            if self.content_len == WRITE_BUFFER_SIZE {
                self.flush().await?;
            }
        }
        Ok(())
    }

    async fn flush(&mut self) -> Result<(), Status> {
        if self.files.is_empty() {
            return Ok(());
        }
        let files = std::mem::take(&mut self.files);
        self.content_len = 0;
        self.tx
            .send(Ok(ListConflictFilesResponse { files }))
            .await
            .map_err(|_| Status::internal("error streaming conflict files: client went away"))
    }
}

#[derive(Default)]
struct ConflictHeader {
    their_path: Vec<u8>,
    our_path: Vec<u8>,
    ancestor_path: Vec<u8>,
    our_mode: i32,
}

/// Group `merge-tree` stage entries by path, keeping first-seen order.
fn group_conflicts(entries: &[ConflictEntry]) -> Vec<ConflictHeader> {
    let mut order: Vec<Vec<u8>> = Vec::new();
    let mut grouped: Vec<ConflictHeader> = Vec::new();
    for e in entries {
        let idx = match order.iter().position(|p| *p == e.path) {
            Some(i) => i,
            None => {
                order.push(e.path.clone());
                grouped.push(ConflictHeader::default());
                grouped.len() - 1
            }
        };
        let h = &mut grouped[idx];
        match e.stage {
            1 => h.ancestor_path = e.path.clone(),
            2 => {
                h.our_path = e.path.clone();
                h.our_mode = e.mode;
            }
            3 => h.their_path = e.path.clone(),
            _ => {}
        }
    }
    grouped
}

/// Replace every occurrence of each `(needle, replacement)` (all needles of equal length),
/// earliest match first.
fn replace_oids(data: &[u8], replacements: &[(&[u8], &[u8])]) -> Vec<u8> {
    let Some(len) = replacements.first().map(|(n, _)| n.len()) else {
        return data.to_vec();
    };
    let mut out = Vec::with_capacity(data.len());
    let mut i = 0;
    while i < data.len() {
        if len > 0 && i + len <= data.len() {
            let window = &data[i..i + len];
            if let Some((_, rep)) = replacements.iter().find(|(n, _)| *n == window) {
                out.extend_from_slice(rep);
                i += len;
                continue;
            }
        }
        out.push(data[i]);
        i += 1;
    }
    out
}

async fn list_conflicts(
    dir: &GitDir,
    req: &ListConflictFilesRequest,
    tx: &mpsc::Sender<Result<ListConflictFilesResponse, Status>>,
) -> Result<(), Status> {
    let scratch = Scratch::new(dir).await?;
    let q = quarantined(dir, &scratch);
    let ours = resolve_commit(&q, req.our_commit_oid.as_bytes())
        .await?
        .ok_or_else(|| {
            Status::failed_precondition("could not lookup 'our' OID: reference not found")
        })?;
    let theirs = resolve_commit(&q, req.their_commit_oid.as_bytes())
        .await?
        .ok_or_else(|| {
            Status::failed_precondition("could not lookup 'their' OID: reference not found")
        })?;
    let merged = merge_tree(
        &q,
        &ours,
        &theirs,
        MergeTreeOpts {
            merge_base: None,
            allow_unrelated: true,
            name_only: false,
        },
    )
    .await
    .map_err(|e| Status::internal(format!("couldn't find conflict: {}", e.message())))?;
    let (tree, entries) = match merged {
        MergeResult::Clean(_) => return Ok(()),
        MergeResult::Conflict { tree, entries } => (tree, entries),
    };
    let mut sender = FilesSender {
        tx,
        files: Vec::new(),
        content_len: 0,
    };
    for conflict in group_conflicts(&entries) {
        if !req.allow_tree_conflicts
            && (conflict.their_path.is_empty() || conflict.our_path.is_empty())
        {
            return Err(Status::failed_precondition("conflict side missing"));
        }
        sender.add_header(ConflictFileHeader {
            commit_oid: req.our_commit_oid.clone(),
            their_path: conflict.their_path.clone(),
            our_path: conflict.our_path.clone(),
            ancestor_path: conflict.ancestor_path.clone(),
            our_mode: conflict.our_mode,
        });
        if req.skip_content {
            continue;
        }
        let path = if conflict.our_path.is_empty() {
            &conflict.their_path
        } else {
            &conflict.our_path
        };
        let mut spec = format!("{tree}:").into_bytes();
        spec.extend_from_slice(path);
        let blob = resolve_revision(&q, &spec).await?.ok_or_else(|| {
            Status::failed_precondition("getting file revision: reference not found")
        })?;
        let content = read_object(&q, "blob", blob.as_bytes())
            .await?
            .ok_or_else(|| Status::failed_precondition("getting objectreader: object not found"))?;
        if std::str::from_utf8(&content).is_err() {
            return Err(Status::failed_precondition("unsupported encoding"));
        }
        let replaced = replace_oids(
            &content,
            &[
                (ours.as_bytes(), &conflict.our_path),
                (theirs.as_bytes(), &conflict.their_path),
            ],
        );
        sender.add_content(&replaced).await?;
    }
    sender.flush().await
}

// ---------------------------------------------------------------------------------------------
// ResolveConflicts
// ---------------------------------------------------------------------------------------------

fn validate_header(state: &AppState, h: &ResolveConflictsRequestHeader) -> Result<(), Status> {
    let invalid = |m: &str| Err(Status::invalid_argument(m.to_owned()));
    if h.our_commit_oid.is_empty() {
        return invalid("empty OurCommitOid");
    }
    state.resolve(h.repository.as_ref())?;
    if h.target_repository.is_none() {
        return invalid("empty TargetRepository");
    }
    if h.their_commit_oid.is_empty() {
        return invalid("empty TheirCommitOid");
    }
    if h.source_branch.is_empty() {
        return invalid("empty SourceBranch");
    }
    if h.target_branch.is_empty() {
        return invalid("empty TargetBranch");
    }
    if h.commit_message.is_empty() {
        return invalid("empty CommitMessage");
    }
    if h.user.is_none() {
        return invalid("empty User");
    }
    Ok(())
}

fn parse_resolutions(json: &[u8]) -> Result<Vec<Resolution>, Status> {
    let values: Vec<serde_json::Map<String, serde_json::Value>> =
        serde_json::from_slice(json).map_err(|e| unknown(e.to_string()))?;
    if values
        .iter()
        .any(|v| !v.contains_key("sections") && !v.contains_key("content"))
    {
        return Err(Status::invalid_argument(
            "missing sections or content for a resolution",
        ));
    }
    serde_json::from_slice(json).map_err(|e| unknown(e.to_string()))
}

async fn resolve_conflicts(
    state: &Arc<AppState>,
    header: &ResolveConflictsRequestHeader,
    mut stream: Streaming<ResolveConflictsRequest>,
) -> Result<(), Status> {
    let author = signature_from_request(header.user.as_ref(), header.timestamp.as_ref())?;
    let mut json = Vec::new();
    while let Some(msg) = stream.message().await? {
        if let Some(resolve_conflicts_request::ResolveConflictsRequestPayload::FilesJson(chunk)) =
            msg.resolve_conflicts_request_payload
        {
            json.extend_from_slice(&chunk);
        }
    }
    let resolutions = parse_resolutions(&json)?;
    let open = state.open(header.repository.as_ref()).await?;
    let inner = open.clone();
    let state = state.clone();
    open.read(|dir| async move {
        resolve_in_repo(&state, &inner, &dir, header, &resolutions, &author).await
    })
    .await
}

async fn resolve_in_repo(
    state: &Arc<AppState>,
    open: &OpenRepo,
    dir: &GitDir,
    header: &ResolveConflictsRequestHeader,
    resolutions: &[Resolution],
    author: &crate::operation_common::Signature,
) -> Result<(), Status> {
    let repo: Repository = header.repository.clone().unwrap_or_default();
    let target_repo = header.target_repository.clone().unwrap_or_default();
    let scratch = Scratch::new(dir).await?;
    let q = quarantined(dir, &scratch);
    let mut target_rev = b"refs/heads/".to_vec();
    target_rev.extend_from_slice(&header.target_branch);
    if same_repository(&repo, &target_repo) {
        resolve_commit(&q, &target_rev)
            .await?
            .ok_or_else(|| unknown("reference not found"))?;
    } else {
        let oid = resolve_commit_in(state, &target_repo, &target_rev)
            .await?
            .ok_or_else(|| {
                unknown(format!(
                    "could not resolve target revision \"{}^{{commit}}\": reference not found",
                    String::from_utf8_lossy(&target_rev)
                ))
            })?;
        if resolve_commit(&q, oid.as_bytes()).await?.is_none() {
            import_commit(state, dir, &scratch, &target_repo, &oid)
                .await
                .map_err(|e| unknown(format!("could not fetch target commit: {}", e.message())))?;
        }
    }
    let format = crate::operation_common::object_format(&q).await?;
    let ours = header.our_commit_oid.as_str();
    let theirs = header.their_commit_oid.as_str();
    if validate_hex(&format, ours).is_err() || validate_hex(&format, theirs).is_err() {
        return Err(unknown(
            "Rugged::InvalidError: unable to parse OID - contains invalid characters",
        ));
    }

    let merged = merge_tree(
        &q,
        ours,
        theirs,
        MergeTreeOpts {
            merge_base: None,
            allow_unrelated: true,
            name_only: false,
        },
    )
    .await
    .map_err(|e| Status::internal(format!("merge-tree: {}", e.message())))?;
    let tree = match merged {
        MergeResult::Clean(tree) => tree,
        MergeResult::Conflict { tree, entries } => {
            apply_resolutions(&q, &tree, &entries, ours, theirs, resolutions).await?
        }
    };
    let commit = write_commit(
        &q,
        CommitSpec {
            tree: &tree,
            parents: vec![ours.to_owned(), theirs.to_owned()],
            author,
            committer: author,
            message: &header.commit_message,
        },
    )
    .await
    .map_err(|e| Status::internal(format!("writing commit: {}", e.message())))?;
    let change = RefChange {
        reference: format!(
            "refs/heads/{}",
            String::from_utf8_lossy(&header.source_branch)
        ),
        old: ours.to_owned(),
        new: commit,
    };
    update_ref_with_hooks(
        state,
        open,
        &repo,
        header.user.as_ref(),
        Some(&scratch),
        change,
        &[],
    )
    .await
    .map_err(|e| match e {
        UpdateError::Other(s) => s,
        e => Status::new(Code::Unknown, e.message()),
    })
}

/// Gitaly's `resolveConflictsWithGit` for a conflicted merge: write each resolved file into the
/// merged tree and return the new tree id.
async fn apply_resolutions(
    q: &GitDir,
    merged_tree: &str,
    entries: &[ConflictEntry],
    ours: &str,
    theirs: &str,
    resolutions: &[Resolution],
) -> Result<String, Status> {
    let conflicted = conflicted_files(entries);
    let mut checked = vec![false; conflicted.len()];
    let mut tree = read_tree(q, Some(merged_tree))
        .await
        .map_err(|e| Status::internal(format!("getting tree: {}", e.message())))?;
    for resolution in resolutions {
        let path = resolution.new_path.as_bytes();
        let Some(idx) = conflicted.iter().position(|c| c == path) else {
            return Err(unknown(
                "NoMethodError: undefined method `resolve_lines' for nil:NilClass",
            ));
        };
        checked[idx] = true;
        let entry = tree
            .get(path)
            .map_err(|e| Status::internal(format!("path not found in merged-tree: {e:?}")))?;
        if entry.kind != Kind::Blob {
            return Err(Status::internal("entry should be of type blob"));
        }
        let (blob_oid, mode) = (entry.oid.clone(), entry.mode.clone());
        let conflicted_content = read_object(q, "blob", blob_oid.as_bytes())
            .await?
            .ok_or_else(|| Status::internal("retrieving object: not found"))?;
        if let Some(content) = resolution.content.as_deref().filter(|c| !c.is_empty()) {
            let replaced = replace_all(
                &replace_all(
                    &conflicted_content,
                    ours.as_bytes(),
                    resolution.old_path.as_bytes(),
                ),
                theirs.as_bytes(),
                resolution.new_path.as_bytes(),
            );
            if content.as_bytes() == replaced.as_slice() {
                return Err(Status::invalid_argument(format!(
                    "Resolved content has no changes for file {}",
                    resolution.new_path
                )));
            }
        }
        let mut ours_spec = format!("{ours}:").into_bytes();
        ours_spec.extend_from_slice(resolution.old_path.as_bytes());
        let ours_content = read_object(q, "blob", &ours_spec)
            .await?
            .ok_or_else(|| Status::internal("retrieving object: not found"))?;
        let needs_newline = ours_content.last() == Some(&b'\n');
        let resolved = resolve(
            &conflicted_content,
            ours,
            theirs,
            &resolution.new_path,
            resolution,
            needs_newline,
        )
        .map_err(|e| match e {
            ResolveError::UnexpectedDelimiter(_) => Status::invalid_argument(e.message()),
            _ => Status::internal(e.message()),
        })?;
        let oid = write_blob(q, resolved).await?;
        tree.add(path, Entry::blob(b"", &mode, &oid), false, true)
            .map_err(|e| Status::internal(format!("add to tree: {e:?}")))?;
    }
    if let Some(idx) = checked.iter().position(|c| !c) {
        return Err(unknown(format!(
            "Missing resolutions for the following files: {}",
            String::from_utf8_lossy(&conflicted[idx])
        )));
    }
    tree.write(q)
        .await
        .map_err(|e| Status::internal(format!("write tree: {}", e.message())))
}

fn replace_all(data: &[u8], needle: &[u8], replacement: &[u8]) -> Vec<u8> {
    if needle.is_empty() {
        return data.to_vec();
    }
    let mut out = Vec::with_capacity(data.len());
    let mut i = 0;
    while i < data.len() {
        if data[i..].starts_with(needle) {
            out.extend_from_slice(replacement);
            i += needle.len();
        } else {
            out.push(data[i]);
            i += 1;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oids_are_replaced_with_paths() {
        let out = replace_oids(
            b"<<<<<<< aaaa\nx\n=======\ny\n>>>>>>> bbbb\n",
            &[(b"aaaa", b"f.txt"), (b"bbbb", b"g.txt")],
        );
        assert_eq!(out, b"<<<<<<< f.txt\nx\n=======\ny\n>>>>>>> g.txt\n");
        assert_eq!(replace_all(b"xaay", b"aa", b"b"), b"xby");
    }
}
