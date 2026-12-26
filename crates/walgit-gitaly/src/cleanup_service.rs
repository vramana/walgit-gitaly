//! `gitaly.CleanupService`: repository cleanup after history was rewritten (BFG / filter-repo
//! object maps) and server-side history rewriting.
//!
//! * `ApplyBfgObjectMapStream`: for every `<old> <new>` line of the uploaded object map, report
//!   the new object's type, and delete the internal references (`refs/keep-around/`,
//!   `refs/merge-requests/`, `refs/pipelines/`, `refs/environments/`, `refs/remotes/`,
//!   `refs/tmp/`) that point at, or whose commit's parent is, a rewritten object. The deletions
//!   are published in one manifest CAS at the end (Gitaly: one ref transaction).
//! * `RewriteHistory`: Gitaly runs git-filter-repo into a staging repository and fetches the
//!   result back. Here the same rewrite is a `git fast-export | filter | git fast-import` into a
//!   scratch repository (see [`filter`]: `--strip-blobs-with-ids`, `--replace-text`, pruning of
//!   commits that become empty), and every ref that changed is published through
//!   [`write::publish`] with its pre-rewrite value as the expected old value, which is also how
//!   a concurrent change is detected (`Aborted`, like Gitaly's checksum check). The rewrite does
//!   not need git-filter-repo installed, and works for SHA-256 repositories too.

mod filter;

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;

use gitaly_proto::apply_bfg_object_map_stream_response::Entry;
use gitaly_proto::cleanup_service_server::CleanupService;
use gitaly_proto::{
    ApplyBfgObjectMapStreamRequest, ApplyBfgObjectMapStreamResponse, ObjectType,
    RewriteHistoryRequest, RewriteHistoryResponse,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::codegen::BoxStream;
use tonic::{Request, Response, Status, Streaming};
use walgit_proto::prost::Message;

use crate::exec::Exec;
use crate::git::{self, GitDir};
use crate::state::{AppState, OpenRepo};
use crate::write::{self, PublishError, Scratch, Update};

/// Gitaly's `chunk.Chunker` message budget.
const MAX_MESSAGE_SIZE: usize = 1024 * 1024;

/// Gitaly's `git.InternalRefPrefixes`.
const INTERNAL_REF_PREFIXES: &[&str] = &[
    "refs/environments/",
    "refs/keep-around/",
    "refs/merge-requests/",
    "refs/pipelines/",
    "refs/remotes/",
    "refs/tmp/",
];

/// filter-repo's header line in commit-map files.
const FILTER_REPO_COMMIT_MAP_HEADER: &str = "old                                      new";

pub struct Service {
    state: Arc<AppState>,
}

impl Service {
    pub fn new(state: Arc<AppState>) -> Self {
        Self { state }
    }
}

#[tonic::async_trait]
impl CleanupService for Service {
    async fn apply_bfg_object_map_stream(
        &self,
        request: Request<Streaming<ApplyBfgObjectMapStreamRequest>>,
    ) -> Result<Response<BoxStream<ApplyBfgObjectMapStreamResponse>>, Status> {
        let mut input = request.into_inner();
        let first = input
            .message()
            .await
            .map_err(|e| Status::internal(e.message().to_owned()))?
            .ok_or_else(|| Status::internal("EOF"))?;
        let open = self.state.open(first.repository.as_ref()).await?;
        let (tx, rx) = mpsc::channel(4);
        tokio::spawn(async move {
            let err_tx = tx.clone();
            if let Err(status) = apply_object_map(open, first.object_map, input, tx).await {
                let _ = err_tx.send(Err(status)).await;
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn rewrite_history(
        &self,
        request: Request<Streaming<RewriteHistoryRequest>>,
    ) -> Result<Response<RewriteHistoryResponse>, Status> {
        let mut input = request.into_inner();
        let mut req = input
            .message()
            .await
            .map_err(|e| Status::internal(format!("receiving initial request: {}", e.message())))?
            .ok_or_else(|| Status::internal("receiving initial request: EOF"))?;
        let open = self.state.open(req.repository.as_ref()).await?;
        let hex_len = write::zero_oid(&open).await?.len();

        req.repository = None;
        let mut rules = filter::Rules::default();
        let mut any_redaction = false;
        loop {
            if req.repository.is_some() {
                return Err(Status::invalid_argument(
                    "subsequent requests must not contain repository",
                ));
            }
            for oid in req.blobs {
                validate_hex(&oid, hex_len)
                    .map_err(|e| Status::invalid_argument(format!("validating object ID: {e}")))?;
                rules.strip_blobs.insert(oid);
            }
            for pattern in req.redactions {
                if pattern.contains(&b'\n') {
                    return Err(Status::invalid_argument(
                        "redaction pattern contains newline",
                    ));
                }
                rules
                    .add_replacement(&pattern)
                    .map_err(Status::invalid_argument)?;
                any_redaction = true;
            }
            match input
                .message()
                .await
                .map_err(|e| Status::internal(format!("receiving next request: {}", e.message())))?
            {
                Some(next) => req = next,
                None => break,
            }
        }
        if rules.strip_blobs.is_empty() && !any_redaction {
            return Err(Status::invalid_argument(
                "no object IDs or text replacements specified",
            ));
        }
        rewrite(&open, Arc::new(rules)).await?;
        Ok(Response::new(RewriteHistoryResponse {}))
    }
}

/// Gitaly's `ObjectHash.ValidateHex`.
fn validate_hex(oid: &str, len: usize) -> Result<(), String> {
    if oid.len() != len {
        return Err(format!(
            "invalid object ID: {oid:?}, expected length {len}, got {}",
            oid.len()
        ));
    }
    match oid.chars().find(|c| !matches!(c, '0'..='9' | 'a'..='f')) {
        Some(c) => Err(format!(
            "invalid object ID: {oid:?}, invalid character {c:?}"
        )),
        None => Ok(()),
    }
}

/// Collects response entries into messages of at most [`MAX_MESSAGE_SIZE`].
struct Chunker {
    tx: mpsc::Sender<Result<ApplyBfgObjectMapStreamResponse, Status>>,
    entries: Vec<Entry>,
    size: usize,
}

impl Chunker {
    async fn send(&mut self, entry: Entry) -> Result<(), Status> {
        let len = entry.encoded_len();
        if self.size > 0 && self.size + len >= MAX_MESSAGE_SIZE {
            self.flush().await?;
        }
        self.entries.push(entry);
        self.size += len;
        Ok(())
    }

    async fn flush(&mut self) -> Result<(), Status> {
        if self.size == 0 {
            return Ok(());
        }
        self.size = 0;
        let entries = std::mem::take(&mut self.entries);
        self.tx
            .send(Ok(ApplyBfgObjectMapStreamResponse { entries }))
            .await
            .map_err(|_| Status::cancelled("client went away"))
    }
}

/// Internal refs: object id → refs that point at it (or whose commit's parent it is), and
/// ref → current value.
type LookupTable = (HashMap<String, Vec<String>>, HashMap<String, String>);

async fn lookup_table(dir: &GitDir) -> Result<LookupTable, Status> {
    let mut args = vec![
        "for-each-ref",
        "--format=%(objectname) %(parent) %(refname)",
    ];
    args.extend(INTERNAL_REF_PREFIXES);
    let out = git::run(dir, args).await?;
    let mut table: HashMap<String, Vec<String>> = HashMap::new();
    let mut values = HashMap::new();
    for line in String::from_utf8_lossy(&out).lines() {
        let fields: Vec<&str> = line.split_whitespace().collect();
        let Some((name, oids)) = fields.split_last() else {
            continue;
        };
        if oids.is_empty() {
            return Err(Status::internal("failed to parse git refs"));
        }
        values.insert((*name).to_owned(), oids[0].to_owned());
        for oid in oids {
            table
                .entry((*oid).to_owned())
                .or_default()
                .push((*name).to_owned());
        }
    }
    Ok((table, values))
}

async fn apply_object_map(
    open: OpenRepo,
    first_chunk: Vec<u8>,
    mut input: Streaming<ApplyBfgObjectMapStreamRequest>,
    tx: mpsc::Sender<Result<ApplyBfgObjectMapStreamResponse, Status>>,
) -> Result<(), Status> {
    let hex_len = write::zero_oid(&open).await?.len();
    let (table, values) = open
        .read_refs(|dir| async move { lookup_table(&dir).await })
        .await?;
    let mut chunker = Chunker {
        tx,
        entries: Vec::new(),
        size: 0,
    };

    let (removed, chunker) = open
        .read(|dir| async move {
            let mut removed: Vec<String> = Vec::new();
            let mut buf = first_chunk;
            let mut line_no = 0usize;
            let mut done = false;
            while !done {
                let mut lines: Vec<Vec<u8>> = Vec::new();
                while let Some(pos) = buf.iter().position(|b| *b == b'\n') {
                    lines.push(buf.drain(..=pos).take(pos).collect());
                }
                match input
                    .message()
                    .await
                    .map_err(|e| Status::internal(e.message().to_owned()))?
                {
                    Some(next) => buf.extend_from_slice(&next.object_map),
                    None => {
                        done = true;
                        if !buf.is_empty() {
                            lines.push(std::mem::take(&mut buf));
                        }
                    }
                }

                let mut pending: Vec<(String, String, bool)> = Vec::new();
                for raw in lines {
                    let i = line_no;
                    line_no += 1;
                    let line = String::from_utf8_lossy(&raw);
                    let line = line.strip_suffix('\r').unwrap_or(&line);
                    if line == FILTER_REPO_COMMIT_MAP_HEADER {
                        continue;
                    }
                    let Some((old, new)) = line.split_once(' ') else {
                        return Err(Status::invalid_argument(format!(
                            "object map invalid at line {i}"
                        )));
                    };
                    if validate_hex(old, hex_len).is_err() {
                        return Err(Status::invalid_argument(format!(
                            "invalid old object ID at line {i}"
                        )));
                    }
                    if validate_hex(new, hex_len).is_err() {
                        return Err(Status::invalid_argument(format!(
                            "invalid new object ID at line {i}"
                        )));
                    }
                    if old == new {
                        continue;
                    }
                    let refs = table.get(old);
                    for r in refs.into_iter().flatten() {
                        if !removed.contains(r) {
                            tracing::info!(sha = old, reference = %r, "removing internal reference");
                            removed.push(r.clone());
                        }
                    }
                    pending.push((old.to_owned(), new.to_owned(), refs.is_some()));
                }

                let lookups: Vec<&str> = pending
                    .iter()
                    .filter(|(_, _, internal)| !internal)
                    .map(|(_, new, _)| new.as_str())
                    .collect();
                let types = object_types(&dir, &lookups).await?;
                for (old, new, internal) in pending {
                    let r#type = if internal {
                        ObjectType::Commit
                    } else {
                        types.get(&new).copied().unwrap_or(ObjectType::Unknown)
                    };
                    chunker
                        .send(Entry {
                            r#type: r#type as i32,
                            old_oid: old,
                            new_oid: new,
                        })
                        .await?;
                }
            }
            Ok((removed, chunker))
        })
        .await?;
    let mut chunker = chunker;

    if !removed.is_empty() {
        let zero = write::zero_oid(&open).await?;
        let updates = removed
            .into_iter()
            .map(|name| Update {
                old: values.get(&name).cloned(),
                name,
                new: zero.clone(),
            })
            .collect();
        write::publish(&open, None, updates, Vec::new())
            .await
            .map_err(|e| Status::internal(Status::from(e).message().to_owned()))?;
    }
    chunker.flush().await
}

/// Object types through one `cat-file --batch-check`; missing objects are absent.
async fn object_types(dir: &GitDir, oids: &[&str]) -> Result<HashMap<String, ObjectType>, Status> {
    if oids.is_empty() {
        return Ok(HashMap::new());
    }
    let mut input = oids.join("\n");
    input.push('\n');
    let out = git::run_raw(
        dir,
        ["cat-file", "--batch-check=%(objectname) %(objecttype)"],
        Some(input.as_bytes()),
    )
    .await?;
    Ok(String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter_map(|l| l.split_once(' '))
        .map(|(oid, kind)| {
            let t = match kind {
                "commit" => ObjectType::Commit,
                "blob" => ObjectType::Blob,
                "tree" => ObjectType::Tree,
                "tag" => ObjectType::Tag,
                _ => ObjectType::Unknown,
            };
            (oid.to_owned(), t)
        })
        .collect())
}

async fn list_refs(dir: &GitDir) -> Result<BTreeMap<String, String>, Status> {
    let out = git::run(dir, ["for-each-ref", "--format=%(objectname) %(refname)"]).await?;
    Ok(String::from_utf8_lossy(&out)
        .lines()
        .filter_map(|l| l.split_once(' '))
        .map(|(oid, name)| (name.to_owned(), oid.to_owned()))
        .collect())
}

/// Rewrite all refs of `open` with `rules` and publish the changed ones.
async fn rewrite(open: &OpenRepo, rules: Arc<filter::Rules>) -> Result<(), Status> {
    open.read(|dir| async move {
        let before = list_refs(&dir).await?;
        let scratch = Scratch::new(&dir).await?;
        let (src, dst) = (dir.path.clone(), scratch.path().to_path_buf());
        let exec = dir.exec.clone();
        tokio::task::spawn_blocking(move || pipeline(&exec, &src, &dst, &rules))
            .await
            .map_err(|e| Status::internal(format!("rewriting repository history: {e}")))?
            .map_err(|e| Status::internal(format!("rewriting repository history: {e}")))?;
        let after = list_refs(scratch.git()).await?;

        let zero = write::zero_oid(open).await?;
        let updates: Vec<Update> = before
            .iter()
            .filter_map(|(name, old)| match after.get(name) {
                Some(new) if new == old => None,
                new => Some(Update {
                    name: name.clone(),
                    old: Some(old.clone()),
                    new: new.cloned().unwrap_or_else(|| zero.clone()),
                }),
            })
            .collect();
        match write::publish(open, Some(&scratch), updates, Vec::new()).await {
            Ok(_) => Ok(()),
            Err(PublishError::Conflict { .. }) => {
                Err(Status::aborted("source repository checksum altered"))
            }
            Err(PublishError::Other(s)) => Err(Status::internal(format!(
                "fetching rewritten history: {}",
                s.message()
            ))),
        }
    })
    .await
}

/// A blocking `git` in `dir` with the same clean environment as [`git::command_in`].
fn std_git(exec: &Exec, dir: &Path, args: &[&str]) -> std::process::Command {
    git::std_command_in(exec, dir, args)
}

/// `git fast-export` in `src` → [`filter::filter`] → `git fast-import` in `dst`.
fn pipeline(exec: &Exec, src: &Path, dst: &Path, rules: &filter::Rules) -> Result<(), String> {
    let stderr_file = |name: &str| exec.tempfile(name).map_err(|e| format!("stderr file: {e}"));
    let export_err = stderr_file("walgit-fast-export-")?;
    let import_err = stderr_file("walgit-fast-import-")?;
    let mut export = std_git(
        exec,
        src,
        &[
            "fast-export",
            "--all",
            "--show-original-ids",
            "--use-done-feature",
            "--reencode=no",
            "--signed-tags=strip",
            "--fake-missing-tagger",
        ],
    )
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(export_err.reopen().map_err(|e| e.to_string())?)
    .spawn()
    .map_err(|e| format!("spawning git-fast-export: {e}"))?;
    let mut import = match std_git(exec, dst, &["fast-import", "--quiet", "--force"])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(import_err.reopen().map_err(|e| e.to_string())?)
        .spawn()
    {
        Ok(c) => c,
        Err(e) => {
            let _ = export.kill();
            let _ = export.wait();
            return Err(format!("spawning git-fast-import: {e}"));
        }
    };

    let filtered = match (export.stdout.take(), import.stdin.take()) {
        (Some(out), Some(inp)) => filter::filter(rules, out, std::io::BufWriter::new(inp))
            .map_err(|e| format!("filtering history: {e}")),
        _ => Err("missing pipes".to_owned()),
    };
    if filtered.is_err() {
        let _ = export.kill();
    }
    let export_status = export.wait().map_err(|e| e.to_string())?;
    let import_status = import.wait().map_err(|e| e.to_string())?;
    let read_err = |f: &tempfile::NamedTempFile| {
        std::fs::read_to_string(f.path())
            .unwrap_or_default()
            .trim()
            .to_owned()
    };
    // Report the root cause: a dying fast-import breaks the filter's pipe, and a filter error
    // kills fast-export.
    if !import_status.success() {
        return Err(format!("git-fast-import failed: {}", read_err(&import_err)));
    }
    if let Err(e) = filtered {
        return Err(if export_status.success() {
            e
        } else {
            format!("{e}; git-fast-export: {}", read_err(&export_err))
        });
    }
    if !export_status.success() {
        return Err(format!("git-fast-export failed: {}", read_err(&export_err)));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::validate_hex;

    #[test]
    fn hex_validation_messages() {
        assert!(validate_hex(&"a".repeat(40), 40).is_ok());
        assert_eq!(
            validate_hex("invalid oid", 40).unwrap_err(),
            "invalid object ID: \"invalid oid\", expected length 40, got 11"
        );
        assert!(validate_hex(&"g".repeat(40), 40).is_err());
    }
}
