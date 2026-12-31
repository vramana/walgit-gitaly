//! `gitaly.DiffService`: commit/compare diffs with GitLab's limits, deltas, stats, changed
//! paths, patch ids, blob-pair diffs, and the raw `.diff`/`.patch` downloads Workhorse serves.
//! `RangeDiff`/`RawRangeDiff` are not called by GitLab and stay `UNIMPLEMENTED`.

use std::collections::HashMap;
use std::ffi::OsString;
use std::sync::Arc;

use gitaly_proto::diff_service_server::DiffService;
use gitaly_proto::find_changed_paths_request::request::{CommitRequest, Type as ChangedPathsType};
use gitaly_proto::find_changed_paths_request::{
    DiffStatus, MergeCommitDiffMode, Request as ChangedPathsRequest,
};
use gitaly_proto::{
    ChangedPaths, CommitDelta, CommitDeltaRequest, CommitDeltaResponse, CommitDiffRequest,
    CommitDiffResponse, DiffBlobsRequest, DiffBlobsResponse, DiffStats, DiffStatsRequest,
    DiffStatsResponse, FindChangedPathsRequest, FindChangedPathsResponse, GetPatchIdRequest,
    GetPatchIdResponse, RawDiffRequest, RawDiffResponse, RawPatchRequest, RawPatchResponse,
    commit_diff_request, diff_blobs_request, diff_blobs_response, diff_stats_request,
};
use sha2::Digest;
use tonic::{Request, Response, Status};

use crate::blob_service::catfile::CatFile;
use crate::blob_service::stream::{
    self, Chunker, RespStream, Spawned, Tx, WRITE_BUFFER_SIZE, object_hex_len, spawn,
    spawn_command, spawn_git,
};
use crate::git::{self, GitDir};
use crate::state::AppState;

#[path = "diff_changed_paths.rs"]
mod changed_paths;
#[path = "diff_parser.rs"]
mod parser;

use changed_paths::ChangedPathsReader;
use parser::{Diff, Limits, Parser, PatchParser, Raw};

/// Gitaly's `msgSizeThreshold`: patches are split into messages of this size.
const MSG_SIZE_THRESHOLD: usize = 5 * 1024;
/// Gitaly's `maxNumStatBatchSize`.
const MAX_NUMSTAT_BATCH_SIZE: usize = 1000;

pub struct Service {
    state: Arc<AppState>,
}

impl Service {
    pub fn new(state: Arc<AppState>) -> Self {
        Self { state }
    }
}

/// Gitaly rejects positional arguments that git would parse as options.
fn positional(name: &str, arg: &[u8]) -> Result<(), Status> {
    if arg.starts_with(b"-") {
        return Err(Status::invalid_argument(format!(
            "{name}: positional arg {:?} cannot start with dash",
            String::from_utf8_lossy(arg)
        )));
    }
    Ok(())
}

fn validate_left_right(left: &str, right: &str) -> Result<(), Status> {
    if left.is_empty() {
        return Err(Status::invalid_argument("empty LeftCommitId"));
    }
    if right.is_empty() {
        return Err(Status::invalid_argument("empty RightCommitId"));
    }
    positional("LeftCommitId", left.as_bytes())?;
    positional("RightCommitId", right.as_bytes())
}

fn os(s: impl Into<OsString>) -> OsString {
    s.into()
}

fn path_args(paths: &[Vec<u8>]) -> Vec<OsString> {
    let mut args = vec![os("--")];
    args.extend(paths.iter().map(|p| git::os_str(p).to_os_string()));
    args
}

#[tonic::async_trait]
impl DiffService for Service {
    async fn commit_diff(
        &self,
        request: Request<CommitDiffRequest>,
    ) -> Result<Response<RespStream<CommitDiffResponse>>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        validate_left_right(&req.left_commit_id, &req.right_commit_id)?;
        Ok(spawn(open, move |dir, tx| commit_diff(dir, req, tx)))
    }

    async fn commit_delta(
        &self,
        request: Request<CommitDeltaRequest>,
    ) -> Result<Response<RespStream<CommitDeltaResponse>>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        validate_left_right(&req.left_commit_id, &req.right_commit_id)?;
        Ok(spawn(open, move |dir, tx| async move {
            let hex = object_hex_len(&dir).await?;
            let mut args = vec![
                os("diff"),
                os("--raw"),
                os(format!("--abbrev={hex}")),
                os("--full-index"),
                os("--find-renames"),
                os(&req.left_commit_id),
                os(&req.right_commit_id),
            ];
            args.extend(path_args(&req.paths));
            let mut batch = Vec::new();
            let mut batch_size = 0;
            each_diff(
                &dir,
                hex,
                args,
                Limits::default(),
                |diff| {
                    batch_size += diff.from_id.len()
                        + diff.to_id.len()
                        + 8
                        + diff.from_path.len()
                        + diff.to_path.len();
                    batch.push(CommitDelta {
                        from_path: diff.from_path,
                        to_path: diff.to_path,
                        from_id: diff.from_id,
                        to_id: diff.to_id,
                        old_mode: diff.old_mode,
                        new_mode: diff.new_mode,
                    });
                    if batch_size > MSG_SIZE_THRESHOLD {
                        batch_size = 0;
                        Some(CommitDeltaResponse {
                            deltas: std::mem::take(&mut batch),
                        })
                    } else {
                        None
                    }
                },
                &tx,
            )
            .await?;
            if !batch.is_empty() {
                tx.send(CommitDeltaResponse { deltas: batch }).await?;
            }
            Ok(())
        }))
    }

    async fn raw_diff(
        &self,
        request: Request<RawDiffRequest>,
    ) -> Result<Response<RespStream<RawDiffResponse>>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        validate_left_right(&req.left_commit_id, &req.right_commit_id)?;
        Ok(spawn(open, move |dir, tx| async move {
            let args = [
                os("diff"),
                os("--full-index"),
                os(&req.left_commit_id),
                os(&req.right_commit_id),
            ];
            send_raw_output(spawn_git(&dir, args, None)?, &tx, |data| RawDiffResponse {
                data,
            })
            .await
        }))
    }

    async fn raw_patch(
        &self,
        request: Request<RawPatchRequest>,
    ) -> Result<Response<RespStream<RawPatchResponse>>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        validate_left_right(&req.left_commit_id, &req.right_commit_id)?;
        Ok(spawn(open, move |dir, tx| async move {
            let args = [
                os("format-patch"),
                os("--stdout"),
                os("--signature=GitLab"),
                os(format!("{}..{}", req.left_commit_id, req.right_commit_id)),
            ];
            send_raw_output(spawn_git(&dir, args, None)?, &tx, |data| RawPatchResponse {
                data,
            })
            .await
        }))
    }

    async fn diff_stats(
        &self,
        request: Request<DiffStatsRequest>,
    ) -> Result<Response<RespStream<DiffStatsResponse>>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        validate_left_right(&req.left_commit_id, &req.right_commit_id)?;
        Ok(spawn(open, move |dir, tx| async move {
            let flags: &[&str] =
                match diff_stats_request::WhitespaceChanges::try_from(req.whitespace_changes) {
                    Ok(diff_stats_request::WhitespaceChanges::IgnoreAll) => &["--ignore-all-space"],
                    Ok(diff_stats_request::WhitespaceChanges::Ignore) => &["--ignore-space-change"],
                    _ => &[],
                };
            let stats =
                numstat(&dir, &req.left_commit_id, &req.right_commit_id, &[], flags).await?;
            for batch in stats.chunks(MAX_NUMSTAT_BATCH_SIZE) {
                let stats = batch
                    .iter()
                    .map(|s| DiffStats {
                        path: s.path.clone(),
                        additions: s.additions,
                        deletions: s.deletions,
                        old_path: s.old_path.clone(),
                    })
                    .collect();
                tx.send(DiffStatsResponse { stats }).await?;
            }
            Ok(())
        }))
    }

    #[allow(deprecated)]
    async fn find_changed_paths(
        &self,
        request: Request<FindChangedPathsRequest>,
    ) -> Result<Response<RespStream<FindChangedPathsResponse>>, Status> {
        let mut req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        if !req.commits.is_empty() {
            if !req.requests.is_empty() {
                return Err(Status::invalid_argument(
                    "cannot specify both commits and requests",
                ));
            }
            req.requests = std::mem::take(&mut req.commits)
                .into_iter()
                .map(|commit| ChangedPathsRequest {
                    r#type: Some(ChangedPathsType::CommitRequest(CommitRequest {
                        commit_revision: commit,
                        parent_commit_revisions: Vec::new(),
                    })),
                })
                .collect();
        }
        let mut diff_filter = String::from("AMDTCR");
        if !req.diff_filters.is_empty() {
            diff_filter.clear();
            for status in &req.diff_filters {
                let c = match DiffStatus::try_from(*status) {
                    Ok(DiffStatus::Added) => 'A',
                    Ok(DiffStatus::Modified) => 'M',
                    Ok(DiffStatus::Deleted) => 'D',
                    Ok(DiffStatus::TypeChange) => 'T',
                    Ok(DiffStatus::Copied) => 'C',
                    Ok(DiffStatus::Renamed) => 'R',
                    _ => return Err(Status::invalid_argument("invalid diff filter requested")),
                };
                if !diff_filter.contains(c) {
                    diff_filter.push(c);
                }
            }
        }
        Ok(spawn(open, move |dir, tx| async move {
            find_changed_paths(dir, req, diff_filter, tx).await
        }))
    }

    async fn get_patch_id(
        &self,
        request: Request<GetPatchIdRequest>,
    ) -> Result<Response<GetPatchIdResponse>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        if req.old_revision.is_empty() {
            return Err(Status::invalid_argument("empty OldRevision"));
        }
        if req.new_revision.is_empty() {
            return Err(Status::invalid_argument("empty NewRevision"));
        }
        positional("OldRevision", &req.old_revision)?;
        positional("NewRevision", &req.new_revision)?;
        let patch_id = open
            .read(|dir| async move {
                let mut args = vec![os("diff"), os("--full-index")];
                if req.context_free {
                    args.push(os("-U0"));
                }
                args.push(git::os_str(&req.old_revision).to_os_string());
                args.push(git::os_str(&req.new_revision).to_os_string());
                let diff = git::run_raw(&dir, args, None).await?;
                let id = if req.whole_diff_hash {
                    hash_diff(&diff.stdout)
                        .map_err(|e| Status::unknown(format!("hashing diff: {e}")))?
                } else {
                    let out =
                        git::run_raw(&dir, ["patch-id", "--verbatim"], Some(&diff.stdout)).await?;
                    if !out.success() {
                        return Err(Status::unknown(format!(
                            "waiting for patch-id: {}",
                            out.stderr_str()
                        )));
                    }
                    let stdout = out.stdout_str();
                    if stdout.is_empty() {
                        String::new()
                    } else {
                        match stdout.split_once(' ') {
                            Some((id, _)) => id.to_owned(),
                            None => {
                                return Err(Status::failed_precondition(
                                    "unexpected patch ID format",
                                ));
                            }
                        }
                    }
                };
                if !diff.success() {
                    return Err(Status::internal(format!(
                        "waiting for git-diff: {}",
                        exit_description(diff.status)
                    )));
                }
                Ok(id)
            })
            .await?;
        if patch_id.is_empty() {
            return Err(Status::failed_precondition(
                "no difference between old and new revision",
            ));
        }
        Ok(Response::new(GetPatchIdResponse { patch_id }))
    }

    async fn diff_blobs(
        &self,
        request: Request<DiffBlobsRequest>,
    ) -> Result<Response<RespStream<DiffBlobsResponse>>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        if req.blob_pairs.is_empty() && req.raw_info.is_empty() {
            return Err(Status::invalid_argument(
                "request contains no file pairs to diff",
            ));
        }
        if !req.blob_pairs.is_empty() && !req.raw_info.is_empty() {
            return Err(Status::invalid_argument(
                "blob pairs and raw info both used in request",
            ));
        }
        for entry in &req.raw_info {
            if entry.old_blob_id.is_empty() || entry.new_blob_id.is_empty() {
                return Err(Status::invalid_argument("raw info entry missing blob IDs"));
            }
            if entry.path.is_empty() {
                return Err(Status::invalid_argument("raw info entry missing path"));
            }
            let status = gitaly_proto::changed_paths::Status::try_from(entry.status);
            if matches!(
                status,
                Ok(gitaly_proto::changed_paths::Status::Renamed
                    | gitaly_proto::changed_paths::Status::Copied)
            ) && entry.old_path.is_empty()
            {
                return Err(Status::invalid_argument(
                    "rename/copy raw info entry missing old path",
                ));
            }
        }
        let whitespace = diff_blobs_request::WhitespaceChanges::try_from(req.whitespace_changes)
            .unwrap_or(diff_blobs_request::WhitespaceChanges::Unspecified);
        if whitespace != diff_blobs_request::WhitespaceChanges::Unspecified
            && !req.blob_pairs.is_empty()
        {
            return Err(Status::invalid_argument(
                "whitespace changes cannot be ignored when blob pairs are provided",
            ));
        }
        let mut opts = Vec::new();
        match whitespace {
            diff_blobs_request::WhitespaceChanges::IgnoreAll => opts.push("--ignore-all-space"),
            diff_blobs_request::WhitespaceChanges::Ignore => opts.push("--ignore-space-change"),
            diff_blobs_request::WhitespaceChanges::Unspecified => {}
        }
        if req.diff_mode == diff_blobs_request::DiffMode::Word as i32 {
            opts.push("--word-diff=porcelain");
        }
        Ok(spawn(open, move |dir, tx| async move {
            if req.blob_pairs.is_empty() {
                diff_pairs(&dir, &req, &opts, &tx).await
            } else {
                diff_blob_pairs(&dir, &req, &opts, &tx).await
            }
        }))
    }
}

fn exit_description(status: std::process::ExitStatus) -> String {
    match status.code() {
        Some(code) => format!("exit status {code}"),
        None => status.to_string(),
    }
}

/// Run a `--raw --patch`/`--raw` diff and hand every parsed diff to `f`, which may return a
/// message to send. A failing git is `FailedPrecondition` like Gitaly's `eachDiff`.
async fn each_diff<T>(
    dir: &GitDir,
    hex: usize,
    args: Vec<OsString>,
    limits: Limits,
    mut f: impl FnMut(Diff) -> Option<T>,
    tx: &Tx<T>,
) -> Result<(), Status> {
    let mut full = vec![os("-c"), os("diff.noprefix=false")];
    full.extend(args);
    let mut proc = spawn_git(dir, full, None)?;
    {
        let mut parser = Parser::new(hex, &mut proc.stdout, limits).await?;
        while let Some(diff) = parser.next_diff().await? {
            if let Some(msg) = f(diff) {
                tx.send(msg).await?;
            }
        }
    }
    let exit = proc.wait().await?;
    if !exit.success() {
        return Err(Status::failed_precondition(exit.describe()));
    }
    Ok(())
}

async fn commit_diff(
    dir: GitDir,
    req: CommitDiffRequest,
    tx: Tx<CommitDiffResponse>,
) -> Result<(), Status> {
    let hex = object_hex_len(&dir).await?;
    let mut common = vec![
        os("--find-renames=30%"),
        os(format!("--abbrev={hex}")),
        os("--full-index"),
    ];
    if req.diff_mode == commit_diff_request::DiffMode::Worddiff as i32 {
        common.push(os("--word-diff=porcelain"));
    }
    let whitespace = commit_diff_request::WhitespaceChanges::try_from(req.whitespace_changes)
        .unwrap_or(commit_diff_request::WhitespaceChanges::Unspecified);

    // With whitespace ignored, files whose only changes are whitespace produce no patch; they
    // are still reported (from diff-tree) after the real diffs.
    let mut manifest: Vec<Option<ChangedPaths>> = Vec::new();
    let mut manifest_index: HashMap<(Vec<u8>, String, String), usize> = HashMap::new();
    if whitespace != commit_diff_request::WhitespaceChanges::Unspecified {
        let mut args = vec![os("diff-tree"), os("-r"), os("-z")];
        args.extend(common.iter().cloned());
        args.push(os(&req.left_commit_id));
        args.push(os(&req.right_commit_id));
        args.extend(path_args(&req.paths));
        let mut proc = spawn_git(&dir, args, None)?;
        {
            let mut reader = ChangedPathsReader::new(&mut proc.stdout, false);
            while let Some(cp) = reader
                .next_path()
                .await
                .map_err(|e| Status::internal(format!("diff-tree parse: {}", e.message())))?
            {
                let key = (
                    cp.path.clone(),
                    cp.old_blob_id.clone(),
                    cp.new_blob_id.clone(),
                );
                manifest_index.insert(key, manifest.len());
                manifest.push(Some(cp));
            }
        }
        proc.wait().await?;
    }

    let mut args = vec![os("diff"), os("--patch"), os("--raw")];
    args.extend(common);
    match whitespace {
        commit_diff_request::WhitespaceChanges::IgnoreAll => args.push(os("--ignore-all-space")),
        commit_diff_request::WhitespaceChanges::Ignore => args.push(os("--ignore-space-change")),
        commit_diff_request::WhitespaceChanges::Unspecified => {}
    }
    args.push(os(&req.left_commit_id));
    args.push(os(&req.right_commit_id));
    args.extend(path_args(&req.paths));

    let mut limits = Limits::default();
    if req.enforce_limits {
        limits.enforce_limits = true;
        limits.max_files = req.max_files.into();
        limits.max_lines = req.max_lines.into();
        limits.max_bytes = req.max_bytes.into();
        limits.max_patch_bytes = req.max_patch_bytes.into();
        limits.max_patch_bytes_for_file_extension = req
            .max_patch_bytes_for_file_extension
            .iter()
            .map(|(k, v)| (k.clone(), i64::from(*v)))
            .collect();
    }
    limits.collapse_diffs = req.collapse_diffs;
    limits.collect_all_paths = req.collect_all_paths;
    limits.safe_max_files = req.safe_max_files.into();
    limits.safe_max_lines = req.safe_max_lines.into();
    limits.safe_max_bytes = req.safe_max_bytes.into();

    let mut full = vec![os("-c"), os("diff.noprefix=false")];
    full.extend(args);
    let mut proc = spawn_git(&dir, full, None)?;
    {
        let prefix = |e: Status| Status::new(e.code(), format!("eachDiff: {}", e.message()));
        let mut parser = Parser::new(hex, &mut proc.stdout, limits)
            .await
            .map_err(prefix)?;
        while let Some(diff) = parser.next_diff().await.map_err(prefix)? {
            let key = (
                diff.to_path.clone(),
                diff.from_id.clone(),
                diff.to_id.clone(),
            );
            if let Some(i) = manifest_index.remove(&key) {
                manifest[i] = None;
            }
            send_commit_diff(diff, &tx).await?;
        }
    }
    let exit = proc.wait().await?;
    if !exit.success() {
        return Err(Status::failed_precondition(format!(
            "eachDiff: {}",
            exit.describe()
        )));
    }

    let remaining: Vec<ChangedPaths> = manifest.into_iter().flatten().collect();
    if remaining.is_empty() {
        return Ok(());
    }
    let paths: Vec<Vec<u8>> = remaining.iter().map(|cp| cp.path.clone()).collect();
    let stats: HashMap<Vec<u8>, parser::NumStat> =
        numstat(&dir, &req.left_commit_id, &req.right_commit_id, &paths, &[])
            .await
            .map_err(|e| Status::new(e.code(), format!("numstat: {}", e.message())))?
            .into_iter()
            .map(|s| (s.path.clone(), s))
            .collect();
    for cp in remaining {
        let (lines_added, lines_removed) = stats
            .get(&cp.path)
            .map_or((0, 0), |s| (s.additions, s.deletions));
        tx.send(CommitDiffResponse {
            from_path: cp.path.clone(),
            to_path: cp.path,
            from_id: cp.old_blob_id,
            to_id: cp.new_blob_id,
            old_mode: cp.old_mode,
            new_mode: cp.new_mode,
            end_of_patch: true,
            lines_added,
            lines_removed,
            ..Default::default()
        })
        .await?;
    }
    Ok(())
}

/// One diff as `CommitDiffResponse` messages: metadata plus the patch in 5 KiB pieces, the last
/// one marked `end_of_patch`.
async fn send_commit_diff(diff: Diff, tx: &Tx<CommitDiffResponse>) -> Result<(), Status> {
    let mut response = CommitDiffResponse {
        from_path: diff.from_path,
        to_path: diff.to_path,
        from_id: diff.from_id,
        to_id: diff.to_id,
        old_mode: diff.old_mode,
        new_mode: diff.new_mode,
        binary: diff.binary,
        overflow_marker: diff.overflow_marker,
        collapsed: diff.collapsed,
        too_large: diff.too_large,
        lines_added: diff.lines_added,
        lines_removed: diff.lines_removed,
        ..Default::default()
    };
    let mut patch = diff.patch;
    if patch.len() <= MSG_SIZE_THRESHOLD {
        response.raw_patch_data = patch;
        response.end_of_patch = true;
        return tx.send(response).await;
    }
    while !patch.is_empty() {
        if patch.len() > MSG_SIZE_THRESHOLD {
            let rest = patch.split_off(MSG_SIZE_THRESHOLD);
            response.raw_patch_data = std::mem::replace(&mut patch, rest);
        } else {
            response.raw_patch_data = std::mem::take(&mut patch);
            response.end_of_patch = true;
        }
        tx.send(std::mem::take(&mut response)).await?;
    }
    Ok(())
}

/// `git diff --numstat -z left right [flags] -- paths`; failure is `FailedPrecondition`.
async fn numstat(
    dir: &GitDir,
    left: &str,
    right: &str,
    paths: &[Vec<u8>],
    flags: &[&str],
) -> Result<Vec<parser::NumStat>, Status> {
    let mut args = vec![os("diff"), os("--numstat"), os("-z")];
    args.extend(flags.iter().map(os));
    args.push(os(left));
    args.push(os(right));
    if !paths.is_empty() {
        args.extend(path_args(paths));
    }
    let mut proc = spawn_git(dir, args, None)?;
    let mut out = Vec::new();
    while let Some(stat) = parser::next_numstat(&mut proc.stdout).await? {
        out.push(stat);
    }
    let exit = proc.wait().await?;
    if !exit.success() {
        return Err(Status::failed_precondition(exit.describe()));
    }
    Ok(out)
}

async fn send_raw_output<T>(
    mut proc: Spawned,
    tx: &Tx<T>,
    wrap: impl Fn(Vec<u8>) -> T,
) -> Result<(), Status> {
    loop {
        let data = proc.chunk(WRITE_BUFFER_SIZE).await?;
        if data.is_empty() {
            break;
        }
        tx.send(wrap(data)).await?;
    }
    let exit = proc.wait().await?;
    if !exit.success() {
        return Err(Status::internal(format!("cmd: {}", exit.describe())));
    }
    Ok(())
}

async fn find_changed_paths(
    dir: GitDir,
    mut req: FindChangedPathsRequest,
    diff_filter: String,
    tx: Tx<FindChangedPathsResponse>,
) -> Result<(), Status> {
    let mut cat = CatFile::spawn(&dir)?;
    async fn resolve(
        cat: &mut CatFile,
        what: &str,
        rev: &str,
        kind: &str,
    ) -> Result<String, Status> {
        if rev.is_empty() {
            return Err(Status::invalid_argument(format!(
                "{what}: revision cannot be empty"
            )));
        }
        match cat.info(format!("{rev}^{{{kind}}}").as_bytes()).await? {
            Some(info) => Ok(info.oid),
            None => Err(Status::not_found(format!(
                "{what}: revision can not be found: {rev:?}"
            ))),
        }
    }
    let mut include_commit_id = true;
    let mut lines = Vec::with_capacity(req.requests.len());
    for request in &mut req.requests {
        match &mut request.r#type {
            Some(ChangedPathsType::CommitRequest(c)) => {
                c.commit_revision =
                    resolve(&mut cat, "resolving commit", &c.commit_revision, "commit").await?;
                for parent in &mut c.parent_commit_revisions {
                    *parent =
                        resolve(&mut cat, "resolving commit parent", parent, "commit").await?;
                }
                let mut line = c.commit_revision.clone();
                for parent in &c.parent_commit_revisions {
                    line.push(' ');
                    line.push_str(parent);
                }
                lines.push(line);
            }
            Some(ChangedPathsType::TreeRequest(t)) => {
                t.left_tree_revision = resolve(
                    &mut cat,
                    "resolving left tree",
                    &t.left_tree_revision,
                    "tree",
                )
                .await?;
                t.right_tree_revision = resolve(
                    &mut cat,
                    "resolving right tree",
                    &t.right_tree_revision,
                    "tree",
                )
                .await?;
                include_commit_id = false;
                lines.push(format!(
                    "{} {}",
                    t.left_tree_revision, t.right_tree_revision
                ));
            }
            None => return Err(Status::unknown("unknown FindChangedPathsRequest type")),
        }
    }
    drop(cat);

    let mut args = vec![
        os("diff-tree"),
        os("-z"),
        os("--stdin"),
        os("-r"),
        os("--root"),
        os(format!("--diff-filter={diff_filter}")),
    ];
    if !include_commit_id {
        args.push(os("--no-commit-id"));
    }
    args.push(os(if req.find_renames {
        "--find-renames=30%"
    } else {
        "--no-renames"
    }));
    match MergeCommitDiffMode::try_from(req.merge_commit_diff_mode) {
        Ok(MergeCommitDiffMode::AllParents) => args.push(os("-c")),
        Ok(MergeCommitDiffMode::IncludeMerges | MergeCommitDiffMode::Unspecified) => {
            args.push(os("-m"));
        }
        Err(_) => {}
    }
    let mut stdin = lines.join("\n");
    stdin.push('\n');
    let mut proc = spawn_git(&dir, args, Some(stdin.into_bytes()))?;
    let mut chunker = Chunker::new();
    let wrap = |paths| FindChangedPathsResponse { paths };
    {
        let mut reader = ChangedPathsReader::new(&mut proc.stdout, include_commit_id);
        while let Some(cp) = reader.next_path().await? {
            if let Some(batch) = chunker.push(cp) {
                tx.send(wrap(batch)).await?;
            }
        }
    }
    let exit = proc.wait().await?;
    if !exit.success() {
        return Err(Status::failed_precondition(format!(
            "cmd wait err: {}",
            exit.describe()
        )));
    }
    if let Some(batch) = chunker.flush() {
        tx.send(wrap(batch)).await?;
    }
    Ok(())
}

/// Port of Gitaly's `hashDiff`: sha256 of the diff normalized to be independent of hunk
/// positions, `""` for an empty diff.
fn hash_diff(diff: &[u8]) -> Result<String, String> {
    let mut hash = sha2::Sha256::new();
    let mut written = 0usize;
    let mut pre: &[u8] = b"";
    let mut post: &[u8] = b"";
    let mut have_oids = false;
    let mut is_binary = false;
    for line in diff.split_inclusive(|&b| b == b'\n') {
        let mut write_fragment = false;
        if is_binary {
            if line.starts_with(b"diff ") {
                is_binary = false;
                have_oids = false;
                write_fragment = true;
            }
        } else if line.starts_with(b"diff ") {
            have_oids = false;
            write_fragment = true;
        } else if let Some(oids) = line.strip_prefix(b"index ") {
            let malformed = || format!("malformed index line {:?}", String::from_utf8_lossy(line));
            let sep = oids
                .windows(2)
                .position(|w| w == b"..")
                .ok_or_else(malformed)?;
            pre = &oids[..sep];
            let mut p = &oids[sep + 2..];
            if let Some(space) = p.iter().position(|&b| b == b' ') {
                p = &p[..space];
            }
            post = p.strip_suffix(b"\n").unwrap_or(p);
            have_oids = true;
        } else if line.starts_with(b"GIT binary patch") || line.starts_with(b"Binary files") {
            if !have_oids {
                return Err("binary diff without index line".into());
            }
            hash.update(pre);
            hash.update(post);
            written += pre.len() + post.len();
            is_binary = true;
        } else if !line.starts_with(b"@@ -") {
            write_fragment = true;
        }
        if write_fragment {
            hash.update(line);
            written += line.len();
        }
    }
    if written == 0 {
        return Ok(String::new());
    }
    Ok(hex::encode(hash.finalize()))
}

/// `DiffBlobs` with `raw_info`: feed the entries to `git diff-pairs`.
async fn diff_pairs(
    dir: &GitDir,
    req: &DiffBlobsRequest,
    opts: &[&str],
    tx: &Tx<DiffBlobsResponse>,
) -> Result<(), Status> {
    if !dir.exec.git.has_diff_pairs() {
        return Err(Status::failed_precondition(format!(
            "DiffBlobs with raw_info needs git 2.49 or newer (git-diff-pairs); have {}",
            dir.exec.git.version
        )));
    }
    let hex = object_hex_len(dir).await?;
    let mut raws = Vec::new();
    let mut input = Vec::new();
    for entry in &req.raw_info {
        let status = match gitaly_proto::changed_paths::Status::try_from(entry.status) {
            Ok(gitaly_proto::changed_paths::Status::Modified) => b'M',
            Ok(gitaly_proto::changed_paths::Status::Deleted) => b'D',
            Ok(gitaly_proto::changed_paths::Status::TypeChange) => b'T',
            Ok(gitaly_proto::changed_paths::Status::Copied) => b'C',
            Ok(gitaly_proto::changed_paths::Status::Renamed) => b'R',
            _ => b'A',
        };
        let mut raw = Raw {
            src_mode: entry.old_mode,
            dst_mode: entry.new_mode,
            src_oid: entry.old_blob_id.clone(),
            dst_oid: entry.new_blob_id.clone(),
            status,
            src_path: entry.path.clone(),
            ..Raw::default()
        };
        if !entry.old_path.is_empty() {
            raw.src_path = entry.old_path.clone();
            raw.dst_path = entry.path.clone();
        }
        input.extend(raw.to_bytes());
        raws.push(raw);
    }
    let mut args = vec![os("diff-pairs"), os("-z"), os(format!("--abbrev={hex}"))];
    args.extend(opts.iter().map(os));
    let mut proc = spawn_git(dir, args, Some(input))?;
    {
        let mut parser = PatchParser::new(&mut proc.stdout, raws, req.patch_bytes_limit, hex);
        while let Some(diff) = parser
            .next_diff()
            .await
            .map_err(|e| Status::new(e.code(), format!("parsing diff: {}", e.message())))?
        {
            send_blob_diff(diff, tx).await?;
        }
    }
    let exit = proc.wait().await?;
    if !exit.success() {
        return Err(Status::unknown(format!(
            "waiting for git-diff-pairs: {}",
            exit.describe()
        )));
    }
    Ok(())
}

const EMPTY_BLOB_SHA1: &str = "e69de29bb2d1d6434b8b29ae775ad8c2e48c5391";
const EMPTY_BLOB_SHA256: &str = "473a0f4c3be8a93681a267e3b1e9a7dcda1185436fe141f7749120a303721813";

struct BlobPair {
    left_oid: String,
    right_oid: String,
    left_rev: String,
    right_rev: String,
}

/// `DiffBlobs` with explicit blob pairs: one `git diff` per pair; an all-zero id stands for a
/// missing side and is diffed as the empty blob.
async fn diff_blob_pairs(
    dir: &GitDir,
    req: &DiffBlobsRequest,
    opts: &[&str],
    tx: &Tx<DiffBlobsResponse>,
) -> Result<(), Status> {
    if !dir.exec.git.has_diff_pairs() {
        return Err(Status::failed_precondition(format!(
            "DiffBlobs with raw_info needs git 2.49 or newer (git-diff-pairs); have {}",
            dir.exec.git.version
        )));
    }
    let hex = object_hex_len(dir).await?;
    let zero = "0".repeat(hex);
    let empty_blob = if hex == 64 {
        EMPTY_BLOB_SHA256
    } else {
        EMPTY_BLOB_SHA1
    };

    let mut cat = CatFile::spawn(dir)?;
    let mut pairs = Vec::new();
    for pair in &req.blob_pairs {
        let left_rev = String::from_utf8_lossy(&pair.left_blob).into_owned();
        let right_rev = String::from_utf8_lossy(&pair.right_blob).into_owned();
        let mut bp = BlobPair {
            left_oid: zero.clone(),
            right_oid: zero.clone(),
            left_rev,
            right_rev,
        };
        if bp.left_rev != zero {
            bp.left_oid = blob_info(&mut cat, hex, &pair.left_blob)
                .await
                .map_err(|e| Status::invalid_argument(format!("getting left blob info: {e}")))?;
        }
        if bp.right_rev != zero {
            bp.right_oid = blob_info(&mut cat, hex, &pair.right_blob)
                .await
                .map_err(|e| Status::invalid_argument(format!("getting right blob info: {e}")))?;
        }
        if bp.left_oid == bp.right_oid {
            return Err(Status::invalid_argument(
                "left and right blob revisions resolve to same OID",
            ));
        }
        pairs.push(bp);
    }
    drop(cat);

    // The empty blob may not exist in the repository: write it into a temporary object
    // directory that borrows everything else through alternates.
    let needs_empty = pairs
        .iter()
        .any(|p| p.left_rev == zero || p.right_rev == zero);
    let scratch = if needs_empty {
        Some(EmptyBlobObjects::new(dir).await?)
    } else {
        None
    };

    let mut limits = Limits::default();
    if req.patch_bytes_limit > 0 {
        limits.enforce_limits = true;
        limits.patch_limits_only = true;
        limits.max_patch_bytes = req.patch_bytes_limit.into();
    }

    for pair in pairs {
        let left = if pair.left_rev == zero {
            empty_blob
        } else {
            pair.left_rev.as_str()
        };
        let right = if pair.right_rev == zero {
            empty_blob
        } else {
            pair.right_rev.as_str()
        };
        let diff = if left == pair.right_oid || right == pair.left_oid {
            Diff {
                from_id: pair.left_oid.clone(),
                to_id: pair.right_oid.clone(),
                ..Diff::default()
            }
        } else {
            let mut args = vec![
                os("-c"),
                os("diff.noprefix=false"),
                os("diff"),
                os("--patch-with-raw"),
                os(format!("--abbrev={hex}")),
            ];
            args.extend(opts.iter().map(os));
            args.push(os(left));
            args.push(os(right));
            let cmd = match &scratch {
                Some(s) => s.command(dir, args),
                None => git::command(dir, args),
            };
            let mut proc = spawn_command(cmd, None)?;
            let diff = {
                let mut parser = Parser::new(hex, &mut proc.stdout, limits.clone()).await?;
                parser.next_diff().await?
            };
            let exit = proc.wait().await?;
            let Some(mut diff) = diff else {
                return Err(Status::internal(
                    "generating diff: diff parser finished unexpectedly",
                ));
            };
            if !exit.success() {
                return Err(Status::internal(format!(
                    "generating diff: waiting for git-diff: {}",
                    exit.describe()
                )));
            }
            if pair.left_oid == zero {
                diff.from_id = zero.clone();
            }
            if pair.right_oid == zero {
                diff.to_id = zero.clone();
            }
            diff
        };
        send_blob_diff(diff, tx).await?;
    }
    Ok(())
}

async fn blob_info(cat: &mut CatFile, hex: usize, rev: &[u8]) -> Result<String, String> {
    if rev.contains(&b':') {
        stream::validate_revision(rev, false, true)
            .map_err(|e| format!("validating path-scoped revision: {e}"))?;
    } else if rev.len() != hex || !rev.iter().all(u8::is_ascii_hexdigit) {
        return Err(format!(
            "validating blob ID: invalid object ID: {:?}",
            String::from_utf8_lossy(rev)
        ));
    }
    let info = cat
        .info(rev)
        .await
        .map_err(|e| e.message().to_owned())?
        .ok_or_else(|| "getting revision info: object not found".to_owned())?;
    if info.kind != "blob" {
        return Err("revision is not blob".into());
    }
    Ok(info.oid)
}

/// A temporary object directory holding only the empty blob, with the repository's (or
/// quarantine's) objects as its alternate.
struct EmptyBlobObjects {
    _tmp: tempfile::TempDir,
    objects: std::path::PathBuf,
}

impl EmptyBlobObjects {
    async fn new(dir: &GitDir) -> Result<Self, Status> {
        let tmp = dir
            .exec
            .tempdir("walgit-gitaly-diff-blobs-")
            .map_err(|e| Status::internal(format!("creating object directory: {e}")))?;
        let objects = tmp.path().join("objects");
        tokio::fs::create_dir(&objects)
            .await
            .map_err(|e| Status::internal(format!("creating object directory: {e}")))?;
        let this = Self { _tmp: tmp, objects };
        let mut cmd = this.command(dir, ["hash-object", "-w", "--stdin"]);
        cmd.stdin(std::process::Stdio::null());
        let out = cmd
            .output()
            .await
            .map_err(|e| Status::internal(format!("writing empty blob: {e}")))?;
        if !out.status.success() {
            return Err(Status::internal(format!(
                "writing empty blob: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            )));
        }
        Ok(this)
    }

    fn command<I, S>(&self, dir: &GitDir, args: I) -> tokio::process::Command
    where
        I: IntoIterator<Item = S>,
        S: AsRef<std::ffi::OsStr>,
    {
        let alternate = dir
            .object_dir
            .clone()
            .unwrap_or_else(|| dir.path.join("objects"));
        let mut cmd = git::command(
            &GitDir {
                path: dir.path.clone(),
                object_dir: Some(self.objects.clone()),
                exec: dir.exec.clone(),
                live_packs: dir.live_packs.clone(),
            },
            args,
        );
        cmd.env("GIT_ALTERNATE_OBJECT_DIRECTORIES", alternate);
        cmd
    }
}

/// One blob diff as `DiffBlobsResponse` messages, the patch split into 5 KiB pieces.
async fn send_blob_diff(diff: Diff, tx: &Tx<DiffBlobsResponse>) -> Result<(), Status> {
    let mut response = DiffBlobsResponse {
        left_blob_id: diff.from_id,
        right_blob_id: diff.to_id,
        binary: diff.binary,
        over_patch_bytes_limit: diff.too_large,
        patch_size: diff.patch_size,
        lines_added: diff.lines_added,
        lines_removed: diff.lines_removed,
        ..Default::default()
    };
    let mut patch = diff.patch;
    loop {
        if patch.len() > MSG_SIZE_THRESHOLD {
            let rest = patch.split_off(MSG_SIZE_THRESHOLD);
            response.patch = std::mem::replace(&mut patch, rest);
        } else {
            response.patch = std::mem::take(&mut patch);
            response.status = diff_blobs_response::Status::EndOfPatch as i32;
        }
        tx.send(std::mem::take(&mut response)).await?;
        if patch.is_empty() {
            return Ok(());
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn hash_diff_ignores_hunk_positions() {
        let a = b"diff --git a/x b/x\nindex 1..2 100644\n--- a/x\n+++ b/x\n@@ -1 +1 @@\n-a\n+b\n";
        let b = b"diff --git a/x b/x\nindex 1..2 100644\n--- a/x\n+++ b/x\n@@ -7 +7 @@\n-a\n+b\n";
        assert_eq!(hash_diff(a).unwrap(), hash_diff(b).unwrap());
        assert_eq!(hash_diff(b"").unwrap(), "");
        assert!(hash_diff(b"Binary files a/x and b/x differ\n").is_err());
    }
}
