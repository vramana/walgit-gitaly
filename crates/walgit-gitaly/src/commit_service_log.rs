//! CommitService RPCs about commits and history: FindCommit(s), ListCommits, ListAllCommits,
//! CommitsByMessage, counts, ancestry, batch lookups, messages and signatures.

use std::ffi::OsString;

use gitaly_proto::*;
use tokio::io::AsyncBufReadExt;
use tonic::codegen::BoxStream;
use tonic::{Code, Request, Response, Status, Streaming};

use crate::commit_service_parse::{CatFile, parse_commit, parse_signed_commit, parse_trailers};
use crate::commit_service_util::{
    Chunker, RevOpts, STREAM_CHUNK, Spawned, Tx, check_revision, default_branch, detailed,
    global_args, stream_read, validate_revision,
};
use crate::git::{self, GitDir};
use crate::state::AppState;

type Stream<T> = Result<Response<BoxStream<T>>, Status>;

fn os(b: &[u8]) -> OsString {
    git::os_str(b).to_owned()
}

fn timestamp_arg(flag: &str, ts: &prost_types::Timestamp) -> OsString {
    format!("--{flag}=@{} +0000", ts.seconds).into()
}

/// `git show --format=%(trailers:unfold,separator=%x00)` (`catfile.GetCommitWithTrailers`).
async fn trailers_for(dir: &GitDir, oid: &str) -> Result<Vec<CommitTrailer>, Status> {
    let out = git::run(
        dir,
        [
            "show",
            "--format=%(trailers:unfold,separator=%x00)",
            "--no-patch",
            oid,
        ],
    )
    .await?;
    let line = out.split(|&b| b == b'\n').next().unwrap_or_default();
    Ok(parse_trailers(line))
}

pub async fn find_commit(
    state: &AppState,
    req: FindCommitRequest,
) -> Result<FindCommitResponse, Status> {
    let r = state.resolve(req.repository.as_ref())?;
    check_revision(&req.revision, RevOpts::default())?;
    let open = r.open().await?;
    open.read(|dir| async move {
        let mut cat = CatFile::new(&dir).await?;
        let Some(mut commit) = cat.commit(&req.revision).await? else {
            return Ok(FindCommitResponse::default());
        };
        if req.trailers {
            commit.trailers = trailers_for(&dir, &commit.id).await?;
        }
        Ok(FindCommitResponse {
            commit: Some(commit),
        })
    })
    .await
}

pub async fn commit_is_ancestor(
    state: &AppState,
    req: CommitIsAncestorRequest,
) -> Result<CommitIsAncestorResponse, Status> {
    let r = state.resolve(req.repository.as_ref())?;
    if req.ancestor_id.is_empty() {
        return Err(Status::invalid_argument("empty ancestor sha"));
    }
    if req.child_id.is_empty() {
        return Err(Status::invalid_argument("empty child sha"));
    }
    let open = r.open().await?;
    open.read(|dir| async move {
        let out = git::run_raw(
            &dir,
            [
                "merge-base",
                "--is-ancestor",
                req.ancestor_id.as_str(),
                req.child_id.as_str(),
            ],
            None,
        )
        .await?;
        Ok(CommitIsAncestorResponse {
            value: out.success(),
        })
    })
    .await
}

pub async fn count_commits(
    state: &AppState,
    req: CountCommitsRequest,
) -> Result<CountCommitsResponse, Status> {
    let r = state.resolve(req.repository.as_ref())?;
    #[allow(deprecated)]
    let (revision, all) = (req.revision.clone(), req.all);
    if req.revisions.is_empty() {
        check_revision(
            &revision,
            RevOpts {
                allow_empty: true,
                ..RevOpts::default()
            },
        )?;
        if revision.is_empty() && !all {
            return Err(Status::invalid_argument("empty Revision and false All"));
        }
    } else {
        for rev in &req.revisions {
            validate_revision(
                rev,
                RevOpts {
                    pseudo: true,
                    ..RevOpts::default()
                },
            )
            .map_err(|e| Status::invalid_argument(format!("invalid revision: {e}")))?;
        }
    }
    let mut args = global_args(req.global_options.as_ref());
    args.push("rev-list".into());
    args.push("--count".into());
    if let Some(before) = &req.before {
        args.push(timestamp_arg("before", before));
    }
    if let Some(after) = &req.after {
        args.push(timestamp_arg("after", after));
    }
    if req.max_count != 0 {
        args.push(format!("--max-count={}", req.max_count).into());
    }
    if req.first_parent {
        args.push("--first-parent".into());
    }
    if !req.revisions.is_empty() {
        args.extend(req.revisions.iter().map(|r| os(r)));
    } else if all && revision.is_empty() {
        args.push("--all".into());
    } else {
        args.push(os(&revision));
    }
    if !req.path.is_empty() {
        args.push("--".into());
        args.push(os(&req.path));
    }
    let open = r.open().await?;
    open.read(|dir| async move {
        let out = git::run_raw(&dir, &args, None).await?;
        if !out.success() {
            return Ok(CountCommitsResponse { count: 0 });
        }
        let count = out
            .stdout_str()
            .trim()
            .parse::<i64>()
            .map_err(|e| Status::internal(format!("parse count: {e}")))?;
        Ok(CountCommitsResponse {
            count: i32::try_from(count).unwrap_or(i32::MAX),
        })
    })
    .await
}

pub async fn count_diverging_commits(
    state: &AppState,
    req: CountDivergingCommitsRequest,
) -> Result<CountDivergingCommitsResponse, Status> {
    if req.from.is_empty() || req.to.is_empty() {
        return Err(Status::invalid_argument("from and to are both required"));
    }
    let r = state.resolve(req.repository.as_ref())?;
    let open = r.open().await?;
    open.read(|dir| async move {
        let mut range = req.from.clone();
        range.extend_from_slice(b"...");
        range.extend_from_slice(&req.to);
        let mut args: Vec<OsString> =
            vec!["rev-list".into(), "--count".into(), "--left-right".into()];
        if req.max_count != 0 {
            args.push(format!("--max-count={}", req.max_count).into());
        }
        args.push(os(&range));
        args.push("--".into());
        let out = git::run_raw(&dir, &args, None).await?;
        if !out.success() {
            return Err(Status::internal(format!(
                "git rev-list error: {}",
                out.stderr_str()
            )));
        }
        let text = out.stdout_str();
        let counts: Vec<&str> = text.split_whitespace().collect();
        let [left, right] = counts[..] else {
            return Err(Status::internal(format!(
                "invalid output from git rev-list --left-right: {text}"
            )));
        };
        let parse = |s: &str| {
            s.parse::<i32>()
                .map_err(|_| Status::internal(format!("invalid count value: {s}")))
        };
        Ok(CountDivergingCommitsResponse {
            left_count: parse(left)?,
            right_count: parse(right)?,
        })
    })
    .await
}

/// Read commit ids line by line from `spawned` and stream the parsed commits in chunks.
async fn stream_log_commits<T>(
    dir: &GitDir,
    mut spawned: Spawned,
    tx: &Tx<T>,
    wrap: impl Fn(Vec<GitCommit>) -> T,
) -> Result<(), Status> {
    let mut cat = CatFile::new(dir).await?;
    let mut chunker = Chunker::new();
    let mut line = Vec::new();
    loop {
        line.clear();
        let n = spawned
            .stdout
            .read_until(b'\n', &mut line)
            .await
            .map_err(|e| Status::internal(format!("reading git log: {e}")))?;
        if n == 0 {
            break;
        }
        let oid = line.trim_ascii();
        if oid.is_empty() {
            continue;
        }
        let commit = cat.commit(oid).await?.ok_or_else(|| {
            Status::internal(format!(
                "could not retrieve commit {:?}",
                String::from_utf8_lossy(oid)
            ))
        })?;
        if let Some(batch) = chunker.push(commit) {
            tx.send(wrap(batch)).await?;
        }
    }
    if let Some(batch) = chunker.flush() {
        tx.send(wrap(batch)).await?;
    }
    // git-log errors are ignored, like Gitaly's sendCommits.
    let _ = spawned.wait().await;
    Ok(())
}

pub async fn commits_by_message(
    state: &AppState,
    req: CommitsByMessageRequest,
) -> Stream<CommitsByMessageResponse> {
    let r = state.resolve(req.repository.as_ref())?;
    check_revision(
        &req.revision,
        RevOpts {
            allow_empty: true,
            ..RevOpts::default()
        },
    )?;
    if req.query.is_empty() {
        return Err(Status::invalid_argument("empty Query"));
    }
    let open = r.open().await?;
    Ok(stream_read(open, move |dir, tx| async move {
        let revision = if req.revision.is_empty() {
            default_branch(&dir).await?.unwrap_or_default().into_bytes()
        } else {
            req.revision.clone()
        };
        let mut args = global_args(req.global_options.as_ref());
        args.push("log".into());
        args.push("--pretty=%H".into());
        args.push(format!("--grep={}", req.query).into());
        args.push("--regexp-ignore-case".into());
        if req.offset > 0 {
            args.push(format!("--skip={}", req.offset).into());
        }
        if req.limit > 0 {
            args.push(format!("--max-count={}", req.limit).into());
        }
        args.push(os(&revision));
        args.push("--".into());
        if !req.path.is_empty() {
            args.push(os(&req.path));
        }
        let spawned = Spawned::new(&dir, &args, None)?;
        stream_log_commits(&dir, spawned, &tx, |commits| CommitsByMessageResponse {
            commits,
        })
        .await
    }))
}

/// Parse `git log --shortstat` stat lines (`find_commits.go` `parseStat`).
fn parse_stat(line: &str) -> Result<CommitStatInfo, Status> {
    let mut info = CommitStatInfo::default();
    let mut found_files = false;
    for part in line.split(',') {
        let mut words = part.split_whitespace();
        let (Some(n), Some(what)) = (words.next(), words.next()) else {
            continue;
        };
        let Ok(n) = n.parse::<i32>() else {
            continue;
        };
        if what.starts_with("file") {
            info.changed_files = n;
            found_files = true;
        } else if what.starts_with("insertion") {
            info.additions = n;
        } else if what.starts_with("deletion") {
            info.deletions = n;
        }
    }
    if !found_files {
        return Err(Status::internal(format!(
            "unexpected stats format: {line:?}"
        )));
    }
    Ok(info)
}

/// `%D` decorations → ref names (`find_commits.go` `parseRefs`).
fn parse_refs(line: &str) -> Vec<Vec<u8>> {
    let mut refs = Vec::new();
    for r in line.split(", ") {
        if r.is_empty() {
            continue;
        }
        let r = r.strip_prefix("tag: ").unwrap_or(r);
        if let Some((left, right)) = r.split_once(" -> ") {
            refs.push(left.as_bytes().to_vec());
            refs.push(right.as_bytes().to_vec());
        } else {
            refs.push(r.as_bytes().to_vec());
        }
    }
    refs
}

/// FindCommits error mapping (`wrapGitLogCmdError`).
fn find_commits_error(stderr: &str) -> Status {
    let ambiguous = stderr.contains("fatal: ambiguous argument '")
        && stderr.contains("': unknown revision or path not in the working tree.");
    let bad_object = stderr.contains("fatal: bad object ");
    let bad_revision = stderr.starts_with("fatal: bad revision '")
        && stderr.ends_with("'\n")
        && stderr.matches('\n').count() == 1;
    let invalid_range = stderr.contains("fatal: Invalid revision range ");
    if ambiguous || bad_object || bad_revision || invalid_range {
        detailed(
            Code::NotFound,
            "commits not found",
            "gitaly.FindCommitsError",
            &FindCommitsError::default(),
        )
    } else {
        Status::internal(format!("listing commits failed: {}", stderr.trim()))
    }
}

pub async fn find_commits(
    state: &AppState,
    req: FindCommitsRequest,
) -> Stream<FindCommitsResponse> {
    let r = state.resolve(req.repository.as_ref())?;
    check_revision(
        &req.revision,
        RevOpts {
            allow_empty: true,
            ..RevOpts::default()
        },
    )?;
    if req.paths.iter().any(Vec::is_empty) {
        return Err(Status::invalid_argument("path is empty string"));
    }
    let open = r.open().await?;
    Ok(stream_read(open, move |dir, tx| async move {
        let mut req = req;
        let mut has_revision = !req.revision.is_empty();
        if !has_revision && !req.all {
            req.revision = default_branch(&dir).await?.unwrap_or_default().into_bytes();
            has_revision = true;
        }
        let manual_offset = req.follow && req.offset > 0;
        let shortstat = req.include_shortstat;
        let refs = !req.include_referenced_by.is_empty();

        let mut format = if shortstat {
            "--format=%x01%H"
        } else {
            "--format=%H"
        }
        .to_owned();
        if req.trailers {
            format.push_str("%x00%(trailers:unfold,separator=%x00)");
        }
        if refs {
            format.push_str("%x02%D");
        }
        let mut args = global_args(req.global_options.as_ref());
        args.push("log".into());
        args.push(format.into());
        if req.offset > 0 && !manual_offset {
            args.push(format!("--skip={}", req.offset).into());
        }
        let limit = if manual_offset {
            req.limit + req.offset
        } else {
            req.limit
        };
        args.push(format!("--max-count={limit}").into());
        if req.follow && !req.paths.is_empty() {
            args.push("--follow".into());
        }
        if !req.author.is_empty() {
            let mut a = b"--author=".to_vec();
            a.extend_from_slice(&req.author);
            args.push(os(&a));
        }
        if req.skip_merges {
            args.push("--no-merges".into());
        }
        if let Some(before) = &req.before {
            args.push(timestamp_arg("before", before));
        }
        if let Some(after) = &req.after {
            args.push(timestamp_arg("after", after));
        }
        if req.all {
            args.push("--all".into());
            args.push("--reverse".into());
        }
        if req.first_parent {
            args.push("--first-parent".into());
        }
        if req.order == find_commits_request::Order::Topo as i32 {
            args.push("--topo-order".into());
        }
        if shortstat {
            args.push("--shortstat".into());
        }
        if refs {
            args.push("--decorate=full".into());
            for pattern in &req.include_referenced_by {
                let mut a = b"--decorate-refs=".to_vec();
                a.extend_from_slice(pattern);
                args.push(os(&a));
            }
        }
        if !req.message_regex.is_empty() {
            args.push("--grep".into());
            args.push(req.message_regex.clone().into());
            args.push("--regexp-ignore-case".into());
        }
        if has_revision && !(req.all && req.revision.is_empty()) {
            args.push(os(&req.revision));
        }
        args.push("--".into());
        args.extend(req.paths.iter().map(|p| os(p)));

        let out = git::run_raw(&dir, &args, None).await?;
        if !out.success() {
            return Err(find_commits_error(&String::from_utf8_lossy(&out.stderr)));
        }
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        let records: Vec<&str> = if shortstat {
            stdout.split('\x01').filter(|s| !s.is_empty()).collect()
        } else {
            stdout.split('\n').filter(|s| !s.is_empty()).collect()
        };
        let skip = if manual_offset {
            req.offset as usize
        } else {
            0
        };

        let mut cat = CatFile::new(&dir).await?;
        let mut chunker = Chunker::new();
        for record in records.into_iter().skip(skip) {
            let mut rest = record.trim();
            let mut stats = None;
            if shortstat {
                let (head, tail) = rest
                    .split_once('\n')
                    .map_or((rest, None), |(h, t)| (h, Some(t)));
                rest = head;
                stats = tail;
            }
            let mut decorations = None;
            if refs {
                let (head, tail) = rest
                    .split_once('\x02')
                    .map_or((rest, None), |(h, t)| (h, Some(t)));
                rest = head;
                decorations = tail;
            }
            let mut trailers = None;
            if req.trailers {
                let (head, tail) = rest
                    .split_once('\0')
                    .map_or((rest, None), |(h, t)| (h, Some(t)));
                rest = head;
                trailers = tail;
            }
            let mut commit = cat.commit(rest.as_bytes()).await?.ok_or_else(|| {
                Status::internal(format!("cat-file get commit {rest:?}: object not found"))
            })?;
            if let Some(d) = decorations {
                commit.referenced_by = parse_refs(d);
            }
            if let Some(t) = trailers {
                commit.trailers = parse_trailers(t.as_bytes());
            }
            if let Some(s) = stats {
                commit.short_stats = Some(parse_stat(s)?);
            }
            if let Some(batch) = chunker.push(commit) {
                tx.send(FindCommitsResponse { commits: batch }).await?;
            }
        }
        if let Some(batch) = chunker.flush() {
            tx.send(FindCommitsResponse { commits: batch }).await?;
        }
        Ok(())
    }))
}

fn encode_list_commits_token(oid: &str) -> String {
    let json = serde_json::json!({ "commit_id": oid }).to_string();
    base64_encode(json.as_bytes())
}

fn decode_list_commits_token(token: &str) -> String {
    base64_decode(token)
        .and_then(|raw| serde_json::from_slice::<serde_json::Value>(&raw).ok())
        .and_then(|v| v.get("commit_id")?.as_str().map(str::to_owned))
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| token.to_owned())
}

pub async fn list_commits(
    state: &AppState,
    req: ListCommitsRequest,
) -> Stream<ListCommitsResponse> {
    let r = state.resolve(req.repository.as_ref())?;
    if req.revisions.is_empty() {
        return Err(Status::invalid_argument("missing revisions"));
    }
    for rev in &req.revisions {
        validate_revision(
            rev.as_bytes(),
            RevOpts {
                pseudo: true,
                ..RevOpts::default()
            },
        )
        .map_err(|e| Status::invalid_argument(format!("invalid revision: {e}")))?;
    }
    if req.follow {
        if req.paths.len() != 1 {
            return Err(Status::invalid_argument("follow requires exactly one path"));
        }
        if req.reverse {
            return Err(Status::invalid_argument(
                "follow is incompatible with reverse",
            ));
        }
        if req.skip > 0 {
            return Err(Status::invalid_argument("follow is incompatible with skip"));
        }
    }
    let open = r.open().await?;
    Ok(stream_read(open, move |dir, tx| async move {
        let mut args = global_args(req.global_options.as_ref());
        args.push(if req.follow { "log" } else { "rev-list" }.into());
        args.push("--stdin".into());
        if req.follow {
            args.push("--follow".into());
        }
        if req.trailers {
            args.push("--format=%H%x00%(trailers:unfold,separator=%x00)".into());
            if !req.follow {
                args.push("--no-commit-header".into());
            }
        } else if req.follow {
            args.push("--format=%H".into());
        }
        match list_commits_request::Order::try_from(req.order) {
            Ok(list_commits_request::Order::Topo) => args.push("--topo-order".into()),
            Ok(list_commits_request::Order::Date) => args.push("--date-order".into()),
            _ => {}
        }
        if req.reverse {
            args.push("--reverse".into());
        }
        if req.max_parents > 0 {
            args.push(format!("--max-parents={}", req.max_parents).into());
        }
        if req.disable_walk {
            args.push("--no-walk".into());
        }
        if req.first_parent {
            args.push("--first-parent".into());
        }
        if let Some(before) = &req.before {
            args.push(timestamp_arg("before", before));
        }
        if let Some(after) = &req.after {
            args.push(timestamp_arg("after", after));
        }
        if !req.author.is_empty() {
            let mut a = b"--author=".to_vec();
            a.extend_from_slice(&req.author);
            args.push(os(&a));
        }
        if req.ignore_case {
            args.push("--regexp-ignore-case".into());
        }
        for pattern in &req.commit_message_patterns {
            let mut a = b"--grep=".to_vec();
            a.extend_from_slice(pattern);
            args.push(os(&a));
        }
        if req.skip > 0 {
            args.push(format!("--skip={}", req.skip).into());
        }
        let params = req.pagination_params.clone().unwrap_or_default();
        let token = params.page_token.clone();
        let limit = params.limit;
        if limit > 0 && token.is_empty() && !req.reverse {
            args.push(format!("--max-count={}", i64::from(limit) + 1).into());
        }
        args.push("--".into());
        args.extend(req.paths.iter().map(|p| os(p)));

        let stdin = req.revisions.join("\n").into_bytes();
        let mut spawned = Spawned::new(&dir, &args, Some(stdin))?;
        let mut cat = CatFile::new(&dir).await?;
        let mut chunker = Chunker::new();
        let mut waiting_for = (!token.is_empty()).then(|| decode_list_commits_token(&token));
        let mut count = 0i32;
        let mut last_id = String::new();
        let mut has_more = false;
        let mut line = Vec::new();
        loop {
            line.clear();
            let n = spawned
                .stdout
                .read_until(b'\n', &mut line)
                .await
                .map_err(|e| Status::internal(format!("reading rev-list: {e}")))?;
            if n == 0 {
                break;
            }
            let entry = line.strip_suffix(b"\n").unwrap_or(&line);
            if entry.is_empty() {
                continue;
            }
            let (oid, trailers) = if req.trailers {
                match entry.iter().position(|&b| b == 0) {
                    Some(i) => (&entry[..i], Some(&entry[i + 1..])),
                    None => (entry, None),
                }
            } else {
                (entry.split(|&b| b == b' ').next().unwrap_or(entry), None)
            };
            if let Some(wanted) = &waiting_for {
                if oid == wanted.as_bytes() {
                    waiting_for = None;
                }
                continue;
            }
            if limit > 0 && count >= limit {
                has_more = true;
                break;
            }
            let obj = cat.object(oid).await?.ok_or_else(|| {
                Status::internal(format!(
                    "iterating objects: object not found: {}",
                    String::from_utf8_lossy(oid)
                ))
            })?;
            let mut commit = parse_commit(&obj.info.oid, &obj.data)?;
            if req.trailers {
                commit.trailers = trailers.map(parse_trailers).unwrap_or_default();
            }
            last_id.clone_from(&commit.id);
            count += 1;
            if let Some(batch) = chunker.push(commit) {
                tx.send(ListCommitsResponse {
                    commits: batch,
                    pagination_cursor: None,
                })
                .await?;
            }
        }
        if !has_more {
            let (status, stderr) = spawned.wait().await?;
            if !status.success() {
                return Err(Status::internal(format!(
                    "iterating objects: rev-list pipeline command: {status}, stderr: {stderr:?}"
                )));
            }
        }
        let cursor = (has_more && !last_id.is_empty()).then(|| PaginationCursor {
            next_cursor: encode_list_commits_token(&last_id),
        });
        if let Some(batch) = chunker.flush() {
            tx.send(ListCommitsResponse {
                commits: batch,
                pagination_cursor: cursor,
            })
            .await?;
        }
        Ok(())
    }))
}

/// A view of a quarantine object directory without its alternates, so that
/// `--batch-all-objects` lists only the quarantined objects (Rails drops the alternates
/// from the request for exactly this purpose in `list_new_commits`).
fn quarantine_only_view(
    exec: &crate::exec::Exec,
    object_dir: &std::path::Path,
) -> Result<tempfile::TempDir, Status> {
    let view = exec
        .tempdir("walgit-gitaly-quarantine-view-")
        .map_err(|e| Status::internal(format!("quarantine view: {e}")))?;
    let entries = std::fs::read_dir(object_dir)
        .map_err(|e| Status::internal(format!("reading quarantine: {e}")))?;
    for entry in entries.flatten() {
        if entry.file_name() == "info" {
            continue;
        }
        std::os::unix::fs::symlink(entry.path(), view.path().join(entry.file_name()))
            .map_err(|e| Status::internal(format!("quarantine view: {e}")))?;
    }
    Ok(view)
}

pub async fn list_all_commits(
    state: &AppState,
    req: ListAllCommitsRequest,
) -> Stream<ListAllCommitsResponse> {
    let r = state.resolve(req.repository.as_ref())?;
    let quarantine_only = req
        .repository
        .as_ref()
        .is_some_and(|repo| repo.git_alternate_object_directories.is_empty());
    let open = r.open().await?;
    Ok(stream_read(open, move |dir, tx| async move {
        let mut _view = None;
        let dir = match (&dir.object_dir, quarantine_only) {
            (Some(objects), true) => {
                let view = quarantine_only_view(&dir.exec, objects)?;
                let d = GitDir {
                    path: dir.path.clone(),
                    object_dir: Some(view.path().to_path_buf()),
                    exec: dir.exec.clone(),
                    live_packs: dir.live_packs.clone(),
                };
                _view = Some(view);
                d
            }
            _ => dir,
        };
        let params = req.pagination_params.clone().unwrap_or_default();
        let mut waiting_for = (!params.page_token.is_empty()).then_some(params.page_token.clone());
        let limit = params.limit;
        let mut listing = Spawned::new(
            &dir,
            [
                "cat-file",
                "--batch-all-objects",
                "--batch-check=%(objectname) %(objecttype)",
                "--unordered",
            ],
            None,
        )?;
        let mut cat = CatFile::new(&dir).await?;
        let mut chunker = Chunker::new();
        let mut sent = 0i32;
        let mut line = String::new();
        loop {
            line.clear();
            let n = listing
                .stdout
                .read_line(&mut line)
                .await
                .map_err(|e| Status::internal(format!("listing objects: {e}")))?;
            if n == 0 {
                break;
            }
            let Some((oid, kind)) = line.trim_end().split_once(' ') else {
                continue;
            };
            if let Some(wanted) = &waiting_for {
                if oid == wanted {
                    waiting_for = None;
                }
                continue;
            }
            if kind != "commit" {
                continue;
            }
            if limit > 0 && sent >= limit {
                break;
            }
            let Some(obj) = cat.object(oid.as_bytes()).await? else {
                continue;
            };
            let commit = parse_commit(&obj.info.oid, &obj.data)
                .map_err(|e| Status::internal(format!("parsing commit: {}", e.message())))?;
            sent += 1;
            if let Some(batch) = chunker.push(commit) {
                tx.send(ListAllCommitsResponse { commits: batch }).await?;
            }
        }
        if let Some(batch) = chunker.flush() {
            tx.send(ListAllCommitsResponse { commits: batch }).await?;
        }
        Ok(())
    }))
}

pub async fn list_commits_by_oid(
    state: &AppState,
    req: ListCommitsByOidRequest,
) -> Stream<ListCommitsByOidResponse> {
    let open = state.open(req.repository.as_ref()).await?;
    Ok(stream_read(open, move |dir, tx| async move {
        let mut cat = CatFile::new(&dir).await?;
        let mut chunker = Chunker::new();
        for oid in &req.oid {
            let Some(commit) = cat.commit(oid.as_bytes()).await? else {
                continue;
            };
            if let Some(batch) = chunker.push(commit) {
                tx.send(ListCommitsByOidResponse { commits: batch }).await?;
            }
        }
        if let Some(batch) = chunker.flush() {
            tx.send(ListCommitsByOidResponse { commits: batch }).await?;
        }
        Ok(())
    }))
}

pub async fn list_commits_by_ref_name(
    state: &AppState,
    req: ListCommitsByRefNameRequest,
) -> Stream<ListCommitsByRefNameResponse> {
    let open = state.open(req.repository.as_ref()).await?;
    Ok(stream_read(open, move |dir, tx| async move {
        let mut cat = CatFile::new(&dir).await?;
        let mut chunker = Chunker::new();
        for name in &req.ref_names {
            let Some(commit) = cat.commit(name).await? else {
                continue;
            };
            let item = list_commits_by_ref_name_response::CommitForRef {
                commit: Some(commit),
                ref_name: name.clone(),
            };
            if let Some(batch) = chunker.push(item) {
                tx.send(ListCommitsByRefNameResponse { commit_refs: batch })
                    .await?;
            }
        }
        if let Some(batch) = chunker.flush() {
            tx.send(ListCommitsByRefNameResponse { commit_refs: batch })
                .await?;
        }
        Ok(())
    }))
}

/// Empty tree id for the object format of `oid` (SHA-1 or SHA-256).
fn empty_tree_for(oid: &str) -> &'static str {
    if oid.len() == 64 {
        "6ef19b41225c5369f1c104d45d8d85efa9b057b53b14b4b9b939dd74decc5321"
    } else {
        "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
    }
}

pub async fn commit_stats(
    state: &AppState,
    req: CommitStatsRequest,
) -> Result<CommitStatsResponse, Status> {
    let r = state.resolve(req.repository.as_ref())?;
    check_revision(&req.revision, RevOpts::default())?;
    let open = r.open().await?;
    open.read(|dir| async move {
        let mut cat = CatFile::new(&dir).await?;
        let commit = cat
            .commit(&req.revision)
            .await?
            .ok_or_else(|| Status::internal("object not found"))?;
        let parent = if commit.parent_ids.is_empty() {
            empty_tree_for(&commit.id).to_owned()
        } else {
            format!("{}^", commit.id)
        };
        let out = git::run(
            &dir,
            ["diff", "--numstat", parent.as_str(), commit.id.as_str()],
        )
        .await?;
        let (mut added, mut deleted, mut files) = (0i32, 0i32, 0i32);
        for line in String::from_utf8_lossy(&out).lines() {
            let fields: Vec<&str> = line.splitn(3, '\t').collect();
            if fields.len() != 3 {
                return Err(Status::internal(format!("invalid numstat line {line:?}")));
            }
            files += 1;
            if fields[0] == "-" && fields[1] == "-" {
                continue;
            }
            let num = |s: &str| {
                s.parse::<i32>()
                    .map_err(|e| Status::internal(format!("invalid numstat line {line:?}: {e}")))
            };
            added += num(fields[0])?;
            deleted += num(fields[1])?;
        }
        Ok(CommitStatsResponse {
            oid: commit.id,
            additions: added,
            deletions: deleted,
            files,
        })
    })
    .await
}

pub async fn get_commit_messages(
    state: &AppState,
    req: GetCommitMessagesRequest,
) -> Stream<GetCommitMessagesResponse> {
    let open = state.open(req.repository.as_ref()).await?;
    Ok(stream_read(open, move |dir, tx| async move {
        let mut cat = CatFile::new(&dir).await?;
        for id in &req.commit_ids {
            let obj = cat.commit_object(id.as_bytes()).await?.ok_or_else(|| {
                Status::internal("failed to get commit message: object not found")
            })?;
            let body = obj
                .data
                .windows(2)
                .position(|w| w == b"\n\n")
                .map_or(&[][..], |i| &obj.data[i + 2..]);
            tx.send(GetCommitMessagesResponse {
                commit_id: id.clone(),
                message: Vec::new(),
            })
            .await?;
            for chunk in body.chunks(STREAM_CHUNK) {
                tx.send(GetCommitMessagesResponse {
                    commit_id: String::new(),
                    message: chunk.to_vec(),
                })
                .await?;
            }
        }
        Ok(())
    }))
}

async fn object_hex_len(dir: &GitDir) -> Result<usize, Status> {
    let format = git::run(dir, ["rev-parse", "--show-object-format"]).await?;
    Ok(if String::from_utf8_lossy(&format).trim() == "sha256" {
        64
    } else {
        40
    })
}

pub async fn get_commit_signatures(
    state: &AppState,
    req: GetCommitSignaturesRequest,
) -> Stream<GetCommitSignaturesResponse> {
    let open = state.open(req.repository.as_ref()).await?;
    let open_for_check = open.clone();
    let hex_len = open_for_check
        .read_refs(|dir| async move { object_hex_len(&dir).await })
        .await?;
    if req.commit_ids.is_empty() {
        return Err(Status::invalid_argument("empty CommitIds"));
    }
    for id in &req.commit_ids {
        if id.len() != hex_len {
            return Err(Status::invalid_argument(format!(
                "invalid object ID: {id:?}, expected length {hex_len}, got {}",
                id.len()
            )));
        }
        if !id.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(Status::invalid_argument(format!(
                "invalid object ID: {id:?}, invalid hex"
            )));
        }
    }
    Ok(stream_read(open, move |dir, tx| async move {
        let mut cat = CatFile::new(&dir).await?;
        for id in &req.commit_ids {
            let Some(obj) = cat.commit_object(id.as_bytes()).await? else {
                continue;
            };
            let signed = parse_signed_commit(&obj.info.oid, &obj.data);
            let Some(signature) = signed.signatures.first().filter(|s| !s.is_empty()) else {
                continue;
            };
            tx.send(GetCommitSignaturesResponse {
                commit_id: signed.commit.id.clone(),
                signature: signature.clone(),
                signed_text: Vec::new(),
                signer: get_commit_signatures_response::Signer::User as i32,
                author: signed.commit.author.clone(),
                committer: signed.commit.committer.clone(),
            })
            .await?;
            for chunk in signed.payload.chunks(STREAM_CHUNK) {
                tx.send(GetCommitSignaturesResponse {
                    signed_text: chunk.to_vec(),
                    ..GetCommitSignaturesResponse::default()
                })
                .await?;
            }
        }
        Ok(())
    }))
}

pub async fn filter_shas_with_signatures(
    state: &AppState,
    request: Request<Streaming<FilterShasWithSignaturesRequest>>,
) -> Stream<FilterShasWithSignaturesResponse> {
    let mut stream = request.into_inner();
    let first = stream
        .message()
        .await?
        .ok_or_else(|| Status::invalid_argument("empty request stream"))?;
    let open = state.open(first.repository.as_ref()).await?;
    Ok(stream_read(open, move |dir, tx| async move {
        let mut cat = CatFile::new(&dir).await?;
        let mut request = first;
        loop {
            let mut shas = Vec::new();
            for sha in request.shas {
                let Some(commit) = cat.commit(&sha).await? else {
                    continue;
                };
                if commit.signature_type != SignatureType::None as i32 {
                    shas.push(sha);
                }
            }
            tx.send(FilterShasWithSignaturesResponse { shas }).await?;
            match stream.message().await? {
                Some(next) => request = next,
                None => return Ok(()),
            }
        }
    }))
}

pub async fn check_objects_exist(
    state: &AppState,
    request: Request<Streaming<CheckObjectsExistRequest>>,
) -> Stream<CheckObjectsExistResponse> {
    let mut stream = request.into_inner();
    let first = stream
        .message()
        .await
        .map_err(|e| Status::internal(format!("receiving initial request: {}", e.message())))?
        .ok_or_else(|| Status::invalid_argument("empty request stream"))?;
    let open = state.open(first.repository.as_ref()).await?;
    Ok(stream_read(open, move |dir, tx| async move {
        let mut cat = CatFile::new(&dir).await?;
        let mut chunker = Chunker::new();
        let mut request = first;
        loop {
            for rev in &request.revisions {
                validate_revision(
                    rev,
                    RevOpts {
                        path_scoped: true,
                        ..RevOpts::default()
                    },
                )
                .map_err(|e| Status::invalid_argument(format!("invalid revision: {e}")))?;
            }
            for rev in request.revisions {
                let exists = cat.info(&rev).await?.is_some();
                let item = check_objects_exist_response::RevisionExistence { name: rev, exists };
                if let Some(batch) = chunker.push(item) {
                    tx.send(CheckObjectsExistResponse { revisions: batch })
                        .await?;
                }
            }
            match stream
                .message()
                .await
                .map_err(|e| Status::internal(format!("receiving request: {}", e.message())))?
            {
                Some(next) => request = next,
                None => break,
            }
        }
        if let Some(batch) = chunker.flush() {
            tx.send(CheckObjectsExistResponse { revisions: batch })
                .await?;
        }
        Ok(())
    }))
}

const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Standard base64 with padding (Go's `base64.StdEncoding`).
pub(crate) fn base64_encode(input: &[u8]) -> String {
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b = [
            chunk[0],
            chunk.get(1).copied().unwrap_or(0),
            chunk.get(2).copied().unwrap_or(0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(char::from(B64[((n >> (18 - 6 * i)) & 63) as usize]));
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// Strict standard base64 decoding; `None` when the input is not valid base64.
pub(crate) fn base64_decode(input: &str) -> Option<Vec<u8>> {
    let bytes = input.as_bytes();
    if bytes.is_empty() || !bytes.len().is_multiple_of(4) {
        return None;
    }
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    for (ci, chunk) in bytes.chunks(4).enumerate() {
        let last = ci == bytes.len() / 4 - 1;
        let mut n = 0u32;
        let mut pad = 0;
        for (i, &c) in chunk.iter().enumerate() {
            let v = if c == b'=' {
                if !last || i < 2 {
                    return None;
                }
                pad += 1;
                0
            } else {
                if pad > 0 {
                    return None;
                }
                B64.iter().position(|&x| x == c)? as u32
            };
            n = (n << 6) | v;
        }
        let decoded = [(n >> 16) as u8, (n >> 8) as u8, n as u8];
        out.extend_from_slice(&decoded[..3 - pad]);
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_roundtrip() {
        for s in ["", "a", "ab", "abc", "{\"commit_id\":\"abc\"}"] {
            let enc = base64_encode(s.as_bytes());
            if !s.is_empty() {
                assert_eq!(base64_decode(&enc).as_deref(), Some(s.as_bytes()));
            }
        }
        assert_eq!(base64_encode(b"ab"), "YWI=");
        assert!(base64_decode("not base64!").is_none());
    }

    #[test]
    fn stats_and_refs() {
        let s = parse_stat(" 2 files changed, 3 insertions(+), 1 deletion(-)").unwrap_or_default();
        assert_eq!((s.changed_files, s.additions, s.deletions), (2, 3, 1));
        let s = parse_stat(" 1 file changed, 1 deletion(-)").unwrap_or_default();
        assert_eq!((s.changed_files, s.additions, s.deletions), (1, 0, 1));
        assert_eq!(
            parse_refs("HEAD -> refs/heads/main, tag: refs/tags/v1"),
            vec![
                b"HEAD".to_vec(),
                b"refs/heads/main".to_vec(),
                b"refs/tags/v1".to_vec()
            ]
        );
    }
}
