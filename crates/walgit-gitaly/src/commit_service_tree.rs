//! CommitService RPCs about trees and paths: TreeEntry, GetTreeEntries, ListFiles,
//! LastCommitForPath, ListLastCommitsForTree and RawBlame.

use std::collections::{HashMap, HashSet};
use std::ffi::OsString;

use gitaly_proto::*;
use tokio::io::AsyncBufReadExt;
use tonic::codegen::BoxStream;
use tonic::{Code, Response, Status};

use crate::commit_service_log::{base64_decode, base64_encode};
use crate::commit_service_parse::CatFile;
use crate::commit_service_util::{
    Chunker, RevOpts, STREAM_CHUNK, Spawned, Tx, check_revision, clean_path, default_branch,
    detailed, global_args, is_local, join_path, read_full, stream_read,
};
use crate::git::{self, GitDir};
use crate::state::AppState;

type Stream<T> = Result<Response<BoxStream<T>>, Status>;

/// Gitaly's `defaultFlatTreeRecursion`.
const FLAT_TREE_RECURSION: usize = 10;
/// Gitaly's `maxNumStatBatchSize` for ListLastCommitsForTree.
const LAST_COMMITS_BATCH: usize = 10;

fn os(b: &[u8]) -> OsString {
    git::os_str(b).to_owned()
}

fn entry_type(mode: i32) -> tree_entry::EntryType {
    match mode & 0o170000 {
        0o160000 => tree_entry::EntryType::Commit,
        0o040000 => tree_entry::EntryType::Tree,
        _ => tree_entry::EntryType::Blob,
    }
}

/// `git.NewTreeEntry`.
fn new_tree_entry(commit_oid: &str, root: &[u8], name: &[u8], oid: String, mode: i32) -> TreeEntry {
    TreeEntry {
        oid,
        path: join_path(&[root, name]),
        r#type: entry_type(mode) as i32,
        mode,
        commit_oid: commit_oid.to_owned(),
        flat_path: Vec::new(),
        last_commit: None,
    }
}

/// Parse raw tree object data (`mode SP name NUL oid`).
fn parse_tree(data: &[u8], oid_len: usize) -> Result<Vec<(i32, Vec<u8>, String)>, Status> {
    let mut out = Vec::new();
    let mut pos = 0;
    while pos < data.len() {
        let sp = data[pos..]
            .iter()
            .position(|&b| b == b' ')
            .ok_or_else(|| Status::internal("read entry mode"))?;
        let mode = std::str::from_utf8(&data[pos..pos + sp])
            .ok()
            .and_then(|m| i32::from_str_radix(m, 8).ok())
            .ok_or_else(|| Status::internal("parse mode"))?;
        pos += sp + 1;
        let nul = data[pos..]
            .iter()
            .position(|&b| b == 0)
            .ok_or_else(|| Status::internal("read entry path"))?;
        let name = data[pos..pos + nul].to_vec();
        pos += nul + 1;
        let oid = data
            .get(pos..pos + oid_len)
            .ok_or_else(|| Status::internal("read entry oid"))?;
        pos += oid_len;
        out.push((mode, name, hex::encode(oid)));
    }
    Ok(out)
}

/// `catfile.TreeEntries`: entries of the tree at `revision:path` (empty when it is missing or
/// not a tree).
async fn tree_entries(
    cat: &mut CatFile,
    revision: &str,
    path: &[u8],
) -> Result<Vec<TreeEntry>, Status> {
    let path: &[u8] = if path == b"." { b"" } else { path };
    if clean_path(path).starts_with(b"../") {
        return Ok(Vec::new());
    }
    let mut spec = revision.as_bytes().to_vec();
    spec.push(b':');
    spec.extend_from_slice(path);
    let Some(obj) = cat.object(&spec).await? else {
        return Ok(Vec::new());
    };
    if obj.info.kind != "tree" {
        return Ok(Vec::new());
    }
    let oid_len = obj.info.oid.len() / 2;
    Ok(parse_tree(&obj.data, oid_len)?
        .into_iter()
        .map(|(mode, name, oid)| new_tree_entry(revision, path, &name, oid, mode))
        .collect())
}

/// Go's `path.Dir`.
fn path_dir(p: &[u8]) -> Vec<u8> {
    let dir = match p.iter().rposition(|&b| b == b'/') {
        Some(i) => &p[..=i],
        None => &b""[..],
    };
    let dir = clean_path(dir);
    if dir.is_empty() { b".".to_vec() } else { dir }
}

fn validate_line_range(range: &LineRange) -> Result<(), Status> {
    if range.start < 1 {
        return Err(Status::invalid_argument(
            "line range start must be at least 1",
        ));
    }
    if range.end < range.start {
        return Err(Status::invalid_argument(
            "line range end must not be smaller than start",
        ));
    }
    Ok(())
}

/// Lines `start..=end` (1-based, newlines kept) of `data`.
fn line_range(data: &[u8], range: &LineRange) -> Vec<u8> {
    let start = usize::try_from(range.start)
        .unwrap_or(usize::MAX)
        .saturating_sub(1);
    let count = usize::try_from(range.end - range.start + 1).unwrap_or(usize::MAX);
    data.split_inclusive(|&b| b == b'\n')
        .skip(start)
        .take(count)
        .flatten()
        .copied()
        .collect()
}

pub async fn tree_entry(state: &AppState, req: TreeEntryRequest) -> Stream<TreeEntryResponse> {
    let r = state.resolve(req.repository.as_ref())?;
    check_revision(&req.revision, RevOpts::default())?;
    if req.path.is_empty() {
        return Err(Status::invalid_argument("empty Path"));
    }
    if req.limit < 0 {
        return Err(Status::invalid_argument("negative Limit"));
    }
    if req.max_size < 0 {
        return Err(Status::invalid_argument("negative MaxSize"));
    }
    if let Some(range) = &req.line_range {
        validate_line_range(range)?;
    }
    let open = r.open().await?;
    Ok(stream_read(open, move |dir, tx| async move {
        let mut path = req.path.clone();
        if path.len() > 1 {
            while path.last() == Some(&b'/') {
                path.pop();
            }
        }
        let revision = String::from_utf8_lossy(&req.revision).into_owned();
        let mut cat = CatFile::new(&dir).await?;
        let entries = tree_entries(&mut cat, &revision, &path_dir(&path)).await?;
        let entry = entries
            .into_iter()
            .find(|e| e.path == path)
            .filter(|e| !e.oid.is_empty())
            .ok_or_else(|| Status::not_found("tree entry not found"))?;

        match tree_entry::EntryType::try_from(entry.r#type) {
            Ok(tree_entry::EntryType::Commit) => {
                return tx
                    .send(TreeEntryResponse {
                        r#type: tree_entry_response::ObjectType::Commit as i32,
                        mode: entry.mode,
                        oid: entry.oid,
                        ..TreeEntryResponse::default()
                    })
                    .await;
            }
            Ok(tree_entry::EntryType::Tree) => {
                let info = cat
                    .info(entry.oid.as_bytes())
                    .await?
                    .ok_or_else(|| Status::internal("object not found"))?;
                return tx
                    .send(TreeEntryResponse {
                        r#type: tree_entry_response::ObjectType::Tree as i32,
                        oid: entry.oid,
                        size: info.size as i64,
                        mode: entry.mode,
                        data: Vec::new(),
                    })
                    .await;
            }
            _ => {}
        }

        let info = cat
            .info(entry.oid.as_bytes())
            .await?
            .ok_or_else(|| Status::internal("object not found"))?;
        if info.kind != "blob" {
            return Err(Status::internal(format!(
                "mismatched object type: tree-oid={} object-oid={} entry-type=BLOB object-type={}",
                entry.oid, info.oid, info.kind
            )));
        }
        let size = info.size as i64;
        if req.max_size > 0 && size > req.max_size {
            return Err(Status::failed_precondition(format!(
                "object size ({size}) is bigger than the maximum allowed size ({})",
                req.max_size
            )));
        }
        let data_len = if req.limit > 0 && size > req.limit {
            req.limit
        } else {
            size
        };
        let header = TreeEntryResponse {
            r#type: tree_entry_response::ObjectType::Blob as i32,
            oid: info.oid.clone(),
            size,
            mode: entry.mode,
            data: Vec::new(),
        };
        if data_len == 0 {
            return tx.send(header).await;
        }

        if let Some(range) = &req.line_range {
            let blob = cat
                .object(info.oid.as_bytes())
                .await?
                .ok_or_else(|| Status::internal("object not found"))?;
            let mut content = line_range(&blob.data, range);
            if req.limit > 0 {
                content.truncate(usize::try_from(req.limit).unwrap_or(usize::MAX));
            }
            return send_blob_chunks(&tx, header, &content).await;
        }

        let mut spawned = Spawned::new(&dir, ["cat-file", "blob", info.oid.as_str()], None)?;
        let mut remaining = usize::try_from(data_len).unwrap_or(usize::MAX);
        let mut first = Some(header);
        let mut buf = vec![0u8; STREAM_CHUNK];
        while remaining > 0 {
            let want = remaining.min(STREAM_CHUNK);
            let n = read_full(&mut spawned.stdout, &mut buf[..want]).await?;
            if n == 0 {
                break;
            }
            remaining -= n;
            let mut msg = first.take().unwrap_or_default();
            msg.data = buf[..n].to_vec();
            tx.send(msg).await?;
        }
        if let Some(header) = first {
            tx.send(header).await?;
        }
        Ok(())
    }))
}

/// Send `content` in stream-sized chunks, the first carrying `header`'s fields; just the
/// header when there is no content.
async fn send_blob_chunks(
    tx: &Tx<TreeEntryResponse>,
    header: TreeEntryResponse,
    content: &[u8],
) -> Result<(), Status> {
    let mut first = Some(header);
    for chunk in content.chunks(STREAM_CHUNK) {
        let mut msg = first.take().unwrap_or_default();
        msg.data = chunk.to_vec();
        tx.send(msg).await?;
    }
    if let Some(header) = first {
        tx.send(header).await?;
    }
    Ok(())
}

fn resolve_tree_error(code: Code, message: &str, revision: &[u8]) -> Status {
    detailed(
        code,
        message,
        "gitaly.GetTreeEntriesError",
        &GetTreeEntriesError {
            error: Some(get_tree_entries_error::Error::ResolveTree(
                ResolveRevisionError {
                    revision: revision.to_vec(),
                },
            )),
        },
    )
}

/// Decoded GetTreeEntries page token: (start, tree oid, is-filename-token).
fn decode_page_token(token: &str) -> (String, String, bool) {
    let parsed = base64_decode(token)
        .and_then(|raw| serde_json::from_slice::<serde_json::Value>(&raw).ok())
        .filter(serde_json::Value::is_object);
    match parsed {
        Some(v) => {
            let field = |k: &str| v.get(k).and_then(|s| s.as_str()).unwrap_or("").to_owned();
            (field("file_name"), field("tree_oid"), true)
        }
        None => (token.to_owned(), String::new(), false),
    }
}

fn encode_page_token(entry: &TreeEntry, root_tree: &str) -> String {
    let json = serde_json::json!({
        "file_name": String::from_utf8_lossy(&entry.path),
        "tree_oid": root_tree,
    });
    base64_encode(json.to_string().as_bytes())
}

/// `paginateTreeEntries`: the page and the next cursor (empty when this is the last page).
fn paginate(
    entries: Vec<TreeEntry>,
    params: &PaginationParameter,
    offset: usize,
    root_tree: &str,
) -> Result<(Vec<TreeEntry>, String), Status> {
    let (start, _, by_name) = decode_page_token(&params.page_token);
    let index = if start.is_empty() {
        offset.min(entries.len())
    } else {
        entries
            .iter()
            .position(|e| {
                if by_name {
                    String::from_utf8_lossy(&e.path) == start
                } else {
                    e.oid == start
                }
            })
            .map(|i| i + 1)
            .ok_or_else(|| {
                Status::invalid_argument(format!("could not find starting OID: {start}"))
            })?
    };
    let limit = params.limit;
    if limit == 0 {
        return Ok((Vec::new(), String::new()));
    }
    let mut entries = entries;
    if limit < 0 || index + limit as usize >= entries.len() {
        return Ok((entries.split_off(index), String::new()));
    }
    let page: Vec<TreeEntry> = entries.drain(index..index + limit as usize).collect();
    let token = page
        .last()
        .map(|e| encode_page_token(e, root_tree))
        .unwrap_or_default();
    Ok((page, token))
}

fn type_rank(t: i32) -> u8 {
    match tree_entry::EntryType::try_from(t) {
        Ok(tree_entry::EntryType::Tree) => 0,
        Ok(tree_entry::EntryType::Blob) => 1,
        _ => 2,
    }
}

fn sort_entries(entries: &mut [TreeEntry], sort: i32) {
    use get_tree_entries_request::SortBy;
    match SortBy::try_from(sort) {
        Ok(SortBy::TreesFirst) => entries.sort_by_key(|e| type_rank(e.r#type)),
        Ok(SortBy::Filesystem) => entries.sort_by(|a, b| a.path.cmp(&b.path)),
        Ok(SortBy::TreesFirstFilesystem) => entries.sort_by(|a, b| {
            type_rank(a.r#type)
                .cmp(&type_rank(b.r#type))
                .then_with(|| a.path.cmp(&b.path))
        }),
        _ => {}
    }
}

/// One `ls-tree -z` record: (mode, type, oid, path).
fn parse_ls_tree_record(rec: &[u8]) -> Option<(i32, String, String, Vec<u8>)> {
    let tab = rec.iter().position(|&b| b == b'\t')?;
    let meta = String::from_utf8_lossy(&rec[..tab]);
    let mut parts = meta.split(' ');
    let mode = i32::from_str_radix(parts.next()?, 8).ok()?;
    let kind = parts.next()?.to_owned();
    let oid = parts.next()?.to_owned();
    Some((mode, kind, oid, rec[tab + 1..].to_vec()))
}

pub async fn get_tree_entries(
    state: &AppState,
    req: GetTreeEntriesRequest,
) -> Stream<GetTreeEntriesResponse> {
    let r = state.resolve(req.repository.as_ref())?;
    check_revision(&req.revision, RevOpts::default())?;
    if req.path.is_empty() {
        return Err(detailed(
            Code::InvalidArgument,
            "empty path",
            "gitaly.GetTreeEntriesError",
            &GetTreeEntriesError {
                error: Some(get_tree_entries_error::Error::Path(PathError {
                    path: Vec::new(),
                    error_type: path_error::ErrorType::EmptyPath as i32,
                })),
            },
        ));
    }
    if req.offset < 0 {
        return Err(Status::invalid_argument("offset negative"));
    }
    if req.offset > 0 {
        match &req.pagination_params {
            None => {
                return Err(Status::invalid_argument(
                    "offset requires pagination_params",
                ));
            }
            Some(p) if !p.page_token.is_empty() => {
                return Err(Status::invalid_argument(
                    "offset and page_token are mutually exclusive",
                ));
            }
            _ => {}
        }
    }
    let open = r.open().await?;
    Ok(stream_read(open, move |dir, tx| async move {
        let revision = String::from_utf8_lossy(&req.revision).into_owned();
        let path: Vec<u8> = if req.path == b"." {
            Vec::new()
        } else {
            req.path.clone()
        };
        let token_tree = req
            .pagination_params
            .as_ref()
            .filter(|p| !p.page_token.is_empty())
            .map(|p| decode_page_token(&p.page_token).1)
            .filter(|t| !t.is_empty());
        let spec = match &token_tree {
            Some(tree) => format!("{tree}:").into_bytes(),
            None => {
                let mut s = req.revision.clone();
                s.push(b':');
                s.extend_from_slice(&path);
                s
            }
        };

        let mut cat = CatFile::new(&dir).await?;
        let Some(info) = cat.info(&spec).await? else {
            let code = if req.recursive {
                Code::NotFound
            } else {
                Code::InvalidArgument
            };
            return Err(resolve_tree_error(
                code,
                "invalid revision or path",
                &req.revision,
            ));
        };
        if info.kind != "tree" {
            return Err(resolve_tree_error(
                Code::InvalidArgument,
                "path not treeish",
                &req.revision,
            ));
        }
        let root_tree = info.oid;

        let mut args = vec!["ls-tree", "-z"];
        if req.recursive {
            args.extend(["-r", "-t"]);
        }
        args.push(&root_tree);
        let out = git::run(&dir, &args).await?;
        let mut entries = Vec::new();
        for rec in out.split(|&b| b == 0).filter(|r| !r.is_empty()) {
            let (mode, _, oid, entry_path) = parse_ls_tree_record(rec)
                .ok_or_else(|| Status::internal("listing tree entries: parse error"))?;
            entries.push(new_tree_entry(&revision, &path, &entry_path, oid, mode));
        }
        sort_entries(&mut entries, req.sort);

        let mut cursor = String::new();
        if let Some(params) = &req.pagination_params {
            let offset = usize::try_from(req.offset).unwrap_or(0);
            (entries, cursor) = paginate(entries, params, offset, &root_tree)?;
        }

        if !req.recursive && !req.skip_flat_paths {
            for entry in &mut entries {
                entry.flat_path = entry.path.clone();
                if entry.r#type != tree_entry::EntryType::Tree as i32 {
                    continue;
                }
                for _ in 1..FLAT_TREE_RECURSION {
                    let sub = tree_entries(&mut cat, &entry.commit_oid, &entry.flat_path).await?;
                    match sub.as_slice() {
                        [only] if only.r#type == tree_entry::EntryType::Tree as i32 => {
                            entry.flat_path = only.path.clone();
                        }
                        _ => break,
                    }
                }
            }
        }

        if req.with_last_commit && !entries.is_empty() {
            let paths: Vec<Vec<u8>> = entries.iter().map(|e| e.path.clone()).collect();
            let mut commits =
                each_path_last_commit(&dir, &mut cat, &revision, &paths, None).await?;
            for entry in &mut entries {
                let commit = commits.remove(&entry.path).ok_or_else(|| {
                    Status::internal(format!(
                        "populating last commits: commit not resolved for {:?}",
                        String::from_utf8_lossy(&entry.path)
                    ))
                })?;
                entry.last_commit = Some(commit);
            }
        }

        let mut chunker = Chunker::new();
        let mut cursor = Some(cursor);
        let mut send = |batch: Vec<TreeEntry>| GetTreeEntriesResponse {
            entries: batch,
            pagination_cursor: cursor
                .take()
                .map(|next_cursor| PaginationCursor { next_cursor }),
        };
        for entry in entries {
            if let Some(batch) = chunker.push(entry) {
                tx.send(send(batch)).await?;
            }
        }
        if let Some(batch) = chunker.flush() {
            tx.send(send(batch)).await?;
        }
        Ok(())
    }))
}

/// `log.EachPathLastCommit`: the last commit touching each of `paths` at `revision`, via
/// `git last-modified` like Gitaly when the configured git has it (`GitInfo::has_last_modified`,
/// probed at startup), else one `git log -1` per path.
pub async fn each_path_last_commit(
    dir: &GitDir,
    cat: &mut CatFile,
    revision: &str,
    paths: &[Vec<u8>],
    options: Option<&GlobalOptions>,
) -> Result<HashMap<Vec<u8>, GitCommit>, Status> {
    let mut by_oid: HashMap<String, GitCommit> = HashMap::new();
    let mut result = HashMap::new();
    if !dir.exec.git.has_last_modified() {
        for path in paths {
            let mut args = global_args(options);
            args.extend(
                ["log", "--format=%H", "--max-count=1", revision, "--"]
                    .iter()
                    .map(OsString::from),
            );
            args.push(os(path));
            let out = git::run(dir, &args).await?;
            let oid = String::from_utf8_lossy(&out).trim().to_owned();
            if oid.is_empty() {
                continue;
            }
            let commit = commit_cached(cat, &mut by_oid, &oid).await?;
            result.insert(path.clone(), commit);
        }
        return Ok(result);
    }
    let wanted: HashSet<&[u8]> = paths.iter().map(Vec::as_slice).collect();
    let mut args = global_args(options);
    args.extend(
        ["last-modified", "-t", "--max-depth=0", "-z", revision, "--"]
            .iter()
            .map(OsString::from),
    );
    args.extend(paths.iter().map(|p| os(p)));
    let out = git::run_raw(dir, &args, None).await?;
    if out.success() {
        for rec in out.stdout.split(|&b| b == 0).filter(|r| !r.is_empty()) {
            let tab = rec
                .iter()
                .position(|&b| b == b'\t')
                .ok_or_else(|| Status::internal("last-modified tab not found"))?;
            let path = &rec[tab + 1..];
            if !wanted.contains(path) {
                continue;
            }
            let oid = String::from_utf8_lossy(&rec[..tab]);
            let oid = oid.trim_start_matches('^').to_owned();
            let commit = commit_cached(cat, &mut by_oid, &oid).await?;
            result.insert(path.to_vec(), commit);
        }
        return Ok(result);
    }
    Err(Status::internal(format!(
        "last-modified: {}",
        out.stderr_str()
    )))
}

async fn commit_cached(
    cat: &mut CatFile,
    cache: &mut HashMap<String, GitCommit>,
    oid: &str,
) -> Result<GitCommit, Status> {
    if let Some(c) = cache.get(oid) {
        return Ok(c.clone());
    }
    let commit = cat
        .commit(oid.as_bytes())
        .await?
        .ok_or_else(|| Status::internal(format!("get commit {oid}: object not found")))?;
    cache.insert(oid.to_owned(), commit.clone());
    Ok(commit)
}

pub async fn list_files(state: &AppState, req: ListFilesRequest) -> Stream<ListFilesResponse> {
    let r = state.resolve(req.repository.as_ref())?;
    check_revision(
        &req.revision,
        RevOpts {
            allow_empty: true,
            ..RevOpts::default()
        },
    )?;
    let open = r.open().await?;
    Ok(stream_read(open, move |dir, tx| async move {
        let revision = if req.revision.is_empty() {
            default_branch(&dir)
                .await?
                .ok_or_else(|| {
                    Status::failed_precondition("repository does not have a default branch")
                })?
                .into_bytes()
        } else {
            req.revision.clone()
        };
        if git::rev_parse(&dir, &revision).await?.is_none() {
            return tx.send(ListFilesResponse::default()).await;
        }
        let mut spawned = Spawned::new(
            &dir,
            [
                OsString::from("ls-tree"),
                "-z".into(),
                "-r".into(),
                "--full-tree".into(),
                "--full-name".into(),
                os(&revision),
            ],
            None,
        )?;
        let mut chunker = Chunker::new();
        let mut rec = Vec::new();
        loop {
            rec.clear();
            let n = spawned
                .stdout
                .read_until(0, &mut rec)
                .await
                .map_err(|e| Status::internal(format!("reading ls-tree: {e}")))?;
            if n == 0 {
                break;
            }
            let rec = rec.strip_suffix(&[0]).unwrap_or(&rec);
            let Some((_, kind, _, path)) = parse_ls_tree_record(rec) else {
                return Err(Status::internal("parsing ls-tree output"));
            };
            if kind != "blob" {
                continue;
            }
            let item = ListFilesResponse { paths: vec![path] };
            if let Some(batch) = chunker.push(item) {
                tx.send(ListFilesResponse {
                    paths: batch.into_iter().flat_map(|r| r.paths).collect(),
                })
                .await?;
            }
        }
        if let Some(batch) = chunker.flush() {
            tx.send(ListFilesResponse {
                paths: batch.into_iter().flat_map(|r| r.paths).collect(),
            })
            .await?;
        }
        let (status, stderr) = spawned.wait().await?;
        if !status.success() {
            return Err(Status::internal(format!("ls-tree: {}", stderr.trim())));
        }
        Ok(())
    }))
}

fn validate_repo_path(path: &[u8]) -> Result<(), Status> {
    if path.is_empty() || path == b"/" {
        return Ok(());
    }
    if path.starts_with(b"/") {
        return Err(Status::invalid_argument("path is an absolute path"));
    }
    if !is_local(path) {
        return Err(Status::invalid_argument("path escapes repository"));
    }
    Ok(())
}

pub async fn last_commit_for_path(
    state: &AppState,
    req: LastCommitForPathRequest,
) -> Result<LastCommitForPathResponse, Status> {
    let r = state.resolve(req.repository.as_ref())?;
    check_revision(&req.revision, RevOpts::default())?;
    validate_repo_path(&req.path)?;
    let open = r.open().await?;
    open.read(|dir| async move {
        let path: &[u8] = if req.path.is_empty() || req.path == b"/" {
            b"."
        } else {
            &req.path
        };
        let mut options = req.global_options.unwrap_or_default();
        if req.literal_pathspec {
            options.literal_pathspecs = true;
        }
        let mut args = global_args(Some(&options));
        args.extend(
            ["log", "--format=%H", "--max-count=1"]
                .iter()
                .map(OsString::from),
        );
        args.push(os(&req.revision));
        args.push("--".into());
        args.push(os(path));
        let out = git::run_raw(&dir, &args, None).await?;
        if !out.success() {
            let stderr = String::from_utf8_lossy(&out.stderr);
            if stderr.starts_with("fatal: bad revision '") && stderr.matches('\n').count() == 1 {
                return Ok(LastCommitForPathResponse::default());
            }
            return Err(Status::internal(format!(
                "logging last commit for path: {}",
                stderr.trim()
            )));
        }
        let oid = out.stdout_str().trim().to_owned();
        if oid.is_empty() {
            return Ok(LastCommitForPathResponse::default());
        }
        let mut cat = CatFile::new(&dir).await?;
        Ok(LastCommitForPathResponse {
            commit: cat.commit(oid.as_bytes()).await?,
        })
    })
    .await
}

pub async fn list_last_commits_for_tree(
    state: &AppState,
    req: ListLastCommitsForTreeRequest,
) -> Stream<ListLastCommitsForTreeResponse> {
    let r = state.resolve(req.repository.as_ref())?;
    check_revision(req.revision.as_bytes(), RevOpts::default())?;
    if req.offset < 0 {
        return Err(Status::invalid_argument("offset negative"));
    }
    if req.limit < 0 {
        return Err(Status::invalid_argument("limit negative"));
    }
    let open = r.open().await?;
    Ok(stream_read(open, move |dir, tx| async move {
        let path: &[u8] = if req.path.is_empty() || req.path == b"/" {
            b"."
        } else {
            &req.path
        };
        let mut args = global_args(req.global_options.as_ref());
        args.extend(["ls-tree", "-z", "--full-name"].iter().map(OsString::from));
        args.push(req.revision.clone().into());
        args.push("--".into());
        args.push(os(path));
        let out = git::run_raw(&dir, &args, None).await?;
        if !out.success() {
            return Err(Status::internal(format!("ls-tree: {}", out.stderr_str())));
        }
        let mut entries = Vec::new();
        for rec in out.stdout.split(|&b| b == 0).filter(|r| !r.is_empty()) {
            let (_, kind, _, p) = parse_ls_tree_record(rec)
                .ok_or_else(|| Status::internal("parsing ls-tree output"))?;
            let rank = match kind.as_str() {
                "tree" => 0,
                "blob" => 1,
                _ => 2,
            };
            entries.push((rank, p));
        }
        entries.sort_by_key(|(rank, _)| *rank);
        let offset = usize::try_from(req.offset).unwrap_or(0);
        if offset >= entries.len() {
            return Ok(());
        }
        let end = (offset + usize::try_from(req.limit).unwrap_or(0)).min(entries.len());
        let paths: Vec<Vec<u8>> = entries
            .into_iter()
            .skip(offset)
            .take(end.saturating_sub(offset))
            .map(|(_, p)| p)
            .collect();
        if paths.is_empty() {
            return Ok(());
        }
        let mut cat = CatFile::new(&dir).await?;
        let mut commits = each_path_last_commit(
            &dir,
            &mut cat,
            &req.revision,
            &paths,
            req.global_options.as_ref(),
        )
        .await?;
        let mut batch = Vec::with_capacity(LAST_COMMITS_BATCH);
        for path in paths {
            let commit = commits.remove(&path).ok_or_else(|| {
                Status::internal(format!(
                    "commit not resolved for {:?}",
                    String::from_utf8_lossy(&path)
                ))
            })?;
            batch.push(list_last_commits_for_tree_response::CommitForTree {
                commit: Some(commit),
                path_bytes: path,
            });
            if batch.len() == LAST_COMMITS_BATCH {
                tx.send(ListLastCommitsForTreeResponse {
                    commits: std::mem::take(&mut batch),
                })
                .await?;
            }
        }
        if !batch.is_empty() {
            tx.send(ListLastCommitsForTreeResponse { commits: batch })
                .await?;
        }
        Ok(())
    }))
}

fn blame_error(err: raw_blame_error::Error, code: Code, message: &str) -> Status {
    detailed(
        code,
        message,
        "gitaly.RawBlameError",
        &RawBlameError { error: Some(err) },
    )
}

fn valid_blame_range(range: &[u8]) -> bool {
    let Some(comma) = range.iter().position(|&b| b == b',') else {
        return false;
    };
    let (a, b) = (&range[..comma], &range[comma + 1..]);
    !a.is_empty() && !b.is_empty() && a.iter().chain(b).all(u8::is_ascii_digit)
}

pub async fn raw_blame(state: &AppState, req: RawBlameRequest) -> Stream<RawBlameResponse> {
    let r = state.resolve(req.repository.as_ref())?;
    check_revision(&req.revision, RevOpts::default())?;
    if req.path.is_empty() {
        return Err(Status::invalid_argument("empty Path"));
    }
    if !is_local(&req.path) {
        return Err(Status::invalid_argument("path escapes repository root"));
    }
    if !req.range.is_empty() && !valid_blame_range(&req.range) {
        return Err(Status::invalid_argument("invalid Range"));
    }
    let open = r.open().await?;
    Ok(stream_read(open, move |dir, tx| async move {
        let mut args: Vec<OsString> = vec!["blame".into(), "-p".into()];
        if !req.range.is_empty() {
            args.push("-L".into());
            args.push(os(&req.range));
        }
        let mut _ignore_file = None;
        if !req.ignore_revisions_blob.is_empty() {
            let mut cat = CatFile::new(&dir).await?;
            let blob = cat
                .object(&req.ignore_revisions_blob)
                .await?
                .ok_or_else(|| {
                    blame_error(
                        raw_blame_error::Error::ResolveIgnoreRevs(
                            raw_blame_error::ResolveIgnoreRevsError {
                                ignore_revisions_blob: req.ignore_revisions_blob.clone(),
                            },
                        ),
                        Code::NotFound,
                        "cannot resolve ignore-revs blob",
                    )
                })?;
            if blob.info.kind != "blob" {
                return Err(blame_error(
                    raw_blame_error::Error::ResolveIgnoreRevs(
                        raw_blame_error::ResolveIgnoreRevsError {
                            ignore_revisions_blob: req.ignore_revisions_blob.clone(),
                        },
                    ),
                    Code::InvalidArgument,
                    "ignore revision is not a blob",
                ));
            }
            let file = dir
                .exec
                .tempfile("ignore-revs-file-")
                .map_err(|e| Status::internal(format!("creating temp file: {e}")))?;
            std::fs::write(file.path(), &blob.data)
                .map_err(|e| Status::internal(format!("copying blob: {e}")))?;
            args.push("--ignore-revs-file".into());
            args.push(file.path().as_os_str().to_owned());
            _ignore_file = Some(file);
        }
        args.push(os(&req.revision));
        args.push("--".into());
        args.push(os(&req.path));

        let mut spawned = Spawned::new(&dir, &args, None)?;
        let mut buf = vec![0u8; STREAM_CHUNK];
        loop {
            let n = read_full(&mut spawned.stdout, &mut buf).await?;
            if n == 0 {
                break;
            }
            tx.send(RawBlameResponse {
                data: buf[..n].to_vec(),
            })
            .await?;
        }
        let (status, stderr) = spawned.wait().await?;
        if status.success() {
            return Ok(());
        }
        if stderr.starts_with("fatal: no such path ") {
            return Err(blame_error(
                raw_blame_error::Error::PathNotFound(PathNotFoundError {
                    path: req.path.clone(),
                }),
                Code::NotFound,
                "path not found in revision",
            ));
        }
        if let Some(name) = stderr.strip_prefix("fatal: invalid object name: ") {
            return Err(blame_error(
                raw_blame_error::Error::InvalidIgnoreRevsFormat(
                    raw_blame_error::InvalidIgnoreRevsFormatError {
                        content: name.as_bytes().to_vec(),
                    },
                ),
                Code::NotFound,
                "invalid object name",
            ));
        }
        if let Some(lines) = stderr
            .strip_prefix("fatal: file ")
            .and_then(|s| s.strip_suffix('\n'))
            .and_then(|s| s.rsplit_once(" has only "))
            .and_then(|(_, rest)| rest.split(' ').next())
            .and_then(|n| n.parse::<u64>().ok())
        {
            return Err(blame_error(
                raw_blame_error::Error::OutOfRange(raw_blame_error::OutOfRangeError {
                    actual_lines: lines,
                }),
                Code::InvalidArgument,
                "range is outside of the file length",
            ));
        }
        Err(Status::unknown(format!(
            "blaming file: {status}: {}",
            stderr.trim()
        )))
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dirs_and_ranges() {
        assert_eq!(path_dir(b"a/b/c"), b"a/b");
        assert_eq!(path_dir(b"a"), b".");
        let r = LineRange { start: 2, end: 3 };
        assert_eq!(line_range(b"1\n2\n3\n4", &r), b"2\n3\n");
        let r = LineRange { start: 3, end: 10 };
        assert_eq!(line_range(b"1\n2\n3\n4", &r), b"3\n4");
        assert!(valid_blame_range(b"1,2"));
        assert!(!valid_blame_range(b"1,"));
        assert!(!valid_blame_range(b"a,2"));
    }

    #[test]
    fn page_tokens() {
        let (start, tree, by_name) = decode_page_token("abc");
        assert_eq!((start.as_str(), tree.as_str(), by_name), ("abc", "", false));
        let entry = TreeEntry {
            path: b"dir/file".to_vec(),
            ..TreeEntry::default()
        };
        let token = encode_page_token(&entry, "t1");
        let (start, tree, by_name) = decode_page_token(&token);
        assert_eq!(
            (start.as_str(), tree.as_str(), by_name),
            ("dir/file", "t1", true)
        );
    }
}
