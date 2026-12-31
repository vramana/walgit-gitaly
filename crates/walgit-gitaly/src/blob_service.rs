//! `gitaly.BlobService`: blob contents by id or revision/path, blob and LFS pointer listings
//! (including the quarantine-only `ListAll*` variants GitLab uses in push checks).

use std::sync::Arc;

use gitaly_proto::blob_service_server::BlobService;
use gitaly_proto::get_blobs_request::RevisionPath;
use gitaly_proto::{
    GetBlobRequest, GetBlobResponse, GetBlobsRequest, GetBlobsResponse, GetLfsPointersRequest,
    GetLfsPointersResponse, LfsPointer, ListAllBlobsRequest, ListAllBlobsResponse,
    ListAllLfsPointersRequest, ListAllLfsPointersResponse, ListBlobsRequest, ListBlobsResponse,
    ListLfsPointersRequest, ListLfsPointersResponse, ObjectType, list_all_blobs_response,
    list_blobs_response,
};
use tonic::{Request, Response, Status};

use crate::git::GitDir;
use crate::state::AppState;

#[path = "blob_catfile.rs"]
pub(crate) mod catfile;
#[path = "blob_stream.rs"]
pub(crate) mod stream;

use catfile::{CatFile, ObjectInfo};
use stream::{Chunker, RespStream, Spawned, Tx, WRITE_BUFFER_SIZE, spawn, spawn_git};

/// Blobs larger than this are never LFS pointers (Gitaly's `lfsPointerMaxSize`).
const LFS_POINTER_MAX_SIZE: u64 = 200;

pub struct Service {
    state: Arc<AppState>,
}

impl Service {
    pub fn new(state: Arc<AppState>) -> Self {
        Self { state }
    }
}

#[tonic::async_trait]
impl BlobService for Service {
    async fn get_blob(
        &self,
        request: Request<GetBlobRequest>,
    ) -> Result<Response<RespStream<GetBlobResponse>>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        if req.oid.is_empty() {
            return Err(Status::invalid_argument("empty Oid"));
        }
        let range = match req.line_range {
            Some(r) if r.start == 0 => {
                return Err(Status::invalid_argument(
                    "line range start must be at least 1",
                ));
            }
            Some(r) if r.end < r.start => {
                return Err(Status::invalid_argument(
                    "line range end must not be smaller than start",
                ));
            }
            Some(r) => Some(LineRange::new(r.start, r.end)),
            None => None,
        };
        Ok(spawn(open, move |dir, tx| async move {
            let mut cat = CatFile::spawn(&dir)?;
            let info = match cat.object(req.oid.as_bytes()).await? {
                Some(info) if info.kind == "blob" => info,
                _ => return tx.send(GetBlobResponse::default()).await,
            };
            let size = to_i64(info.size);
            let read_limit = if req.limit >= 0 && req.limit < size {
                req.limit
            } else {
                size
            };
            let mut first = Some(GetBlobResponse {
                size,
                oid: info.oid,
                data: Vec::new(),
            });
            let mut remaining = u64::try_from(read_limit).unwrap_or(0);
            let mut send = |data: Vec<u8>| {
                let mut msg = first.take().unwrap_or_default();
                msg.data = data;
                msg
            };
            match range {
                None => {
                    while remaining > 0 {
                        let data = cat.read(chunk_len(remaining)).await?;
                        if data.is_empty() {
                            break;
                        }
                        remaining -= data.len() as u64;
                        tx.send(send(data)).await?;
                    }
                }
                Some(mut range) => {
                    let mut buf = Vec::new();
                    while remaining > 0 && !range.done() {
                        let data = cat.read(32 * 1024).await?;
                        if data.is_empty() {
                            break;
                        }
                        let selected = range.feed(&data);
                        let take = selected.len().min(chunk_len(remaining));
                        buf.extend_from_slice(&selected[..take]);
                        remaining -= take as u64;
                        while buf.len() >= WRITE_BUFFER_SIZE {
                            let rest = buf.split_off(WRITE_BUFFER_SIZE);
                            tx.send(send(std::mem::replace(&mut buf, rest))).await?;
                        }
                    }
                    if !buf.is_empty() {
                        tx.send(send(buf)).await?;
                    }
                }
            }
            // Nothing selected: the metadata still goes out.
            if let Some(first) = first {
                tx.send(first).await?;
            }
            Ok(())
        }))
    }

    async fn get_blobs(
        &self,
        request: Request<GetBlobsRequest>,
    ) -> Result<Response<RespStream<GetBlobsResponse>>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        if req.revision_paths.is_empty() {
            return Err(Status::invalid_argument("empty RevisionPaths"));
        }
        for rp in &req.revision_paths {
            stream::validate_revision(rp.revision.as_bytes(), false, false)
                .map_err(Status::invalid_argument)?;
        }
        Ok(spawn(open, move |dir, tx| async move {
            let mut cat = CatFile::spawn(&dir)?;
            let mut trees = TreeCache::default();
            for rp in req.revision_paths {
                get_blobs_one(&mut cat, &mut trees, rp, req.limit, &tx).await?;
            }
            Ok(())
        }))
    }

    async fn list_blobs(
        &self,
        request: Request<ListBlobsRequest>,
    ) -> Result<Response<RespStream<ListBlobsResponse>>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        validate_revisions(&req.revisions)?;
        let with_paths = req.with_paths;
        Ok(spawn(open, move |dir, tx| async move {
            let source = ObjectSource::rev_list(&dir, &req.revisions, false)?;
            process_blobs(
                &dir,
                source,
                req.limit,
                req.bytes_limit,
                &tx,
                |b| list_blobs_response::Blob {
                    oid: b.oid,
                    size: b.size,
                    data: b.data,
                    path: if with_paths { b.path } else { Vec::new() },
                },
                |blobs| ListBlobsResponse { blobs },
            )
            .await
        }))
    }

    async fn list_all_blobs(
        &self,
        request: Request<ListAllBlobsRequest>,
    ) -> Result<Response<RespStream<ListAllBlobsResponse>>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        let quarantine_only = quarantine_only(&req.repository);
        Ok(spawn(open, move |dir, tx| async move {
            let view = QuarantineView::new(&dir, quarantine_only).await?;
            let source = ObjectSource::all_objects(view.dir(&dir))?;
            process_blobs(
                &dir,
                source,
                req.limit,
                req.bytes_limit,
                &tx,
                |b| list_all_blobs_response::Blob {
                    oid: b.oid,
                    size: b.size,
                    data: b.data,
                },
                |blobs| ListAllBlobsResponse { blobs },
            )
            .await
        }))
    }

    async fn get_lfs_pointers(
        &self,
        request: Request<GetLfsPointersRequest>,
    ) -> Result<Response<RespStream<GetLfsPointersResponse>>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        if req.blob_ids.is_empty() {
            return Err(Status::invalid_argument("empty BlobIds"));
        }
        Ok(spawn(open, move |dir, tx| async move {
            let mut cat = CatFile::spawn(&dir)?;
            let mut chunker = Chunker::new();
            let wrap = |lfs_pointers| GetLfsPointersResponse { lfs_pointers };
            for id in &req.blob_ids {
                let info = cat.info(id.as_bytes()).await?.ok_or_else(|| {
                    Status::internal(format!("requesting object info: object not found: {id}"))
                })?;
                if info.kind != "blob" || info.size > LFS_POINTER_MAX_SIZE {
                    continue;
                }
                if let Some(pointer) = read_lfs_pointer(&mut cat, &info.oid).await?
                    && let Some(batch) = chunker.push(pointer)
                {
                    tx.send(wrap(batch)).await?;
                }
            }
            if let Some(batch) = chunker.flush() {
                tx.send(wrap(batch)).await?;
            }
            Ok(())
        }))
    }

    async fn list_lfs_pointers(
        &self,
        request: Request<ListLfsPointersRequest>,
    ) -> Result<Response<RespStream<ListLfsPointersResponse>>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        validate_revisions(&req.revisions)?;
        Ok(spawn(open, move |dir, tx| async move {
            let source = ObjectSource::rev_list(&dir, &req.revisions, true)?;
            send_lfs_pointers(&dir, source, req.limit, &tx, |lfs_pointers| {
                ListLfsPointersResponse { lfs_pointers }
            })
            .await
        }))
    }

    async fn list_all_lfs_pointers(
        &self,
        request: Request<ListAllLfsPointersRequest>,
    ) -> Result<Response<RespStream<ListAllLfsPointersResponse>>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        let quarantine_only = quarantine_only(&req.repository);
        Ok(spawn(open, move |dir, tx| async move {
            let view = QuarantineView::new(&dir, quarantine_only).await?;
            let source = ObjectSource::all_objects(view.dir(&dir))?;
            send_lfs_pointers(&dir, source, req.limit, &tx, |lfs_pointers| {
                ListAllLfsPointersResponse { lfs_pointers }
            })
            .await
        }))
    }
}

fn to_i64(n: u64) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

/// The next read size: at most one message payload, at most `remaining`.
fn chunk_len(remaining: u64) -> usize {
    usize::try_from(remaining)
        .unwrap_or(usize::MAX)
        .min(WRITE_BUFFER_SIZE)
}

fn validate_revisions(revisions: &[String]) -> Result<(), Status> {
    if revisions.is_empty() {
        return Err(Status::invalid_argument("missing revisions"));
    }
    for rev in revisions {
        stream::validate_revision(rev.as_bytes(), true, true)
            .map_err(|e| Status::invalid_argument(format!("invalid revision: {e}")))?;
    }
    Ok(())
}

/// GitLab's push checks send the quarantine with its alternates cleared to ask for only the
/// newly pushed objects.
fn quarantine_only(repo: &Option<gitaly_proto::Repository>) -> bool {
    repo.as_ref().is_some_and(|r| {
        !r.git_object_directory.is_empty() && r.git_alternate_object_directories.is_empty()
    })
}

/// An object directory showing only a quarantine's own objects: symlinks to its loose fan-out
/// directories and packs, without `info/alternates`.
struct QuarantineView {
    view: Option<(tempfile::TempDir, GitDir)>,
}

impl QuarantineView {
    async fn new(dir: &GitDir, quarantine_only: bool) -> Result<Self, Status> {
        let source = match (&dir.object_dir, quarantine_only) {
            (Some(objects), true) => objects.clone(),
            _ => return Ok(Self { view: None }),
        };
        let err = |e: std::io::Error| Status::internal(format!("quarantine view: {e}"));
        let tmp = dir
            .exec
            .tempdir("walgit-gitaly-quarantine-view-")
            .map_err(err)?;
        let objects = tmp.path().join("objects");
        tokio::fs::create_dir(&objects).await.map_err(err)?;
        let mut entries = tokio::fs::read_dir(&source).await.map_err(err)?;
        while let Some(entry) = entries.next_entry().await.map_err(err)? {
            let name = entry.file_name();
            let s = name.to_string_lossy();
            let fanout = s.len() == 2 && s.bytes().all(|b| b.is_ascii_hexdigit());
            if fanout || s == "pack" {
                tokio::fs::symlink(entry.path(), objects.join(&name))
                    .await
                    .map_err(err)?;
            }
        }
        let view_dir = GitDir {
            path: dir.path.clone(),
            object_dir: Some(objects),
            exec: dir.exec.clone(),
            live_packs: dir.live_packs.clone(),
        };
        Ok(Self {
            view: Some((tmp, view_dir)),
        })
    }

    fn dir<'a>(&'a self, full: &'a GitDir) -> &'a GitDir {
        self.view.as_ref().map_or(full, |(_, d)| d)
    }
}

/// Objects to process: a `rev-list --objects` walk or every object in the repository.
struct ObjectSource {
    proc: Spawned,
    all: bool,
}

/// One object from an [`ObjectSource`]; `info` is known up front for `--batch-all-objects`.
struct SourceObject {
    oid: String,
    path: Vec<u8>,
    info: Option<ObjectInfo>,
}

impl ObjectSource {
    fn rev_list(dir: &GitDir, revisions: &[String], lfs: bool) -> Result<Self, Status> {
        let mut args = vec![
            "rev-list",
            "--stdin",
            "--in-commit-order",
            "--objects",
            "--object-names",
        ];
        if lfs {
            args.push("--filter=blob:limit=200");
        }
        args.extend(["--filter=object:type=blob", "--filter-provided-objects"]);
        let stdin = revisions.join("\n").into_bytes();
        Ok(Self {
            proc: spawn_git(dir, args, Some(stdin))?,
            all: false,
        })
    }

    fn all_objects(dir: &GitDir) -> Result<Self, Status> {
        Ok(Self {
            proc: spawn_git(
                dir,
                [
                    "cat-file",
                    "--batch-check",
                    "--batch-all-objects",
                    "--buffer",
                    "--unordered",
                ],
                None,
            )?,
            all: true,
        })
    }

    /// The next blob (`--batch-all-objects` output is filtered to blobs here).
    async fn next(&mut self) -> Result<Option<SourceObject>, Status> {
        while let Some(line) = self.proc.line().await? {
            if self.all {
                let info = ObjectInfo::parse(&line).ok_or_else(|| {
                    Status::internal(format!(
                        "parsing object info: {:?}",
                        String::from_utf8_lossy(&line)
                    ))
                })?;
                if info.kind != "blob" {
                    continue;
                }
                return Ok(Some(SourceObject {
                    oid: info.oid.clone(),
                    path: Vec::new(),
                    info: Some(info),
                }));
            }
            let (oid, path) = match line.iter().position(|&b| b == b' ') {
                Some(i) => (&line[..i], line[i + 1..].to_vec()),
                None => (&line[..], Vec::new()),
            };
            return Ok(Some(SourceObject {
                oid: String::from_utf8_lossy(oid).into_owned(),
                path,
                info: None,
            }));
        }
        Ok(None)
    }

    /// Finish: a failed walk is an error unless the caller stopped early.
    async fn finish(self, stopped_early: bool) -> Result<(), Status> {
        if stopped_early {
            self.proc.kill().await;
            return Ok(());
        }
        let name = if self.all { "cat-file" } else { "rev-list" };
        let exit = self.proc.wait().await?;
        if !exit.success() {
            return Err(Status::internal(format!(
                "{name} pipeline command: {}, stderr: {:?}",
                exit.describe(),
                exit.stderr
            )));
        }
        Ok(())
    }
}

/// One blob, or one chunk of a blob's data, before conversion to the RPC's message type.
struct BlobChunk {
    oid: String,
    size: i64,
    data: Vec<u8>,
    path: Vec<u8>,
}

/// Port of Gitaly's `processBlobs`: metadata only when `bytes_limit == 0`, otherwise data up to
/// `bytes_limit` (all of it when negative) in 128 KiB chunks where only the first chunk carries
/// the id and size.
async fn process_blobs<T, R>(
    dir: &GitDir,
    mut source: ObjectSource,
    limit: u32,
    bytes_limit: i64,
    tx: &Tx<R>,
    item: impl Fn(BlobChunk) -> T,
    wrap: impl Fn(Vec<T>) -> R,
) -> Result<(), Status>
where
    T: prost::Message,
{
    let mut cat = CatFile::spawn(dir)?;
    let mut chunker = Chunker::new();
    let mut count = 0u32;
    let mut stopped_early = false;
    let lookup_failed =
        |oid: &str| Status::internal(format!("processing blobs: object not found: {oid}"));
    while let Some(obj) = source.next().await? {
        let mut out = Vec::new();
        if bytes_limit == 0 {
            let info = match obj.info {
                Some(info) => info,
                None => cat
                    .info(obj.oid.as_bytes())
                    .await?
                    .ok_or_else(|| lookup_failed(&obj.oid))?,
            };
            out.push(BlobChunk {
                oid: info.oid,
                size: to_i64(info.size),
                data: Vec::new(),
                path: obj.path,
            });
        } else {
            let info = cat
                .object(obj.oid.as_bytes())
                .await?
                .ok_or_else(|| lookup_failed(&obj.oid))?;
            let mut remaining = if bytes_limit < 0 {
                info.size
            } else {
                u64::try_from(bytes_limit).unwrap_or(0)
            };
            let mut header = true;
            loop {
                let data = if remaining > 0 {
                    cat.read(chunk_len(remaining)).await?
                } else {
                    Vec::new()
                };
                if data.is_empty() && !header {
                    break;
                }
                remaining -= data.len() as u64;
                let empty = data.is_empty();
                out.push(BlobChunk {
                    oid: if header {
                        info.oid.clone()
                    } else {
                        String::new()
                    },
                    size: if header { to_i64(info.size) } else { 0 },
                    data,
                    path: obj.path.clone(),
                });
                header = false;
                if empty {
                    break;
                }
            }
        }
        for chunk in out {
            if let Some(batch) = chunker.push(item(chunk)) {
                tx.send(wrap(batch)).await?;
            }
        }
        count += 1;
        if limit > 0 && count >= limit {
            stopped_early = true;
            break;
        }
    }
    source.finish(stopped_early).await?;
    if let Some(batch) = chunker.flush() {
        tx.send(wrap(batch)).await?;
    }
    Ok(())
}

async fn send_lfs_pointers<R>(
    dir: &GitDir,
    mut source: ObjectSource,
    limit: i32,
    tx: &Tx<R>,
    wrap: impl Fn(Vec<LfsPointer>) -> R,
) -> Result<(), Status> {
    let mut cat = CatFile::spawn(dir)?;
    let mut chunker = Chunker::new();
    let mut count = 0i32;
    let mut stopped_early = false;
    while let Some(obj) = source.next().await? {
        if obj
            .info
            .as_ref()
            .is_some_and(|i| i.size > LFS_POINTER_MAX_SIZE)
        {
            continue;
        }
        let Some(pointer) = read_lfs_pointer(&mut cat, &obj.oid).await? else {
            continue;
        };
        if let Some(batch) = chunker.push(pointer) {
            tx.send(wrap(batch)).await?;
        }
        count += 1;
        if limit > 0 && count >= limit {
            stopped_early = true;
            break;
        }
    }
    source.finish(stopped_early).await?;
    if let Some(batch) = chunker.flush() {
        tx.send(wrap(batch)).await?;
    }
    Ok(())
}

async fn read_lfs_pointer(cat: &mut CatFile, oid: &str) -> Result<Option<LfsPointer>, Status> {
    let info = cat.object(oid.as_bytes()).await?.ok_or_else(|| {
        Status::internal(format!("reading LFS pointer data: object not found: {oid}"))
    })?;
    let data = cat.read_all().await?;
    Ok(
        parse_lfs_pointer(&data).map(|(file_oid, file_size)| LfsPointer {
            size: data.len() as i64,
            oid: info.oid,
            file_oid,
            file_size,
            data,
        }),
    )
}

/// Port of Gitaly's `git.IsLFSPointer`: `(file oid, file size)` when `b` is an LFS pointer.
fn parse_lfs_pointer(b: &[u8]) -> Option<(Vec<u8>, i64)> {
    if !b.starts_with(b"version https://git-lfs.github.com/spec") {
        return None;
    }
    let lines = || b.split(|&c| c == b'\n');
    let oid = lines().find_map(|l| {
        l.strip_prefix(b"oid sha256:")
            .filter(|h| h.len() == 64 && h.iter().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f')))
    })?;
    let size = lines().find_map(|l| {
        l.strip_prefix(b"size ")
            .filter(|n| !n.is_empty() && n.iter().all(u8::is_ascii_digit))
    })?;
    let size = std::str::from_utf8(size).ok()?.parse().ok()?;
    Some((oid.to_vec(), size))
}

/// Port of Gitaly's `lines.NewRangeReader`: selects lines `start..=end` (1-based) from a stream
/// of chunks.
struct LineRange {
    start: u64,
    end: u64,
    line: u64,
}

impl LineRange {
    fn new(start: u64, end: u64) -> Self {
        Self {
            start,
            end,
            line: 1,
        }
    }

    fn done(&self) -> bool {
        self.line > self.end
    }

    fn feed<'a>(&mut self, chunk: &'a [u8]) -> &'a [u8] {
        let n = chunk.len();
        let mut begin = 0;
        while begin < n && self.line < self.start {
            match chunk[begin..].iter().position(|&b| b == b'\n') {
                Some(i) => {
                    begin += i + 1;
                    self.line += 1;
                }
                None => begin = n,
            }
        }
        let mut stop = begin;
        while stop < n && self.line <= self.end {
            match chunk[stop..].iter().position(|&b| b == b'\n') {
                Some(i) => {
                    stop += i + 1;
                    self.line += 1;
                }
                None => stop = n,
            }
        }
        &chunk[begin..stop]
    }
}

/// A tree entry with its full path.
type TreeEntryWithPath = (Vec<u8>, catfile::RawTreeEntry);

/// Trees already listed while answering one `GetBlobs` request, keyed by `revision:dir`.
#[derive(Default)]
struct TreeCache(std::collections::HashMap<(String, String), Vec<TreeEntryWithPath>>);

async fn get_blobs_one(
    cat: &mut CatFile,
    trees: &mut TreeCache,
    rp: RevisionPath,
    limit: i64,
    tx: &Tx<GetBlobsResponse>,
) -> Result<(), Status> {
    let mut path = rp.path;
    if path.len() > 1 {
        while path.last() == Some(&b'/') {
            path.pop();
        }
    }
    let mut response = GetBlobsResponse {
        revision: rp.revision.clone(),
        path: path.clone(),
        ..Default::default()
    };
    let path_str = String::from_utf8_lossy(&path).into_owned();
    let dir = go_path_dir(&path_str);
    let key = (rp.revision.clone(), dir.clone());
    if !trees.0.contains_key(&key) {
        let entries = tree_entries(cat, &rp.revision, &dir).await?;
        trees.0.insert(key.clone(), entries);
    }
    let entry = trees
        .0
        .get(&key)
        .and_then(|entries| entries.iter().find(|(p, _)| *p == path))
        .map(|(_, e)| e.clone());
    let Some(entry) = entry else {
        return tx.send(response).await;
    };

    response.mode = i32::try_from(entry.mode).unwrap_or_default();
    response.oid = entry.oid.clone();
    let kind = match entry.mode & 0o170000 {
        0o040000 => ObjectType::Tree,
        0o160000 => ObjectType::Commit,
        _ => ObjectType::Blob,
    };
    if kind == ObjectType::Commit {
        response.is_submodule = true;
        response.r#type = ObjectType::Commit as i32;
        return tx.send(response).await;
    }
    let info = cat.info(entry.oid.as_bytes()).await?.ok_or_else(|| {
        Status::internal(format!("read object info: object not found: {}", entry.oid))
    })?;
    response.size = to_i64(info.size);
    response.r#type = kind as i32;
    if kind != ObjectType::Blob {
        return tx.send(response).await;
    }

    let read_limit = if limit < 0 || limit > response.size {
        response.size
    } else {
        limit
    };
    if read_limit == 0 {
        return tx.send(response).await;
    }
    let info = cat
        .object(entry.oid.as_bytes())
        .await?
        .ok_or_else(|| Status::internal(format!("read object: object not found: {}", entry.oid)))?;
    if info.kind != "blob" {
        return Err(Status::internal(format!(
            "blob got unexpected type {:?}",
            info.kind
        )));
    }
    let mut first = Some(response);
    let mut remaining = u64::try_from(read_limit).unwrap_or(0);
    while remaining > 0 {
        let data = cat.read(chunk_len(remaining)).await?;
        if data.is_empty() {
            break;
        }
        remaining -= data.len() as u64;
        let mut msg = first.take().unwrap_or_default();
        msg.data = data;
        tx.send(msg).await?;
    }
    Ok(())
}

/// Entries of the tree at `revision:dir` with their full paths (Gitaly's `catfile.TreeEntries`);
/// empty when it is not a tree.
async fn tree_entries(
    cat: &mut CatFile,
    revision: &str,
    dir: &str,
) -> Result<Vec<TreeEntryWithPath>, Status> {
    let dir = if dir == "." { "" } else { dir };
    if go_path_clean(dir).starts_with("../") {
        return Ok(Vec::new());
    }
    let spec = format!("{revision}:{dir}");
    let Some(info) = cat.object(spec.as_bytes()).await? else {
        return Ok(Vec::new());
    };
    if info.kind != "tree" {
        return Ok(Vec::new());
    }
    let data = cat.read_all().await?;
    let entries = catfile::parse_tree(&data, info.oid.len() / 2)?;
    Ok(entries
        .into_iter()
        .map(|e| {
            let mut full = Vec::new();
            if !dir.is_empty() {
                full.extend_from_slice(go_path_clean(dir).as_bytes());
                full.push(b'/');
            }
            full.extend_from_slice(&e.name);
            (full, e)
        })
        .collect())
}

/// Go's `path.Dir`.
fn go_path_dir(p: &str) -> String {
    let dir = match p.rfind('/') {
        Some(i) => &p[..=i],
        None => "",
    };
    go_path_clean(dir)
}

/// Go's `path.Clean`.
fn go_path_clean(p: &str) -> String {
    if p.is_empty() {
        return ".".into();
    }
    let rooted = p.starts_with('/');
    let mut parts: Vec<&str> = Vec::new();
    for part in p.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                if parts.last().is_some_and(|l| *l != "..") {
                    parts.pop();
                } else if !rooted {
                    parts.push("..");
                }
            }
            other => parts.push(other),
        }
    }
    let joined = parts.join("/");
    match (rooted, joined.is_empty()) {
        (true, _) => format!("/{joined}"),
        (false, true) => ".".into(),
        (false, false) => joined,
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn detects_lfs_pointers() {
        let pointer = b"version https://git-lfs.github.com/spec/v1\noid sha256:1111111111111111111111111111111111111111111111111111111111111111\nsize 12345\n";
        let (oid, size) = parse_lfs_pointer(pointer).unwrap();
        assert_eq!(oid, vec![b'1'; 64]);
        assert_eq!(size, 12345);
        assert!(
            parse_lfs_pointer(b"version https://git-lfs.github.com/spec/v1\nsize 1\n").is_none()
        );
        assert!(parse_lfs_pointer(b"hello").is_none());
    }

    #[test]
    fn selects_line_ranges_across_chunks() {
        let mut r = LineRange::new(2, 3);
        let mut out = Vec::new();
        for chunk in [&b"one\ntw"[..], b"o\nthree\nfo", b"ur\n"] {
            out.extend_from_slice(r.feed(chunk));
        }
        assert_eq!(out, b"two\nthree\n");
        assert!(r.done());
    }

    #[test]
    fn go_path_helpers() {
        assert_eq!(go_path_dir("a/b/c"), "a/b");
        assert_eq!(go_path_dir("a"), ".");
        assert_eq!(go_path_dir(""), ".");
        assert_eq!(go_path_dir("/"), "/");
        assert_eq!(go_path_clean("../x/../.."), "../..");
        assert_eq!(go_path_clean("a//b/./c/.."), "a/b");
    }
}
