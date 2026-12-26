//! Read-only `RepositoryService` RPCs that run `git` against the synced cache: archives, raw
//! changes, file search, attributes, checksums and bundles. Mirrors Gitaly's
//! `internal/gitaly/service/repository/{archive,raw_changes,search_files,...}.go`.

use std::collections::HashMap;
use std::ffi::OsString;
use std::process::Stdio;

use gitaly_proto::get_raw_changes_response::RawChange;
use gitaly_proto::get_raw_changes_response::raw_change::Operation;
use gitaly_proto::{
    GetArchiveError, GetArchiveRequest, GetArchiveResponse, PathNotFoundError,
    SearchFilesByContentResponse, get_archive_error, get_archive_request,
};
use sha1::{Digest, Sha1};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tonic::{Code, Status};

use crate::git::{self, GitDir};
use crate::repository_util::{
    CHUNK, Tx, arg, empty_tree, object_format, send, status_with_detail, validate_revision,
};

// ---------------------------------------------------------------------------------------------
// GetArchive
// ---------------------------------------------------------------------------------------------

/// A validated `GetArchiveRequest`.
pub struct Archive {
    commit: String,
    prefix: String,
    format: &'static str,
    compress: Option<&'static [&'static str]>,
    path: String,
    exclude: Vec<String>,
    raw_path: Vec<u8>,
    raw_exclude: Vec<Vec<u8>>,
    elide: bool,
}

/// Gitaly's `storage.ValidateRelativePath` for in-tree paths: `.` for the root, cleaned
/// otherwise; `..` escaping the root is refused.
pub fn clean_tree_path(path: &[u8]) -> Result<String, Status> {
    let path = String::from_utf8_lossy(path);
    let mut parts: Vec<&str> = Vec::new();
    for c in path.split('/') {
        match c {
            "" | "." => {}
            ".." => {
                if parts.pop().is_none() {
                    return Err(Status::invalid_argument(
                        "relative path escapes root directory",
                    ));
                }
            }
            c => parts.push(c),
        }
    }
    Ok(if parts.is_empty() {
        ".".into()
    } else {
        parts.join("/")
    })
}

impl Archive {
    /// Request validation that needs no repository access.
    pub fn parse(req: &GetArchiveRequest) -> Result<Self, Status> {
        let (compress, format): (Option<&'static [&'static str]>, &'static str) =
            match get_archive_request::Format::try_from(req.format) {
                Ok(get_archive_request::Format::Tar) => (None, "tar"),
                Ok(get_archive_request::Format::TarGz) => (Some(&["gzip", "-c", "-n"]), "tar"),
                Ok(get_archive_request::Format::TarBz2) => (Some(&["bzip2", "-c"]), "tar"),
                Ok(get_archive_request::Format::Zip) => (None, "zip"),
                Err(_) => (None, ""),
            };
        let path = clean_tree_path(&req.path)?;
        let exclude = req
            .exclude
            .iter()
            .map(|e| clean_tree_path(e))
            .collect::<Result<Vec<_>, _>>()?;
        validate_revision(req.commit_id.as_bytes())
            .map_err(|e| Status::invalid_argument(format!("invalid commitId: {e}")))?;
        if format.is_empty() {
            return Err(Status::invalid_argument("invalid format"));
        }
        Ok(Self {
            commit: req.commit_id.clone(),
            prefix: req.prefix.clone(),
            format,
            compress,
            path,
            exclude,
            raw_path: req.path.clone(),
            raw_exclude: req.exclude.clone(),
            elide: req.elide_path,
        })
    }

    /// The checks Gitaly makes against the repository before streaming.
    pub async fn check(&mut self, dir: &GitDir) -> Result<(), Status> {
        let not_found = |error| {
            status_with_detail(
                Code::FailedPrecondition,
                "path doesn't exist",
                "gitaly.GetArchiveError",
                &GetArchiveError { error: Some(error) },
            )
        };
        if self.path != "." {
            if !self.exists(dir, &self.path).await? {
                return Err(not_found(get_archive_error::Error::ArchivePathNotFound(
                    PathNotFoundError {
                        path: self.raw_path.clone(),
                    },
                )));
            }
        } else {
            let tree = git::rev_parse(dir, format!("{}^{{tree}}", self.commit).as_bytes())
                .await?
                .ok_or_else(|| Status::internal(format!("object not found: {}", self.commit)))?;
            if tree == empty_tree(&object_format(dir).await?) {
                return Err(not_found(get_archive_error::Error::EmptyRootTree(
                    get_archive_error::EmptyRootTreeError {},
                )));
            }
        }
        for (i, ex) in self.exclude.iter().enumerate() {
            if !self.exists(dir, ex).await? {
                return Err(status_with_detail(
                    Code::FailedPrecondition,
                    format!("exclude[{i}] doesn't exist"),
                    "gitaly.GetArchiveError",
                    &GetArchiveError {
                        error: Some(get_archive_error::Error::ExcludePathNotFound(
                            get_archive_error::ExcludePathNotFoundError {
                                index: u32::try_from(i).unwrap_or(u32::MAX),
                                path: self.raw_exclude.get(i).cloned().unwrap_or_default(),
                            },
                        )),
                    },
                ));
            }
        }
        if self.elide {
            let with_slash = format!("{}/", self.path);
            for ex in &mut self.exclude {
                match ex.strip_prefix(&with_slash) {
                    Some(rest) => *ex = rest.to_owned(),
                    None => {
                        return Err(Status::invalid_argument(format!(
                            "invalid exclude: {ex:?} is not a subdirectory of {:?}",
                            self.path
                        )));
                    }
                }
            }
        }
        Ok(())
    }

    async fn exists(&self, dir: &GitDir, path: &str) -> Result<bool, Status> {
        // Not `git::rev_parse`: its `^{object}` suffix would become part of the path.
        let spec = format!("{}:{}", self.commit, path);
        let out = git::run_raw(
            dir,
            [
                "rev-parse",
                "--verify",
                "--quiet",
                "--end-of-options",
                spec.as_str(),
            ],
            None,
        )
        .await?;
        Ok(out.success())
    }

    /// Stream `git archive` (optionally compressed) into `tx`.
    pub async fn stream(self, dir: GitDir, tx: Tx<GetArchiveResponse>) -> Result<(), Status> {
        let mut args: Vec<OsString> = vec![
            "archive".into(),
            format!("--format={}", self.format).into(),
            format!("--prefix={}/", self.prefix).into(),
        ];
        let mut pathspecs: Vec<OsString> = Vec::new();
        if !self.elide {
            args.push(self.commit.clone().into());
            pathspecs.push(self.path.clone().into());
        } else if self.path != "." {
            args.push(format!("{}:{}", self.commit, self.path).into());
        } else {
            args.push(self.commit.clone().into());
        }
        for ex in &self.exclude {
            pathspecs.push(format!(":(exclude){ex}").into());
        }
        args.push("--".into());
        args.extend(pathspecs);

        let wrap = |data| GetArchiveResponse { data };
        let Some(compress) = self.compress else {
            let mut cmd = git::command(&dir, &args);
            cmd.stdin(Stdio::null());
            return crate::repository_util::stream_stdout(cmd, &tx, wrap, |e| {
                Status::internal(format!("archive: {e}"))
            })
            .await;
        };

        let mut archive = git::command(&dir, &args);
        archive
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut archive = archive
            .spawn()
            .map_err(|e| Status::internal(format!("spawning git archive: {e}")))?;
        let archive_out: Stdio = archive
            .stdout
            .take()
            .ok_or_else(|| Status::internal("git archive stdout"))?
            .try_into()
            .map_err(|e| Status::internal(format!("piping git archive: {e}")))?;
        let (program, rest) = compress
            .split_first()
            .ok_or_else(|| Status::internal("no compressor"))?;
        let mut compressor = dir.exec.command(program);
        compressor.args(rest).stdin(archive_out).kill_on_drop(true);
        let streamed = crate::repository_util::stream_stdout(compressor, &tx, wrap, |e| {
            Status::internal(format!("{program}: {e}"))
        })
        .await;
        let out = archive
            .wait_with_output()
            .await
            .map_err(|e| Status::internal(format!("waiting for git archive: {e}")))?;
        streamed?;
        if !out.status.success() {
            return Err(Status::internal(format!(
                "archive: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            )));
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------------------------
// GetRawChanges
// ---------------------------------------------------------------------------------------------

/// `git diff --raw -z` between two revisions, as `RawChange`s with blob ids and sizes.
pub async fn raw_changes(dir: &GitDir, from: &str, to: &str) -> Result<Vec<RawChange>, Status> {
    let format = object_format(dir).await?;
    let from = if crate::repository_util::is_zero_oid(from) {
        empty_tree(&format).to_owned()
    } else {
        from.to_owned()
    };
    let out = git::run(
        dir,
        ["diff", "--raw", "-z", "--no-abbrev", from.as_str(), to],
    )
    .await
    .map_err(|e| Status::internal(format!("wait git diff: {}", e.message())))?;

    struct Entry {
        change: RawChange,
        blob: Option<String>,
    }
    let mut entries = Vec::new();
    let mut tokens = out.split(|b| *b == 0).filter(|t| !t.is_empty());
    while let Some(header) = tokens.next() {
        let header = String::from_utf8_lossy(header);
        let Some(header) = header.strip_prefix(':') else {
            return Err(Status::internal(format!(
                "unexpected diff output: {header}"
            )));
        };
        let fields: Vec<&str> = header.split(' ').collect();
        let [src_mode, dst_mode, src_sha, dst_sha, status] = fields[..] else {
            return Err(Status::internal(format!(
                "unexpected diff header: {header}"
            )));
        };
        let src_path = tokens.next().unwrap_or_default().to_vec();
        let two = status.starts_with('R') || status.starts_with('C');
        let dst_path = if two {
            tokens.next().unwrap_or_default().to_vec()
        } else {
            Vec::new()
        };
        let mode = |m: &str| {
            i32::from_str_radix(m, 8)
                .map_err(|e| Status::internal(format!("parsing mode {m:?}: {e}")))
        };
        let mut change = RawChange {
            new_mode: mode(dst_mode)?,
            old_mode: mode(src_mode)?,
            new_path_bytes: src_path.clone(),
            old_path_bytes: src_path.clone(),
            ..RawChange::default()
        };
        let op = match status.as_bytes().first() {
            Some(b'A') => {
                change.old_path_bytes = Vec::new();
                Operation::Added
            }
            Some(b'C') => {
                change.new_path_bytes = dst_path;
                Operation::Copied
            }
            Some(b'D') => {
                change.new_path_bytes = Vec::new();
                Operation::Deleted
            }
            Some(b'M') => Operation::Modified,
            Some(b'R') => {
                change.new_path_bytes = dst_path;
                Operation::Renamed
            }
            Some(b'T') => Operation::TypeChanged,
            _ => Operation::Unknown,
        };
        change.operation = op as i32;
        let (blob, blob_mode) = if crate::repository_util::is_zero_oid(dst_sha) {
            (src_sha, src_mode)
        } else {
            (dst_sha, dst_mode)
        };
        entries.push(Entry {
            change,
            blob: (blob_mode != "160000").then(|| blob.to_owned()),
        });
    }

    let ids: Vec<&str> = entries.iter().filter_map(|e| e.blob.as_deref()).collect();
    let sizes = object_sizes(dir, &ids).await?;
    Ok(entries
        .into_iter()
        .map(|mut e| {
            if let Some(blob) = e.blob {
                e.change.size = sizes.get(&blob).copied().unwrap_or_default();
                e.change.blob_id = blob;
            }
            e.change
        })
        .collect())
}

/// `oid → size` via `cat-file --batch-check`.
async fn object_sizes(dir: &GitDir, ids: &[&str]) -> Result<HashMap<String, i64>, Status> {
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let mut input = ids.join("\n");
    input.push('\n');
    let out = git::run_raw(
        dir,
        ["cat-file", "--batch-check=%(objectname) %(objectsize)"],
        Some(input.as_bytes()),
    )
    .await?;
    if !out.success() {
        return Err(Status::internal(format!("cat-file: {}", out.stderr_str())));
    }
    Ok(out
        .stdout_str()
        .lines()
        .filter_map(|l| l.split_once(' '))
        .filter_map(|(oid, size)| Some((oid.to_owned(), size.parse().ok()?)))
        .collect())
}

// ---------------------------------------------------------------------------------------------
// SearchFilesByName / SearchFilesByContent
// ---------------------------------------------------------------------------------------------

pub const FILTER_MAX_LEN: usize = 1000;
const PATHSPEC_MAX_LEN: usize = 1000;
const MAX_PATHSPECS: usize = 32;

/// Shared validation of both search requests.
pub fn validate_search(query: &str, rev: &[u8]) -> Result<(), Status> {
    if query.is_empty() {
        return Err(Status::invalid_argument("no query given"));
    }
    if rev.is_empty() {
        return Err(Status::invalid_argument("no ref given"));
    }
    if rev.starts_with(b"-") {
        return Err(Status::invalid_argument("invalid ref argument"));
    }
    Ok(())
}

/// `ls-tree -r` paths under `query` matching `filter`, after `offset`, at most `limit`.
pub async fn search_by_name(
    dir: &GitDir,
    rev: &[u8],
    query: &str,
    filter: Option<&regex::bytes::Regex>,
    offset: usize,
    limit: usize,
) -> Result<Vec<Vec<u8>>, Status> {
    let args: Vec<OsString> = vec![
        "ls-tree".into(),
        "--full-tree".into(),
        "--name-status".into(),
        "-r".into(),
        "-z".into(),
        arg(rev),
        "--".into(),
        query.into(),
    ];
    // Gitaly stops reading at EOF without checking the exit status: a bad ref yields nothing.
    let out = git::run_raw(dir, &args, None).await?;
    let mut files = Vec::new();
    let mut index = 0;
    for path in out.stdout.split(|b| *b == 0).filter(|p| !p.is_empty()) {
        if filter.is_some_and(|f| !f.is_match(path)) {
            continue;
        }
        index += 1;
        if index > offset {
            files.push(path.to_vec());
        }
        if limit > 0 && files.len() >= limit {
            break;
        }
    }
    Ok(files)
}

pub fn validate_pathspecs(pathspecs: &[Vec<u8>]) -> Result<(), Status> {
    if pathspecs.len() > MAX_PATHSPECS {
        return Err(Status::invalid_argument(format!(
            "too many pathspecs: {}, at most {MAX_PATHSPECS} are allowed",
            pathspecs.len()
        )));
    }
    for p in pathspecs {
        validate_pathspec(p).map_err(|e| {
            Status::invalid_argument(format!(
                "invalid pathspec {:?}: {e}",
                String::from_utf8_lossy(p)
            ))
        })?;
    }
    Ok(())
}

fn validate_pathspec(pathspec: &[u8]) -> Result<(), String> {
    if pathspec.len() > PATHSPEC_MAX_LEN {
        return Err("pathspec exceeds maximum length".into());
    }
    if pathspec.contains(&0) {
        return Err("pathspec contains a NUL byte".into());
    }
    let pattern: &[u8] = if let Some(rest) = pathspec.strip_prefix(b":(") {
        let end = rest
            .iter()
            .position(|b| *b == b')')
            .ok_or("unterminated pathspec magic")?;
        let (mut glob, mut literal) = (false, false);
        for magic in rest[..end].split(|b| *b == b',') {
            match magic {
                b"exclude" | b"icase" => {}
                b"glob" => glob = true,
                b"literal" => literal = true,
                other => {
                    return Err(format!(
                        "unsupported pathspec magic {:?}",
                        String::from_utf8_lossy(other)
                    ));
                }
            }
        }
        if glob && literal {
            return Err("pathspec magic \"glob\" and \"literal\" are incompatible".into());
        }
        &rest[end + 1..]
    } else if let Some(rest) = pathspec.strip_prefix(b":") {
        let start = rest
            .iter()
            .position(|b| *b != b'!' && *b != b'^')
            .unwrap_or(rest.len());
        let pattern = &rest[start..];
        if let Some(p) = pattern.strip_prefix(b":") {
            p
        } else if let Some(c) = pattern.first()
            && b"!\"#%&',-/:;<=>@_`~".contains(c)
        {
            return Err(format!(
                "unsupported pathspec magic {:?}",
                String::from_utf8_lossy(&pattern[..1])
            ));
        } else {
            pattern
        }
    } else {
        pathspec
    };
    if pattern.is_empty() {
        return Err("empty pathspec pattern".into());
    }
    if pattern.starts_with(b"/") {
        return Err("pathspec is outside the repository".into());
    }
    let cleaned = clean_path(&String::from_utf8_lossy(pattern));
    if cleaned == ".." || cleaned.starts_with("../") {
        return Err("pathspec is outside the repository".into());
    }
    Ok(())
}

/// Go's `path.Clean` for relative paths.
fn clean_path(p: &str) -> String {
    let mut out: Vec<&str> = Vec::new();
    for c in p.split('/') {
        match c {
            "" | "." => {}
            ".." => {
                if out.last().is_some_and(|l| *l != "..") {
                    out.pop();
                } else {
                    out.push("..");
                }
            }
            c => out.push(c),
        }
    }
    if out.is_empty() {
        ".".into()
    } else {
        out.join("/")
    }
}

/// Stream `git grep` matches: match data in `CHUNK`-sized pieces, each match closed by an
/// `end_of_match` message; matches cut at `max_bytes` (Gitaly's `searchFilesMatchWriter`).
pub async fn search_by_content(
    dir: &GitDir,
    rev: &[u8],
    query: &str,
    pathspecs: &[Vec<u8>],
    limit: u32,
    max_bytes: usize,
    tx: &Tx<SearchFilesByContentResponse>,
) -> Result<(), Status> {
    let mut args: Vec<OsString> = vec![
        "grep".into(),
        "--ignore-case".into(),
        "-I".into(),
        "--line-number".into(),
        "--null".into(),
        "--before-context=2".into(),
        "--after-context=2".into(),
        "--perl-regexp".into(),
        "-e".into(),
        query.into(),
        arg(rev),
        "--".into(),
    ];
    args.extend(pathspecs.iter().map(|p| arg(p)));
    let mut cmd = git::command(dir, &args);
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let mut child = cmd
        .spawn()
        .map_err(|e| Status::internal(format!("cmd start failed: {e}")))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| Status::internal("grep stdout"))?;
    let mut reader = BufReader::new(stdout);
    let mut w = MatchWriter {
        tx,
        out: Vec::new(),
        max_bytes,
        written: 0,
        line: Vec::new(),
        discarding: false,
        started: false,
    };
    let mut sent = 0u32;
    let mut piece = Vec::new();
    loop {
        piece.clear();
        let n = reader
            .read_until(b'\n', &mut piece)
            .await
            .map_err(|e| Status::internal(format!("reading output: {e}")))?;
        if n == 0 {
            break;
        }
        let line_end = piece.last() == Some(&b'\n');
        if piece == b"--\n" {
            w.end().await?;
            sent += 1;
            if limit > 0 && sent >= limit {
                let _ = child.kill().await;
                return Ok(());
            }
        } else {
            w.write(&piece, line_end).await?;
        }
    }
    let _ = child.wait().await;
    if w.started {
        w.end().await?;
    }
    Ok(())
}

struct MatchWriter<'a> {
    tx: &'a Tx<SearchFilesByContentResponse>,
    out: Vec<u8>,
    max_bytes: usize,
    written: usize,
    line: Vec<u8>,
    discarding: bool,
    started: bool,
}

impl MatchWriter<'_> {
    async fn emit(&mut self, data: &[u8]) -> Result<(), Status> {
        self.out.extend_from_slice(data);
        while self.out.len() >= CHUNK {
            let rest = self.out.split_off(CHUNK);
            let chunk = std::mem::replace(&mut self.out, rest);
            send(
                self.tx,
                SearchFilesByContentResponse {
                    match_data: chunk,
                    end_of_match: false,
                },
            )
            .await?;
        }
        Ok(())
    }

    async fn write(&mut self, piece: &[u8], line_end: bool) -> Result<(), Status> {
        self.started = true;
        if self.discarding {
            return Ok(());
        }
        if self.max_bytes == 0 {
            return self.emit(piece).await;
        }
        self.line.extend_from_slice(piece);
        if self.line.len() > self.max_bytes.saturating_sub(self.written) {
            return self.overflow().await;
        }
        if line_end {
            return self.flush_line().await;
        }
        Ok(())
    }

    async fn overflow(&mut self) -> Result<(), Status> {
        self.discarding = true;
        let line = std::mem::take(&mut self.line);
        if self.written > 0 {
            return Ok(());
        }
        let cut = truncate_to_rune(&line, self.max_bytes.saturating_sub(1));
        self.emit(cut).await?;
        self.emit(b"\n").await
    }

    async fn flush_line(&mut self) -> Result<(), Status> {
        let line = std::mem::take(&mut self.line);
        self.emit(&line).await?;
        self.written += line.len();
        Ok(())
    }

    async fn end(&mut self) -> Result<(), Status> {
        if !self.discarding && !self.line.is_empty() {
            self.flush_line().await?;
        }
        if !self.out.is_empty() {
            let chunk = std::mem::take(&mut self.out);
            send(
                self.tx,
                SearchFilesByContentResponse {
                    match_data: chunk,
                    end_of_match: false,
                },
            )
            .await?;
        }
        self.written = 0;
        self.line.clear();
        self.discarding = false;
        self.started = false;
        send(
            self.tx,
            SearchFilesByContentResponse {
                match_data: Vec::new(),
                end_of_match: true,
            },
        )
        .await
    }
}

/// At most `n` bytes of `b`, not splitting a UTF-8 sequence at the end.
fn truncate_to_rune(b: &[u8], n: usize) -> &[u8] {
    if n == 0 {
        return &[];
    }
    if b.len() <= n {
        return b;
    }
    let b = &b[..n];
    let lower = b.len().saturating_sub(4);
    for i in (lower..b.len()).rev() {
        let byte = b[i];
        if byte & 0xC0 != 0x80 {
            // Rune start: keep it only when complete.
            let need = match byte {
                0x00..=0x7F => 1,
                0xC0..=0xDF => 2,
                0xE0..=0xEF => 3,
                _ => 4,
            };
            if b.len() - i < need {
                return &b[..i];
            }
            break;
        }
    }
    b
}

// ---------------------------------------------------------------------------------------------
// Attributes, checksums
// ---------------------------------------------------------------------------------------------

/// `git check-attr --source <rev>` for every path; `unspecified` values are dropped.
pub async fn file_attributes(
    dir: &GitDir,
    revision: &[u8],
    attributes: &[String],
    paths: &[String],
) -> Result<Vec<(String, String, String)>, Status> {
    if paths.iter().any(|p| p.contains('\0')) {
        return Err(Status::unknown(
            "check attr: path with NUL byte not allowed",
        ));
    }
    let mut source = OsString::from("--source=");
    source.push(arg(revision));
    let mut args: Vec<OsString> = vec!["check-attr".into(), "--stdin".into(), "-z".into(), source];
    args.extend(attributes.iter().map(OsString::from));
    let mut input = Vec::new();
    for p in paths {
        input.extend_from_slice(p.as_bytes());
        input.push(0);
    }
    let out = git::run_raw(dir, &args, Some(&input)).await?;
    if !out.success() {
        return Err(Status::unknown(format!("check attr: {}", out.stderr_str())));
    }
    let words: Vec<String> = out
        .stdout
        .split(|b| *b == 0)
        .map(|w| String::from_utf8_lossy(w).into_owned())
        .collect();
    Ok(words
        .chunks_exact(3)
        .filter(|w| w[2] != "unspecified")
        .map(|w| (w[0].clone(), w[1].clone(), w[2].clone()))
        .collect())
}

/// Gitaly's `git.Checksum`: XOR of the SHA-1 of every `show-ref --head` line naming HEAD or a
/// GitLab-relevant ref, hex without leading zero bytes; `None` when nothing was added.
pub async fn checksum(dir: &GitDir) -> Result<Option<String>, Status> {
    let out = git::run_raw(dir, ["show-ref", "--head"], None).await?;
    let allowed = regex::bytes::Regex::new(
        r"HEAD|(refs/(heads|tags|keep-around|merge-requests|environments|notes)/)",
    )
    .map_err(|e| Status::internal(e.to_string()))?;
    let mut sum = [0u8; 20];
    for line in out.stdout.split(|b| *b == b'\n').filter(|l| !l.is_empty()) {
        if !allowed.is_match(line) {
            continue;
        }
        let digest = Sha1::digest(line);
        for (s, d) in sum.iter_mut().zip(digest.iter()) {
            *s ^= d;
        }
    }
    let start = sum.iter().position(|b| *b != 0);
    Ok(start.map(|s| hex::encode(&sum[s..])))
}

/// Bundle of the whole repository (`None` = all refs) or of `patterns` (rev-list stdin form).
pub async fn create_bundle<T>(
    dir: &GitDir,
    patterns: Option<Vec<u8>>,
    tx: &Tx<T>,
    wrap: impl Fn(Vec<u8>) -> T,
) -> Result<(), Status> {
    let mut args = vec!["bundle", "create", "-"];
    if patterns.is_some() {
        args.extend(["--ignore-missing", "--stdin"]);
    } else {
        args.push("--all");
    }
    let mut cmd = git::command(dir, &args);
    cmd.stdin(if patterns.is_some() {
        Stdio::piped()
    } else {
        Stdio::null()
    })
    .stdout(Stdio::piped())
    .stderr(Stdio::piped());
    let mut child = cmd
        .spawn()
        .map_err(|e| Status::internal(format!("spawning git bundle: {e}")))?;
    if let (Some(input), Some(mut pipe)) = (patterns, child.stdin.take()) {
        tokio::spawn(async move {
            let _ = pipe.write_all(&input).await;
        });
    }
    let stderr_task = child.stderr.take().map(|mut err| {
        tokio::spawn(async move {
            use tokio::io::AsyncReadExt;
            let mut buf = Vec::new();
            let _ = err.read_to_end(&mut buf).await;
            buf
        })
    });
    let rest = match child.stdout.take() {
        Some(mut out) => crate::repository_util::pump(&mut out, tx, &wrap).await?,
        None => Vec::new(),
    };
    let status = child
        .wait()
        .await
        .map_err(|e| Status::internal(format!("waiting for git bundle: {e}")))?;
    let stderr = match stderr_task {
        Some(t) => t.await.unwrap_or_default(),
        None => Vec::new(),
    };
    if !status.success() {
        let stderr = String::from_utf8_lossy(&stderr);
        if stderr.starts_with("fatal: Refusing to create empty bundle.") {
            return Err(Status::failed_precondition(
                "create bundle: refusing to create empty bundle",
            ));
        }
        return Err(Status::internal(format!(
            "create bundle: {status}: stderr: {:?}",
            stderr.trim()
        )));
    }
    if !rest.is_empty() {
        send(tx, wrap(rest)).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tree_paths_are_cleaned() {
        assert_eq!(clean_tree_path(b"").unwrap(), ".");
        assert_eq!(clean_tree_path(b"a/./b/").unwrap(), "a/b");
        assert_eq!(clean_tree_path(b"a/../b").unwrap(), "b");
        assert!(clean_tree_path(b"../etc").is_err());
    }

    #[test]
    fn pathspecs_are_validated() {
        assert!(validate_pathspec(b"*.rb").is_ok());
        assert!(validate_pathspec(b":(exclude)vendor").is_ok());
        assert!(validate_pathspec(b":!vendor").is_ok());
        assert!(validate_pathspec(b":(attr:x)foo").is_err());
        assert!(validate_pathspec(b"../x").is_err());
        assert!(validate_pathspec(b"/abs").is_err());
        assert!(validate_pathspec(b":(glob,literal)x").is_err());
    }

    #[test]
    fn truncation_keeps_whole_runes() {
        assert_eq!(truncate_to_rune("aé".as_bytes(), 2), b"a");
        assert_eq!(truncate_to_rune(b"abc", 2), b"ab");
    }
}
