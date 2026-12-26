//! Port of Gitaly's `internal/gitaly/diff`: the `git diff --raw --patch` parser with GitLab's
//! diff limits (max/safe-max files, lines and bytes, per-file patch size, overflow and collapse
//! markers), the `--numstat -z` parser, and the `diff-pairs` patch parser behind `DiffBlobs`.

use std::collections::{HashMap, VecDeque};

use tokio::io::{AsyncBufRead, AsyncBufReadExt};
use tonic::Status;

const MAX_FILES_UPPER_BOUND: i64 = 5000;
const MAX_LINES_UPPER_BOUND: i64 = 250_000;
const MAX_BYTES_UPPER_BOUND: i64 = 5000 * 5120;
const SAFE_MAX_FILES_UPPER_BOUND: i64 = 500;
const SAFE_MAX_LINES_UPPER_BOUND: i64 = 25_000;
const SAFE_MAX_BYTES_UPPER_BOUND: i64 = 500 * 5120;
const MAX_PATCH_BYTES_UPPER_BOUND: i64 = 512_000;

/// One file's diff.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Diff {
    pub binary: bool,
    pub overflow_marker: bool,
    pub collapsed: bool,
    pub too_large: bool,
    pub collect_all_paths: bool,
    pub status: u8,
    pub line_count: i64,
    pub byte_count: i64,
    pub from_id: String,
    pub to_id: String,
    pub old_mode: i32,
    pub new_mode: i32,
    pub patch_size: i32,
    pub lines_added: i32,
    pub lines_removed: i32,
    pub from_path: Vec<u8>,
    pub to_path: Vec<u8>,
    pub patch: Vec<u8>,
}

/// GitLab's diff limits (`CommitDiffRequest`'s `max_*`/`safe_max_*` fields).
#[derive(Debug, Clone, Default)]
pub struct Limits {
    pub enforce_limits: bool,
    pub collapse_diffs: bool,
    pub collect_all_paths: bool,
    pub max_files: i64,
    pub max_lines: i64,
    pub max_bytes: i64,
    pub safe_max_files: i64,
    pub safe_max_lines: i64,
    pub safe_max_bytes: i64,
    pub max_patch_bytes: i64,
    pub max_patch_bytes_for_file_extension: HashMap<String, i64>,
    /// Only enforce `max_patch_bytes` (no overflow on file/line/byte totals).
    pub patch_limits_only: bool,
}

impl Limits {
    fn enforce_upper_bound(&mut self) {
        self.max_files = self.max_files.min(MAX_FILES_UPPER_BOUND);
        self.max_lines = self.max_lines.min(MAX_LINES_UPPER_BOUND);
        self.max_bytes = self.max_bytes.min(MAX_BYTES_UPPER_BOUND);
        self.safe_max_files = self.safe_max_files.min(SAFE_MAX_FILES_UPPER_BOUND);
        self.safe_max_lines = self.safe_max_lines.min(SAFE_MAX_LINES_UPPER_BOUND);
        self.safe_max_bytes = self.safe_max_bytes.min(SAFE_MAX_BYTES_UPPER_BOUND);
        self.max_patch_bytes = self.max_patch_bytes.min(MAX_PATCH_BYTES_UPPER_BOUND);
    }

    fn max_patch_bytes_for(&self, to_path: &[u8]) -> i64 {
        if !self.max_patch_bytes_for_file_extension.is_empty() {
            let path = String::from_utf8_lossy(to_path);
            let base = go_base(&path);
            let key = match go_ext(base) {
                "" => base,
                ext => ext,
            };
            if let Some(limit) = self.max_patch_bytes_for_file_extension.get(key) {
                return *limit;
            }
        }
        self.max_patch_bytes
    }
}

/// Go's `filepath.Base`.
fn go_base(p: &str) -> &str {
    let trimmed = p.trim_end_matches('/');
    if trimmed.is_empty() {
        return if p.is_empty() { "." } else { "/" };
    }
    trimmed.rsplit('/').next().unwrap_or(trimmed)
}

/// Go's `filepath.Ext`.
fn go_ext(p: &str) -> &str {
    match p.rfind(['.', '/']) {
        Some(i) if p.as_bytes()[i] == b'.' => &p[i..],
        _ => "",
    }
}

fn parse_err(msg: impl std::fmt::Display) -> Status {
    Status::internal(format!("parse failure: {msg}"))
}

/// Line reader with one line of lookahead.
pub struct Lines<R> {
    r: R,
    peeked: Option<Vec<u8>>,
}

impl<R: AsyncBufRead + Unpin> Lines<R> {
    pub fn new(r: R) -> Self {
        Self { r, peeked: None }
    }

    async fn fill(&mut self) -> Result<bool, Status> {
        if self.peeked.is_none() {
            let mut buf = Vec::new();
            let n = self
                .r
                .read_until(b'\n', &mut buf)
                .await
                .map_err(|e| parse_err(format!("read line: {e}")))?;
            if n == 0 {
                return Ok(false);
            }
            self.peeked = Some(buf);
        }
        Ok(true)
    }

    async fn peek(&mut self) -> Result<Option<&[u8]>, Status> {
        if !self.fill().await? {
            return Ok(None);
        }
        Ok(self.peeked.as_deref())
    }

    async fn next_line(&mut self) -> Result<Option<Vec<u8>>, Status> {
        self.fill().await?;
        Ok(self.peeked.take())
    }
}

/// Parser for `git diff --raw --patch` output (the raw section first, then the patches).
pub struct Parser<R> {
    hex_len: usize,
    limits: Limits,
    lines: Lines<R>,
    raw_lines: VecDeque<Vec<u8>>,
    next_patch_from_path: Option<Vec<u8>>,
    files_processed: i64,
    lines_processed: i64,
    bytes_processed: i64,
    finished: bool,
    stop_patch_collection: bool,
}

impl<R: AsyncBufRead + Unpin> Parser<R> {
    /// Read the raw section of `src` (object ids are `hex_len` hex digits).
    pub async fn new(hex_len: usize, src: R, mut limits: Limits) -> Result<Self, Status> {
        limits.enforce_upper_bound();
        let mut lines = Lines::new(src);
        let mut raw_lines = VecDeque::new();
        // Raw lines start with ':'; the first other line (the blank separator) is consumed.
        while let Some(line) = lines.next_line().await? {
            if !line.starts_with(b":") {
                break;
            }
            if line.last() != Some(&b'\n') {
                // Go's ReadBytes drops a final unterminated line.
                break;
            }
            raw_lines.push_back(line);
        }
        Ok(Self {
            hex_len,
            limits,
            lines,
            raw_lines,
            next_patch_from_path: None,
            files_processed: 0,
            lines_processed: 0,
            bytes_processed: 0,
            finished: false,
            stop_patch_collection: false,
        })
    }

    /// The next diff, `None` when done.
    pub async fn next_diff(&mut self) -> Result<Option<Diff>, Status> {
        if self.finished || self.raw_lines.is_empty() {
            return Ok(None);
        }
        let mut diff = self.initialize_current_diff()?;

        if self.next_patch_from_path.is_none() {
            self.next_patch_from_path = read_diff_header_from_path(&mut self.lines).await?;
        }
        if self.next_patch_from_path.as_deref().unwrap_or_default() != diff.from_path.as_slice() {
            return Ok(Some(diff));
        }
        self.next_patch_from_path = None;

        read_next_diff(&mut self.lines, &mut diff, self.stop_patch_collection).await?;

        self.lines_processed += diff.line_count;
        self.bytes_processed += diff.byte_count;
        diff.patch_size = i32::try_from(diff.patch.len()).unwrap_or(i32::MAX);

        if self.limits.collapse_diffs && self.is_over_safe_limits() && diff.line_count > 0 {
            self.prune_patch(&mut diff);
            diff.collapsed = true;
            if self.limits.collect_all_paths {
                diff.collect_all_paths = true;
            }
        }

        if self.limits.enforce_limits {
            if diff.patch.len() as i64 >= self.limits.max_patch_bytes_for(&diff.to_path) {
                self.prune_patch(&mut diff);
                diff.too_large = true;
            }
            let files_exceeded = self.files_processed - self.limits.max_files;
            let lines_exceeded = self.lines_processed - self.limits.max_lines;
            let bytes_exceeded = self.bytes_processed - self.limits.max_bytes;
            let exceeded = lines_exceeded >= 0 || bytes_exceeded >= 0 || files_exceeded > 0;
            if exceeded && !self.limits.patch_limits_only {
                if self.limits.collect_all_paths {
                    diff.collect_all_paths = true;
                    diff.patch.clear();
                    self.stop_patch_collection = true;
                } else {
                    self.finished = true;
                    diff = Diff::default();
                }
                diff.overflow_marker = true;
            }
        }

        Ok(Some(diff))
    }

    fn prune_patch(&mut self, diff: &mut Diff) {
        self.lines_processed -= diff.line_count;
        self.bytes_processed -= diff.patch.len() as i64;
        diff.patch.clear();
    }

    fn is_over_safe_limits(&self) -> bool {
        self.files_processed > self.limits.safe_max_files
            || self.lines_processed > self.limits.safe_max_lines
            || self.bytes_processed > self.limits.safe_max_bytes
    }

    fn initialize_current_diff(&mut self) -> Result<Diff, Status> {
        let line = self.raw_lines.pop_front().unwrap_or_default();
        let mut diff = parse_raw_line(self.hex_len, &line)?;
        if diff.status == b'T' {
            // A type change shows as a deletion followed by an addition in the patch output.
            let mut added = format!(
                ":{:o} {:o} {} {} A\t",
                0,
                diff.new_mode,
                "0".repeat(self.hex_len),
                diff.to_id
            )
            .into_bytes();
            added.extend_from_slice(&diff.from_path);
            added.push(b'\n');
            diff.new_mode = 0;
            diff.to_id = "0".repeat(self.hex_len);
            self.raw_lines.push_front(added);
        }
        self.files_processed += 1;
        Ok(diff)
    }
}

/// The `a/` path of the next `diff --git` header; `None` at end of output.
async fn read_diff_header_from_path<R: AsyncBufRead + Unpin>(
    lines: &mut Lines<R>,
) -> Result<Option<Vec<u8>>, Status> {
    let Some(line) = lines.next_line().await? else {
        return Ok(None);
    };
    match diff_header_from_path(&line) {
        Some(path) => Ok(Some(unescape(path))),
        None => Err(parse_err("diff header regexp mismatch")),
    }
}

/// `(?m)^diff --git "?a/(.*?)"? "?b/(.*?)"?$` → the first group.
fn diff_header_from_path(line: &[u8]) -> Option<&[u8]> {
    let line = line.strip_suffix(b"\n").unwrap_or(line);
    let rest = line.strip_prefix(b"diff --git ")?;
    if rest.contains(&b'\n') {
        return None;
    }
    let rest = rest.strip_prefix(b"\"").unwrap_or(rest);
    let rest = rest.strip_prefix(b"a/")?;
    // Lazy group: the shortest prefix followed by `"? "?b/`.
    (0..=rest.len()).find_map(|i| {
        let tail = &rest[i..];
        let tail = tail.strip_prefix(b"\"").unwrap_or(tail);
        let tail = tail.strip_prefix(b" ")?;
        let tail = tail.strip_prefix(b"\"").unwrap_or(tail);
        tail.starts_with(b"b/").then_some(&rest[..i])
    })
}

/// Read one file's patch lines up to the next `diff --git` header.
async fn read_next_diff<R: AsyncBufRead + Unpin>(
    lines: &mut Lines<R>,
    diff: &mut Diff,
    skip_patch: bool,
) -> Result<(), Status> {
    loop {
        let Some(line) = lines.peek().await? else {
            return Ok(());
        };
        let has = |prefixes: &[&[u8]]| prefixes.iter().any(|p| line.starts_with(p));
        enum Action {
            Stop,
            Discard,
            Chunk { stats: bool },
        }
        let action = if line.starts_with(b"diff --git") {
            Action::Stop
        } else if has(&[b"---", b"+++"]) && diff.patch.is_empty() {
            Action::Discard
        } else if line.starts_with(b"@@") {
            Action::Chunk { stats: false }
        } else if line.starts_with(b"Binary") {
            diff.binary = true;
            Action::Chunk { stats: true }
        } else if has(&[b"-", b"+", b" ", b"\\", b"~\n"]) {
            Action::Chunk { stats: true }
        } else {
            Action::Discard
        };
        match action {
            Action::Stop => return Ok(()),
            Action::Discard => {
                lines.next_line().await?;
            }
            Action::Chunk { stats } => {
                let line = lines.next_line().await?.unwrap_or_default();
                if stats {
                    match line.first() {
                        Some(b'+') => diff.lines_added += 1,
                        Some(b'-') => diff.lines_removed += 1,
                        _ => {}
                    }
                    diff.byte_count += line.len() as i64;
                    diff.line_count += 1;
                }
                if !skip_patch {
                    diff.patch.extend_from_slice(&line);
                }
            }
        }
    }
}

/// `:<old mode> <new mode> <old id> <new id> <status>\t<path>[\t<path>]`.
fn parse_raw_line(hex_len: usize, line: &[u8]) -> Result<Diff, Status> {
    let mismatch = || parse_err("raw line regexp mismatch");
    let line = line.strip_suffix(b"\n").unwrap_or(line);
    let rest = line.strip_prefix(b":").ok_or_else(mismatch)?;
    let (meta, paths) = match rest.iter().position(|&b| b == b'\t') {
        Some(i) => (&rest[..i], &rest[i + 1..]),
        None => return Err(mismatch()),
    };
    let fields: Vec<&[u8]> = meta.split(|&b| b == b' ').collect();
    let [old_mode, new_mode, from_id, to_id, status] = fields.as_slice() else {
        return Err(mismatch());
    };
    let digits = |f: &[u8]| !f.is_empty() && f.iter().all(u8::is_ascii_digit);
    let hex = |f: &[u8]| f.len() == hex_len && f.iter().all(u8::is_ascii_hexdigit);
    let status_ok = matches!(
        status.first(),
        Some(b'A' | b'D' | b'T' | b'U' | b'X' | b'M' | b'R' | b'C')
    ) && status[1..].iter().all(u8::is_ascii_digit);
    if !digits(old_mode) || !digits(new_mode) || !hex(from_id) || !hex(to_id) || !status_ok {
        return Err(mismatch());
    }
    let mode = |m: &[u8]| {
        std::str::from_utf8(m)
            .ok()
            .and_then(|s| i64::from_str_radix(s, 8).ok())
            .map(|v| v as i32)
            .ok_or_else(|| parse_err("raw mode"))
    };
    let (from, to) = match paths.iter().position(|&b| b == b'\t') {
        Some(i) => (&paths[..i], Some(&paths[i + 1..])),
        None => (paths, None),
    };
    let from_path = unescape(unquote(from));
    let status = status[0];
    let to_path = if matches!(status, b'C' | b'R') {
        unescape(unquote(to.unwrap_or_default()))
    } else {
        from_path.clone()
    };
    Ok(Diff {
        old_mode: mode(old_mode)?,
        new_mode: mode(new_mode)?,
        from_id: String::from_utf8_lossy(from_id).into_owned(),
        to_id: String::from_utf8_lossy(to_id).into_owned(),
        status,
        from_path,
        to_path,
        ..Diff::default()
    })
}

/// Strip surrounding double quotes.
fn unquote(s: &[u8]) -> &[u8] {
    if s.len() >= 2 && s[0] == b'"' && s[s.len() - 1] == b'"' {
        &s[1..s.len() - 1]
    } else {
        s
    }
}

/// Undo git's C-style path quoting (Gitaly's `unescape`).
pub fn unescape(s: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(s.len());
    let mut i = 0;
    while i < s.len() {
        if s[i] == b'\\' {
            if i + 3 < s.len() && s[i + 1..i + 4].iter().all(u8::is_ascii_digit) {
                let octal = std::str::from_utf8(&s[i + 1..i + 4])
                    .ok()
                    .and_then(|o| u8::from_str_radix(o, 8).ok());
                if let Some(byte) = octal {
                    out.push(byte);
                    i += 4;
                    continue;
                }
            }
            if i + 1 < s.len() {
                let c = s[i + 1];
                let byte = match c {
                    b'"' | b'\\' | b'/' | b'\'' => c,
                    b'a' => 0x07,
                    b'b' => 0x08,
                    b'f' => 0x0c,
                    b'n' => b'\n',
                    b'r' => b'\r',
                    b't' => b'\t',
                    b'v' => 0x0b,
                    _ => {
                        out.push(b'\\');
                        c
                    }
                };
                out.push(byte);
                i += 2;
                continue;
            }
        }
        out.push(s[i]);
        i += 1;
    }
    out
}

/// One `git diff --numstat -z` record.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NumStat {
    pub path: Vec<u8>,
    pub old_path: Vec<u8>,
    pub additions: i32,
    pub deletions: i32,
}

async fn read_nul<R: AsyncBufRead + Unpin>(r: &mut R) -> Result<Option<Vec<u8>>, Status> {
    let mut buf = Vec::new();
    let n = r
        .read_until(0, &mut buf)
        .await
        .map_err(|e| Status::internal(format!("reading numstat: {e}")))?;
    Ok((n > 0 && buf.last() == Some(&0)).then_some(buf))
}

/// Parse the next `--numstat -z` record from `r`; `None` at end of output.
pub async fn next_numstat<R: AsyncBufRead + Unpin>(r: &mut R) -> Result<Option<NumStat>, Status> {
    let Some(data) = read_nul(r).await? else {
        return Ok(None);
    };
    let bad = || {
        Status::internal(format!(
            "error parsing {:?}",
            String::from_utf8_lossy(&data)
        ))
    };
    let mut split = data.splitn(3, |&b| b == b'\t');
    let (Some(add), Some(del), Some(rest)) = (split.next(), split.next(), split.next()) else {
        return Err(bad());
    };
    let num = |n: &[u8]| -> Result<i32, Status> {
        if n == b"-" {
            return Ok(0);
        }
        std::str::from_utf8(n)
            .ok()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| Status::internal("error converting diff num stat"))
    };
    let mut stat = NumStat {
        additions: num(add)?,
        deletions: num(del)?,
        ..NumStat::default()
    };
    if rest.is_empty() {
        return Err(bad());
    }
    if rest != [0] {
        stat.path = rest[..rest.len() - 1].to_vec();
        return Ok(Some(stat));
    }
    let eof = || Status::internal("unexpected end of numstat output");
    let old = read_nul(r).await?.ok_or_else(eof)?;
    let new = read_nul(r).await?.ok_or_else(eof)?;
    stat.old_path = old[..old.len() - 1].to_vec();
    stat.path = new[..new.len() - 1].to_vec();
    Ok(Some(stat))
}

/// A raw diff entry fed to `git diff-pairs` (Gitaly's `diff.Raw`).
#[derive(Debug, Clone, Default)]
pub struct Raw {
    pub src_mode: i32,
    pub dst_mode: i32,
    pub src_oid: String,
    pub dst_oid: String,
    pub status: u8,
    pub score: i32,
    pub src_path: Vec<u8>,
    pub dst_path: Vec<u8>,
}

impl Raw {
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = format!(
            ":{:06o} {:06o} {} {} {}",
            self.src_mode, self.dst_mode, self.src_oid, self.dst_oid, self.status as char
        )
        .into_bytes();
        if matches!(self.status, b'R' | b'C') {
            out.extend_from_slice(format!("{:03}", self.score).as_bytes());
        }
        out.push(0);
        out.extend_from_slice(&self.src_path);
        if !self.dst_path.is_empty() {
            out.push(0);
            out.extend_from_slice(&self.dst_path);
        }
        out.push(0);
        out
    }
}

/// Matches `git diff-pairs` patch output back to the raw entries that produced it.
pub struct PatchParser<R> {
    lines: Lines<R>,
    raw: VecDeque<Raw>,
    patch_limit: i32,
    hex_len: usize,
    next_src_path: Option<Vec<u8>>,
}

impl<R: AsyncBufRead + Unpin> PatchParser<R> {
    pub fn new(src: R, raw: Vec<Raw>, patch_limit: i32, hex_len: usize) -> Self {
        Self {
            lines: Lines::new(src),
            raw: raw.into(),
            patch_limit,
            hex_len,
            next_src_path: None,
        }
    }

    pub async fn next_diff(&mut self) -> Result<Option<Diff>, Status> {
        let Some(mut raw) = self.raw.pop_front() else {
            return Ok(None);
        };
        if raw.status == b'T' {
            let mut added = raw.clone();
            added.src_mode = 0;
            added.src_oid = "0".repeat(self.hex_len);
            added.status = b'A';
            raw.dst_mode = 0;
            raw.dst_oid = "0".repeat(self.hex_len);
            raw.status = b'R';
            self.raw.push_front(added);
        }
        let mut diff = Diff {
            from_id: raw.src_oid.clone(),
            to_id: raw.dst_oid.clone(),
            from_path: raw.src_path.clone(),
            to_path: raw.dst_path.clone(),
            ..Diff::default()
        };
        if self.next_src_path.is_none() {
            self.next_src_path = read_diff_header_from_path(&mut self.lines).await?;
        }
        if self.next_src_path.as_deref() == Some(raw.src_path.as_slice()) {
            self.next_src_path = None;
            read_next_diff(&mut self.lines, &mut diff, false).await?;
            diff.patch_size = i32::try_from(diff.patch.len()).unwrap_or(i32::MAX);
            if self.patch_limit != 0 && diff.patch_size > self.patch_limit {
                diff.too_large = true;
                diff.patch.clear();
            }
        }
        Ok(Some(diff))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    const A: &str = "1111111111111111111111111111111111111111";
    const B: &str = "2222222222222222222222222222222222222222";

    fn output(files: &[(&str, &str)]) -> Vec<u8> {
        let mut raw = String::new();
        let mut patch = String::new();
        for (path, body) in files {
            raw.push_str(&format!(":100644 100644 {A} {B} M\t{path}\n"));
            patch.push_str(&format!(
                "diff --git a/{path} b/{path}\nindex {A}..{B} 100644\n--- a/{path}\n+++ b/{path}\n{body}"
            ));
        }
        format!("{raw}\n{patch}").into_bytes()
    }

    async fn parse_all(data: &[u8], limits: Limits) -> Vec<Diff> {
        let mut p = Parser::new(40, data, limits).await.unwrap();
        let mut out = Vec::new();
        while let Some(d) = p.next_diff().await.unwrap() {
            out.push(d);
        }
        out
    }

    #[tokio::test]
    async fn parses_patches_and_stats() {
        let data = output(&[
            ("a.txt", "@@ -1 +1,2 @@\n-old\n+new\n+more\n"),
            (
                "b c.txt",
                "@@ -1 +1 @@\n-x\n\\ No newline at end of file\n+y\n",
            ),
        ]);
        let diffs = parse_all(&data, Limits::default()).await;
        assert_eq!(diffs.len(), 2);
        assert_eq!(diffs[0].from_path, b"a.txt");
        assert_eq!(diffs[0].patch, b"@@ -1 +1,2 @@\n-old\n+new\n+more\n");
        assert_eq!((diffs[0].lines_added, diffs[0].lines_removed), (2, 1));
        assert_eq!(diffs[1].to_path, b"b c.txt");
        assert_eq!(diffs[1].from_id, A);
        assert_eq!(diffs[1].old_mode, 0o100644);
    }

    #[tokio::test]
    async fn overflows_on_max_files() {
        let data = output(&[
            ("a", "@@ -1 +1 @@\n-a\n+b\n"),
            ("b", "@@ -1 +1 @@\n-a\n+b\n"),
            ("c", "@@ -1 +1 @@\n-a\n+b\n"),
        ]);
        let limits = Limits {
            enforce_limits: true,
            max_files: 2,
            max_lines: 1000,
            max_bytes: 100_000,
            max_patch_bytes: 100_000,
            ..Limits::default()
        };
        let diffs = parse_all(&data, limits).await;
        assert_eq!(diffs.len(), 3);
        assert!(!diffs[1].overflow_marker);
        assert_eq!(
            diffs[2],
            Diff {
                overflow_marker: true,
                ..Diff::default()
            }
        );
    }

    #[tokio::test]
    async fn collapses_over_safe_limits_and_marks_too_large() {
        let data = output(&[
            ("a.txt", "@@ -1 +1 @@\n-a\n+b\n"),
            ("b.md", "@@ -1 +1 @@\n-a\n+b\n"),
        ]);
        let mut ext = HashMap::new();
        ext.insert(".md".to_owned(), 5);
        let limits = Limits {
            enforce_limits: true,
            collapse_diffs: true,
            max_files: 100,
            max_lines: 1000,
            max_bytes: 100_000,
            max_patch_bytes: 100_000,
            max_patch_bytes_for_file_extension: ext,
            safe_max_files: 1,
            safe_max_lines: 1000,
            safe_max_bytes: 100_000,
            ..Limits::default()
        };
        let diffs = parse_all(&data, limits).await;
        assert!(!diffs[0].collapsed);
        assert!(diffs[1].collapsed);
        assert!(diffs[1].patch.is_empty());
        assert!(!diffs[1].too_large);
    }

    #[test]
    fn parses_headers_and_escapes() {
        assert_eq!(
            diff_header_from_path(b"diff --git a/x y b/x y\n"),
            Some(&b"x y"[..])
        );
        assert_eq!(
            diff_header_from_path(b"diff --git \"a/t\\tb\" \"b/t\\tb\"\n"),
            Some(&b"t\\tb"[..])
        );
        assert_eq!(unescape(b"t\\tb\\303\\244"), b"t\tb\xc3\xa4");
        assert_eq!(go_ext("foo.tar.gz"), ".gz");
        assert_eq!(go_base("dir/Makefile"), "Makefile");
    }

    #[tokio::test]
    async fn parses_numstat() {
        let data = b"1\t2\ta.txt\0-\t-\tbin\x003\t0\t\0old\0new\0";
        let mut r = &data[..];
        let a = next_numstat(&mut r).await.unwrap().unwrap();
        assert_eq!(
            (a.additions, a.deletions, a.path.as_slice()),
            (1, 2, &b"a.txt"[..])
        );
        let b = next_numstat(&mut r).await.unwrap().unwrap();
        assert_eq!((b.additions, b.path.as_slice()), (0, &b"bin"[..]));
        let c = next_numstat(&mut r).await.unwrap().unwrap();
        assert_eq!(
            (c.old_path.as_slice(), c.path.as_slice()),
            (&b"old"[..], &b"new"[..])
        );
        assert!(next_numstat(&mut r).await.unwrap().is_none());
    }
}
