//! Plumbing shared by `OperationService` and `ConflictsService`, mirroring Gitaly's `localrepo`
//! helpers: signatures, commit writing, `git merge-tree`, merge-tree based rebase, commit parsing,
//! structured error details, and the hooks + publish step every user-visible ref change takes.
//!
//! Objects are created without a worktree in a [`Scratch`] repository. [`quarantined`] gives the
//! view Gitaly calls a "quarantined repo": refs of the synced cache, objects of the cache plus the
//! scratch, new objects written into the scratch only.

use std::ffi::OsStr;
use std::process::Stdio;
use std::sync::Arc;

use gitaly_proto::{
    AccessCheckError, CommitAuthor, GitCommit, ReferenceUpdateError, Repository, SignatureType,
    User,
};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tonic::{Code, Status};

use crate::git::{self, GitDir, Output};
use crate::gitlab::{Change, HookContext, HookError, changes_text};
use crate::state::{AppState, OpenRepo};
use crate::write::{self, PublishError, Scratch, Update};

/// Gitaly truncates commit bodies and tag messages to this many bytes (`body_size` keeps the size).
pub const MAX_MESSAGE_SIZE: usize = 10 * 1024;

// ---------------------------------------------------------------------------------------------
// Structured errors
// ---------------------------------------------------------------------------------------------

/// `google.rpc.Status`, the payload of `grpc-status-details-bin`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct RpcStatus {
    #[prost(int32, tag = "1")]
    pub code: i32,
    #[prost(string, tag = "2")]
    pub message: String,
    #[prost(message, repeated, tag = "3")]
    pub details: Vec<prost_types::Any>,
}

/// A status carrying one `gitaly.<type_name>` detail, like Gitaly's `structerr.WithDetail`.
pub fn detailed<M: prost::Message>(
    code: Code,
    message: impl Into<String>,
    type_name: &str,
    detail: &M,
) -> Status {
    let message = message.into();
    let status = RpcStatus {
        code: code as i32,
        message: message.clone(),
        details: vec![prost_types::Any {
            type_url: format!("type.googleapis.com/gitaly.{type_name}"),
            value: detail.encode_to_vec(),
        }],
    };
    Status::with_details(code, message, prost::Message::encode_to_vec(&status).into())
}

/// A plain Go error returned from a Gitaly handler reaches the client as `Unknown`.
pub fn unknown(message: impl Into<String>) -> Status {
    Status::new(Code::Unknown, message)
}

// ---------------------------------------------------------------------------------------------
// Signatures
// ---------------------------------------------------------------------------------------------

/// A commit/tag identity: sanitized name and email, unix seconds and `+hhmm` offset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Signature {
    pub name: String,
    pub email: String,
    pub seconds: i64,
    pub tz: String,
}

impl Signature {
    pub fn new(name: &[u8], email: &[u8], seconds: i64, tz: String) -> Self {
        Self {
            name: sanitize(name),
            email: sanitize(email),
            seconds,
            tz,
        }
    }

    /// Git's internal date format, accepted by `GIT_*_DATE` for any timestamp.
    pub fn git_date(&self) -> String {
        format!("@{} {}", self.seconds, self.tz)
    }

    /// `Name <email> <seconds> <tz>` as written into commit and tag headers.
    pub fn ident(&self) -> String {
        format!(
            "{} <{}> {} {}",
            self.name, self.email, self.seconds, self.tz
        )
    }
}

fn sanitize(b: &[u8]) -> String {
    String::from_utf8_lossy(b).replace(['\n', '<', '>'], "")
}

/// `+hhmm` offset of the IANA zone `zone` at `seconds` (empty and `UTC` are UTC, like Go's
/// `time.LoadLocation`).
pub fn tz_offset(zone: &str, seconds: i64) -> Result<String, Status> {
    let tz = match zone {
        "" | "UTC" => jiff::tz::TimeZone::UTC,
        "Local" => jiff::tz::TimeZone::system(),
        other => jiff::tz::TimeZone::get(other)
            .map_err(|_| Status::invalid_argument(format!("unknown time zone {other}")))?,
    };
    let ts = jiff::Timestamp::from_second(seconds)
        .map_err(|e| Status::invalid_argument(format!("invalid timestamp: {e}")))?;
    let offset = tz.to_offset(ts).seconds();
    let sign = if offset < 0 { '-' } else { '+' };
    let abs = offset.unsigned_abs();
    Ok(format!("{sign}{:02}{:02}", abs / 3600, (abs % 3600) / 60))
}

/// Gitaly's `git.SignatureFromRequest`: the user's name and email, the request timestamp (or now)
/// in the user's timezone.
pub fn signature_from_request(
    user: Option<&User>,
    timestamp: Option<&prost_types::Timestamp>,
) -> Result<Signature, Status> {
    let seconds = match timestamp {
        Some(t) => t.seconds,
        None => std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs() as i64),
    };
    let user = user.cloned().unwrap_or_default();
    let tz = tz_offset(&user.timezone, seconds)?;
    Ok(Signature::new(&user.name, &user.email, seconds, tz))
}

// ---------------------------------------------------------------------------------------------
// Running git
// ---------------------------------------------------------------------------------------------

/// The quarantined view of a synced repository: its refs, its objects plus the scratch's, new
/// objects land in the scratch.
pub fn quarantined(dir: &GitDir, scratch: &Scratch) -> GitDir {
    GitDir {
        path: dir.path.clone(),
        object_dir: Some(scratch.object_dir()),
        exec: dir.exec.clone(),
        live_packs: dir.live_packs.clone(),
    }
}

/// Run a prepared command, feeding `stdin`, and collect its output.
pub async fn run_cmd(mut cmd: Command, stdin: Option<Vec<u8>>) -> Result<Output, Status> {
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
    let out = child
        .wait_with_output()
        .await
        .map_err(|e| Status::internal(format!("waiting for git: {e}")))?;
    Ok(Output {
        status: out.status,
        stdout: out.stdout,
        stderr: out.stderr,
    })
}

/// Run git and return trimmed stdout as a string; non-zero exit is `Internal` with `what`.
pub async fn run_str<I, S>(repo: &GitDir, args: I, what: &str) -> Result<String, Status>
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    let out = git::run_raw(repo, args, None).await?;
    if !out.success() {
        return Err(Status::internal(format!("{what}: {}", out.stderr_str())));
    }
    Ok(out.stdout_str().trim().to_owned())
}

/// Gitaly's `ResolveRevision`: plain `rev-parse --verify <rev>` (works for `<tree>:<path>`).
pub async fn resolve_revision(repo: &GitDir, rev: &[u8]) -> Result<Option<String>, Status> {
    if rev.is_empty() || rev.first() == Some(&b'-') {
        return Ok(None);
    }
    let out = git::run_raw(
        repo,
        [
            OsStr::new("rev-parse"),
            OsStr::new("--verify"),
            OsStr::new("--quiet"),
            git::os_str(rev),
        ],
        None,
    )
    .await?;
    Ok(out
        .success()
        .then(|| out.stdout_str().trim().to_owned())
        .filter(|s| !s.is_empty()))
}

/// `rev-parse --verify <rev>^{commit}`.
pub async fn resolve_commit(repo: &GitDir, rev: &[u8]) -> Result<Option<String>, Status> {
    let mut spec = rev.to_vec();
    spec.extend_from_slice(b"^{commit}");
    git::rev_parse(repo, &spec).await
}

/// The direct value of a fully qualified reference (no peeling), `None` when missing.
pub async fn read_ref(repo: &GitDir, name: &[u8]) -> Result<Option<String>, Status> {
    let out = git::run_raw(
        repo,
        [
            OsStr::new("show-ref"),
            OsStr::new("--verify"),
            OsStr::new("--hash"),
            OsStr::new("--end-of-options"),
            git::os_str(name),
        ],
        None,
    )
    .await?;
    Ok(out
        .success()
        .then(|| out.stdout_str().trim().to_owned())
        .filter(|s| !s.is_empty()))
}

/// Whether `ancestor` is an ancestor of (or equal to) `descendant`.
pub async fn is_ancestor(repo: &GitDir, ancestor: &str, descendant: &str) -> Result<bool, Status> {
    let out = git::run_raw(
        repo,
        ["merge-base", "--is-ancestor", ancestor, descendant],
        None,
    )
    .await?;
    match out.status.code() {
        Some(0) => Ok(true),
        Some(1) => Ok(false),
        _ => Err(Status::internal(format!(
            "checking for ancestry: {}",
            out.stderr_str()
        ))),
    }
}

/// Whether any `refs/heads/*` exists.
pub async fn has_branches(repo: &GitDir) -> Result<bool, Status> {
    let out = run_str(
        repo,
        [
            "for-each-ref",
            "--count=1",
            "--format=%(refname)",
            "refs/heads/",
        ],
        "has branches",
    )
    .await?;
    Ok(!out.is_empty())
}

/// The repository's object format.
pub async fn object_format(repo: &GitDir) -> Result<String, Status> {
    run_str(repo, ["rev-parse", "--show-object-format"], "object format").await
}

pub fn zero_oid_for(format: &str) -> String {
    if format == "sha256" {
        "0".repeat(64)
    } else {
        "0".repeat(40)
    }
}

pub fn empty_tree_for(format: &str) -> &'static str {
    if format == "sha256" {
        "6ef19b41225c5369f1c104d45d8d85efa9b057b53b14b4b9b939dd74decc5321"
    } else {
        "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
    }
}

/// Gitaly's `ObjectHash.ValidateHex`.
pub fn validate_hex(format: &str, hex: &str) -> Result<(), String> {
    let len = if format == "sha256" { 64 } else { 40 };
    if hex.len() != len {
        return Err(format!(
            "invalid object ID: {hex:?}, expected length {len}, got {}",
            hex.len()
        ));
    }
    if !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(format!("invalid object ID: {hex:?}"));
    }
    Ok(())
}

/// Resolve a request's `expected_old_oid` the way Gitaly does: it must be a full object id of the
/// right hash and (unless it is the zero id and `allow_zero`) name an existing object.
pub async fn resolve_expected_old_oid(
    repo: &GitDir,
    format: &str,
    hex: &str,
    allow_zero: bool,
) -> Result<String, Status> {
    validate_hex(format, hex)
        .map_err(|e| Status::invalid_argument(format!("invalid expected old object ID: {e}")))?;
    if allow_zero && hex == zero_oid_for(format) {
        return Ok(hex.to_owned());
    }
    git::rev_parse(repo, hex.as_bytes()).await?.ok_or_else(|| {
        Status::invalid_argument(
            "cannot resolve expected old object ID: reference not found".to_string(),
        )
    })
}

/// Write `content` as a blob into the quarantine.
pub async fn write_blob(repo: &GitDir, content: Vec<u8>) -> Result<String, Status> {
    let cmd = git::command(repo, ["hash-object", "-w", "--stdin", "--no-filters"]);
    let out = run_cmd(cmd, Some(content)).await?;
    if !out.success() {
        return Err(Status::internal(format!(
            "writing blob: {}",
            out.stderr_str()
        )));
    }
    Ok(out.stdout_str().trim().to_owned())
}

/// Read an object's raw content (`cat-file <type> <rev>`).
pub async fn read_object(repo: &GitDir, kind: &str, rev: &[u8]) -> Result<Option<Vec<u8>>, Status> {
    let out = git::run_raw(
        repo,
        [OsStr::new("cat-file"), OsStr::new(kind), git::os_str(rev)],
        None,
    )
    .await?;
    Ok(out.success().then_some(out.stdout))
}

/// `cat-file -t`.
pub async fn object_type(repo: &GitDir, rev: &[u8]) -> Result<Option<String>, Status> {
    let out = git::run_raw(
        repo,
        [OsStr::new("cat-file"), OsStr::new("-t"), git::os_str(rev)],
        None,
    )
    .await?;
    Ok(out
        .success()
        .then(|| out.stdout_str().trim().to_owned())
        .filter(|s| !s.is_empty()))
}

// ---------------------------------------------------------------------------------------------
// Commits
// ---------------------------------------------------------------------------------------------

/// Everything `commit-tree` needs.
pub struct CommitSpec<'a> {
    pub tree: &'a str,
    pub parents: Vec<String>,
    pub author: &'a Signature,
    pub committer: &'a Signature,
    pub message: &'a [u8],
}

/// `git commit-tree` (unsigned) into the quarantine; the message is taken verbatim.
pub async fn write_commit(repo: &GitDir, spec: CommitSpec<'_>) -> Result<String, Status> {
    let mut args: Vec<String> = vec!["commit-tree".into(), spec.tree.into()];
    for p in &spec.parents {
        args.push("-p".into());
        args.push(p.clone());
    }
    args.push("-F".into());
    args.push("-".into());
    let mut cmd = git::command(repo, &args);
    cmd.env("GIT_AUTHOR_NAME", &spec.author.name)
        .env("GIT_AUTHOR_EMAIL", &spec.author.email)
        .env("GIT_AUTHOR_DATE", spec.author.git_date())
        .env("GIT_COMMITTER_NAME", &spec.committer.name)
        .env("GIT_COMMITTER_EMAIL", &spec.committer.email)
        .env("GIT_COMMITTER_DATE", spec.committer.git_date());
    let out = run_cmd(cmd, Some(spec.message.to_vec())).await?;
    if !out.success() {
        return Err(Status::internal(format!(
            "commit-tree: {}",
            out.stderr_str()
        )));
    }
    Ok(out.stdout_str().trim().to_owned())
}

/// A parsed commit object.
#[derive(Debug, Clone, Default)]
pub struct Commit {
    pub id: String,
    pub tree: String,
    pub parents: Vec<String>,
    pub author: CommitAuthor,
    pub committer: CommitAuthor,
    pub encoding: String,
    pub signature_type: i32,
    pub message: Vec<u8>,
}

impl Commit {
    /// Parse a raw commit object (`cat-file commit`), like Gitaly's catfile parser.
    pub fn parse(id: &str, raw: &[u8]) -> Self {
        let mut c = Commit {
            id: id.to_owned(),
            ..Commit::default()
        };
        let mut rest = raw;
        let mut in_signature = false;
        loop {
            if rest.is_empty() {
                break;
            }
            let (line, after) = match rest.iter().position(|&b| b == b'\n') {
                Some(i) => (&rest[..i], &rest[i + 1..]),
                None => (rest, &rest[rest.len()..]),
            };
            rest = after;
            if line.is_empty() {
                c.message = rest.to_vec();
                break;
            }
            if in_signature && line.first() == Some(&b' ') {
                continue;
            }
            in_signature = false;
            let (key, value) = match line.iter().position(|&b| b == b' ') {
                Some(i) => (&line[..i], &line[i + 1..]),
                None => (line, &line[line.len()..]),
            };
            let value_str = String::from_utf8_lossy(value).into_owned();
            match key {
                b"tree" => c.tree = value_str,
                b"parent" => c.parents.push(value_str),
                b"author" => c.author = parse_author(value),
                b"committer" => c.committer = parse_author(value),
                b"encoding" => c.encoding = value_str,
                b"gpgsig" | b"gpgsig-sha256" => {
                    if c.signature_type == 0 {
                        c.signature_type = detect_signature_type(&value_str) as i32;
                    }
                    in_signature = true;
                }
                _ => {}
            }
        }
        c
    }

    /// Gitaly's `GitCommit` representation.
    pub fn to_proto(&self) -> GitCommit {
        let body = &self.message;
        let subject = {
            let first = body.split(|&b| b == b'\n').next().unwrap_or_default();
            let mut s = first.to_vec();
            while matches!(s.last(), Some(b'\r' | b'\n')) {
                s.pop();
            }
            s
        };
        GitCommit {
            id: self.id.clone(),
            subject: if body.is_empty() { Vec::new() } else { subject },
            body: body[..body.len().min(MAX_MESSAGE_SIZE)].to_vec(),
            body_size: body.len() as i64,
            author: Some(self.author.clone()),
            committer: Some(self.committer.clone()),
            parent_ids: self.parents.clone(),
            signature_type: self.signature_type,
            tree_id: self.tree.clone(),
            encoding: self.encoding.clone(),
            ..GitCommit::default()
        }
    }

    /// The author as a signature (date and timezone kept as recorded).
    pub fn author_signature(&self) -> Signature {
        Signature {
            name: String::from_utf8_lossy(&self.author.name).into_owned(),
            email: String::from_utf8_lossy(&self.author.email).into_owned(),
            seconds: self.author.date.as_ref().map_or(0, |d| d.seconds),
            tz: String::from_utf8_lossy(&self.author.timezone).into_owned(),
        }
    }
}

fn parse_author(line: &[u8]) -> CommitAuthor {
    let mut author = CommitAuthor::default();
    let Some(lt) = line.iter().position(|&b| b == b'<') else {
        author.name = line.strip_suffix(b" ").unwrap_or(line).to_vec();
        return author;
    };
    let name = &line[..lt];
    author.name = name.strip_suffix(b" ").unwrap_or(name).to_vec();
    let rest = &line[lt + 1..];
    let Some(gt) = rest.iter().position(|&b| b == b'>') else {
        return author;
    };
    author.email = rest[..gt].to_vec();
    let tail = String::from_utf8_lossy(&rest[gt + 1..]).into_owned();
    let fields: Vec<&str> = tail.split_whitespace().collect();
    if let Some(sec) = fields.first() {
        author.date = Some(prost_types::Timestamp {
            seconds: sec.parse().unwrap_or(0),
            nanos: 0,
        });
    }
    if fields.len() == 2 {
        author.timezone = fields[1].as_bytes().to_vec();
    }
    author
}

pub fn detect_signature_type(line: &str) -> SignatureType {
    match line.trim_end_matches('\n') {
        "-----BEGIN SIGNED MESSAGE-----" => SignatureType::X509,
        "-----BEGIN PGP MESSAGE-----" | "-----BEGIN PGP SIGNATURE-----" => SignatureType::Pgp,
        "-----BEGIN SSH SIGNATURE-----" => SignatureType::Ssh,
        _ => SignatureType::None,
    }
}

/// Read and parse the commit `rev` resolves to (`None` when it is not a commit).
pub async fn read_commit(repo: &GitDir, rev: &[u8]) -> Result<Option<Commit>, Status> {
    let Some(id) = resolve_commit(repo, rev).await? else {
        return Ok(None);
    };
    let Some(raw) = read_object(repo, "commit", id.as_bytes()).await? else {
        return Ok(None);
    };
    Ok(Some(Commit::parse(&id, &raw)))
}

// ---------------------------------------------------------------------------------------------
// merge-tree
// ---------------------------------------------------------------------------------------------

/// One line of `merge-tree`'s conflicted file info.
#[derive(Debug, Clone, Default)]
pub struct ConflictEntry {
    pub path: Vec<u8>,
    pub mode: i32,
    /// 1 ancestor, 2 ours, 3 theirs; 0 with `--name-only`.
    pub stage: u8,
}

#[derive(Debug)]
pub enum MergeResult {
    Clean(String),
    Conflict {
        tree: String,
        entries: Vec<ConflictEntry>,
    },
}

/// Conflicting file names, first occurrence order, deduplicated (`ConflictedFiles()`).
pub fn conflicted_files(entries: &[ConflictEntry]) -> Vec<Vec<u8>> {
    let mut out: Vec<Vec<u8>> = Vec::new();
    for e in entries {
        if !out.contains(&e.path) {
            out.push(e.path.clone());
        }
    }
    out
}

pub struct MergeTreeOpts<'a> {
    pub merge_base: Option<&'a str>,
    pub allow_unrelated: bool,
    pub name_only: bool,
}

/// `git merge-tree --write-tree` (Gitaly's `localrepo.MergeTree`).
pub async fn merge_tree(
    repo: &GitDir,
    ours: &str,
    theirs: &str,
    opts: MergeTreeOpts<'_>,
) -> Result<MergeResult, Status> {
    let mut args: Vec<String> = vec!["merge-tree".into(), "-z".into(), "--write-tree".into()];
    if opts.allow_unrelated {
        args.push("--allow-unrelated-histories".into());
    }
    if opts.name_only {
        args.push("--name-only".into());
    }
    if let Some(base) = opts.merge_base {
        args.push(format!("--merge-base={base}"));
    }
    args.push(ours.into());
    args.push(theirs.into());
    let out = git::run_raw(repo, &args, None).await?;
    match out.status.code() {
        Some(0) => {
            let tree = out
                .stdout
                .split(|&b| b == 0)
                .next()
                .map(|t| String::from_utf8_lossy(t).trim().to_owned())
                .unwrap_or_default();
            Ok(MergeResult::Clean(tree))
        }
        Some(1) => parse_merge_conflict(&out.stdout, opts.name_only),
        _ => {
            let stderr = out.stderr_str();
            if stderr == "fatal: refusing to merge unrelated histories" {
                return Err(Status::internal("unrelated histories"));
            }
            Err(Status::internal(format!("merge-tree: {stderr}")))
        }
    }
}

fn parse_merge_conflict(stdout: &[u8], name_only: bool) -> Result<MergeResult, Status> {
    let split = stdout
        .windows(2)
        .position(|w| w == b"\0\0")
        .ok_or_else(|| {
            Status::internal(format!(
                "couldn't parse merge tree output: {}",
                String::from_utf8_lossy(stdout)
            ))
        })?;
    let mut fields = stdout[..split].split(|&b| b == 0);
    let tree = fields
        .next()
        .map(|t| String::from_utf8_lossy(t).into_owned())
        .unwrap_or_default();
    let mut entries = Vec::new();
    for line in fields {
        if name_only {
            entries.push(ConflictEntry {
                path: line.to_vec(),
                ..ConflictEntry::default()
            });
            continue;
        }
        let tab = line.iter().position(|&b| b == b'\t').ok_or_else(|| {
            Status::internal(format!(
                "parsing conflicting file info: {}",
                String::from_utf8_lossy(line)
            ))
        })?;
        let info = String::from_utf8_lossy(&line[..tab]).into_owned();
        let parts: Vec<&str> = info.split_whitespace().collect();
        if parts.len() != 3 {
            return Err(Status::internal(format!(
                "parsing conflicting file info: {info}"
            )));
        }
        let mode = i32::from_str_radix(parts[0], 8)
            .map_err(|e| Status::internal(format!("parsing mode: {e}")))?;
        let stage: u8 = parts[2]
            .parse()
            .map_err(|e| Status::internal(format!("converting stage to int: {e}")))?;
        if !(1..=3).contains(&stage) {
            return Err(Status::internal(format!(
                "invalid value for stage: {stage}"
            )));
        }
        entries.push(ConflictEntry {
            path: line[tab + 1..].to_vec(),
            mode,
            stage,
        });
    }
    Ok(MergeResult::Conflict { tree, entries })
}

/// Gitaly's `Server.merge`: merge `theirs` into `ours` and commit the result (`squash` keeps only
/// `ours` as parent). `Ok(Err(files))` on conflict.
pub async fn merge_commit(
    repo: &GitDir,
    author: &Signature,
    committer: &Signature,
    message: &[u8],
    ours: &str,
    theirs: &str,
    squash: bool,
) -> Result<Result<String, Vec<Vec<u8>>>, Status> {
    let merged = merge_tree(
        repo,
        ours,
        theirs,
        MergeTreeOpts {
            merge_base: None,
            allow_unrelated: true,
            name_only: true,
        },
    )
    .await?;
    let tree = match merged {
        MergeResult::Clean(tree) => tree,
        MergeResult::Conflict { entries, .. } => return Ok(Err(conflicted_files(&entries))),
    };
    let mut parents = vec![ours.to_owned()];
    if !squash {
        parents.push(theirs.to_owned());
    }
    let id = write_commit(
        repo,
        CommitSpec {
            tree: &tree,
            parents,
            author,
            committer,
            message,
        },
    )
    .await
    .map_err(|e| Status::internal(format!("create commit from tree: {}", e.message())))?;
    Ok(Ok(id))
}

// ---------------------------------------------------------------------------------------------
// Rebase
// ---------------------------------------------------------------------------------------------

#[derive(Debug)]
pub enum RebaseError {
    /// Picking `commit` conflicted in `files`.
    Conflict {
        commit: String,
        files: Vec<Vec<u8>>,
    },
    Status(Status),
}

impl From<Status> for RebaseError {
    fn from(s: Status) -> Self {
        RebaseError::Status(s)
    }
}

/// Gitaly's merge-tree based `localrepo.Rebase`: replay `branch`'s own commits onto `upstream`.
pub async fn rebase(
    repo: &GitDir,
    upstream: &str,
    branch: &str,
    committer: &Signature,
    base: Option<&str>,
) -> Result<String, RebaseError> {
    let upstream_oid = resolve_commit(repo, upstream.as_bytes())
        .await?
        .ok_or_else(|| {
            Status::invalid_argument("resolving upstream commit: reference not found")
        })?;
    let branch_oid = resolve_commit(repo, branch.as_bytes())
        .await?
        .ok_or_else(|| Status::invalid_argument("resolving branch commit: reference not found"))?;
    let base_oid = match base {
        Some(b) => {
            let oid = resolve_commit(repo, b.as_bytes()).await?.ok_or_else(|| {
                Status::invalid_argument("resolving base commit: reference not found")
            })?;
            if !is_ancestor(repo, &oid, &branch_oid).await? {
                return Err(Status::failed_precondition(
                    "base commit is not an ancestor of branch",
                )
                .into());
            }
            Some(oid)
        }
        None => None,
    };
    let merge_base = run_str(
        repo,
        ["merge-base", upstream_oid.as_str(), branch_oid.as_str()],
        "get merge-base",
    )
    .await?;
    if merge_base == upstream_oid {
        return Ok(branch_oid);
    }
    if merge_base == branch_oid {
        return Ok(upstream_oid);
    }
    let mut excludes = Vec::new();
    if let Some(base) = &base_oid {
        if *base == branch_oid {
            return Ok(upstream_oid);
        }
        excludes.push(format!("^{base}"));
    }
    let mut args = vec![
        "rev-list".to_owned(),
        "--cherry-pick".into(),
        "--right-only".into(),
        "--no-merges".into(),
        "--topo-order".into(),
        "--reverse".into(),
        format!("{upstream_oid}...{branch_oid}"),
    ];
    args.extend(excludes);
    let todo = run_str(repo, &args, "git rev-list").await?;
    let format = object_format(repo).await?;

    let upstream_commit = read_commit(repo, upstream_oid.as_bytes())
        .await?
        .ok_or_else(|| Status::internal("reading upstream commit"))?;
    let mut ours = upstream_oid;
    let mut ours_tree = upstream_commit.tree;
    for item in todo.lines().map(str::trim).filter(|l| !l.is_empty()) {
        let theirs = read_commit(repo, item.as_bytes())
            .await?
            .ok_or_else(|| Status::internal(format!("reading todo list commit {item}")))?;
        let merged = merge_tree(
            repo,
            &ours,
            &theirs.id,
            MergeTreeOpts {
                merge_base: theirs.parents.first().map(String::as_str),
                allow_unrelated: true,
                name_only: true,
            },
        )
        .await?;
        let new_tree = match merged {
            MergeResult::Clean(tree) => tree,
            MergeResult::Conflict { entries, .. } => {
                return Err(RebaseError::Conflict {
                    commit: theirs.id.clone(),
                    files: conflicted_files(&entries),
                });
            }
        };
        if new_tree == ours_tree {
            match theirs.parents.first() {
                None => {
                    if theirs.tree != empty_tree_for(&format) {
                        continue;
                    }
                }
                Some(parent) => {
                    let parent = read_commit(repo, parent.as_bytes())
                        .await?
                        .ok_or_else(|| Status::internal("reading parent commit"))?;
                    if theirs.tree != parent.tree {
                        continue;
                    }
                }
            }
        }
        let author = theirs.author_signature();
        ours = write_commit(
            repo,
            CommitSpec {
                tree: &new_tree,
                parents: vec![ours.clone()],
                author: &author,
                committer,
                message: &theirs.message,
            },
        )
        .await?;
        ours_tree = new_tree;
    }
    Ok(ours)
}

// ---------------------------------------------------------------------------------------------
// Other repositories
// ---------------------------------------------------------------------------------------------

pub fn same_repository(a: &Repository, b: &Repository) -> bool {
    a.storage_name == b.storage_name && a.relative_path == b.relative_path
}

/// Resolve `rev` in another repository served by this process.
pub async fn resolve_commit_in(
    state: &Arc<AppState>,
    repo: &Repository,
    rev: &[u8],
) -> Result<Option<String>, Status> {
    let open = state.open(Some(repo)).await?;
    let rev = rev.to_vec();
    open.read(|dir| async move { resolve_commit(&dir, &rev).await })
        .await
}

/// Whether another repository has any branch.
pub async fn has_branches_in(state: &Arc<AppState>, repo: &Repository) -> Result<bool, Status> {
    let open = state.open(Some(repo)).await?;
    open.read_refs(|dir| async move { has_branches(&dir).await })
        .await
}

/// Copy `oid` and everything it needs that `local` does not already have from repository `from`
/// into `scratch` (Gitaly's `FetchInternal`). Objects reachable from `local`'s refs are assumed
/// present.
pub async fn import_commit(
    state: &Arc<AppState>,
    local: &GitDir,
    scratch: &Scratch,
    from: &Repository,
    oid: &str,
) -> Result<(), Status> {
    let tips = run_str(
        local,
        ["for-each-ref", "--format=%(objectname)"],
        "listing references",
    )
    .await?;
    let mut input = format!("{oid}\n--not\n");
    for tip in tips.lines() {
        input.push_str(tip);
        input.push('\n');
    }
    let other = state.open(Some(from)).await?;
    let scratch_git = scratch.git().clone();
    let alternates = scratch.path().join("objects/info/alternates");
    let local_objects = local.path.join("objects");
    other
        .read(|odir| async move {
            let saved = tokio::fs::read(&alternates)
                .await
                .map_err(|e| Status::internal(format!("reading alternates: {e}")))?;
            let extended = format!(
                "{}\n{}\n",
                local_objects.display(),
                odir.path.join("objects").display()
            );
            tokio::fs::write(&alternates, extended)
                .await
                .map_err(|e| Status::internal(format!("writing alternates: {e}")))?;
            let pack_base = scratch_git.path.join("objects/pack/pack");
            let cmd = git::command(
                &scratch_git,
                [
                    OsStr::new("pack-objects"),
                    OsStr::new("--revs"),
                    OsStr::new("--quiet"),
                    pack_base.as_os_str(),
                ],
            );
            let out = run_cmd(cmd, Some(input.into_bytes())).await;
            tokio::fs::write(&alternates, saved)
                .await
                .map_err(|e| Status::internal(format!("restoring alternates: {e}")))?;
            let out = out?;
            if !out.success() {
                return Err(Status::internal(format!("fetch: {}", out.stderr_str())));
            }
            Ok(())
        })
        .await
}

// ---------------------------------------------------------------------------------------------
// Hooks + publish
// ---------------------------------------------------------------------------------------------

/// Why a hooked reference update failed (Gitaly's `hook.NotAllowedError`, `updateref.Error`).
#[derive(Debug)]
pub enum UpdateError {
    /// GitLab's access checks refused the change.
    NotAllowed {
        message: String,
        user_id: String,
        protocol: String,
        changes: Vec<u8>,
    },
    /// The compare-and-swap lost: the reference was not at `old`.
    Reference {
        reference: String,
        old: String,
        new: String,
        cause: String,
    },
    Other(Status),
}

impl UpdateError {
    /// The Go error string Gitaly would wrap.
    pub fn message(&self) -> String {
        match self {
            UpdateError::NotAllowed { message, .. } => {
                format!("running pre-receive hooks: GitLab: {message}")
            }
            UpdateError::Reference { cause, .. } => format!("reference update: {cause}"),
            UpdateError::Other(s) => s.message().to_owned(),
        }
    }

    pub fn access_check(&self) -> Option<AccessCheckError> {
        match self {
            UpdateError::NotAllowed {
                message,
                user_id,
                protocol,
                changes,
            } => Some(AccessCheckError {
                error_message: message.clone(),
                protocol: protocol.clone(),
                user_id: user_id.clone(),
                changes: changes.clone(),
            }),
            _ => None,
        }
    }

    pub fn reference_update(&self) -> Option<ReferenceUpdateError> {
        match self {
            UpdateError::Reference {
                reference,
                old,
                new,
                ..
            } => Some(ReferenceUpdateError {
                reference_name: reference.as_bytes().to_vec(),
                old_oid: old.clone(),
                new_oid: new.clone(),
            }),
            _ => None,
        }
    }

    /// Non-hook, non-CAS failures keep their own status; everything else becomes `code` with
    /// `prefix` + the Go error string.
    pub fn into_status(self, code: Code, prefix: &str) -> Status {
        match self {
            UpdateError::Other(s) if s.code() != Code::Unknown => s,
            other => Status::new(code, format!("{prefix}{}", other.message())),
        }
    }
}

/// The hook context of a `User`-driven operation (`protocol` "web").
pub fn hook_context(
    repo: &Repository,
    user: Option<&User>,
    push_options: &[String],
) -> HookContext {
    let user = user.cloned().unwrap_or_default();
    HookContext {
        gl_id: user.gl_id,
        gl_username: user.gl_username,
        gl_repository: repo.gl_repository.clone(),
        gl_project_path: repo.gl_project_path.clone(),
        relative_path: repo.relative_path.clone(),
        protocol: "web".into(),
        push_options: push_options.to_vec(),
    }
}

/// One reference change of an operation.
#[derive(Debug, Clone)]
pub struct RefChange {
    pub reference: String,
    pub old: String,
    pub new: String,
}

/// Gitaly's `UpdaterWithHooks.UpdateReference`: pre-receive (with the scratch registered as the
/// quarantine GitLab may inspect), one manifest CAS against `old`, then post-receive.
pub async fn update_ref_with_hooks(
    state: &Arc<AppState>,
    open: &OpenRepo,
    repo: &Repository,
    user: Option<&User>,
    scratch: Option<&Scratch>,
    change: RefChange,
    push_options: &[String],
) -> Result<(), UpdateError> {
    let ctx = hook_context(repo, user, push_options);
    let changes = vec![Change {
        old: change.old.clone(),
        new: change.new.clone(),
        reference: change.reference.clone(),
    }];
    let quarantine = scratch.map(|s| state.register_quarantine(s.object_dir()));
    state
        .hooks
        .pre_receive(
            &ctx,
            &changes,
            quarantine.as_ref().map(|q| q.token.as_str()),
        )
        .await
        .map_err(|e| match e {
            HookError::Rejected(message) => UpdateError::NotAllowed {
                message,
                user_id: ctx.gl_id.clone(),
                protocol: ctx.protocol.clone(),
                changes: changes_text(&changes).into_bytes(),
            },
            HookError::Failed(s) => UpdateError::Other(s),
        })?;
    write::publish(
        open,
        scratch,
        vec![Update {
            name: change.reference.clone(),
            old: Some(change.old.clone()),
            new: change.new.clone(),
        }],
        Vec::new(),
    )
    .await
    .map_err(|e| match e {
        PublishError::Conflict { message, .. } => UpdateError::Reference {
            reference: change.reference.clone(),
            old: change.old.clone(),
            new: change.new.clone(),
            cause: message,
        },
        PublishError::Other(s) => UpdateError::Other(s),
    })?;
    drop(quarantine);
    state.hooks.post_receive(&ctx, &changes).await;
    Ok(())
}

/// A ref update without hooks (`UserMergeToRef`, `UserRebaseToRef`), one CAS against `old`.
pub async fn update_ref_without_hooks(
    open: &OpenRepo,
    scratch: Option<&Scratch>,
    change: RefChange,
) -> Result<(), PublishError> {
    write::publish(
        open,
        scratch,
        vec![Update {
            name: change.reference,
            old: Some(change.old),
            new: change.new,
        }],
        Vec::new(),
    )
    .await
    .map(|_| ())
}
