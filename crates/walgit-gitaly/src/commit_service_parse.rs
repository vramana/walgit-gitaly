//! Commit parsing and a `git cat-file --batch-command` reader, matching Gitaly's
//! `internal/git/catfile` (`ParseCommit`, `GetCommit`, the object reader) and
//! `internal/git/trailerparser`.

use std::process::Stdio;

use gitaly_proto::{CommitAuthor, CommitTrailer, GitCommit, SignatureType};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout};
use tonic::Status;

use crate::git::{self, GitDir};

/// Commit/tag messages longer than this are truncated in `GitCommit.body`
/// (Gitaly's `helper.MaxCommitOrTagMessageSize`); `body_size` keeps the full length.
pub const MAX_COMMIT_OR_TAG_MESSAGE_SIZE: usize = 10 * 1024;

/// `git.ParseDateSeconds` fallback: the maximum time value Go can represent.
const FALLBACK_SECONDS: i64 = i64::MAX - 62_135_596_801;
const MAX_UNIX_COMMIT_DATE: i64 = 1 << 53;

/// Parse a raw commit object (as printed by `git cat-file commit`) into a `GitCommit`.
pub fn parse_commit(oid: &str, raw: &[u8]) -> Result<GitCommit, Status> {
    Ok(parse_signed_commit(oid, raw).commit)
}

/// A parsed commit plus the data needed to verify its signature.
pub(crate) struct SignedCommit {
    pub commit: GitCommit,
    /// Signatures (`gpgsig` / `gpgsig-sha256` headers), first one is what git uses.
    pub signatures: Vec<Vec<u8>>,
    /// The signed payload: the commit without its signature headers.
    pub payload: Vec<u8>,
}

#[derive(PartialEq, Eq, Clone, Copy)]
enum State {
    Header,
    Signature,
    Unexpected,
    Body,
    End,
}

/// Gitaly's `parser.ParseCommit` state machine.
pub(crate) fn parse_signed_commit(oid: &str, raw: &[u8]) -> SignedCommit {
    let mut commit = GitCommit {
        id: oid.to_owned(),
        ..GitCommit::default()
    };
    let mut payload = Vec::with_capacity(raw.len());
    let mut signatures: Vec<Vec<u8>> = Vec::new();
    let mut sig_index = 0usize;
    let mut pos = 0usize;
    let mut state = State::Header;

    while state != State::End {
        let (line, eof) = match raw[pos..].iter().position(|&b| b == b'\n') {
            Some(i) => (&raw[pos..pos + i + 1], false),
            None => (&raw[pos..], true),
        };
        pos += line.len();

        if line == b"\n" {
            state = State::Body;
        }

        match state {
            State::Header => {
                if let Some((key, value)) = cut(line, b' ') {
                    let value = value.strip_suffix(b"\n").unwrap_or(value);
                    match key {
                        b"parent" => commit.parent_ids.push(lossy(value)),
                        b"author" => commit.author = Some(parse_commit_author(value)),
                        b"committer" => commit.committer = Some(parse_commit_author(value)),
                        b"tree" => commit.tree_id = lossy(value),
                        b"encoding" => commit.encoding = lossy(value),
                        b"gpgsig" | b"gpgsig-sha256" => {
                            commit.signature_type = detect_signature_type(value) as i32;
                            state = State::Signature;
                            let mut sig = value.to_vec();
                            sig.push(b'\n');
                            signatures.push(sig);
                        }
                        _ => {}
                    }
                    if state == State::Header {
                        payload.extend_from_slice(line);
                    }
                }
            }
            State::Signature => {
                if let Some(after) = line.strip_prefix(b" ") {
                    if let Some(sig) = signatures.get_mut(sig_index) {
                        sig.extend_from_slice(after);
                    }
                } else {
                    sig_index += 1;
                    match cut(line, b' ') {
                        Some((key, value)) if key == b"gpgsig" || key == b"gpgsig-sha256" => {
                            signatures.push(value.to_vec());
                        }
                        _ => {
                            // Headers after the signature are not parsed, but are signed.
                            state = State::Unexpected;
                            payload.extend_from_slice(line);
                        }
                    }
                }
            }
            State::Unexpected => payload.extend_from_slice(line),
            State::Body => {
                payload.extend_from_slice(line);
                let body = &raw[pos..];
                pos = raw.len();
                if !body.is_empty() {
                    commit.subject = subject_from_body(body);
                    commit.body_size = body.len() as i64;
                    commit.body = body[..body.len().min(MAX_COMMIT_OR_TAG_MESSAGE_SIZE)].to_vec();
                    payload.extend_from_slice(body);
                }
                state = State::End;
            }
            State::End => {}
        }

        if eof {
            state = State::End;
        }
    }

    for sig in &mut signatures {
        if sig.last() == Some(&b'\n') {
            sig.pop();
        }
    }

    SignedCommit {
        commit,
        signatures,
        payload,
    }
}

/// `git.DetectSignatureType`.
pub(crate) fn detect_signature_type(line: &[u8]) -> SignatureType {
    match line.strip_suffix(b"\n").unwrap_or(line) {
        b"-----BEGIN SIGNED MESSAGE-----" => SignatureType::X509,
        b"-----BEGIN PGP MESSAGE-----" | b"-----BEGIN PGP SIGNATURE-----" => SignatureType::Pgp,
        b"-----BEGIN SSH SIGNATURE-----" => SignatureType::Ssh,
        _ => SignatureType::None,
    }
}

/// `catfile.parseCommitAuthor`: `Name <email> 1700000000 +0100`.
pub(crate) fn parse_commit_author(line: &[u8]) -> CommitAuthor {
    let mut author = CommitAuthor::default();
    let Some((name, rest)) = cut(line, b'<') else {
        author.name = line.strip_suffix(b" ").unwrap_or(line).to_vec();
        return author;
    };
    author.name = name.strip_suffix(b" ").unwrap_or(name).to_vec();
    let Some((email, rest)) = cut(rest, b'>') else {
        return author;
    };
    author.email = email.to_vec();
    let fields: Vec<&[u8]> = rest
        .split(|b| b.is_ascii_whitespace())
        .filter(|f| !f.is_empty())
        .collect();
    let Some(seconds) = fields.first() else {
        return author;
    };
    author.date = Some(prost_types::Timestamp {
        seconds: parse_date_seconds(seconds),
        nanos: 0,
    });
    if fields.len() == 2 {
        author.timezone = fields[1].to_vec();
    }
    author
}

fn parse_date_seconds(s: &[u8]) -> i64 {
    std::str::from_utf8(s)
        .ok()
        .and_then(|s| s.parse::<i64>().ok())
        .filter(|&sec| (0..=MAX_UNIX_COMMIT_DATE).contains(&sec))
        .unwrap_or(FALLBACK_SECONDS)
}

fn subject_from_body(body: &[u8]) -> Vec<u8> {
    let first = cut(body, b'\n').map_or(body, |(s, _)| s);
    let mut end = first.len();
    while end > 0 && matches!(first[end - 1], b'\r' | b'\n') {
        end -= 1;
    }
    first[..end].to_vec()
}

/// `trailerparser.Parse`: `KEY:VALUE\0KEY:VALUE` → trailers (at most 64, bounded sizes).
pub(crate) fn parse_trailers(input: &[u8]) -> Vec<CommitTrailer> {
    const MAX_TRAILERS: usize = 64;
    const MAX_KEY: usize = 128;
    const MAX_VALUE: usize = 512;
    let mut out = Vec::new();
    for item in input.split(|&b| b == 0) {
        if out.len() >= MAX_TRAILERS {
            break;
        }
        let Some(sep) = item.iter().position(|&b| b == b':') else {
            continue;
        };
        if sep == 0 {
            continue;
        }
        let key = &item[..sep];
        let value = item[sep + 1..].trim_ascii();
        if key.len() > MAX_KEY || value.len() > MAX_VALUE {
            break;
        }
        out.push(CommitTrailer {
            key: key.to_vec(),
            value: value.to_vec(),
        });
    }
    out
}

fn cut(b: &[u8], sep: u8) -> Option<(&[u8], &[u8])> {
    let i = b.iter().position(|&c| c == sep)?;
    Some((&b[..i], &b[i + 1..]))
}

fn lossy(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

/// `<oid> <type> <size>` of an object.
#[derive(Debug, Clone)]
pub struct ObjectInfo {
    pub oid: String,
    pub kind: String,
    pub size: u64,
}

/// An object's header and full content.
#[derive(Debug, Clone)]
pub struct Object {
    pub info: ObjectInfo,
    pub data: Vec<u8>,
}

/// A long-lived `git cat-file -Z --batch-command` process (Gitaly's object reader and object
/// info reader in one): one process per request instead of one per object.
pub struct CatFile {
    _child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

impl CatFile {
    /// Start a reader in `dir` (honours its quarantine object directory).
    pub async fn new(dir: &GitDir) -> Result<Self, Status> {
        let mut cmd = git::command(dir, ["cat-file", "-Z", "--batch-command"]);
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        let mut child = cmd
            .spawn()
            .map_err(|e| Status::internal(format!("spawning cat-file: {e}")))?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| Status::internal("cat-file: no stdin"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| Status::internal("cat-file: no stdout"))?;
        Ok(Self {
            _child: child,
            stdin,
            stdout: BufReader::new(stdout),
        })
    }

    async fn request(&mut self, command: &str, rev: &[u8]) -> Result<Option<ObjectInfo>, Status> {
        let mut line = Vec::with_capacity(command.len() + rev.len() + 2);
        line.extend_from_slice(command.as_bytes());
        line.push(b' ');
        line.extend_from_slice(rev);
        line.push(0);
        self.stdin
            .write_all(&line)
            .await
            .map_err(|e| Status::internal(format!("writing to cat-file: {e}")))?;
        self.stdin
            .flush()
            .await
            .map_err(|e| Status::internal(format!("writing to cat-file: {e}")))?;
        let mut header = Vec::new();
        self.stdout
            .read_until(0, &mut header)
            .await
            .map_err(|e| Status::internal(format!("reading from cat-file: {e}")))?;
        if header.pop() != Some(0) {
            return Err(Status::internal("cat-file exited unexpectedly"));
        }
        for suffix in [&b" missing"[..], b" ambiguous", b" submodule", b" excluded"] {
            if header.ends_with(suffix) {
                return Ok(None);
            }
        }
        let text = String::from_utf8_lossy(&header);
        let mut parts = text.split(' ');
        let (Some(oid), Some(kind), Some(size)) = (parts.next(), parts.next(), parts.next()) else {
            return Err(Status::internal(format!(
                "invalid cat-file header: {text:?}"
            )));
        };
        let size = size
            .parse::<u64>()
            .map_err(|_| Status::internal(format!("invalid cat-file header: {text:?}")))?;
        Ok(Some(ObjectInfo {
            oid: oid.to_owned(),
            kind: kind.to_owned(),
            size,
        }))
    }

    /// Whether a revision can be sent at all: cat-file reads NUL-terminated requests.
    fn sendable(rev: &[u8]) -> bool {
        !rev.is_empty() && !rev.contains(&0)
    }

    /// Object header for `rev`, or `None` when it does not resolve.
    pub async fn info(&mut self, rev: &[u8]) -> Result<Option<ObjectInfo>, Status> {
        if !Self::sendable(rev) {
            return Ok(None);
        }
        self.request("info", rev).await
    }

    /// Full object for `rev`, or `None` when it does not resolve.
    pub async fn object(&mut self, rev: &[u8]) -> Result<Option<Object>, Status> {
        if !Self::sendable(rev) {
            return Ok(None);
        }
        let Some(info) = self.request("contents", rev).await? else {
            return Ok(None);
        };
        let len = usize::try_from(info.size)
            .map_err(|_| Status::internal("object too large"))?
            .saturating_add(1);
        let mut data = vec![0u8; len];
        self.stdout
            .read_exact(&mut data)
            .await
            .map_err(|e| Status::internal(format!("reading from cat-file: {e}")))?;
        data.pop();
        Ok(Some(Object { info, data }))
    }

    /// The raw commit `rev` peels to (`rev^{commit}`).
    pub(crate) async fn commit_object(&mut self, rev: &[u8]) -> Result<Option<Object>, Status> {
        if !Self::sendable(rev) {
            return Ok(None);
        }
        let mut peeled = rev.to_vec();
        peeled.extend_from_slice(b"^{commit}");
        self.object(&peeled).await
    }

    /// `catfile.GetCommit`: the commit `rev` peels to, parsed; `None` when not found.
    pub async fn commit(&mut self, rev: &[u8]) -> Result<Option<GitCommit>, Status> {
        Ok(match self.commit_object(rev).await? {
            Some(obj) => Some(parse_commit(&obj.info.oid, &obj.data)?),
            None => None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_signed_commit() {
        let raw = b"tree 4b825dc642cb6eb9a060e54bf8d69288fbee4904\n\
parent 1111111111111111111111111111111111111111\n\
author Jane Doe <jane@example.com> 1700000000 +0100\n\
committer John <john@example.com> 1700000001 -0500\n\
gpgsig -----BEGIN PGP SIGNATURE-----\n \n abc\n -----END PGP SIGNATURE-----\n\
\n\
Subject line\r\n\nBody\n";
        let parsed = parse_signed_commit("abc", raw);
        let c = &parsed.commit;
        assert_eq!(c.tree_id, "4b825dc642cb6eb9a060e54bf8d69288fbee4904");
        assert_eq!(c.parent_ids.len(), 1);
        assert_eq!(c.subject, b"Subject line");
        assert_eq!(c.body, b"Subject line\r\n\nBody\n");
        assert_eq!(c.body_size, 20);
        assert_eq!(c.signature_type, SignatureType::Pgp as i32);
        let author = c
            .author
            .as_ref()
            .map(|a| (a.name.clone(), a.timezone.clone()));
        assert_eq!(author, Some((b"Jane Doe".to_vec(), b"+0100".to_vec())));
        assert_eq!(
            parsed.signatures,
            vec![b"-----BEGIN PGP SIGNATURE-----\n\nabc\n-----END PGP SIGNATURE-----".to_vec()]
        );
        assert!(!parsed.payload.windows(6).any(|w| w == b"gpgsig"));
        assert!(parsed.payload.ends_with(b"\n\nSubject line\r\n\nBody\n"));
    }

    #[test]
    fn truncates_long_bodies() {
        let mut raw = b"tree t\nauthor A <a@b> 1 +0000\n\n".to_vec();
        raw.extend(std::iter::repeat_n(
            b'x',
            MAX_COMMIT_OR_TAG_MESSAGE_SIZE * 2,
        ));
        let c = parse_commit("x", &raw).unwrap_or_default();
        assert_eq!(c.body.len(), MAX_COMMIT_OR_TAG_MESSAGE_SIZE);
        assert_eq!(c.body_size, (MAX_COMMIT_OR_TAG_MESSAGE_SIZE * 2) as i64);
    }

    #[test]
    fn invalid_dates_fall_back() {
        let a = parse_commit_author(b"A <a@b> notanumber");
        assert_eq!(a.date.map(|d| d.seconds), Some(FALLBACK_SECONDS));
        assert!(a.timezone.is_empty());
        let a = parse_commit_author(b"No Email");
        assert_eq!(a.name, b"No Email");
    }

    #[test]
    fn parses_trailers() {
        let t = parse_trailers(b"Signed-off-by: A <a@b>\0Change-Id: I123");
        assert_eq!(t.len(), 2);
        assert_eq!(t[1].value, b"I123");
    }
}
