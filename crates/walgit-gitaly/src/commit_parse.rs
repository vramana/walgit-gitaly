//! Parsing raw commit and tag objects into `GitCommit` / `Tag` messages, the way Gitaly's
//! `internal/git/catfile` parser does, plus a `git cat-file --batch` reader to fetch them.
//!
//! Shared by RefService and CommitService:
//! - [`parse_commit`] mirrors `catfile.ParseCommit` (headers, signatures, subject, body
//!   truncated to [`MAX_COMMIT_OR_TAG_MESSAGE_SIZE`] with `body_size` the full length).
//! - [`parse_tag`] mirrors `catfile.parseTag`; [`trim_tag_message`] mirrors
//!   `catfile.TrimTagMessage` (what FindTag/FindAllTags apply).
//! - [`ObjectReader`] is a long-lived `git cat-file --batch` process; [`get_commit`] and
//!   [`get_tag`] mirror `catfile.GetCommit` / `catfile.GetTag`.
//! - [`parse_trailers`] mirrors `trailerparser.Parse`; [`commit_trailers`] runs the
//!   `git show --format=%(trailers:unfold,separator=%x00)` Gitaly uses for `GetCommitWithTrailers`.

use std::process::Stdio;

use gitaly_proto::{CommitAuthor, CommitTrailer, GitCommit, SignatureType, Tag};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout};
use tonic::Status;

use crate::git::{self, GitDir};

/// Gitaly's `helper.MaxCommitOrTagMessageSize`: commit bodies and tag messages longer than this
/// are truncated (the `*_size` field still carries the full length).
pub const MAX_COMMIT_OR_TAG_MESSAGE_SIZE: usize = 10 * 1024;

/// `git.maxUnixCommitDate`.
const MAX_UNIX_COMMIT_DATE: i64 = 1 << 53;
/// `git.fallbackTimeValue.Unix()`: Go's maximum time value, used for unparsable dates.
const FALLBACK_TIME_SECONDS: i64 = 9_223_371_974_719_179_007;

/// A parsed commit with the data needed to verify its signature (`catfile.Commit`).
#[derive(Debug, Clone, Default)]
pub struct ParsedCommit {
    pub commit: GitCommit,
    /// Raw signatures (Git only honours the first), trailing newline stripped.
    pub signatures: Vec<Vec<u8>>,
    /// The signed payload: the object without its signature headers.
    pub payload: Vec<u8>,
}

/// What an annotated tag points at (`object` and `type` headers).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaggedObject {
    pub oid: String,
    pub kind: String,
}

/// `git.ParseDateSeconds`.
pub fn parse_date_seconds(s: &[u8]) -> i64 {
    match std::str::from_utf8(s)
        .ok()
        .and_then(|s| s.parse::<i64>().ok())
    {
        Some(sec) if (0..=MAX_UNIX_COMMIT_DATE).contains(&sec) => sec,
        _ => FALLBACK_TIME_SECONDS,
    }
}

/// `git.DetectSignatureType`.
pub fn detect_signature_type(line: &[u8]) -> SignatureType {
    match line.strip_suffix(b"\n").unwrap_or(line) {
        b"-----BEGIN SIGNED MESSAGE-----" => SignatureType::X509,
        b"-----BEGIN PGP MESSAGE-----" | b"-----BEGIN PGP SIGNATURE-----" => SignatureType::Pgp,
        b"-----BEGIN SSH SIGNATURE-----" => SignatureType::Ssh,
        _ => SignatureType::None,
    }
}

/// `catfile.parseCommitAuthor`: `Name <email> 1700000000 +0100`.
pub fn parse_author(line: &[u8]) -> CommitAuthor {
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

/// `catfile.subjectFromBody`: the first line, trailing CR/LF trimmed.
pub fn subject_from_body(body: &[u8]) -> Vec<u8> {
    let first = cut(body, b'\n').map_or(body, |(s, _)| s);
    let end = first
        .iter()
        .rposition(|&b| b != b'\r' && b != b'\n')
        .map_or(0, |i| i + 1);
    first[..end].to_vec()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CommitState {
    Header,
    Signature,
    Unexpected,
    Body,
    End,
}

/// Parse a raw commit object (`catfile.ParseCommit`). Never fails: malformed input yields a
/// partially filled commit, exactly like Gitaly.
pub fn parse_commit(oid: &str, data: &[u8]) -> ParsedCommit {
    let mut commit = GitCommit {
        id: oid.to_owned(),
        ..GitCommit::default()
    };
    let mut payload = Vec::new();
    let mut signatures: Vec<Vec<u8>> = Vec::new();
    let mut current_signature = 0usize;
    let mut pos = 0usize;
    let mut state = CommitState::Header;

    while state != CommitState::End {
        let (line, eof) = match data[pos..].iter().position(|&b| b == b'\n') {
            Some(i) => (&data[pos..pos + i + 1], false),
            None => (&data[pos..], true),
        };
        pos += line.len();

        if line == b"\n" {
            state = CommitState::Body;
        }

        // Emulates the Go switch with its `fallthrough`s.
        let mut s = state;
        loop {
            match s {
                CommitState::Header => {
                    let Some((key, value)) = cut(line, b' ') else {
                        break;
                    };
                    let value = value.strip_suffix(b"\n").unwrap_or(value);
                    match key {
                        b"parent" => commit.parent_ids.push(lossy(value)),
                        b"author" => commit.author = Some(parse_author(value)),
                        b"committer" => commit.committer = Some(parse_author(value)),
                        b"tree" => commit.tree_id = lossy(value),
                        b"encoding" => commit.encoding = lossy(value),
                        b"gpgsig" | b"gpgsig-sha256" => {
                            commit.signature_type = detect_signature_type(value) as i32;
                            state = CommitState::Signature;
                            let mut sig = value.to_vec();
                            sig.push(b'\n');
                            signatures.push(sig);
                            break;
                        }
                        _ => {}
                    }
                    payload.extend_from_slice(line);
                    break;
                }
                CommitState::Signature => {
                    if let Some(after) = line.strip_prefix(b" ") {
                        if let Some(sig) = signatures.get_mut(current_signature) {
                            sig.extend_from_slice(after);
                        }
                        break;
                    }
                    current_signature += 1;
                    if let Some((key, value)) = cut(line, b' ')
                        && (key == b"gpgsig" || key == b"gpgsig-sha256")
                    {
                        signatures.push(value.to_vec());
                        break;
                    }
                    state = CommitState::Unexpected;
                    s = CommitState::Unexpected;
                }
                CommitState::Unexpected => {
                    if line != b"\n" {
                        payload.extend_from_slice(line);
                        break;
                    }
                    s = CommitState::Body;
                }
                CommitState::Body => {
                    payload.extend_from_slice(line);
                    let body = &data[pos..];
                    pos = data.len();
                    if !body.is_empty() {
                        commit.subject = subject_from_body(body);
                        commit.body_size = i64::try_from(body.len()).unwrap_or(i64::MAX);
                        commit.body =
                            body[..body.len().min(MAX_COMMIT_OR_TAG_MESSAGE_SIZE)].to_vec();
                        payload.extend_from_slice(body);
                    }
                    state = CommitState::End;
                    break;
                }
                CommitState::End => break,
            }
        }

        if eof {
            state = CommitState::End;
        }
    }

    for sig in &mut signatures {
        if sig.last() == Some(&b'\n') {
            sig.pop();
        }
    }
    ParsedCommit {
        commit,
        signatures,
        payload,
    }
}

/// `catfile.ExtractTagSignature`: `(signature, content before it)`; the signature starts at the
/// first `-----BEGIN` that is not at offset 0.
pub fn extract_tag_signature(content: &[u8]) -> (Option<&[u8]>, &[u8]) {
    match find(content, b"-----BEGIN") {
        Some(index) if index > 0 => {
            let sig = &content[index..];
            (
                Some(sig.strip_suffix(b"\n").unwrap_or(sig)),
                &content[..index],
            )
        }
        _ => (None, content),
    }
}

/// Parse a raw annotated tag object (`catfile.parseTag`). `name` overrides the `tag` header
/// (Gitaly prefers the reference name). The message is *not* trimmed: see [`trim_tag_message`].
pub fn parse_tag(oid: &str, name: Option<&[u8]>, data: &[u8]) -> (Tag, TaggedObject) {
    let mut tag = Tag {
        id: oid.to_owned(),
        name: name.map(<[u8]>::to_vec).unwrap_or_default(),
        ..Tag::default()
    };
    let mut tagged = TaggedObject::default();
    let mut pos = 0usize;
    let mut last_line = false;

    while !last_line {
        let line = match data[pos..].iter().position(|&b| b == b'\n') {
            Some(i) => &data[pos..pos + i + 1],
            None => {
                last_line = true;
                &data[pos..]
            }
        };
        pos += line.len();
        if line.is_empty() {
            continue;
        }
        if line == b"\n" {
            break;
        }
        let line = line.strip_suffix(b"\n").unwrap_or(line);
        let Some((key, value)) = cut(line, b' ') else {
            continue;
        };
        match key {
            b"object" => tagged.oid = lossy(value),
            b"type" => tagged.kind = lossy(value),
            b"tag" if tag.name.is_empty() => tag.name = value.to_vec(),
            b"tagger" => tag.tagger = Some(parse_author(value)),
            _ => {}
        }
    }

    if !last_line {
        let message = &data[pos..];
        tag.message = message.to_vec();
        tag.message_size = i64::try_from(message.len()).unwrap_or(i64::MAX);
        if let (Some(signature), _) = extract_tag_signature(message)
            && let Some(length) = signature.iter().position(|&b| b == b'\n')
            && length > 0
        {
            tag.signature_type = detect_signature_type(&signature[..length]) as i32;
        }
    }
    (tag, tagged)
}

/// `catfile.TrimTagMessage`: strip trailing newlines, record the size, then truncate.
pub fn trim_tag_message(tag: &mut Tag) {
    while tag.message.last() == Some(&b'\n') {
        tag.message.pop();
    }
    tag.message_size = i64::try_from(tag.message.len()).unwrap_or(i64::MAX);
    tag.message.truncate(MAX_COMMIT_OR_TAG_MESSAGE_SIZE);
}

/// `trailerparser.Parse`: `KEY:VALUE\0KEY:VALUE` → trailers (at most 64; stops at an oversized
/// key/value).
pub fn parse_trailers(input: &[u8]) -> Vec<CommitTrailer> {
    const MAX_TRAILERS: usize = 64;
    const MAX_KEY_SIZE: usize = 128;
    const MAX_VALUE_SIZE: usize = 512;

    let mut trailers = Vec::new();
    let mut start = 0usize;
    while start < input.len() && trailers.len() < MAX_TRAILERS {
        let end = input[start..]
            .iter()
            .position(|&b| b == 0)
            .map_or(input.len(), |i| start + i);
        let entry = &input[start..end];
        if let Some(sep) = entry.iter().position(|&b| b == b':')
            && sep > 0
        {
            let key = &entry[..sep];
            let value = entry[sep + 1..].trim_ascii();
            if key.len() > MAX_KEY_SIZE || value.len() > MAX_VALUE_SIZE {
                break;
            }
            trailers.push(CommitTrailer {
                key: key.to_vec(),
                value: value.to_vec(),
            });
        }
        start = end + 1;
    }
    trailers
}

/// Trailers of `commit_id` (`catfile.GetCommitWithTrailers`' `git show` step).
pub async fn commit_trailers(dir: &GitDir, commit_id: &str) -> Result<Vec<CommitTrailer>, Status> {
    let out = git::run(
        dir,
        [
            "show",
            "--format=%(trailers:unfold,separator=%x00)",
            "--no-patch",
            commit_id,
        ],
    )
    .await?;
    let mut lines = out.split(|&b| b == b'\n');
    let first = lines.next().unwrap_or_default();
    if let Some(second) = lines.next()
        && !second.is_empty()
    {
        return Err(Status::internal(format!(
            "git show produced more than one line of output, the second line is: {}",
            String::from_utf8_lossy(second)
        )));
    }
    Ok(if first.is_empty() {
        Vec::new()
    } else {
        parse_trailers(first)
    })
}

/// One object read through [`ObjectReader`].
#[derive(Debug, Clone)]
pub struct Object {
    pub oid: String,
    /// `commit`, `tree`, `blob` or `tag`.
    pub kind: String,
    pub data: Vec<u8>,
}

/// A `git cat-file --batch` process: request objects by revision one at a time, like Gitaly's
/// catfile object reader. Killed on drop.
pub struct ObjectReader {
    _child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

impl ObjectReader {
    pub fn spawn(dir: &GitDir) -> Result<Self, Status> {
        let mut cmd = git::command(dir, ["cat-file", "--batch"]);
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

    /// Read the object `rev` names (any revision expression, e.g. `<oid>^{commit}`), or `None`
    /// when it is missing or ambiguous.
    pub async fn object(&mut self, rev: &[u8]) -> Result<Option<Object>, Status> {
        if rev.is_empty() || rev.contains(&b'\n') {
            return Ok(None);
        }
        let io = |e: std::io::Error| Status::internal(format!("cat-file: {e}"));
        let mut req = rev.to_vec();
        req.push(b'\n');
        self.stdin.write_all(&req).await.map_err(io)?;
        self.stdin.flush().await.map_err(io)?;

        let mut header = Vec::new();
        self.stdout
            .read_until(b'\n', &mut header)
            .await
            .map_err(io)?;
        if header.last() != Some(&b'\n') {
            return Err(Status::internal("cat-file: unexpected end of output"));
        }
        header.pop();
        let fields: Vec<&[u8]> = header.split(|&b| b == b' ').collect();
        let [oid, kind, size] = fields.as_slice() else {
            // `<rev> missing` / `<rev> ambiguous`
            return Ok(None);
        };
        let size: usize = std::str::from_utf8(size)
            .ok()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| {
                Status::internal(format!(
                    "cat-file: invalid header {:?}",
                    String::from_utf8_lossy(&header)
                ))
            })?;
        let mut data = vec![0u8; size + 1];
        self.stdout.read_exact(&mut data).await.map_err(io)?;
        data.pop();
        Ok(Some(Object {
            oid: lossy(oid),
            kind: lossy(kind),
            data,
        }))
    }
}

/// `catfile.GetCommit`: the commit `rev` peels to, or `None` if there is none.
pub async fn get_commit(
    reader: &mut ObjectReader,
    rev: &[u8],
) -> Result<Option<ParsedCommit>, Status> {
    let mut spec = rev.to_vec();
    spec.extend_from_slice(b"^{commit}");
    Ok(reader
        .object(&spec)
        .await?
        .map(|o| parse_commit(&o.oid, &o.data)))
}

/// `catfile.GetTag`: the annotated tag `tag_id` with its target commit (peeling nested tags).
/// `name` overrides the name recorded in the tag object when non-empty.
pub async fn get_tag(reader: &mut ObjectReader, tag_id: &[u8], name: &[u8]) -> Result<Tag, Status> {
    let object = reader.object(tag_id).await?.ok_or_else(|| {
        Status::internal(format!(
            "object not found: {}",
            String::from_utf8_lossy(tag_id)
        ))
    })?;
    if object.kind != "tag" {
        return Err(Status::internal(format!(
            "expected tag, got {}",
            object.kind
        )));
    }
    let name = (!name.is_empty()).then_some(name);
    let (mut tag, tagged) = parse_tag(&object.oid, name, &object.data);
    match tagged.kind.as_str() {
        "commit" => {
            let commit = get_commit(reader, tagged.oid.as_bytes())
                .await?
                .ok_or_else(|| {
                    Status::internal(format!(
                        "buildAnnotatedTag error when getting target commit: object not found: {}",
                        tagged.oid
                    ))
                })?;
            tag.target_commit = Some(commit.commit);
        }
        "tag" => {
            let mut spec = tagged.oid.into_bytes();
            spec.extend_from_slice(b"^{}");
            if let Some(peeled) = reader.object(&spec).await?
                && peeled.kind == "commit"
            {
                tag.target_commit = Some(parse_commit(&peeled.oid, &peeled.data).commit);
            }
        }
        _ => {}
    }
    Ok(tag)
}

fn cut(s: &[u8], sep: u8) -> Option<(&[u8], &[u8])> {
    let i = s.iter().position(|&b| b == sep)?;
    Some((&s[..i], &s[i + 1..]))
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn lossy(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[test]
    fn parses_a_signed_commit() {
        let raw = b"tree 798e5474fafac9754ee6b82ab17af8d70df4fbd3\n\
parent 86f06b3f55e6334abb99fc168e2dd925895c4e49\n\
author John Doe <john@example.com> 1699964265 +0100\n\
committer Jane Roe <jane@example.com> 1699964266 -0200\n\
gpgsig -----BEGIN PGP SIGNATURE-----\n \n abc\n -----END PGP SIGNATURE-----\n\
\n\
Subject line\r\n\nBody text\n";
        let parsed = parse_commit("deadbeef", raw);
        let c = &parsed.commit;
        assert_eq!(c.id, "deadbeef");
        assert_eq!(c.tree_id, "798e5474fafac9754ee6b82ab17af8d70df4fbd3");
        assert_eq!(c.parent_ids, ["86f06b3f55e6334abb99fc168e2dd925895c4e49"]);
        let author = c.author.as_ref().unwrap();
        assert_eq!(author.name, b"John Doe");
        assert_eq!(author.email, b"john@example.com");
        assert_eq!(author.date.unwrap().seconds, 1_699_964_265);
        assert_eq!(author.timezone, b"+0100");
        assert_eq!(c.committer.as_ref().unwrap().timezone, b"-0200");
        assert_eq!(c.signature_type, SignatureType::Pgp as i32);
        assert_eq!(c.subject, b"Subject line");
        assert_eq!(c.body, b"Subject line\r\n\nBody text\n");
        assert_eq!(c.body_size, 25);
        assert_eq!(
            parsed.signatures,
            [b"-----BEGIN PGP SIGNATURE-----\n\nabc\n-----END PGP SIGNATURE-----".to_vec()]
        );
        assert!(!parsed.payload.windows(6).any(|w| w == b"gpgsig"));
        assert!(parsed.payload.ends_with(b"\nSubject line\r\n\nBody text\n"));
    }

    #[test]
    fn truncates_long_bodies() {
        let mut raw = b"tree t\n\n".to_vec();
        raw.extend(std::iter::repeat_n(
            b'a',
            MAX_COMMIT_OR_TAG_MESSAGE_SIZE + 5,
        ));
        let c = parse_commit("x", &raw).commit;
        assert_eq!(c.body.len(), MAX_COMMIT_OR_TAG_MESSAGE_SIZE);
        assert_eq!(
            c.body_size,
            i64::try_from(MAX_COMMIT_OR_TAG_MESSAGE_SIZE + 5).unwrap()
        );
    }

    #[test]
    fn bad_dates_fall_back() {
        let a = parse_author(b"Name <e> 99999999999999999999 +0000");
        assert_eq!(a.date.unwrap().seconds, FALLBACK_TIME_SECONDS);
        let a = parse_author(b"No email");
        assert_eq!(a.name, b"No email");
        assert!(a.date.is_none());
    }

    #[test]
    fn parses_and_trims_tags() {
        let raw = b"object 1234\ntype commit\ntag v1\ntagger T <t@x> 1 +0000\n\nmsg\n\n-----BEGIN PGP SIGNATURE-----\nxyz\n-----END PGP SIGNATURE-----\n";
        let (mut tag, tagged) = parse_tag("aa", Some(b"refname"), raw);
        assert_eq!(
            tagged,
            TaggedObject {
                oid: "1234".into(),
                kind: "commit".into()
            }
        );
        assert_eq!(tag.name, b"refname");
        assert_eq!(tag.signature_type, SignatureType::Pgp as i32);
        trim_tag_message(&mut tag);
        assert!(tag.message.ends_with(b"-----END PGP SIGNATURE-----"));
        assert_eq!(tag.message_size, i64::try_from(tag.message.len()).unwrap());

        let (sig, content) = extract_tag_signature(b"msg\n-----BEGIN X-----\nabc\n");
        assert_eq!(sig.unwrap(), b"-----BEGIN X-----\nabc");
        assert_eq!(content, b"msg\n");
    }

    #[test]
    fn parses_trailers() {
        let t = parse_trailers(b"Signed-off-by: A <a@x>\0Bad\0Key: v ");
        assert_eq!(t.len(), 2);
        assert_eq!(t[0].key, b"Signed-off-by");
        assert_eq!(t[0].value, b"A <a@x>");
        assert_eq!(t[1].value, b"v");
    }
}
