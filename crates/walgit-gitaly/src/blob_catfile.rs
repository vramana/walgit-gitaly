//! A long-running `git cat-file --batch-command` process (Gitaly's catfile object/info readers)
//! and raw tree parsing.

use std::process::Stdio;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout};
use tonic::Status;

use crate::git::{self, GitDir};

/// `<oid> <type> <size>` as reported by cat-file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectInfo {
    pub oid: String,
    pub kind: String,
    pub size: u64,
}

impl ObjectInfo {
    /// Parse a `--batch-check` line (without newline); `None` for `missing`/`ambiguous` replies.
    pub fn parse(line: &[u8]) -> Option<Self> {
        let line = std::str::from_utf8(line).ok()?;
        let mut parts = line.rsplitn(3, ' ');
        let size = parts.next()?.parse().ok()?;
        let kind = parts.next()?;
        let oid = parts.next()?;
        if !matches!(kind, "blob" | "tree" | "commit" | "tag")
            || oid.is_empty()
            || !oid.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return None;
        }
        Some(Self {
            oid: oid.to_owned(),
            kind: kind.to_owned(),
            size,
        })
    }
}

pub struct CatFile {
    _child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    /// Unread bytes of the current object's content, including cat-file's trailing newline.
    pending: u64,
}

fn io_err(e: std::io::Error) -> Status {
    Status::internal(format!("cat-file: {e}"))
}

impl CatFile {
    pub fn spawn(dir: &GitDir) -> Result<Self, Status> {
        let mut cmd = git::command(dir, ["cat-file", "--batch-command"]);
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        let mut child = cmd
            .spawn()
            .map_err(|e| Status::internal(format!("spawning cat-file: {e}")))?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| Status::internal("cat-file stdin"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| Status::internal("cat-file stdout"))?;
        Ok(Self {
            _child: child,
            stdin,
            stdout: BufReader::new(stdout),
            pending: 0,
        })
    }

    async fn request(&mut self, command: &str, rev: &[u8]) -> Result<Option<ObjectInfo>, Status> {
        self.discard().await?;
        if rev.is_empty() || rev.contains(&b'\n') {
            return Ok(None);
        }
        let mut line = Vec::with_capacity(rev.len() + command.len() + 2);
        line.extend_from_slice(command.as_bytes());
        line.push(b' ');
        line.extend_from_slice(rev);
        line.push(b'\n');
        self.stdin.write_all(&line).await.map_err(io_err)?;
        self.stdin.flush().await.map_err(io_err)?;
        let mut header = Vec::new();
        let n = self
            .stdout
            .read_until(b'\n', &mut header)
            .await
            .map_err(io_err)?;
        if n == 0 {
            return Err(Status::internal("cat-file exited unexpectedly"));
        }
        if header.last() == Some(&b'\n') {
            header.pop();
        }
        Ok(ObjectInfo::parse(&header))
    }

    /// Type and size of `rev`, `None` when it does not resolve.
    pub async fn info(&mut self, rev: &[u8]) -> Result<Option<ObjectInfo>, Status> {
        self.request("info", rev).await
    }

    /// Start reading `rev`'s content (then use [`read`](Self::read)); `None` when it does not
    /// resolve.
    pub async fn object(&mut self, rev: &[u8]) -> Result<Option<ObjectInfo>, Status> {
        let info = self.request("contents", rev).await?;
        if let Some(info) = &info {
            self.pending = info.size + 1;
        }
        Ok(info)
    }

    /// Up to `max` bytes of the current object's content; empty once it is consumed.
    pub async fn read(&mut self, max: usize) -> Result<Vec<u8>, Status> {
        let content_left = self.pending.saturating_sub(1);
        let want = usize::try_from(content_left).unwrap_or(usize::MAX).min(max);
        let mut buf = vec![0; want];
        self.stdout.read_exact(&mut buf).await.map_err(io_err)?;
        self.pending -= want as u64;
        Ok(buf)
    }

    /// The rest of the current object's content.
    pub async fn read_all(&mut self) -> Result<Vec<u8>, Status> {
        self.read(usize::MAX).await
    }

    /// Skip whatever is left of the current object.
    async fn discard(&mut self) -> Result<(), Status> {
        if self.pending > 0 {
            let mut take = (&mut self.stdout).take(self.pending);
            tokio::io::copy(&mut take, &mut tokio::io::sink())
                .await
                .map_err(io_err)?;
            self.pending = 0;
        }
        Ok(())
    }
}

/// One entry of a raw tree object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawTreeEntry {
    pub mode: u32,
    pub name: Vec<u8>,
    pub oid: String,
}

/// Parse raw tree content (`<octal mode> <name>\0<binary oid>`...).
pub fn parse_tree(mut data: &[u8], oid_bytes: usize) -> Result<Vec<RawTreeEntry>, Status> {
    let bad = || Status::internal("malformed tree object");
    let mut out = Vec::new();
    while !data.is_empty() {
        let space = data.iter().position(|&b| b == b' ').ok_or_else(bad)?;
        let mode = std::str::from_utf8(&data[..space])
            .ok()
            .and_then(|m| u32::from_str_radix(m, 8).ok())
            .ok_or_else(bad)?;
        let rest = &data[space + 1..];
        let nul = rest.iter().position(|&b| b == 0).ok_or_else(bad)?;
        let name = rest[..nul].to_vec();
        let oid = rest.get(nul + 1..nul + 1 + oid_bytes).ok_or_else(bad)?;
        out.push(RawTreeEntry {
            mode,
            name,
            oid: hex::encode(oid),
        });
        data = &rest[nul + 1 + oid_bytes..];
    }
    Ok(out)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn parses_info_lines() {
        assert_eq!(
            ObjectInfo::parse(b"e69de29bb2d1d6434b8b29ae775ad8c2e48c5391 blob 0"),
            Some(ObjectInfo {
                oid: "e69de29bb2d1d6434b8b29ae775ad8c2e48c5391".into(),
                kind: "blob".into(),
                size: 0
            })
        );
        assert_eq!(ObjectInfo::parse(b"HEAD:some path missing"), None);
        assert_eq!(ObjectInfo::parse(b"abc ambiguous"), None);
    }

    #[test]
    fn parses_raw_trees() {
        let mut data = b"100644 a.txt\0".to_vec();
        data.extend_from_slice(&[0xab; 20]);
        data.extend_from_slice(b"40000 dir\0");
        data.extend_from_slice(&[0x01; 20]);
        let entries = parse_tree(&data, 20).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].mode, 0o100644);
        assert_eq!(entries[1].name, b"dir");
        assert_eq!(entries[1].oid, "01".repeat(20));
        assert!(parse_tree(b"100644 x\0abc", 20).is_err());
    }
}
