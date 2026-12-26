//! Parser for `git diff-tree -z` raw output, including combined (`-c`) merge entries and the
//! commit ids `--stdin` prints before each commit's changes (Gitaly's `parsePaths`).

use std::collections::VecDeque;

use gitaly_proto::ChangedPaths;
use gitaly_proto::changed_paths::Status as PathStatus;
use tokio::io::{AsyncBufRead, AsyncBufReadExt};
use tonic::Status;

pub fn status_from_byte(b: u8) -> Option<PathStatus> {
    Some(match b {
        b'M' => PathStatus::Modified,
        b'D' => PathStatus::Deleted,
        b'T' => PathStatus::TypeChange,
        b'C' => PathStatus::Copied,
        b'A' => PathStatus::Added,
        b'R' => PathStatus::Renamed,
        _ => return None,
    })
}

pub struct ChangedPathsReader<R> {
    r: R,
    include_commit_id: bool,
    current_commit_id: String,
    pending: VecDeque<ChangedPaths>,
}

async fn read_to<R: AsyncBufRead + Unpin>(r: &mut R, delim: u8) -> Result<(Vec<u8>, bool), Status> {
    let mut buf = Vec::new();
    r.read_until(delim, &mut buf)
        .await
        .map_err(|e| Status::internal(format!("reading diff-tree output: {e}")))?;
    let complete = buf.last() == Some(&delim);
    Ok((buf, complete))
}

/// Read a NUL-terminated field; `None` at end of output.
async fn read_field<R: AsyncBufRead + Unpin>(r: &mut R) -> Result<Option<Vec<u8>>, Status> {
    let (mut buf, complete) = read_to(r, 0).await?;
    if !complete {
        return Ok(None);
    }
    buf.pop();
    Ok(Some(buf))
}

impl<R: AsyncBufRead + Unpin> ChangedPathsReader<R> {
    pub fn new(r: R, include_commit_id: bool) -> Self {
        Self {
            r,
            include_commit_id,
            current_commit_id: String::new(),
            pending: VecDeque::new(),
        }
    }

    pub async fn next_path(&mut self) -> Result<Option<ChangedPaths>, Status> {
        loop {
            if let Some(p) = self.pending.pop_front() {
                return Ok(Some(p));
            }
            let (before, _) = read_to(&mut self.r, b':').await?;
            if self.include_commit_id && !before.is_empty() {
                let line = String::from_utf8_lossy(&before[..before.len() - 1]);
                let line = line.trim().trim_matches('\0');
                if line.len() == 40 || line.len() == 64 {
                    self.current_commit_id = line.to_owned();
                }
            }
            match self.read_entry().await? {
                Some(paths) => self.pending.extend(paths),
                None => return Ok(None),
            }
        }
    }

    async fn read_entry(&mut self) -> Result<Option<Vec<ChangedPaths>>, Status> {
        let Some(line) = read_field(&mut self.r).await? else {
            return Ok(None);
        };
        let mut split: Vec<&[u8]> = line.split(|&b| b == b' ').collect();
        let colons = split[0]
            .iter()
            .rposition(|&b| b == b':')
            .map_or(0, |i| i + 1);
        let src_count = colons + 1;
        split[0] = &split[0][colons..];
        let failed = || {
            Status::internal(format!(
                "parsing err: git diff-tree parsing failed on: {:?}",
                String::from_utf8_lossy(&line)
            ))
        };
        if split.len() != 2 * src_count + 3 {
            return Err(failed());
        }
        let status: Vec<u8> = split[split.len() - 1]
            .iter()
            .copied()
            .filter(|&b| status_from_byte(b).is_some())
            .collect();
        if status.len() != src_count {
            return Err(failed());
        }
        let new_blob_id = String::from_utf8_lossy(split[split.len() - 2]).into_owned();

        let mut old_path = Vec::new();
        if status.len() == 1 && matches!(status[0], b'R' | b'C') {
            old_path = read_field(&mut self.r).await?.ok_or_else(failed)?;
        }
        let path = read_field(&mut self.r).await?.ok_or_else(failed)?;

        let mode = |m: &[u8]| {
            std::str::from_utf8(m)
                .ok()
                .and_then(|s| i32::from_str_radix(s, 8).ok())
                .ok_or_else(|| Status::internal("parsing err: parsing mode"))
        };
        let new_mode = mode(split[src_count])?;
        let mut out = Vec::with_capacity(src_count);
        for (i, s) in status.iter().enumerate() {
            let st = status_from_byte(*s).ok_or_else(failed)?;
            out.push(ChangedPaths {
                status: st as i32,
                old_path: old_path.clone(),
                path: path.clone(),
                old_mode: mode(split[i])?,
                new_mode,
                old_blob_id: String::from_utf8_lossy(split[src_count + i + 1]).into_owned(),
                new_blob_id: new_blob_id.clone(),
                commit_id: self.current_commit_id.clone(),
                score: 0,
            });
        }
        Ok(Some(out))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    const A: &str = "1111111111111111111111111111111111111111";
    const B: &str = "2222222222222222222222222222222222222222";
    const C: &str = "3333333333333333333333333333333333333333";

    #[tokio::test]
    async fn parses_commits_renames_and_combined_entries() {
        let data = format!(
            "{C}\0:100644 100644 {A} {B} M\0a.txt\0:100644 100644 {A} {A} R100\0old\0new\0{C}\0::100644 100644 100644 {A} {B} {C} MM\0m.txt\0"
        );
        let mut r = ChangedPathsReader::new(data.as_bytes(), true);
        let first = r.next_path().await.unwrap().unwrap();
        assert_eq!(first.commit_id, C);
        assert_eq!(first.path, b"a.txt");
        assert_eq!(first.status, PathStatus::Modified as i32);
        let renamed = r.next_path().await.unwrap().unwrap();
        assert_eq!(renamed.old_path, b"old");
        assert_eq!(renamed.path, b"new");
        assert_eq!(renamed.status, PathStatus::Renamed as i32);
        let m1 = r.next_path().await.unwrap().unwrap();
        let m2 = r.next_path().await.unwrap().unwrap();
        assert_eq!((m1.old_blob_id.as_str(), m2.old_blob_id.as_str()), (A, B));
        assert_eq!(m1.new_blob_id, C);
        assert!(r.next_path().await.unwrap().is_none());
    }
}
