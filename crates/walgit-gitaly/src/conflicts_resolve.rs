//! Port of Gitaly's `internal/git/conflict.Resolve`: apply a GitLab conflict resolution (chosen
//! sections or full content) to a blob with `git merge-tree` conflict markers.

use std::collections::HashMap;

use serde::Deserialize;

/// Files larger than this (or empty, i.e. binary) cannot be resolved.
const FILE_LIMIT: usize = 200 * 1024;

/// One file's resolution as sent by GitLab (`files_json`).
#[derive(Debug, Clone, Deserialize, Default)]
pub struct Resolution {
    #[serde(default)]
    pub old_path: String,
    #[serde(default)]
    pub new_path: String,
    #[serde(default)]
    pub sections: Option<HashMap<String, String>>,
    #[serde(default)]
    pub content: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ResolveError {
    /// Empty (binary) or too large.
    Unmergeable(String),
    /// Conflict markers out of order: the client left markers in place.
    UnexpectedDelimiter(String),
    MissingEndDelimiter(String),
    /// `Missing resolution for section ID: <id>`
    MissingSection(String),
}

impl ResolveError {
    pub fn message(&self) -> String {
        match self {
            ResolveError::Unmergeable(p) => {
                format!("resolve: parse conflict for {p:?}: merging is not supported for file")
            }
            ResolveError::UnexpectedDelimiter(p) => {
                format!("resolve: parse conflict for {p:?}: unexpected conflict delimiter")
            }
            ResolveError::MissingEndDelimiter(p) => {
                format!("resolve: parse conflict for {p:?}: missing last delimiter")
            }
            ResolveError::MissingSection(id) => {
                format!("Missing resolution for section ID: {id}")
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Section {
    None,
    /// Between `<<<<<<<` and `=======`: ours ("head").
    New,
    /// Between `=======` and `>>>>>>>`: theirs ("origin").
    Old,
    NoNewline,
}

struct Line {
    old_index: u32,
    new_index: u32,
    payload: Vec<u8>,
    crlf: bool,
    section: Section,
}

/// Resolve the conflicted `src` (markers name `ours`/`theirs` commit ids).
pub fn resolve(
    src: &[u8],
    ours: &str,
    theirs: &str,
    path: &str,
    resolution: &Resolution,
    append_newline: bool,
) -> Result<Vec<u8>, ResolveError> {
    if src.is_empty() || src.len() > FILE_LIMIT {
        return Err(ResolveError::Unmergeable(path.to_owned()));
    }
    let sections = match &resolution.sections {
        Some(s) if !s.is_empty() => s,
        _ => return Ok(resolution.content.clone().unwrap_or_default().into_bytes()),
    };
    let mut start = format!("<<<<<<< {ours}");
    let middle = "=======";
    let mut end = format!(">>>>>>> {theirs}");
    if resolution.old_path != resolution.new_path {
        start = format!("{start}:{}", resolution.old_path);
        end = format!("{end}:{}", resolution.new_path);
    }

    let mut lines = Vec::new();
    let (mut old_index, mut new_index) = (1u32, 1u32);
    let mut current = Section::None;
    let mut raw_lines: Vec<&[u8]> = src.split(|&b| b == b'\n').collect();
    if src.ends_with(b"\n") {
        raw_lines.pop();
    }
    for raw in raw_lines {
        let (l, crlf) = match raw.strip_suffix(b"\r") {
            Some(l) => (l, true),
            None => (raw, false),
        };
        if l == start.as_bytes() {
            if current != Section::None {
                return Err(ResolveError::UnexpectedDelimiter(path.to_owned()));
            }
            current = Section::New;
        } else if l == middle.as_bytes() {
            if current != Section::New {
                return Err(ResolveError::UnexpectedDelimiter(path.to_owned()));
            }
            current = Section::Old;
        } else if l == end.as_bytes() {
            if current != Section::Old {
                return Err(ResolveError::UnexpectedDelimiter(path.to_owned()));
            }
            current = Section::None;
        } else if l.first() == Some(&b'\\') {
            current = Section::NoNewline;
            lines.push(Line {
                old_index,
                new_index,
                payload: l.to_vec(),
                crlf,
                section: current,
            });
        } else {
            lines.push(Line {
                old_index,
                new_index,
                payload: l.to_vec(),
                crlf,
                section: current,
            });
            if current != Section::New {
                old_index += 1;
            }
            if current != Section::Old {
                new_index += 1;
            }
        }
    }
    if current == Section::Old || current == Section::New {
        return Err(ResolveError::MissingEndDelimiter(path.to_owned()));
    }

    let path_sha = sha1_hex(path.as_bytes());
    let mut section_id = String::new();
    let mut resolved: Vec<&[u8]> = Vec::with_capacity(lines.len());
    for l in &lines {
        if l.section == Section::None {
            section_id.clear();
            resolved.push(&l.payload);
            continue;
        }
        if section_id.is_empty() {
            section_id = format!("{path_sha}_{}_{}", l.old_index, l.new_index);
        }
        match sections.get(&section_id).map(String::as_str) {
            Some("head") => {
                if l.section != Section::New {
                    continue;
                }
            }
            Some("origin") => {
                if l.section != Section::Old {
                    continue;
                }
            }
            _ => return Err(ResolveError::MissingSection(section_id)),
        }
        resolved.push(&l.payload);
    }
    let line_break: &[u8] = if lines.first().is_some_and(|l| l.crlf) {
        b"\r\n"
    } else {
        b"\n"
    };
    let mut out = resolved.join(line_break);
    if append_newline {
        out.extend_from_slice(line_break);
    }
    Ok(out)
}

fn sha1_hex(data: &[u8]) -> String {
    use sha1::Digest;
    hex::encode(sha1::Sha1::digest(data))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha1_known_vectors() {
        assert_eq!(sha1_hex(b"abc"), "a9993e364706816aba3e25717850c26c9cd0d89d");
        assert_eq!(sha1_hex(b""), "da39a3ee5e6b4b0d3255bfef95601890afd80709");
    }

    #[test]
    fn resolves_sections() {
        let src = b"a\n<<<<<<< ours\nmine\n=======\ntheirs\n>>>>>>> theirs\nz\n";
        let id = format!("{}_2_2", sha1_hex(b"f.txt"));
        let mut res = Resolution {
            old_path: "f.txt".into(),
            new_path: "f.txt".into(),
            ..Resolution::default()
        };
        res.sections = Some(HashMap::from([(id.clone(), "head".to_owned())]));
        assert_eq!(
            resolve(src, "ours", "theirs", "f.txt", &res, true).unwrap(),
            b"a\nmine\nz\n"
        );
        res.sections = Some(HashMap::from([(id, "origin".to_owned())]));
        assert_eq!(
            resolve(src, "ours", "theirs", "f.txt", &res, false).unwrap(),
            b"a\ntheirs\nz"
        );
        res.sections = Some(HashMap::from([("nope".to_owned(), "head".to_owned())]));
        assert!(matches!(
            resolve(src, "ours", "theirs", "f.txt", &res, false),
            Err(ResolveError::MissingSection(_))
        ));
    }
}
