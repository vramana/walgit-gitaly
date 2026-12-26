//! Gitaly `Repository.relative_path` → walgit [`RepoId`].
//!
//! GitLab names repositories by hashed paths: `@hashed/ab/cd/<sha256 hex>.git`, with
//! `.wiki.git` / `.design.git` siblings, `@pools/...` for object pools, `@snippets/...` for
//! snippets. walgit ids are `owner/name` with ASCII `[A-Za-z0-9._-]` parts of at most 100 chars,
//! so the mapping is:
//!
//! * `@<kind>/<h0h1>/<h2h3>/<hex><suffix>.git` (the two directory levels being the first four
//!   hex digits) → `<kind>/<hex><suffix>`, e.g. `hashed/6b86…b4b.wiki`. Readable in the bucket.
//! * anything else (legacy paths, `+gitaly/…` scratch repositories, tests) →
//!   `path/<sha256(relative_path)>`. Injective, and never collides with the first form because
//!   no GitLab storage prefix is literally `@path`.
//!
//! The mapping is a pure function so every instance agrees without a lookup table.

use sha2::{Digest, Sha256};
use walgit_git::RepoId;

/// Why a relative path cannot name a repository.
#[derive(Debug, PartialEq, Eq)]
pub enum PathError {
    Empty,
    /// Absolute, or contains a `..` / empty / `.` component.
    Escapes,
}

pub fn repo_id(relative_path: &str) -> Result<RepoId, PathError> {
    let path = relative_path.trim_end_matches('/');
    if path.is_empty() {
        return Err(PathError::Empty);
    }
    if path.starts_with('/')
        || path
            .split('/')
            .any(|c| c.is_empty() || c == "." || c == "..")
    {
        return Err(PathError::Escapes);
    }
    if let Some(id) = hashed(path) {
        return Ok(id);
    }
    let digest = hex::encode(Sha256::digest(path.as_bytes()));
    RepoId::new("path", digest).map_err(|_| PathError::Escapes)
}

fn hashed(path: &str) -> Option<RepoId> {
    let mut parts = path.split('/');
    let kind = parts.next()?.strip_prefix('@')?;
    let (d1, d2, file) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() || kind == "path" {
        return None;
    }
    let name = file.strip_suffix(".git")?;
    let hex_len = name.bytes().take_while(u8::is_ascii_hexdigit).count();
    let hex = name.get(..hex_len)?;
    if hex_len < 4 || hex.get(..2)? != d1 || hex.get(2..4)? != d2 {
        return None;
    }
    // A name ending in `.git` after stripping would be ambiguous with `<name>.git.git`.
    if name.ends_with(".git") {
        return None;
    }
    RepoId::new(kind, name).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEX: &str = "6b86b273ff34fce19d6b804eff5a3f5747ada4eaa22f1d49c01e52ddb7875b4b";

    #[test]
    fn hashed_paths_map_readably() {
        let p = format!("@hashed/6b/86/{HEX}.git");
        assert_eq!(repo_id(&p).unwrap().to_string(), format!("hashed/{HEX}"));
        let wiki = format!("@hashed/6b/86/{HEX}.wiki.git");
        assert_eq!(
            repo_id(&wiki).unwrap().to_string(),
            format!("hashed/{HEX}.wiki")
        );
        let pool = format!("@pools/6b/86/{HEX}.git");
        assert_eq!(repo_id(&pool).unwrap().to_string(), format!("pools/{HEX}"));
    }

    #[test]
    fn other_paths_are_digested() {
        let a = repo_id("group/project.git").unwrap();
        assert_eq!(a.owner(), "path");
        assert_eq!(a.name().len(), 64);
        assert_ne!(a, repo_id("group/project2.git").unwrap());
        // Mismatched shard directories are not the hashed form.
        let odd = format!("@hashed/00/00/{HEX}.git");
        assert_eq!(repo_id(&odd).unwrap().owner(), "path");
    }

    #[test]
    fn rejects_escapes() {
        assert_eq!(repo_id(""), Err(PathError::Empty));
        assert_eq!(repo_id("../x.git"), Err(PathError::Escapes));
        assert_eq!(repo_id("/abs.git"), Err(PathError::Escapes));
        assert_eq!(repo_id("a//b.git"), Err(PathError::Escapes));
    }
}
