//! An editable in-memory tree (Gitaly's `localrepo.TreeEntry`): read a tree recursively, add,
//! delete, move or modify entries by path, then write the changed subtrees with `git mktree`.

use std::future::Future;
use std::pin::Pin;

use tonic::Status;

use crate::git::{self, GitDir};
use crate::operation_common::{empty_tree_for, object_format, run_cmd};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Blob,
    Tree,
    Commit,
}

impl Kind {
    fn as_str(self) -> &'static str {
        match self {
            Kind::Blob => "blob",
            Kind::Tree => "tree",
            Kind::Commit => "commit",
        }
    }
}

#[derive(Debug, Clone)]
pub struct Entry {
    pub name: Vec<u8>,
    pub mode: String,
    pub kind: Kind,
    /// Empty for trees that changed and must be written.
    pub oid: String,
    pub children: Vec<Entry>,
}

impl Entry {
    pub fn blob(name: &[u8], mode: &str, oid: &str) -> Self {
        Self {
            name: name.to_vec(),
            mode: mode.into(),
            kind: Kind::Blob,
            oid: oid.into(),
            children: Vec::new(),
        }
    }

    fn new_tree(name: &[u8]) -> Self {
        Self {
            name: name.to_vec(),
            mode: "040000".into(),
            kind: Kind::Tree,
            oid: String::new(),
            children: Vec::new(),
        }
    }

    pub fn empty_root() -> Self {
        Self::new_tree(b"")
    }
}

/// Tree editing failures (`localrepo.Err*`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TreeError {
    NotFound,
    Exists,
    EmptyPath,
    Traversal,
    Absolute,
    Disallowed,
}

/// Go's `filepath.Clean` on a slash-separated byte path.
pub fn clean(path: &[u8]) -> Vec<u8> {
    let absolute = path.first() == Some(&b'/');
    let mut out: Vec<&[u8]> = Vec::new();
    for comp in path.split(|&b| b == b'/') {
        match comp {
            b"" | b"." => {}
            b".." => {
                if out.last().is_some_and(|c| *c != b"..") {
                    out.pop();
                } else if !absolute {
                    out.push(comp);
                }
            }
            c => out.push(c),
        }
    }
    let joined = out.join(&b'/');
    match (absolute, joined.is_empty()) {
        (true, _) => [b"/".as_slice(), &joined].concat(),
        (false, true) => b".".to_vec(),
        (false, false) => joined,
    }
}

/// `validateFileCreationPath`: the cleaned path, or why it may not be written.
pub fn validate_creation_path(path: &[u8]) -> Result<Vec<u8>, TreeError> {
    let path = clean(path);
    if path.first() == Some(&b'/') {
        return Err(TreeError::Absolute);
    }
    if path.starts_with(b"..") {
        return Err(TreeError::Traversal);
    }
    if path == b"." {
        return Err(TreeError::EmptyPath);
    }
    if path.split(|&b| b == b'/').next() == Some(b".git".as_slice()) {
        return Err(TreeError::Disallowed);
    }
    Ok(path)
}

fn components(path: &[u8]) -> Vec<&[u8]> {
    path.split(|&b| b == b'/').collect()
}

/// Read `treeish` recursively (`git ls-tree -r -t`). `None` gives an empty root.
pub async fn read_tree(repo: &GitDir, treeish: Option<&str>) -> Result<Entry, Status> {
    let mut root = Entry::empty_root();
    let Some(treeish) = treeish else {
        return Ok(root);
    };
    let out = git::run_raw(repo, ["ls-tree", "-r", "-t", "-z", treeish], None).await?;
    if !out.success() {
        return Err(Status::internal(format!(
            "reading tree: {}",
            out.stderr_str()
        )));
    }
    root.oid = git::run(repo, ["rev-parse", &format!("{treeish}^{{tree}}")])
        .await
        .map(|o| String::from_utf8_lossy(&o).trim().to_owned())?;
    for record in out.stdout.split(|&b| b == 0).filter(|r| !r.is_empty()) {
        let Some(tab) = record.iter().position(|&b| b == b'\t') else {
            continue;
        };
        let meta = String::from_utf8_lossy(&record[..tab]).into_owned();
        let parts: Vec<&str> = meta.split(' ').collect();
        if parts.len() != 3 {
            return Err(Status::internal(format!("parsing tree entry: {meta}")));
        }
        let kind = match parts[1] {
            "tree" => Kind::Tree,
            "commit" => Kind::Commit,
            _ => Kind::Blob,
        };
        let path = &record[tab + 1..];
        let comps = components(path);
        let Some((last, parents)) = comps.split_last() else {
            continue;
        };
        let mut node = &mut root;
        for comp in parents {
            let idx = match node.children.iter().rposition(|c| c.name == *comp) {
                Some(i) => i,
                None => {
                    return Err(Status::internal(format!(
                        "tree entry without parent: {}",
                        String::from_utf8_lossy(path)
                    )));
                }
            };
            node = &mut node.children[idx];
        }
        node.children.push(Entry {
            name: last.to_vec(),
            mode: parts[0].into(),
            kind,
            oid: parts[2].into(),
            children: Vec::new(),
        });
    }
    Ok(root)
}

impl Entry {
    /// The entry at `path` ("" or "." is the root).
    pub fn get(&self, path: &[u8]) -> Result<&Entry, TreeError> {
        if path.is_empty() || path == b"." {
            return Ok(self);
        }
        let mut node = self;
        for comp in components(path) {
            node = node
                .children
                .iter()
                .find(|c| c.name == comp)
                .ok_or(TreeError::NotFound)?;
        }
        Ok(node)
    }

    /// Add `entry` at `path`, creating missing directories.
    pub fn add(
        &mut self,
        path: &[u8],
        mut entry: Entry,
        overwrite_dir: bool,
        overwrite_file: bool,
    ) -> Result<(), TreeError> {
        let path = validate_creation_path(path)?;
        let comps = components(&path);
        if let Some(last) = comps.last() {
            entry.name = last.to_vec();
        }
        add_rec(self, &comps, entry, overwrite_dir, overwrite_file)
    }

    /// Delete the entry at `path`; directories left empty are removed too (never the root).
    pub fn delete(&mut self, path: &[u8]) -> Result<(), TreeError> {
        let path = validate_creation_path(path)?;
        delete_rec(self, &components(&path))
    }

    /// Apply `f` to the entry at `path`.
    pub fn modify<E>(
        &mut self,
        path: &[u8],
        f: impl FnOnce(&mut Entry) -> Result<(), E>,
    ) -> Result<Result<(), E>, TreeError> {
        let path = validate_creation_path(path)?;
        modify_rec(self, &components(&path), f)
    }

    /// Write every changed tree (`git mktree`) and return the root tree id.
    pub async fn write(&mut self, repo: &GitDir) -> Result<String, Status> {
        write_rec(self, repo).await?;
        if self.oid.is_empty() {
            let format = object_format(repo).await?;
            self.oid = empty_tree_for(&format).to_owned();
        }
        Ok(self.oid.clone())
    }
}

fn add_rec(
    tree: &mut Entry,
    comps: &[&[u8]],
    entry: Entry,
    overwrite_dir: bool,
    overwrite_file: bool,
) -> Result<(), TreeError> {
    let Some((name, rest)) = comps.split_first() else {
        return Err(TreeError::EmptyPath);
    };
    match tree.children.iter().position(|c| c.name == *name) {
        Some(i) if rest.is_empty() => {
            let existing = &tree.children[i];
            if (existing.kind == Kind::Tree && !overwrite_dir)
                || (existing.kind == Kind::Blob && !overwrite_file)
            {
                return Err(TreeError::Exists);
            }
            tree.children[i] = entry;
        }
        Some(i) => {
            if tree.children[i].kind != Kind::Tree {
                return Err(TreeError::Exists);
            }
            add_rec(
                &mut tree.children[i],
                rest,
                entry,
                overwrite_dir,
                overwrite_file,
            )?;
        }
        None if rest.is_empty() => tree.children.push(entry),
        None => {
            let mut dir = Entry::new_tree(name);
            add_rec(&mut dir, rest, entry, overwrite_dir, overwrite_file)?;
            tree.children.push(dir);
        }
    }
    tree.oid.clear();
    Ok(())
}

fn delete_rec(tree: &mut Entry, comps: &[&[u8]]) -> Result<(), TreeError> {
    let Some((name, rest)) = comps.split_first() else {
        return Err(TreeError::NotFound);
    };
    let i = tree
        .children
        .iter()
        .position(|c| c.name == *name)
        .ok_or(TreeError::NotFound)?;
    if rest.is_empty() {
        tree.children.remove(i);
    } else {
        delete_rec(&mut tree.children[i], rest)?;
        if tree.children[i].children.is_empty() {
            tree.children.remove(i);
        }
    }
    tree.oid.clear();
    Ok(())
}

fn modify_rec<E>(
    tree: &mut Entry,
    comps: &[&[u8]],
    f: impl FnOnce(&mut Entry) -> Result<(), E>,
) -> Result<Result<(), E>, TreeError> {
    let Some((name, rest)) = comps.split_first() else {
        return Err(TreeError::NotFound);
    };
    let i = tree
        .children
        .iter()
        .position(|c| c.name == *name)
        .ok_or(TreeError::NotFound)?;
    let result = if rest.is_empty() {
        f(&mut tree.children[i])
    } else {
        match modify_rec(&mut tree.children[i], rest, f)? {
            Ok(()) => Ok(()),
            Err(e) => return Ok(Err(e)),
        }
    };
    if result.is_ok() {
        tree.oid.clear();
    }
    Ok(result)
}

fn write_rec<'a>(
    tree: &'a mut Entry,
    repo: &'a GitDir,
) -> Pin<Box<dyn Future<Output = Result<(), Status>> + Send + 'a>> {
    Box::pin(async move {
        if tree.kind != Kind::Tree || !tree.oid.is_empty() {
            return Ok(());
        }
        let mut input = Vec::new();
        for child in &mut tree.children {
            write_rec(child, repo).await?;
            let oid = if child.kind == Kind::Tree && child.oid.is_empty() {
                let format = object_format(repo).await?;
                empty_tree_for(&format).to_owned()
            } else {
                child.oid.clone()
            };
            input.extend_from_slice(
                format!("{} {} {}\t", child.mode, child.kind.as_str(), oid).as_bytes(),
            );
            input.extend_from_slice(&child.name);
            input.push(0);
        }
        let cmd = git::command(repo, ["mktree", "-z"]);
        let out = run_cmd(cmd, Some(input)).await?;
        if !out.success() {
            return Err(Status::internal(format!(
                "writing tree: {}",
                out.stderr_str()
            )));
        }
        tree.oid = out.stdout_str().trim().to_owned();
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clean_matches_go() {
        assert_eq!(clean(b"a//b/./c/.."), b"a/b");
        assert_eq!(clean(b"../a"), b"../a");
        assert_eq!(clean(b"/../a"), b"/a");
        assert_eq!(clean(b""), b".");
        assert_eq!(clean(b"a/.."), b".");
    }

    #[test]
    fn creation_paths_are_validated() {
        assert_eq!(validate_creation_path(b"a/b").unwrap(), b"a/b");
        assert_eq!(
            validate_creation_path(b".").unwrap_err(),
            TreeError::EmptyPath
        );
        assert_eq!(
            validate_creation_path(b"../x").unwrap_err(),
            TreeError::Traversal
        );
        assert_eq!(
            validate_creation_path(b"/x").unwrap_err(),
            TreeError::Absolute
        );
        assert_eq!(
            validate_creation_path(b".git/config").unwrap_err(),
            TreeError::Disallowed
        );
    }

    #[test]
    fn add_delete_modify() {
        let mut root = Entry::empty_root();
        root.add(b"a/b/c.txt", Entry::blob(b"", "100644", "1"), true, false)
            .unwrap();
        assert_eq!(
            root.add(b"a/b/c.txt", Entry::blob(b"", "100644", "2"), true, false),
            Err(TreeError::Exists)
        );
        assert_eq!(root.get(b"a/b/c.txt").unwrap().oid, "1");
        root.modify(b"a/b/c.txt", |e| {
            e.mode = "100755".into();
            Ok::<(), ()>(())
        })
        .unwrap()
        .unwrap();
        assert_eq!(root.get(b"a/b/c.txt").unwrap().mode, "100755");
        root.delete(b"a/b/c.txt").unwrap();
        assert!(root.children.is_empty(), "empty parents are pruned");
        assert_eq!(root.delete(b"nope"), Err(TreeError::NotFound));
    }
}
