//! Ref bookkeeping inside the vendored walgit engine that GitLab can observe through
//! `ls-remote`: a lightweight tag must never be advertised with a `^{}` (peeled) line.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::process::Command;

use walgit_git::{LocalRepo, ObjectFormat, RepoId};
use walgit_proto::v1::{RefTransaction, RefUpdate};

fn git(dir: &std::path::Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("--git-dir")
        .arg(dir)
        .args(args)
        .env("GIT_AUTHOR_NAME", "t")
        .env("GIT_AUTHOR_EMAIL", "t@example.com")
        .env("GIT_COMMITTER_NAME", "t")
        .env("GIT_COMMITTER_EMAIL", "t@example.com")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

/// A repo with one commit, and the commit's id.
fn repo_with_commit() -> (tempfile::TempDir, LocalRepo, String) {
    let root = tempfile::tempdir().unwrap();
    let repo = LocalRepo::init(
        root.path(),
        &RepoId::new("o", "r").unwrap(),
        ObjectFormat::Sha1,
    )
    .unwrap();
    let tree = git(repo.path(), &["mktree"]);
    let commit = git(repo.path(), &["commit-tree", &tree, "-m", "c"]);
    (root, repo, commit)
}

fn tag_txn(name: &str, oid: &str) -> RefTransaction {
    RefTransaction {
        updates: vec![RefUpdate {
            name: name.to_owned(),
            old_oid: String::new(),
            new_oid: oid.to_owned(),
            new_symbolic_target: String::new(),
            new_peeled: String::new(),
        }],
        ..Default::default()
    }
}

/// `upload-pack`'s view: `^{}` lines come straight from `packed-refs`.
fn peeled_lines(repo: &LocalRepo) -> Vec<String> {
    git(repo.path(), &["show-ref", "--tags", "-d"])
        .lines()
        .filter(|l| l.ends_with("^{}"))
        .map(str::to_owned)
        .collect()
}

/// Pushes applied on top of the in-memory refs cache (`apply_ref_txn` → `patch_snapshot`),
/// then written out as a full snapshot (what checkpoints and resyncs do).
#[test]
fn lightweight_tag_is_not_peeled_through_the_refs_cache() {
    let (_root, repo, commit) = repo_with_commit();
    repo.refs_arc().unwrap(); // prime the cache so later txns are patched in, not re-read
    repo.apply_ref_txn(&tag_txn("refs/tags/light", &commit), false)
        .unwrap();
    let refs = repo.refs().unwrap();
    let light = refs
        .refs
        .iter()
        .find(|r| r.name == "refs/tags/light")
        .unwrap();
    assert_eq!(light.peeled, "", "lightweight tag got a peeled value");
    repo.load_ref_snapshot(&refs.into()).unwrap();
    assert_eq!(peeled_lines(&repo), Vec::<String>::new());
}

/// Refs-first sync of another writer's pushes (`apply_ref_txns_offline`).
#[test]
fn lightweight_tag_is_not_peeled_by_offline_ref_sync() {
    let (_root, repo, commit) = repo_with_commit();
    let txn = tag_txn("refs/tags/light", &commit);
    repo.apply_ref_txns_offline(&[&txn]).unwrap();
    assert_eq!(peeled_lines(&repo), Vec::<String>::new());

    // An annotated tag still gets its peeled line.
    git(
        repo.path(),
        &["tag", "-a", "-m", "annotated", "ann", &commit],
    );
    let ann = git(repo.path(), &["rev-parse", "refs/tags/ann"]);
    git(repo.path(), &["update-ref", "-d", "refs/tags/ann"]);
    let txn = tag_txn("refs/tags/ann", &ann);
    repo.apply_ref_txns_offline(&[&txn]).unwrap();
    assert_eq!(
        peeled_lines(&repo),
        vec![format!("{commit} refs/tags/ann^{{}}")]
    );
}

/// Snapshots already in the bucket may carry `peeled == oid` for lightweight tags (written
/// before the fix); loading one must not advertise them as annotated.
#[test]
fn self_peeled_entries_from_old_snapshots_are_not_advertised() {
    let (_root, repo, commit) = repo_with_commit();
    let mut snap = repo.refs().unwrap();
    snap.refs.push(walgit_git::Ref {
        name: "refs/tags/light".to_owned(),
        oid: commit.clone(),
        peeled: commit,
    });
    repo.load_ref_snapshot(&snap.into()).unwrap();
    assert_eq!(peeled_lines(&repo), Vec::<String>::new());
}
