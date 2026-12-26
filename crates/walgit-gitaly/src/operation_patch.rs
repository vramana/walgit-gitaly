//! `UserApplyPatch`: split an mbox with `git mailsplit`/`git mailinfo` and apply each patch with
//! `git apply --cached` against a temporary index (falling back to a three-way merge through a
//! fake ancestor), like Gitaly's `applyPatchesWithIndex`.

use std::ffi::OsStr;
use std::path::{Path, PathBuf};

use tokio::process::Command;
use tonic::Status;

use crate::git::{self, GitDir, Output};
use crate::operation_common::{
    CommitSpec, MergeResult, MergeTreeOpts, Signature, merge_tree, run_cmd, write_commit,
};

struct Patch {
    author_name: String,
    author_email: String,
    /// `(seconds, +hhmm)` from the mail's `Date`.
    author_date: Option<(i64, String)>,
    subject: String,
    body: String,
    path: PathBuf,
}

/// A git command for the quarantined repository run from `cwd` (git-apply may create files in
/// its working directory even with `--cached`, so it must not be the cache).
fn command(repo: &GitDir, cwd: &Path, index: Option<&Path>, args: &[&OsStr]) -> Command {
    let mut cmd = git::command_in(&repo.exec, cwd, args);
    cmd.env("GIT_DIR", &repo.path);
    if let Some(objects) = &repo.object_dir {
        cmd.env("GIT_OBJECT_DIRECTORY", objects);
    }
    if let Some(index) = index {
        cmd.env("GIT_INDEX_FILE", index);
    }
    cmd
}

async fn run(
    repo: &GitDir,
    cwd: &Path,
    index: Option<&Path>,
    args: &[&OsStr],
    stdin: Option<Vec<u8>>,
) -> Result<Output, Status> {
    run_cmd(command(repo, cwd, index, args), stdin).await
}

/// Apply every patch of `mbox` on top of `parent`; returns the last commit.
pub async fn apply_patches(
    repo: &GitDir,
    parent: &str,
    committer: &Signature,
    mbox: Vec<u8>,
) -> Result<String, Status> {
    let work = repo
        .exec
        .tempdir("apply-patch-")
        .map_err(|e| Status::internal(format!("creating work directory: {e}")))?;
    let patches = split_and_parse(repo, work.path(), mbox).await?;
    let mut current = parent.to_owned();
    for (i, patch) in patches.iter().enumerate() {
        let patch_dir = work.path().join(i.to_string());
        tokio::fs::create_dir(&patch_dir)
            .await
            .map_err(|e| Status::internal(format!("creating work directory for patch {i}: {e}")))?;
        let tree = match apply_simple(repo, &patch_dir, &current, &patch.path).await? {
            Some(tree) => tree,
            None => match apply_three_way(repo, &patch_dir, &current, &patch.path).await? {
                Ok(tree) => tree,
                Err(()) => {
                    return Err(Status::failed_precondition(format!(
                        "Patch failed at {:04} {}: merge: there are conflicting files",
                        i + 1,
                        patch.subject
                    )));
                }
            },
        };
        let (seconds, tz) = patch
            .author_date
            .clone()
            .unwrap_or((committer.seconds, committer.tz.clone()));
        let author = Signature::new(
            patch.author_name.as_bytes(),
            patch.author_email.as_bytes(),
            seconds,
            tz,
        );
        let mut message = format!("{}\n", patch.subject);
        let body = patch.body.trim_matches('\n');
        if !body.is_empty() {
            message.push('\n');
            message.push_str(body);
            message.push('\n');
        }
        current = write_commit(
            repo,
            CommitSpec {
                tree: &tree,
                parents: vec![current.clone()],
                author: &author,
                committer,
                message: message.as_bytes(),
            },
        )
        .await
        .map_err(|e| Status::internal(format!("committing patch {}: {}", i + 1, e.message())))?;
    }
    Ok(current)
}

async fn split_and_parse(repo: &GitDir, work: &Path, mbox: Vec<u8>) -> Result<Vec<Patch>, Status> {
    let split_dir = work.join("mails");
    tokio::fs::create_dir(&split_dir)
        .await
        .map_err(|e| Status::internal(format!("creating mailsplit directory: {e}")))?;
    let mut out_flag = std::ffi::OsString::from("-o");
    out_flag.push(split_dir.as_os_str());
    let out = run(
        repo,
        work,
        None,
        &[OsStr::new("mailsplit"), out_flag.as_os_str()],
        Some(mbox),
    )
    .await?;
    if !out.success() {
        return Err(Status::internal(format!(
            "parsing mailbox: splitting mailbox: mailsplit: {:?}",
            out.stderr_str()
        )));
    }
    let mut files = Vec::new();
    let mut entries = tokio::fs::read_dir(&split_dir)
        .await
        .map_err(|e| Status::internal(format!("reading mailsplit output: {e}")))?;
    while let Some(entry) = entries
        .next_entry()
        .await
        .map_err(|e| Status::internal(format!("reading mailsplit output: {e}")))?
    {
        files.push(entry.path());
    }
    files.sort();
    let mut patches = Vec::with_capacity(files.len());
    for (i, file) in files.iter().enumerate() {
        let patch = parse_message(repo, work, file).await.map_err(|e| {
            Status::internal(format!("parsing mailbox: extracting patch {}: {e}", i + 1))
        })?;
        patches.push(patch);
    }
    Ok(patches)
}

async fn parse_message(repo: &GitDir, work: &Path, file: &Path) -> Result<Patch, String> {
    let message = tokio::fs::read(file)
        .await
        .map_err(|e| format!("opening message: {e}"))?;
    let body_path = file.with_extension("msg");
    let patch_path = file.with_extension("patch");
    let out = run(
        repo,
        work,
        None,
        &[
            OsStr::new("mailinfo"),
            body_path.as_os_str(),
            patch_path.as_os_str(),
        ],
        Some(message),
    )
    .await
    .map_err(|e| e.message().to_owned())?;
    if !out.success() {
        return Err(format!("mailinfo: stderr: {:?}", out.stderr_str()));
    }
    let mut patch = Patch {
        author_name: String::new(),
        author_email: String::new(),
        author_date: None,
        subject: String::new(),
        body: String::new(),
        path: patch_path,
    };
    for line in out.stdout_str().lines() {
        if line.is_empty() {
            break;
        }
        let Some((key, value)) = line.split_once(':') else {
            return Err(format!("parsing headers: invalid mail metadata: {line:?}"));
        };
        let value = value.trim();
        match key {
            "Author" => patch.author_name = value.to_owned(),
            "Email" => patch.author_email = value.to_owned(),
            "Subject" => patch.subject = value.to_owned(),
            "Date" => {
                let zoned = jiff::fmt::rfc2822::DateTimeParser::new()
                    .parse_zoned(value)
                    .map_err(|e| format!("parsing headers: parsing date {value:?}: {e}"))?;
                let offset = zoned.offset().seconds();
                let sign = if offset < 0 { '-' } else { '+' };
                let abs = offset.unsigned_abs();
                patch.author_date = Some((
                    zoned.timestamp().as_second(),
                    format!("{sign}{:02}{:02}", abs / 3600, (abs % 3600) / 60),
                ));
            }
            _ => {}
        }
    }
    if patch.author_name.is_empty() || patch.author_email.is_empty() || patch.subject.is_empty() {
        return Err("parsing headers: mail is missing metadata".into());
    }
    patch.body = String::from_utf8_lossy(
        &tokio::fs::read(&body_path)
            .await
            .map_err(|e| format!("reading message body: {e}"))?,
    )
    .into_owned();
    Ok(patch)
}

async fn write_tree(repo: &GitDir, cwd: &Path, index: &Path) -> Result<String, Status> {
    let out = run(repo, cwd, Some(index), &[OsStr::new("write-tree")], None).await?;
    if !out.success() {
        return Err(Status::internal(format!(
            "write-tree: {}",
            out.stderr_str()
        )));
    }
    Ok(out.stdout_str().trim().to_owned())
}

/// `git apply --3way --cached` on a temporary index seeded with `treeish`; `None` when the patch
/// does not apply directly (exit 1).
async fn apply_simple(
    repo: &GitDir,
    work: &Path,
    treeish: &str,
    patch: &Path,
) -> Result<Option<String>, Status> {
    let index = work.join("index");
    let apply_dir = work.join("apply");
    let _ = tokio::fs::remove_file(&index).await;
    tokio::fs::create_dir_all(&apply_dir)
        .await
        .map_err(|e| Status::internal(format!("creating directory for patch application: {e}")))?;
    let out = run(
        repo,
        &apply_dir,
        Some(&index),
        &[OsStr::new("read-tree"), OsStr::new(treeish)],
        None,
    )
    .await?;
    if !out.success() {
        return Err(Status::internal(format!(
            "read-tree merged tree: {}",
            out.stderr_str()
        )));
    }
    let out = run(
        repo,
        &apply_dir,
        Some(&index),
        &[
            OsStr::new("apply"),
            OsStr::new("--3way"),
            OsStr::new("--cached"),
            patch.as_os_str(),
        ],
        None,
    )
    .await?;
    match out.status.code() {
        Some(0) => Ok(Some(write_tree(repo, &apply_dir, &index).await?)),
        Some(1) => Ok(None),
        _ => Err(Status::internal(format!(
            "failed applying patch: {}",
            out.stderr_str()
        ))),
    }
}

/// Rebuild the patch's preimage as a fake ancestor, apply the patch to it, and three-way merge
/// the result into `treeish`. `Err(())` on conflict.
async fn apply_three_way(
    repo: &GitDir,
    work: &Path,
    treeish: &str,
    patch: &Path,
) -> Result<Result<String, ()>, Status> {
    let index = work.join("index");
    let apply_dir = work.join("apply");
    let _ = tokio::fs::remove_file(&index).await;
    let mut fake = std::ffi::OsString::from("--build-fake-ancestor=");
    fake.push(index.as_os_str());
    let out = run(
        repo,
        &apply_dir,
        None,
        &[OsStr::new("apply"), fake.as_os_str(), patch.as_os_str()],
        None,
    )
    .await?;
    if !out.success() {
        return Err(Status::failed_precondition(format!(
            "building fake ancestor: {}",
            out.stderr_str()
        )));
    }
    let base = write_tree(repo, &apply_dir, &index).await?;
    let out = run(
        repo,
        &apply_dir,
        Some(&index),
        &[
            OsStr::new("apply"),
            OsStr::new("--cached"),
            patch.as_os_str(),
        ],
        None,
    )
    .await?;
    if !out.success() {
        return Err(Status::failed_precondition(format!(
            "applying patch to base tree: {}",
            out.stderr_str()
        )));
    }
    let theirs = write_tree(repo, &apply_dir, &index).await?;
    match merge_tree(
        repo,
        treeish,
        &theirs,
        MergeTreeOpts {
            merge_base: Some(&base),
            allow_unrelated: false,
            name_only: false,
        },
    )
    .await?
    {
        MergeResult::Clean(tree) => Ok(Ok(tree)),
        MergeResult::Conflict { .. } => Ok(Err(())),
    }
}
