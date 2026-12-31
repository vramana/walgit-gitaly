//! Read a repository back from the bucket alone, and check it against what it should hold.
//!
//! Every data-loss bug found so far was hidden by a warm cache: the local copy looked right
//! while the bucket did not hold the data. Before `ReplicateRepository` reports success (GitLab
//! then deletes the original), the target is opened by a separate walgit registry whose cache
//! is a fresh temporary directory: manifest, log and packs come from the object store only.
//! Then every ref and HEAD must equal the source's, and every object reachable from them must
//! be present (`git fsck --connectivity-only`). Packs are streamed to disk; the temporary
//! directory is removed afterwards.

use std::sync::Arc;

use tonic::Status;

use crate::git;
use crate::state::RepoRef;

/// Fail unless the bucket's copy of `target` has exactly `refs` (name → oid, any order) and,
/// when given, `HEAD` → `head`, with every reachable object present.
pub async fn in_bucket(
    target: &RepoRef,
    refs: &[(String, String)],
    head: Option<&str>,
) -> Result<(), Status> {
    let scratch = target
        .exec
        .tempdir("verify-")
        .map_err(|e| Status::internal(format!("verify: scratch: {e}")))?;
    let mut cfg = (*target.storage.walgit).clone();
    cfg.cache.dir = scratch.path().join("cache");
    cfg.wal.prefetch_packs = false;
    let registry = walgit_wal::Registry::new(target.storage.store.clone(), Arc::new(cfg));
    let failed = |what: &str, detail: String| {
        tracing::error!(repo = %target.id, what, detail, "replicated repository does not verify in the bucket");
        Status::data_loss(format!(
            "replicated repository does not verify in the bucket: {what}: {detail}"
        ))
    };
    // `open_any`: a new replica is verified before its create is sealed.
    // Only what the bucket says (an object missing, a mismatch) is DataLoss; failing to talk
    // to it says nothing about the copy and is Unavailable (GitLab retries the move).
    let read_error = |what: &str, e: walgit_wal::WalError| match &e {
        walgit_wal::WalError::Store(se)
            if !matches!(se, walgit_store::StoreError::NotFound { .. }) =>
        {
            Status::unavailable(format!("verifying the replica: {what}: {e}"))
        }
        walgit_wal::WalError::Io(_) => {
            Status::unavailable(format!("verifying the replica: {what}: {e}"))
        }
        _ => failed(what, e.to_string()),
    };
    let handle = registry
        .open_any(&target.id)
        .await
        .map_err(|e| read_error("open", e))?;
    let guard = handle
        .sync_full()
        .await
        .map_err(|e| read_error("download", e))?;
    let path = guard.local().path().to_path_buf();

    let out = git::command_in(
        &target.exec,
        &path,
        ["for-each-ref", "--format=%(refname) %(objectname)"],
    )
    .output()
    .await
    .map_err(|e| Status::internal(format!("verify: for-each-ref: {e}")))?;
    if !out.status.success() {
        return Err(failed(
            "refs",
            String::from_utf8_lossy(&out.stderr).into_owned(),
        ));
    }
    let mut got: Vec<(String, String)> = String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter_map(|l| l.split_once(' '))
        .map(|(n, o)| (n.to_owned(), o.to_owned()))
        .collect();
    got.sort();
    let mut want = refs.to_vec();
    want.sort();
    if got != want {
        let missing = want.iter().filter(|r| !got.contains(r)).count();
        let extra = got.iter().filter(|r| !want.contains(r)).count();
        return Err(failed(
            "refs",
            format!(
                "{} expected, {} found, {missing} missing or different, {extra} unexpected",
                want.len(),
                got.len()
            ),
        ));
    }

    if let Some(head) = head {
        let out = git::command_in(&target.exec, &path, ["symbolic-ref", "-q", "HEAD"])
            .output()
            .await
            .map_err(|e| Status::internal(format!("verify: HEAD: {e}")))?;
        let actual = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        if actual != head {
            return Err(failed("HEAD", format!("expected {head}, found {actual:?}")));
        }
    }

    let out = git::command_in(
        &target.exec,
        &path,
        [
            "fsck",
            "--connectivity-only",
            "--no-dangling",
            "--no-progress",
        ],
    )
    .output()
    .await
    .map_err(|e| Status::internal(format!("verify: fsck: {e}")))?;
    if !out.status.success() {
        let mut detail = String::from_utf8_lossy(&out.stdout).into_owned();
        detail.push_str(&String::from_utf8_lossy(&out.stderr));
        return Err(failed(
            "objects",
            detail.trim().chars().take(2000).collect(),
        ));
    }
    drop(guard);
    drop(handle);
    drop(registry);
    drop(scratch);
    Ok(())
}
