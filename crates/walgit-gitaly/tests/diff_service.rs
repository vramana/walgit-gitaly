#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use gitaly_proto::changed_paths::Status as PathStatus;
use gitaly_proto::diff_blobs_request::BlobPair;
use gitaly_proto::diff_service_client::DiffServiceClient;
use gitaly_proto::find_changed_paths_request::request::{
    CommitRequest, TreeRequest, Type as ChangedPathsType,
};
use gitaly_proto::find_changed_paths_request::{DiffStatus, Request as ChangedPathsRequest};
use gitaly_proto::{
    ChangedPaths, CommitDeltaRequest, CommitDiffRequest, CommitDiffResponse, DiffBlobsRequest,
    DiffBlobsResponse, DiffStatsRequest, FindChangedPathsRequest, GetPatchIdRequest,
    RawDiffRequest, RawPatchRequest, Repository, commit_diff_request, diff_blobs_response,
};
use tonic::transport::Channel;
use tonic::{Code, Response, Status, Streaming};

const FIXTURE: &str = r#"
printf 'one\ntwo\nthree\n' > a.txt
echo bee > b.txt
printf 'x y\n' > ws.txt
printf 'rename me\nplease\nkeep\nthe\nsame\n' > old.txt
printf '\000\001\002' > bin.dat
git add . && git commit -q -m "Base"
git tag base
printf 'one\nTWO\nthree\nfour\n' > a.txt
git rm -q b.txt
echo sea > c.txt
printf 'x  y\n' > ws.txt
git mv old.txt new.txt
printf '\000\001\003' > bin.dat
seq 1 2000 > large.txt
git add . && git commit -q -m "Change things"
git tag change
git checkout -q -b side base
echo side > side.txt
git add . && git commit -q -m "Side"
git checkout -q main
git merge -q --no-edit side
"#;

async fn setup(
    name: &str,
) -> (
    common::TestServer,
    Repository,
    DiffServiceClient<Channel>,
    Vec<(String, String)>,
) {
    let server = common::start().await;
    let path = common::hashed_path(name);
    let refs = common::seed(&server, &path, FIXTURE).await;
    let client = DiffServiceClient::connect(server.url.clone())
        .await
        .unwrap();
    (server, common::repo(&path), client, refs)
}

fn oid(refs: &[(String, String)], name: &str) -> String {
    refs.iter()
        .find(|(n, _)| n == name)
        .map(|(_, o)| o.clone())
        .unwrap()
}

async fn collect<T>(res: Result<Response<Streaming<T>>, Status>) -> Result<Vec<T>, Status> {
    let mut stream = res?.into_inner();
    let mut out = Vec::new();
    while let Some(msg) = stream.message().await? {
        out.push(msg);
    }
    Ok(out)
}

/// Reassemble chunked CommitDiff responses into one response per file.
fn files(msgs: Vec<CommitDiffResponse>) -> Vec<CommitDiffResponse> {
    let mut out: Vec<CommitDiffResponse> = Vec::new();
    let mut open = false;
    for msg in msgs {
        if open {
            let last = out.last_mut().unwrap();
            assert!(msg.from_path.is_empty() && msg.from_id.is_empty());
            last.raw_patch_data.extend(msg.raw_patch_data);
            last.end_of_patch = msg.end_of_patch;
        } else {
            out.push(msg);
        }
        open = !out.last().unwrap().end_of_patch;
    }
    assert!(!open);
    out
}

fn find<'a>(files: &'a [CommitDiffResponse], path: &str) -> &'a CommitDiffResponse {
    files
        .iter()
        .find(|f| f.to_path == path.as_bytes())
        .unwrap_or_else(|| panic!("no diff for {path}"))
}

fn commit_diff_req(repo: &Repository, left: &str, right: &str) -> CommitDiffRequest {
    CommitDiffRequest {
        repository: Some(repo.clone()),
        left_commit_id: left.into(),
        right_commit_id: right.into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn commit_diff_returns_parsed_patches() {
    let (_s, repo, mut client, refs) = setup("commit-diff").await;
    let (base, change) = (oid(&refs, "refs/tags/base"), oid(&refs, "refs/tags/change"));

    let msgs = collect(
        client
            .commit_diff(commit_diff_req(&repo, &base, &change))
            .await,
    )
    .await
    .unwrap();
    // large.txt's patch is bigger than 5 KiB and arrives in several messages.
    assert!(msgs.len() > 7);
    let diffs = files(msgs);
    assert_eq!(diffs.len(), 7);

    let a = find(&diffs, "a.txt");
    assert_eq!(
        a.raw_patch_data,
        b"@@ -1,3 +1,4 @@\n one\n-two\n+TWO\n three\n+four\n"
    );
    assert_eq!((a.lines_added, a.lines_removed), (2, 1));
    assert_eq!((a.old_mode, a.new_mode), (0o100644, 0o100644));
    assert_eq!(a.from_id.len(), 40);

    let b = find(&diffs, "b.txt");
    assert_eq!(b.new_mode, 0);
    assert_eq!(b.to_id, "0".repeat(40));
    assert_eq!(b.raw_patch_data, b"@@ -1 +0,0 @@\n-bee\n");

    let renamed = find(&diffs, "new.txt");
    assert_eq!(renamed.from_path, b"old.txt");
    assert!(renamed.raw_patch_data.is_empty());

    let bin = find(&diffs, "bin.dat");
    assert!(bin.binary);
    assert!(bin.raw_patch_data.starts_with(b"Binary files"));

    let large = find(&diffs, "large.txt");
    assert_eq!(large.lines_added, 2000);
    assert!(large.raw_patch_data.len() > 5 * 1024);

    // Path filter.
    let mut req = commit_diff_req(&repo, &base, &change);
    req.paths = vec![b"c.txt".to_vec()];
    let diffs = files(collect(client.commit_diff(req).await).await.unwrap());
    assert_eq!(diffs.len(), 1);
    assert_eq!(diffs[0].raw_patch_data, b"@@ -0,0 +1 @@\n+sea\n");
}

#[tokio::test]
async fn commit_diff_enforces_limits() {
    let (_s, repo, mut client, refs) = setup("commit-diff-limits").await;
    let (base, change) = (oid(&refs, "refs/tags/base"), oid(&refs, "refs/tags/change"));

    // Overflow after two files: the third message is a bare overflow marker.
    let mut req = commit_diff_req(&repo, &base, &change);
    req.enforce_limits = true;
    req.max_files = 2;
    req.max_lines = 10_000;
    req.max_bytes = 1_000_000;
    req.max_patch_bytes = 100_000;
    let diffs = files(
        collect(client.commit_diff(req.clone()).await)
            .await
            .unwrap(),
    );
    assert_eq!(diffs.len(), 3);
    assert!(diffs[2].overflow_marker);
    assert!(diffs[2].from_path.is_empty());

    // Per-file patch size limit.
    req.max_files = 100;
    req.max_patch_bytes = 1000;
    let diffs = files(
        collect(client.commit_diff(req.clone()).await)
            .await
            .unwrap(),
    );
    let large = find(&diffs, "large.txt");
    assert!(large.too_large);
    assert!(large.raw_patch_data.is_empty());
    assert!(!find(&diffs, "a.txt").too_large);

    // Collapsing past the safe limits.
    let mut req = commit_diff_req(&repo, &base, &change);
    req.collapse_diffs = true;
    req.safe_max_files = 1;
    req.safe_max_lines = 10_000;
    req.safe_max_bytes = 1_000_000;
    let diffs = files(collect(client.commit_diff(req).await).await.unwrap());
    assert!(!diffs[0].collapsed);
    assert!(
        diffs[1..]
            .iter()
            .any(|d| d.collapsed && d.raw_patch_data.is_empty())
    );
}

#[tokio::test]
async fn commit_diff_whitespace_and_errors() {
    let (_s, repo, mut client, refs) = setup("commit-diff-ws").await;
    let (base, change) = (oid(&refs, "refs/tags/base"), oid(&refs, "refs/tags/change"));

    let mut req = commit_diff_req(&repo, &base, &change);
    req.whitespace_changes = commit_diff_request::WhitespaceChanges::IgnoreAll as i32;
    let diffs = files(collect(client.commit_diff(req).await).await.unwrap());
    let ws = find(&diffs, "ws.txt");
    assert!(ws.raw_patch_data.is_empty());
    assert_eq!((ws.lines_added, ws.lines_removed), (1, 1));
    assert_eq!(diffs.iter().filter(|d| d.to_path == b"ws.txt").count(), 1);

    let err = collect(
        client
            .commit_diff(commit_diff_req(&repo, "", &change))
            .await,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "empty LeftCommitId");
    let err = collect(client.commit_diff(commit_diff_req(&repo, &base, "")).await)
        .await
        .unwrap_err();
    assert_eq!(err.message(), "empty RightCommitId");
    let err = collect(
        client
            .commit_diff(commit_diff_req(&repo, &base, &"f".repeat(40)))
            .await,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert_eq!(err.message(), "eachDiff: exit status 128");
}

#[tokio::test]
async fn commit_delta_lists_changes() {
    let (_s, repo, mut client, refs) = setup("commit-delta").await;
    let (base, change) = (oid(&refs, "refs/tags/base"), oid(&refs, "refs/tags/change"));
    let deltas: Vec<_> = collect(
        client
            .commit_delta(CommitDeltaRequest {
                repository: Some(repo.clone()),
                left_commit_id: base.clone(),
                right_commit_id: change.clone(),
                paths: vec![],
            })
            .await,
    )
    .await
    .unwrap()
    .into_iter()
    .flat_map(|r| r.deltas)
    .collect();
    assert_eq!(deltas.len(), 7);
    let renamed = deltas.iter().find(|d| d.to_path == b"new.txt").unwrap();
    assert_eq!(renamed.from_path, b"old.txt");
    let added = deltas.iter().find(|d| d.to_path == b"c.txt").unwrap();
    assert_eq!(added.from_id, "0".repeat(40));
    assert_eq!(added.old_mode, 0);

    let err = collect(
        client
            .commit_delta(CommitDeltaRequest {
                repository: Some(repo),
                left_commit_id: base,
                right_commit_id: "f".repeat(40),
                paths: vec![],
            })
            .await,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert_eq!(err.message(), "exit status 128");
}

#[tokio::test]
async fn raw_diff_and_patch() {
    let (_s, repo, mut client, refs) = setup("raw").await;
    let (base, change) = (oid(&refs, "refs/tags/base"), oid(&refs, "refs/tags/change"));

    let data: Vec<u8> = collect(
        client
            .raw_diff(RawDiffRequest {
                repository: Some(repo.clone()),
                left_commit_id: base.clone(),
                right_commit_id: change.clone(),
            })
            .await,
    )
    .await
    .unwrap()
    .into_iter()
    .flat_map(|r| r.data)
    .collect();
    let text = String::from_utf8_lossy(&data);
    assert!(text.starts_with("diff --git a/a.txt b/a.txt\nindex "));
    assert!(text.contains("+TWO\n"));
    assert!(text.contains("rename from old.txt"));

    let data: Vec<u8> = collect(
        client
            .raw_patch(RawPatchRequest {
                repository: Some(repo.clone()),
                left_commit_id: base.clone(),
                right_commit_id: change.clone(),
            })
            .await,
    )
    .await
    .unwrap()
    .into_iter()
    .flat_map(|r| r.data)
    .collect();
    let text = String::from_utf8_lossy(&data);
    assert!(text.starts_with(&format!("From {change} ")));
    assert!(text.contains("Subject: [PATCH] Change things"));
    assert!(text.ends_with("-- \nGitLab\n\n"));

    let err = collect(
        client
            .raw_diff(RawDiffRequest {
                repository: Some(repo.clone()),
                left_commit_id: base.clone(),
                right_commit_id: "f".repeat(40),
            })
            .await,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::Internal);
    let err = collect(
        client
            .raw_patch(RawPatchRequest {
                repository: Some(repo),
                left_commit_id: String::new(),
                right_commit_id: change,
            })
            .await,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn diff_stats_counts_lines() {
    let (_s, repo, mut client, refs) = setup("diff-stats").await;
    let (base, change) = (oid(&refs, "refs/tags/base"), oid(&refs, "refs/tags/change"));
    let stats: Vec<_> = collect(
        client
            .diff_stats(DiffStatsRequest {
                repository: Some(repo.clone()),
                left_commit_id: base.clone(),
                right_commit_id: change.clone(),
                whitespace_changes: 0,
            })
            .await,
    )
    .await
    .unwrap()
    .into_iter()
    .flat_map(|r| r.stats)
    .collect();
    assert_eq!(stats.len(), 7);
    let a = stats.iter().find(|s| s.path == b"a.txt").unwrap();
    assert_eq!((a.additions, a.deletions), (2, 1));
    let renamed = stats.iter().find(|s| s.path == b"new.txt").unwrap();
    assert_eq!(renamed.old_path, b"old.txt");
    let bin = stats.iter().find(|s| s.path == b"bin.dat").unwrap();
    assert_eq!((bin.additions, bin.deletions), (0, 0));

    let err = collect(
        client
            .diff_stats(DiffStatsRequest {
                repository: Some(repo),
                left_commit_id: base,
                right_commit_id: "f".repeat(40),
                whitespace_changes: 0,
            })
            .await,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
}

fn commit_request(commit: &str, parents: &[&str]) -> ChangedPathsRequest {
    ChangedPathsRequest {
        r#type: Some(ChangedPathsType::CommitRequest(CommitRequest {
            commit_revision: commit.into(),
            parent_commit_revisions: parents.iter().map(|p| p.to_string()).collect(),
        })),
    }
}

async fn changed_paths(
    client: &mut DiffServiceClient<Channel>,
    req: FindChangedPathsRequest,
) -> Result<Vec<ChangedPaths>, Status> {
    Ok(collect(client.find_changed_paths(req).await)
        .await?
        .into_iter()
        .flat_map(|r| r.paths)
        .collect())
}

#[tokio::test]
async fn find_changed_paths_for_commits_and_trees() {
    let (_s, repo, mut client, refs) = setup("changed-paths").await;
    let change = oid(&refs, "refs/tags/change");
    let req = |requests, find_renames| FindChangedPathsRequest {
        repository: Some(repo.clone()),
        requests,
        find_renames,
        ..Default::default()
    };

    let paths = changed_paths(&mut client, req(vec![commit_request("change", &[])], false))
        .await
        .unwrap();
    // Without rename detection old.txt/new.txt are a delete and an add.
    assert_eq!(paths.len(), 8);
    assert!(paths.iter().all(|p| p.commit_id == change));
    let deleted = paths.iter().find(|p| p.path == b"b.txt").unwrap();
    assert_eq!(deleted.status, PathStatus::Deleted as i32);
    assert_eq!(deleted.new_blob_id, "0".repeat(40));

    let paths = changed_paths(&mut client, req(vec![commit_request("change", &[])], true))
        .await
        .unwrap();
    let renamed = paths.iter().find(|p| p.path == b"new.txt").unwrap();
    assert_eq!(renamed.status, PathStatus::Renamed as i32);
    assert_eq!(renamed.old_path, b"old.txt");

    // Explicit parent and tree comparison.
    let paths = changed_paths(
        &mut client,
        req(vec![commit_request("change", &["base"])], false),
    )
    .await
    .unwrap();
    assert_eq!(paths.len(), 8);
    let tree_req = ChangedPathsRequest {
        r#type: Some(ChangedPathsType::TreeRequest(TreeRequest {
            left_tree_revision: "base^{tree}".into(),
            right_tree_revision: "change^{tree}".into(),
        })),
    };
    let paths = changed_paths(&mut client, req(vec![tree_req], false))
        .await
        .unwrap();
    assert_eq!(paths.len(), 8);
    assert!(paths.iter().all(|p| p.commit_id.is_empty()));

    // Merge commits: one entry per parent with -m.
    let paths = changed_paths(&mut client, req(vec![commit_request("main", &[])], false))
        .await
        .unwrap();
    assert!(paths.iter().any(|p| p.path == b"side.txt"));
    assert!(paths.iter().any(|p| p.path == b"a.txt"));

    // Diff filters.
    let mut filtered = req(vec![commit_request("change", &[])], false);
    filtered.diff_filters = vec![DiffStatus::Added as i32];
    let paths = changed_paths(&mut client, filtered).await.unwrap();
    assert!(paths.iter().all(|p| p.status == PathStatus::Added as i32));
    assert_eq!(paths.len(), 3);

    // Deprecated `commits` field.
    let mut legacy = req(vec![], false);
    #[allow(deprecated)]
    {
        legacy.commits = vec![change.clone()];
    }
    assert_eq!(changed_paths(&mut client, legacy).await.unwrap().len(), 8);

    let err = changed_paths(
        &mut client,
        req(vec![commit_request("notfound", &[])], false),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    assert_eq!(
        err.message(),
        r#"resolving commit: revision can not be found: "notfound""#
    );
    let err = changed_paths(&mut client, req(vec![commit_request("", &[])], false))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "resolving commit: revision cannot be empty");
}

#[tokio::test]
async fn get_patch_id() {
    let (_s, repo, mut client, refs) = setup("patch-id").await;
    let (base, change) = (oid(&refs, "refs/tags/base"), oid(&refs, "refs/tags/change"));
    let req = |old: &str, new: &str, whole: bool| GetPatchIdRequest {
        repository: Some(repo.clone()),
        old_revision: old.as_bytes().to_vec(),
        new_revision: new.as_bytes().to_vec(),
        context_free: false,
        whole_diff_hash: whole,
    };
    let id = client
        .get_patch_id(req(&base, &change, false))
        .await
        .unwrap()
        .into_inner()
        .patch_id;
    assert_eq!(id.len(), 40);
    assert_eq!(
        client
            .get_patch_id(req("base", "change", false))
            .await
            .unwrap()
            .into_inner()
            .patch_id,
        id
    );
    let whole = client
        .get_patch_id(req(&base, &change, true))
        .await
        .unwrap()
        .into_inner()
        .patch_id;
    assert_eq!(whole.len(), 64);

    let err = client
        .get_patch_id(req(&base, &base, false))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert_eq!(err.message(), "no difference between old and new revision");
    let err = client
        .get_patch_id(req(&base, "doesnotexist", false))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Internal);
    assert_eq!(err.message(), "waiting for git-diff: exit status 128");
    let err = client
        .get_patch_id(req("", &base, false))
        .await
        .unwrap_err();
    assert_eq!(err.message(), "empty OldRevision");
}

fn blob_pair(left: &str, right: &str) -> BlobPair {
    BlobPair {
        left_blob: left.as_bytes().to_vec(),
        right_blob: right.as_bytes().to_vec(),
    }
}

#[tokio::test]
async fn diff_blobs_pairs_and_raw_info() {
    let (_s, repo, mut client, _refs) = setup("diff-blobs").await;
    let zero = "0".repeat(40);
    let collect_blobs = |msgs: Vec<DiffBlobsResponse>| {
        let mut out: Vec<DiffBlobsResponse> = Vec::new();
        let mut open = false;
        for msg in msgs {
            if open {
                let last: &mut DiffBlobsResponse = out.last_mut().unwrap();
                last.patch.extend(msg.patch);
                last.status = msg.status;
            } else {
                out.push(msg);
            }
            open = out.last().unwrap().status != diff_blobs_response::Status::EndOfPatch as i32;
        }
        out
    };

    let diffs = collect_blobs(
        collect(
            client
                .diff_blobs(DiffBlobsRequest {
                    repository: Some(repo.clone()),
                    blob_pairs: vec![
                        blob_pair("base:a.txt", "change:a.txt"),
                        blob_pair(&zero, "change:c.txt"),
                        blob_pair(&zero, "change:large.txt"),
                    ],
                    ..Default::default()
                })
                .await,
        )
        .await
        .unwrap(),
    );
    assert_eq!(diffs.len(), 3);
    assert_eq!(
        diffs[0].patch,
        b"@@ -1,3 +1,4 @@\n one\n-two\n+TWO\n three\n+four\n"
    );
    assert_eq!((diffs[0].lines_added, diffs[0].lines_removed), (2, 1));
    assert_eq!(diffs[1].left_blob_id, zero);
    assert_eq!(diffs[1].patch, b"@@ -0,0 +1 @@\n+sea\n");
    assert_eq!(diffs[2].lines_added, 2000);

    // Patch size limit.
    let diffs = collect(
        client
            .diff_blobs(DiffBlobsRequest {
                repository: Some(repo.clone()),
                blob_pairs: vec![blob_pair(&zero, "change:large.txt")],
                patch_bytes_limit: 100,
                ..Default::default()
            })
            .await,
    )
    .await
    .unwrap();
    assert_eq!(diffs.len(), 1);
    assert!(diffs[0].over_patch_bytes_limit);
    assert!(diffs[0].patch.is_empty());

    // Raw info goes through diff-pairs.
    let open = _s.state.open(Some(&repo)).await.unwrap();
    let blob = |rev: &'static str| {
        let open = open.clone();
        async move {
            open.read(|dir| async move { walgit_gitaly::git::run(&dir, ["rev-parse", rev]).await })
                .await
                .map(|out| String::from_utf8(out).unwrap().trim().to_owned())
                .unwrap()
        }
    };
    let (old_a, new_a) = (blob("base:a.txt").await, blob("change:a.txt").await);
    let diffs = collect_blobs(
        collect(
            client
                .diff_blobs(DiffBlobsRequest {
                    repository: Some(repo.clone()),
                    raw_info: vec![ChangedPaths {
                        path: b"a.txt".to_vec(),
                        status: PathStatus::Modified as i32,
                        old_mode: 0o100644,
                        new_mode: 0o100644,
                        old_blob_id: old_a.clone(),
                        new_blob_id: new_a.clone(),
                        ..Default::default()
                    }],
                    ..Default::default()
                })
                .await,
        )
        .await
        .unwrap(),
    );
    assert_eq!(diffs.len(), 1);
    assert_eq!(diffs[0].left_blob_id, old_a);
    assert_eq!(diffs[0].right_blob_id, new_a);
    assert!(diffs[0].patch.starts_with(b"@@ -1,3 +1,4 @@\n"));

    // Errors.
    let err = collect(
        client
            .diff_blobs(DiffBlobsRequest {
                repository: Some(repo.clone()),
                ..Default::default()
            })
            .await,
    )
    .await
    .unwrap_err();
    assert_eq!(err.message(), "request contains no file pairs to diff");
    let err = collect(
        client
            .diff_blobs(DiffBlobsRequest {
                repository: Some(repo.clone()),
                blob_pairs: vec![blob_pair("base:a.txt", "base:a.txt")],
                ..Default::default()
            })
            .await,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(
        err.message(),
        "left and right blob revisions resolve to same OID"
    );
    let err = collect(
        client
            .diff_blobs(DiffBlobsRequest {
                repository: Some(repo),
                blob_pairs: vec![blob_pair("nothex", "base:a.txt")],
                ..Default::default()
            })
            .await,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}
