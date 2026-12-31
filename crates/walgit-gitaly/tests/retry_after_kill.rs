//! A request whose first attempt fails, or is killed, at any one of its bucket writes, then
//! retried identically on a restarted server that kept its cache, must succeed, and the
//! result must hold from the bucket alone (an empty-cache fsck).
//!
//! The kill is `Fault::Hang`: the write never returns, so the first attempt stays stuck with
//! everything it holds (its ingested pack in the cache included) and none of its clean-up
//! runs, as with SIGKILL; a second server then starts on the same cache directory.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::path::Path;
use std::time::Duration;

use gitaly_proto::operation_service_client::OperationServiceClient;
use gitaly_proto::repository_service_client::RepositoryServiceClient;
use gitaly_proto::*;
use walgit_gitaly::state::Storage;
use walgit_store::DynStore;

use common::lossy::{FAULTS, Fault, Lossy};
use common::{TestServer, hashed_path, repo, seed};

async fn server(store: DynStore, cache: &Path) -> TestServer {
    let mut cfg = common::walgit_config(cache);
    cfg.wal.prefetch_packs = false;
    common::start_with_storage(
        Storage::new("default", store, cfg),
        tempfile::tempdir().unwrap(),
    )
    .await
}

fn user() -> User {
    User {
        gl_id: "user-1".into(),
        name: b"Jane Doe".to_vec(),
        email: b"jane@example.com".to_vec(),
        gl_username: "jane".into(),
        timezone: "UTC".into(),
    }
}

fn ts() -> Option<prost_types::Timestamp> {
    Some(prost_types::Timestamp {
        seconds: 1_700_000_000,
        nanos: 0,
    })
}

/// What a successful attempt must have left in the bucket.
#[derive(Debug, Clone)]
enum Check {
    Ref(String, String),
    Object(String),
}

#[derive(Clone)]
struct Ctx {
    path: String,
    main: String,
    feature: String,
    upstream_url: String,
    bundle: Vec<u8>,
}

#[derive(Clone, Copy, Debug)]
enum Op {
    Commit,
    MergeToRef,
    CherryPick,
    Revert,
    Squash,
    FetchSourceBranch,
    FetchRemote,
    FetchBundle,
}

const OPS: [Op; 8] = [
    Op::Commit,
    Op::MergeToRef,
    Op::CherryPick,
    Op::Revert,
    Op::Squash,
    Op::FetchSourceBranch,
    Op::FetchRemote,
    Op::FetchBundle,
];

fn commit_ref(id: &str) -> Option<GitCommit> {
    Some(GitCommit {
        id: id.to_owned(),
        ..GitCommit::default()
    })
}

async fn run(op: Op, url: String, c: Ctx) -> Result<Check, tonic::Status> {
    let r = repo(&c.path);
    let mut ops = OperationServiceClient::connect(url.clone()).await.unwrap();
    let mut repos = RepositoryServiceClient::connect(url).await.unwrap();
    match op {
        Op::Commit => {
            use user_commit_files_action_header::ActionType;
            let header = UserCommitFilesRequestHeader {
                repository: Some(r),
                user: Some(user()),
                branch_name: b"main".to_vec(),
                commit_message: b"Web IDE commit".to_vec(),
                timestamp: ts(),
                ..UserCommitFilesRequestHeader::default()
            };
            let action = |payload| UserCommitFilesRequest {
                user_commit_files_request_payload: Some(
                    user_commit_files_request::UserCommitFilesRequestPayload::Action(
                        UserCommitFilesAction {
                            user_commit_files_action_payload: Some(payload),
                        },
                    ),
                ),
            };
            let msgs = vec![
                UserCommitFilesRequest {
                    user_commit_files_request_payload: Some(
                        user_commit_files_request::UserCommitFilesRequestPayload::Header(header),
                    ),
                },
                action(
                    user_commit_files_action::UserCommitFilesActionPayload::Header(
                        UserCommitFilesActionHeader {
                            action: ActionType::Create as i32,
                            file_path: b"retried.txt".to_vec(),
                            ..UserCommitFilesActionHeader::default()
                        },
                    ),
                ),
                action(
                    user_commit_files_action::UserCommitFilesActionPayload::Content(
                        b"written once\n".to_vec(),
                    ),
                ),
            ];
            let resp = ops
                .user_commit_files(tokio_stream::iter(msgs))
                .await?
                .into_inner();
            Ok(Check::Ref(
                "refs/heads/main".into(),
                resp.branch_update.unwrap().commit_id,
            ))
        }
        Op::MergeToRef => {
            let resp = ops
                .user_merge_to_ref(UserMergeToRefRequest {
                    repository: Some(r),
                    user: Some(user()),
                    source_sha: c.feature.clone(),
                    target_ref: b"refs/merge-requests/1/merge".to_vec(),
                    message: b"Merge feature".to_vec(),
                    first_parent_ref: b"refs/heads/main".to_vec(),
                    timestamp: ts(),
                    ..UserMergeToRefRequest::default()
                })
                .await?
                .into_inner();
            Ok(Check::Ref(
                "refs/merge-requests/1/merge".into(),
                resp.commit_id,
            ))
        }
        Op::CherryPick => {
            let resp = ops
                .user_cherry_pick(UserCherryPickRequest {
                    repository: Some(r.clone()),
                    user: Some(user()),
                    commit: commit_ref(&c.feature),
                    branch_name: b"main".to_vec(),
                    message: b"Cherry-pick feature".to_vec(),
                    start_repository: Some(r),
                    timestamp: ts(),
                    ..UserCherryPickRequest::default()
                })
                .await?
                .into_inner();
            Ok(Check::Ref(
                "refs/heads/main".into(),
                resp.branch_update.unwrap().commit_id,
            ))
        }
        Op::Revert => {
            let resp = ops
                .user_revert(UserRevertRequest {
                    repository: Some(r),
                    user: Some(user()),
                    commit: commit_ref(&c.main),
                    branch_name: b"main".to_vec(),
                    message: b"Revert".to_vec(),
                    timestamp: ts(),
                    ..UserRevertRequest::default()
                })
                .await?
                .into_inner();
            Ok(Check::Ref(
                "refs/heads/main".into(),
                resp.branch_update.unwrap().commit_id,
            ))
        }
        Op::Squash => {
            let resp = ops
                .user_squash(UserSquashRequest {
                    repository: Some(r),
                    user: Some(user()),
                    start_sha: c.feature.clone(),
                    end_sha: c.main.clone(),
                    author: Some(user()),
                    commit_message: b"Squashed".to_vec(),
                    timestamp: ts(),
                    sign: false,
                })
                .await?
                .into_inner();
            Ok(Check::Object(resp.squash_sha))
        }
        Op::FetchSourceBranch => {
            let resp = repos
                .fetch_source_branch(FetchSourceBranchRequest {
                    repository: Some(r.clone()),
                    source_repository: Some(r),
                    source_branch: b"feature".to_vec(),
                    target_ref: b"refs/tmp/fetched".to_vec(),
                    expected_target_old_oid: String::new(),
                })
                .await?
                .into_inner();
            assert!(resp.result);
            Ok(Check::Ref("refs/tmp/fetched".into(), c.feature.clone()))
        }
        Op::FetchRemote => {
            repos
                .fetch_remote(FetchRemoteRequest {
                    repository: Some(r),
                    remote_params: Some(Remote {
                        url: c.upstream_url.clone(),
                        mirror_refmaps: vec!["+refs/heads/upstream:refs/heads/upstream".into()],
                        ..Default::default()
                    }),
                    no_prune: true,
                    force: true,
                    ..Default::default()
                })
                .await?;
            Ok(Check::Ref("refs/heads/upstream".into(), String::new()))
        }
        Op::FetchBundle => {
            repos
                .fetch_bundle(tokio_stream::iter([FetchBundleRequest {
                    repository: Some(r),
                    data: c.bundle.clone(),
                    update_head: false,
                }]))
                .await?;
            Ok(Check::Ref("refs/heads/bundled".into(), String::new()))
        }
    }
}

/// From the bucket alone: a clean fsck, and what `check` says.
async fn verdict(bucket: &DynStore, path: &str, check: &Check, case: &str) {
    let cache = tempfile::tempdir().unwrap();
    let cold = server(bucket.clone(), cache.path()).await;
    let fsck = RepositoryServiceClient::connect(cold.url.clone())
        .await
        .unwrap()
        .fsck(FsckRequest {
            repository: Some(repo(path)),
            repo_only: false,
        })
        .await
        .unwrap_or_else(|e| panic!("{case}: the repository does not open from the bucket: {e:?}"))
        .into_inner();
    assert!(
        fsck.error.is_empty(),
        "{case}: fsck: {}",
        String::from_utf8_lossy(&fsck.error)
    );
    let open = cold.state.open(Some(&repo(path))).await.unwrap();
    let check = check.clone();
    let ok = open
        .read(|dir| async move {
            let out = match &check {
                Check::Ref(name, oid) => {
                    let out = walgit_gitaly::git::run_raw(
                        &dir,
                        ["rev-parse", "--verify", "-q", name],
                        None,
                    )
                    .await?;
                    out.success() && (oid.is_empty() || out.stdout_str().trim() == oid)
                }
                Check::Object(oid) => {
                    walgit_gitaly::git::run_raw(&dir, ["cat-file", "-e", oid], None)
                        .await?
                        .success()
                }
            };
            Ok(out)
        })
        .await
        .unwrap();
    assert!(ok, "{case}: acknowledged result is not in the bucket");
}

/// A fresh bucket and cache with the fixture repository; the context for the ops.
async fn setup(lossy: &std::sync::Arc<Lossy>, cache: &Path, upstream: &Path) -> (TestServer, Ctx) {
    let s = server(lossy.clone(), cache).await;
    let path = hashed_path("retry-after-kill");
    let refs: std::collections::BTreeMap<String, String> =
        seed(&s, &path, common::BASIC).await.into_iter().collect();
    let bundle_dir = tempfile::tempdir().unwrap();
    let out = std::process::Command::new("sh")
        .arg("-c")
        .arg("set -e\ngit init -q -b bundled .\ngit -c user.name=a -c user.email=a@b commit -q --allow-empty -m b\ngit bundle create b.bundle --all 2>/dev/null")
        .current_dir(bundle_dir.path())
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("HOME", bundle_dir.path())
        .output()
        .unwrap();
    assert!(out.status.success());
    let ctx = Ctx {
        path,
        main: refs["refs/heads/main"].clone(),
        feature: refs["refs/heads/feature"].clone(),
        upstream_url: format!("file://{}", upstream.display()),
        bundle: std::fs::read(bundle_dir.path().join("b.bundle")).unwrap(),
    };
    (s, ctx)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn every_operation_survives_a_failed_or_killed_first_attempt() {
    let upstream = tempfile::tempdir().unwrap();
    let out = std::process::Command::new("sh")
        .arg("-c")
        .arg("set -e\ngit init -q -b upstream .\necho u > u && git add u\ngit -c user.name=a -c user.email=a@b commit -q -m upstream")
        .current_dir(upstream.path())
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("HOME", upstream.path())
        .output()
        .unwrap();
    assert!(out.status.success());

    for op in OPS {
        // Number the operation's writes in a clean run.
        let bucket: DynStore = walgit_store::memory::MemoryStore::shared();
        let lossy = Lossy::new(bucket.clone());
        let cache = tempfile::tempdir().unwrap();
        let (s, ctx) = setup(&lossy, cache.path(), upstream.path()).await;
        lossy.arm(None);
        run(op, s.url.clone(), ctx.clone())
            .await
            .unwrap_or_else(|e| panic!("{op:?} fails without faults: {e:?}"));
        let writes = lossy.disarm();
        assert!(!writes.is_empty(), "{op:?} wrote nothing");

        for (n, write) in writes.iter().enumerate() {
            for fault in FAULTS.into_iter().chain([Fault::Swallowed, Fault::Hang]) {
                let case = format!("{op:?} write {n} ({write}) {fault:?}");
                let bucket: DynStore = walgit_store::memory::MemoryStore::shared();
                let lossy = Lossy::new(bucket.clone());
                let cache = tempfile::tempdir().unwrap();
                let (first, ctx) = setup(&lossy, cache.path(), upstream.path()).await;
                lossy.arm(Some((n, fault)));
                let attempt = tokio::spawn(run(op, first.url.clone(), ctx.clone()));
                let first_result = if matches!(fault, Fault::Hang) {
                    // Wait until the attempt is stuck at its write, then leave it there.
                    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
                    while lossy.writes_seen() <= n && !attempt.is_finished() {
                        assert!(
                            tokio::time::Instant::now() < deadline,
                            "{case}: never reached the write"
                        );
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    None
                } else {
                    Some(attempt.await.unwrap())
                };
                lossy.disarm();

                // A restart: a new server on the same cache directory and bucket.
                let restarted = server(lossy.clone(), cache.path()).await;
                let check = match first_result {
                    Some(Ok(check)) => check,
                    _ => run(op, restarted.url.clone(), ctx.clone())
                        .await
                        .unwrap_or_else(|e| panic!("{case}: the identical retry failed: {e:?}")),
                };
                verdict(&bucket, &ctx.path, &check, &case).await;
                drop(first);
            }
        }
    }
}
