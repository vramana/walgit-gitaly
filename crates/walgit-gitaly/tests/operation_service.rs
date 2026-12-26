#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::sync::Arc;

use gitaly_proto::operation_service_client::OperationServiceClient;
use gitaly_proto::*;
use prost::Message;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Code;
use tonic::transport::Channel;
use walgit_gitaly::gitlab::{HookRecorder, Hooks};

/// `main` with a file that `other` changes incompatibly.
const CONFLICT: &str = r#"
echo base > file.txt && echo keep > keep.txt
git add . && git commit -q -m base
git checkout -q -b other
echo theirs > file.txt && git commit -qam theirs
git checkout -q main
echo ours > file.txt && git commit -qam ours
"#;

#[derive(Clone, PartialEq, prost::Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<prost_types::Any>,
}

fn detail<M: Message + Default>(status: &tonic::Status, type_name: &str) -> M {
    let st = RpcStatus::decode(status.details()).expect("status details");
    let any = st.details.first().expect("one detail");
    assert_eq!(
        any.type_url,
        format!("type.googleapis.com/gitaly.{type_name}")
    );
    M::decode(any.value.as_slice()).unwrap()
}

struct Fixture {
    server: common::TestServer,
    recorder: Arc<HookRecorder>,
    path: String,
    client: OperationServiceClient<Channel>,
}

impl Fixture {
    async fn new(script: &str) -> Self {
        let recorder = Arc::new(HookRecorder::default());
        let server = common::start_with_hooks(Hooks::recording(recorder.clone())).await;
        let path = common::hashed_path("ops");
        common::seed(&server, &path, script).await;
        let client = OperationServiceClient::connect(server.url.clone())
            .await
            .unwrap();
        Self {
            server,
            recorder,
            path,
            client,
        }
    }

    fn repo(&self) -> Repository {
        common::repo(&self.path)
    }

    async fn git(&self, args: &[&str]) -> String {
        let open = self.server.state.open(Some(&self.repo())).await.unwrap();
        let args: Vec<String> = args.iter().map(|s| s.to_string()).collect();
        let out = open
            .read(|dir| async move { walgit_gitaly::git::run(&dir, &args).await })
            .await
            .unwrap();
        String::from_utf8_lossy(&out).trim().to_owned()
    }

    async fn rev(&self, rev: &str) -> Option<String> {
        let open = self.server.state.open(Some(&self.repo())).await.unwrap();
        let rev = rev.to_owned();
        let out = open
            .read(|dir| async move {
                walgit_gitaly::git::run_raw(&dir, ["rev-parse", "--verify", "--quiet", &rev], None)
                    .await
            })
            .await
            .unwrap();
        out.success().then(|| out.stdout_str().trim().to_owned())
    }

    fn reject(&self, message: &str) {
        *self.recorder.reject.lock().unwrap() = Some(message.to_owned());
    }

    fn calls(&self) -> Vec<walgit_gitaly::gitlab::HookCall> {
        self.recorder.calls.lock().unwrap().clone()
    }
}

fn user() -> User {
    User {
        gl_id: "user-1".into(),
        name: b"Jane Doe".to_vec(),
        email: b"jane@example.com".to_vec(),
        gl_username: "jane".into(),
        timezone: "Asia/Kolkata".into(),
    }
}

fn ts() -> Option<prost_types::Timestamp> {
    Some(prost_types::Timestamp {
        seconds: 1_700_000_000,
        nanos: 0,
    })
}

const ZERO: &str = "0000000000000000000000000000000000000000";

// ---------------------------------------------------------------------------------------------
// Branches and tags
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn create_branch_runs_hooks_and_rejects_existing() {
    let mut f = Fixture::new(common::BASIC).await;
    let main = f.rev("refs/heads/main").await.unwrap();
    let resp = f
        .client
        .user_create_branch(UserCreateBranchRequest {
            repository: Some(f.repo()),
            branch_name: b"new".to_vec(),
            user: Some(user()),
            start_point: b"main".to_vec(),
        })
        .await
        .unwrap()
        .into_inner();
    let branch = resp.branch.unwrap();
    assert_eq!(branch.name, b"new");
    let target = branch.target_commit.unwrap();
    assert_eq!(target.id, main);
    assert_eq!(target.subject, b"Third commit");
    assert_eq!(f.rev("refs/heads/new").await.unwrap(), main);

    let calls = f.calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].hook, "pre-receive");
    assert!(calls[0].quarantine.is_some());
    assert_eq!(calls[0].ctx.gl_id, "user-1");
    assert_eq!(calls[0].ctx.gl_username, "jane");
    assert_eq!(calls[0].ctx.gl_repository, "project-1");
    assert_eq!(calls[0].ctx.protocol, "web");
    assert_eq!(calls[0].changes[0].old, ZERO);
    assert_eq!(calls[0].changes[0].new, main);
    assert_eq!(calls[0].changes[0].reference, "refs/heads/new");
    assert_eq!(calls[1].hook, "post-receive");

    let err = f
        .client
        .user_create_branch(UserCreateBranchRequest {
            repository: Some(f.repo()),
            branch_name: b"new".to_vec(),
            user: Some(user()),
            start_point: b"feature".to_vec(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);

    let err = f
        .client
        .user_create_branch(UserCreateBranchRequest {
            repository: Some(f.repo()),
            branch_name: b"other".to_vec(),
            user: Some(user()),
            start_point: b"nope".to_vec(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert_eq!(err.message(), "revspec 'nope' not found");

    let err = f
        .client
        .user_create_branch(UserCreateBranchRequest {
            repository: Some(f.repo()),
            branch_name: Vec::new(),
            user: Some(user()),
            start_point: b"main".to_vec(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn create_branch_denied_by_access_checks_changes_nothing() {
    let mut f = Fixture::new(common::BASIC).await;
    f.reject("You are not allowed to push");
    let err = f
        .client
        .user_create_branch(UserCreateBranchRequest {
            repository: Some(f.repo()),
            branch_name: b"denied".to_vec(),
            user: Some(user()),
            start_point: b"main".to_vec(),
        })
        .await
        .unwrap_err();
    assert!(
        err.message()
            .contains("GitLab: You are not allowed to push")
    );
    assert!(f.rev("refs/heads/denied").await.is_none());
    assert_eq!(f.calls().len(), 1, "no post-receive after a denial");
}

#[tokio::test]
async fn update_branch_checks_oldrev() {
    let mut f = Fixture::new(common::BASIC).await;
    let main = f.rev("refs/heads/main").await.unwrap();
    let feature = f.rev("refs/heads/feature").await.unwrap();
    f.client
        .user_update_branch(UserUpdateBranchRequest {
            repository: Some(f.repo()),
            branch_name: b"feature".to_vec(),
            user: Some(user()),
            newrev: main.clone().into_bytes(),
            oldrev: feature.clone().into_bytes(),
        })
        .await
        .unwrap();
    assert_eq!(f.rev("refs/heads/feature").await.unwrap(), main);

    let err = f
        .client
        .user_update_branch(UserUpdateBranchRequest {
            repository: Some(f.repo()),
            branch_name: b"feature".to_vec(),
            user: Some(user()),
            newrev: feature.clone().into_bytes(),
            oldrev: feature.clone().into_bytes(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert_eq!(
        err.message(),
        "Could not update feature. Please refresh and try again."
    );
}

#[tokio::test]
async fn delete_branch_happy_missing_stale_and_denied() {
    let mut f = Fixture::new(common::BASIC).await;
    let main = f.rev("refs/heads/main").await.unwrap();
    let feature = f.rev("refs/heads/feature").await.unwrap();

    // Stale expected old oid: CAS fails with a ReferenceUpdate detail.
    let err = f
        .client
        .user_delete_branch(UserDeleteBranchRequest {
            repository: Some(f.repo()),
            branch_name: b"feature".to_vec(),
            user: Some(user()),
            expected_old_oid: main.clone(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    let d: UserDeleteBranchError = detail(&err, "UserDeleteBranchError");
    match d.error.unwrap() {
        user_delete_branch_error::Error::ReferenceUpdate(r) => {
            assert_eq!(r.reference_name, b"refs/heads/feature");
            assert_eq!(r.old_oid, main);
            assert_eq!(r.new_oid, ZERO);
        }
        other => panic!("unexpected {other:?}"),
    }

    f.reject("protected branch");
    let err = f
        .client
        .user_delete_branch(UserDeleteBranchRequest {
            repository: Some(f.repo()),
            branch_name: b"feature".to_vec(),
            user: Some(user()),
            expected_old_oid: String::new(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
    let d: UserDeleteBranchError = detail(&err, "UserDeleteBranchError");
    match d.error.unwrap() {
        user_delete_branch_error::Error::AccessCheck(a) => {
            assert_eq!(a.error_message, "protected branch");
            assert_eq!(a.user_id, "user-1");
            assert_eq!(a.protocol, "web");
            assert_eq!(
                String::from_utf8(a.changes).unwrap(),
                format!("{feature} {ZERO} refs/heads/feature\n")
            );
        }
        other => panic!("unexpected {other:?}"),
    }
    *f.recorder.reject.lock().unwrap() = None;

    f.client
        .user_delete_branch(UserDeleteBranchRequest {
            repository: Some(f.repo()),
            branch_name: b"feature".to_vec(),
            user: Some(user()),
            expected_old_oid: feature.clone(),
        })
        .await
        .unwrap();
    assert!(f.rev("refs/heads/feature").await.is_none());

    let err = f
        .client
        .user_delete_branch(UserDeleteBranchRequest {
            repository: Some(f.repo()),
            branch_name: b"feature".to_vec(),
            user: Some(user()),
            expected_old_oid: String::new(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert_eq!(err.message(), "branch not found: \"feature\"");
}

#[tokio::test]
async fn create_tag_lightweight_annotated_and_existing() {
    let mut f = Fixture::new(common::BASIC).await;
    let main = f.rev("refs/heads/main").await.unwrap();

    let tag = f
        .client
        .user_create_tag(UserCreateTagRequest {
            repository: Some(f.repo()),
            tag_name: b"light".to_vec(),
            user: Some(user()),
            target_revision: b"main".to_vec(),
            message: Vec::new(),
            timestamp: ts(),
        })
        .await
        .unwrap()
        .into_inner()
        .tag
        .unwrap();
    assert_eq!(tag.id, main);
    assert_eq!(tag.target_commit.unwrap().id, main);
    assert_eq!(f.rev("refs/tags/light").await.unwrap(), main);

    let tag = f
        .client
        .user_create_tag(UserCreateTagRequest {
            repository: Some(f.repo()),
            tag_name: b"annotated".to_vec(),
            user: Some(user()),
            target_revision: b"main".to_vec(),
            message: b"Release notes\n".to_vec(),
            timestamp: ts(),
        })
        .await
        .unwrap()
        .into_inner()
        .tag
        .unwrap();
    assert_ne!(tag.id, main);
    assert_eq!(tag.message, b"Release notes\n");
    assert_eq!(tag.message_size, 14);
    assert_eq!(tag.target_commit.unwrap().id, main);
    assert_eq!(
        f.git(&["cat-file", "-t", "refs/tags/annotated"]).await,
        "tag"
    );
    let raw = f.git(&["cat-file", "tag", "refs/tags/annotated"]).await;
    assert!(
        raw.contains("tagger Jane Doe <jane@example.com> 1700000000 +0530"),
        "{raw}"
    );

    let err = f
        .client
        .user_create_tag(UserCreateTagRequest {
            repository: Some(f.repo()),
            tag_name: b"v1.0.0".to_vec(),
            user: Some(user()),
            target_revision: b"main".to_vec(),
            message: Vec::new(),
            timestamp: ts(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::AlreadyExists);
    let d: UserCreateTagError = detail(&err, "UserCreateTagError");
    match d.error.unwrap() {
        user_create_tag_error::Error::ReferenceExists(r) => {
            assert_eq!(r.reference_name, b"refs/tags/v1.0.0");
        }
        other => panic!("unexpected {other:?}"),
    }

    let err = f
        .client
        .user_create_tag(UserCreateTagRequest {
            repository: Some(f.repo()),
            tag_name: b"bad".to_vec(),
            user: Some(user()),
            target_revision: b"does-not-exist".to_vec(),
            message: Vec::new(),
            timestamp: ts(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);

    let err = f
        .client
        .user_create_tag(UserCreateTagRequest {
            repository: Some(f.repo()),
            tag_name: b"bad name".to_vec(),
            user: Some(user()),
            target_revision: b"main".to_vec(),
            message: Vec::new(),
            timestamp: ts(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn delete_tag_happy_and_missing() {
    let mut f = Fixture::new(common::BASIC).await;
    f.client
        .user_delete_tag(UserDeleteTagRequest {
            repository: Some(f.repo()),
            tag_name: b"v1.1.0".to_vec(),
            user: Some(user()),
            expected_old_oid: String::new(),
        })
        .await
        .unwrap();
    assert!(f.rev("refs/tags/v1.1.0").await.is_none());
    let err = f
        .client
        .user_delete_tag(UserDeleteTagRequest {
            repository: Some(f.repo()),
            tag_name: b"v1.1.0".to_vec(),
            user: Some(user()),
            expected_old_oid: String::new(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert_eq!(err.message(), "tag not found: v1.1.0");
}

// ---------------------------------------------------------------------------------------------
// Merges
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn merge_to_ref_writes_merge_commit_and_reports_conflicts() {
    let mut f = Fixture::new(common::BASIC).await;
    let main = f.rev("refs/heads/main").await.unwrap();
    let feature = f.rev("refs/heads/feature").await.unwrap();
    let resp = f
        .client
        .user_merge_to_ref(UserMergeToRefRequest {
            repository: Some(f.repo()),
            user: Some(user()),
            source_sha: feature.clone(),
            target_ref: b"refs/merge-requests/1/merge".to_vec(),
            message: b"Merge feature".to_vec(),
            first_parent_ref: b"refs/heads/main".to_vec(),
            timestamp: ts(),
            ..UserMergeToRefRequest::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        f.rev("refs/merge-requests/1/merge").await.unwrap(),
        resp.commit_id
    );
    let parents = f
        .git(&["rev-list", "--parents", "-n1", &resp.commit_id])
        .await;
    assert_eq!(parents, format!("{} {main} {feature}", resp.commit_id));
    assert!(f.calls().is_empty(), "UserMergeToRef runs no hooks");

    let mut c = Fixture::new(CONFLICT).await;
    let other = c.rev("refs/heads/other").await.unwrap();
    let ours = c.rev("refs/heads/main").await.unwrap();
    let err = c
        .client
        .user_merge_to_ref(UserMergeToRefRequest {
            repository: Some(c.repo()),
            user: Some(user()),
            source_sha: other.clone(),
            target_ref: b"refs/merge-requests/1/merge".to_vec(),
            message: b"Merge".to_vec(),
            first_parent_ref: b"refs/heads/main".to_vec(),
            ..UserMergeToRefRequest::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    let d: UserMergeToRefError = detail(&err, "UserMergeToRefError");
    let user_merge_to_ref_error::Error::MergeConflict(m) = d.error.unwrap();
    assert_eq!(m.conflicting_files, vec![b"file.txt".to_vec()]);
    assert_eq!(m.conflicting_commit_ids, vec![ours, other]);

    let err = c
        .client
        .user_merge_to_ref(UserMergeToRefRequest {
            repository: Some(c.repo()),
            user: Some(user()),
            source_sha: "main".into(),
            target_ref: b"refs/heads/nope".to_vec(),
            message: b"Merge".to_vec(),
            first_parent_ref: b"refs/heads/main".to_vec(),
            ..UserMergeToRefRequest::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

async fn merge_branch_call(
    f: &mut Fixture,
    first: UserMergeBranchRequest,
    apply: bool,
) -> Result<(String, Option<OperationBranchUpdate>), tonic::Status> {
    let (tx, rx) = mpsc::channel(4);
    tx.send(first).await.unwrap();
    let mut stream = f
        .client
        .user_merge_branch(ReceiverStream::new(rx))
        .await?
        .into_inner();
    let commit = stream.message().await?.unwrap().commit_id;
    tx.send(UserMergeBranchRequest {
        apply,
        ..UserMergeBranchRequest::default()
    })
    .await
    .unwrap();
    drop(tx);
    let second = stream.message().await?;
    Ok((commit, second.and_then(|m| m.branch_update)))
}

#[tokio::test]
async fn merge_branch_two_phase() {
    let mut f = Fixture::new(common::BASIC).await;
    let main = f.rev("refs/heads/main").await.unwrap();
    let feature = f.rev("refs/heads/feature").await.unwrap();
    let repo = f.repo();
    let request = || UserMergeBranchRequest {
        repository: Some(repo.clone()),
        user: Some(user()),
        commit_id: feature.clone(),
        branch: b"main".to_vec(),
        message: b"Merge branch 'feature'".to_vec(),
        timestamp: ts(),
        ..UserMergeBranchRequest::default()
    };

    // Aborted: nothing changes.
    let first = request();
    let err = merge_branch_call(&mut f, first, false).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert_eq!(err.message(), "merge aborted by client");
    assert_eq!(f.rev("refs/heads/main").await.unwrap(), main);

    let first = request();
    let (commit, update) = merge_branch_call(&mut f, first, true).await.unwrap();
    assert_eq!(update.unwrap().commit_id, commit);
    assert_eq!(f.rev("refs/heads/main").await.unwrap(), commit);
    let raw = f.git(&["cat-file", "commit", &commit]).await;
    assert!(raw.contains(&format!("parent {main}\nparent {feature}")));
    assert!(raw.contains("author Jane Doe <jane@example.com> 1700000000 +0530"));
    let pre = f
        .calls()
        .into_iter()
        .find(|c| c.hook == "pre-receive")
        .unwrap();
    assert_eq!(pre.changes[0].old, main);
    assert_eq!(pre.changes[0].new, commit);

    // Stale expected old oid: the CAS loses with a ReferenceUpdate detail.
    let mut stale = request();
    stale.expected_old_oid = main.clone();
    let err = merge_branch_call(&mut f, stale, true).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    let d: UserMergeBranchError = detail(&err, "UserMergeBranchError");
    assert!(matches!(
        d.error.unwrap(),
        user_merge_branch_error::Error::ReferenceUpdate(_)
    ));

    // Access check denial.
    f.reject("denied");
    let err = merge_branch_call(&mut f, request(), true)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
    let d: UserMergeBranchError = detail(&err, "UserMergeBranchError");
    assert!(matches!(
        d.error.unwrap(),
        user_merge_branch_error::Error::AccessCheck(_)
    ));
}

#[tokio::test]
async fn merge_branch_conflict_and_missing_branch() {
    let mut c = Fixture::new(CONFLICT).await;
    let other = c.rev("refs/heads/other").await.unwrap();
    let first = UserMergeBranchRequest {
        repository: Some(c.repo()),
        user: Some(user()),
        commit_id: other.clone(),
        branch: b"main".to_vec(),
        message: b"Merge".to_vec(),
        ..UserMergeBranchRequest::default()
    };
    let err = merge_branch_call(&mut c, first, true).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    let d: UserMergeBranchError = detail(&err, "UserMergeBranchError");
    match d.error.unwrap() {
        user_merge_branch_error::Error::MergeConflict(m) => {
            assert_eq!(m.conflicting_files, vec![b"file.txt".to_vec()]);
        }
        other => panic!("unexpected {other:?}"),
    }

    let first = UserMergeBranchRequest {
        repository: Some(c.repo()),
        user: Some(user()),
        commit_id: other,
        branch: b"missing".to_vec(),
        message: b"Merge".to_vec(),
        ..UserMergeBranchRequest::default()
    };
    let err = merge_branch_call(&mut c, first, true).await.unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
}

#[tokio::test]
async fn ff_branch_happy_and_not_fast_forward() {
    let mut f = Fixture::new(common::BASIC).await;
    let main = f.rev("refs/heads/main").await.unwrap();
    let feature = f.rev("refs/heads/feature").await.unwrap();
    // feature is based on main~1: fast-forward feature's base branch `old` to main.
    let second = f.rev("refs/heads/main~1").await.unwrap();
    f.client
        .user_create_branch(UserCreateBranchRequest {
            repository: Some(f.repo()),
            branch_name: b"old".to_vec(),
            user: Some(user()),
            start_point: second.clone().into_bytes(),
        })
        .await
        .unwrap();
    let resp = f
        .client
        .user_ff_branch(UserFfBranchRequest {
            repository: Some(f.repo()),
            user: Some(user()),
            commit_id: main.clone(),
            branch: b"old".to_vec(),
            expected_old_oid: second.clone(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.branch_update.unwrap().commit_id, main);
    assert_eq!(f.rev("refs/heads/old").await.unwrap(), main);

    let err = f
        .client
        .user_ff_branch(UserFfBranchRequest {
            repository: Some(f.repo()),
            user: Some(user()),
            commit_id: feature,
            branch: b"main".to_vec(),
            expected_old_oid: String::new(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert_eq!(err.message(), "not fast forward");
}

// ---------------------------------------------------------------------------------------------
// Cherry-pick and revert
// ---------------------------------------------------------------------------------------------

fn commit_ref(id: &str) -> Option<GitCommit> {
    Some(GitCommit {
        id: id.to_owned(),
        ..GitCommit::default()
    })
}

#[tokio::test]
async fn cherry_pick_happy_conflict_and_empty() {
    let mut f = Fixture::new(common::BASIC).await;
    let main = f.rev("refs/heads/main").await.unwrap();
    let feature = f.rev("refs/heads/feature").await.unwrap();
    let repo = f.repo();
    let request = |commit: &str, branch: &[u8]| UserCherryPickRequest {
        repository: Some(repo.clone()),
        user: Some(user()),
        commit: commit_ref(commit),
        branch_name: branch.to_vec(),
        message: b"Cherry-pick feature".to_vec(),
        start_repository: Some(repo.clone()),
        timestamp: ts(),
        ..UserCherryPickRequest::default()
    };
    let resp = f
        .client
        .user_cherry_pick(request(&feature, b"main"))
        .await
        .unwrap()
        .into_inner();
    let update = resp.branch_update.unwrap();
    assert!(!update.branch_created);
    assert_eq!(f.rev("refs/heads/main").await.unwrap(), update.commit_id);
    assert_eq!(
        f.rev(&format!("{}^", update.commit_id)).await.unwrap(),
        main
    );
    assert_eq!(f.git(&["show", "main:feature.txt"]).await, "feat");
    // Author of the picked commit is kept.
    let raw = f.git(&["cat-file", "commit", &update.commit_id]).await;
    assert!(raw.contains("author Jane Doe <jane@example.com> 1704067200 +0000"));

    // Picking it again: nothing to apply.
    let err = f
        .client
        .user_cherry_pick(request(&feature, b"main"))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    let d: UserCherryPickError = detail(&err, "UserCherryPickError");
    assert!(matches!(
        d.error.unwrap(),
        user_cherry_pick_error::Error::ChangesAlreadyApplied(_)
    ));

    let err = f
        .client
        .user_cherry_pick(request(&"1".repeat(40), b"main"))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    assert!(err.message().contains("commit lookup: commit not found"));

    let mut c = Fixture::new(CONFLICT).await;
    let other = c.rev("refs/heads/other").await.unwrap();
    let err = c
        .client
        .user_cherry_pick(UserCherryPickRequest {
            repository: Some(c.repo()),
            user: Some(user()),
            commit: commit_ref(&other),
            branch_name: b"main".to_vec(),
            message: b"pick".to_vec(),
            ..UserCherryPickRequest::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    let d: UserCherryPickError = detail(&err, "UserCherryPickError");
    match d.error.unwrap() {
        user_cherry_pick_error::Error::CherryPickConflict(m) => {
            assert_eq!(m.conflicting_files, vec![b"file.txt".to_vec()]);
        }
        other => panic!("unexpected {other:?}"),
    }
}

#[tokio::test]
async fn cherry_pick_onto_new_branch_and_diverged() {
    let mut f = Fixture::new(common::BASIC).await;
    let main = f.rev("refs/heads/main").await.unwrap();
    let feature = f.rev("refs/heads/feature").await.unwrap();
    let resp = f
        .client
        .user_cherry_pick(UserCherryPickRequest {
            repository: Some(f.repo()),
            user: Some(user()),
            commit: commit_ref(&main),
            branch_name: b"picked".to_vec(),
            start_branch_name: b"feature".to_vec(),
            message: b"pick third".to_vec(),
            ..UserCherryPickRequest::default()
        })
        .await
        .unwrap()
        .into_inner();
    let update = resp.branch_update.unwrap();
    assert!(update.branch_created);
    assert_eq!(f.rev("refs/heads/picked^").await.unwrap(), feature);

    // Branch `main` is not an ancestor of a pick based on `feature`.
    let err = f
        .client
        .user_cherry_pick(UserCherryPickRequest {
            repository: Some(f.repo()),
            user: Some(user()),
            commit: commit_ref(&main),
            branch_name: b"main".to_vec(),
            start_branch_name: b"feature".to_vec(),
            message: b"pick third".to_vec(),
            ..UserCherryPickRequest::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    let d: UserCherryPickError = detail(&err, "UserCherryPickError");
    assert!(matches!(
        d.error.unwrap(),
        user_cherry_pick_error::Error::TargetBranchDiverged(_)
    ));
}

#[tokio::test]
async fn revert_happy_and_already_reverted() {
    let mut f = Fixture::new(common::BASIC).await;
    let main = f.rev("refs/heads/main").await.unwrap();
    let repo = f.repo();
    let request = || UserRevertRequest {
        repository: Some(repo.clone()),
        user: Some(user()),
        commit: commit_ref(&main),
        branch_name: b"main".to_vec(),
        message: b"Revert \"Third commit\"".to_vec(),
        timestamp: ts(),
        ..UserRevertRequest::default()
    };
    let update = f
        .client
        .user_revert(request())
        .await
        .unwrap()
        .into_inner()
        .branch_update
        .unwrap();
    assert_eq!(f.rev("refs/heads/main").await.unwrap(), update.commit_id);
    assert!(f.rev("refs/heads/main:b.txt").await.is_none());
    assert_eq!(f.rev("refs/heads/main^").await.unwrap(), main);

    let err = f.client.user_revert(request()).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    let d: UserRevertError = detail(&err, "UserRevertError");
    assert!(matches!(
        d.error.unwrap(),
        user_revert_error::Error::ChangesAlreadyApplied(_)
    ));

    let mut c = Fixture::new(CONFLICT).await;
    let base = c.rev("refs/heads/main~1").await.unwrap();
    // Reverting `base` (which created file.txt) conflicts with `ours` modifying it.
    let err = c
        .client
        .user_revert(UserRevertRequest {
            repository: Some(c.repo()),
            user: Some(user()),
            commit: commit_ref(&base),
            branch_name: b"main".to_vec(),
            message: b"Revert base".to_vec(),
            ..UserRevertRequest::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    let d: UserRevertError = detail(&err, "UserRevertError");
    assert!(matches!(
        d.error.unwrap(),
        user_revert_error::Error::MergeConflict(_)
    ));
}

// ---------------------------------------------------------------------------------------------
// UserCommitFiles
// ---------------------------------------------------------------------------------------------

fn files_header(repo: Repository, branch: &str) -> UserCommitFilesRequestHeader {
    UserCommitFilesRequestHeader {
        repository: Some(repo),
        user: Some(user()),
        branch_name: branch.as_bytes().to_vec(),
        commit_message: b"Web IDE commit".to_vec(),
        timestamp: ts(),
        ..UserCommitFilesRequestHeader::default()
    }
}

fn action(
    kind: user_commit_files_action_header::ActionType,
    path: &str,
    previous: &str,
    content: Option<&[u8]>,
) -> Vec<UserCommitFilesRequest> {
    let mut out = vec![UserCommitFilesRequest {
        user_commit_files_request_payload: Some(
            user_commit_files_request::UserCommitFilesRequestPayload::Action(
                UserCommitFilesAction {
                    user_commit_files_action_payload: Some(
                        user_commit_files_action::UserCommitFilesActionPayload::Header(
                            UserCommitFilesActionHeader {
                                action: kind as i32,
                                file_path: path.as_bytes().to_vec(),
                                previous_path: previous.as_bytes().to_vec(),
                                infer_content: content.is_none(),
                                ..UserCommitFilesActionHeader::default()
                            },
                        ),
                    ),
                },
            ),
        ),
    }];
    if let Some(content) = content {
        // Split content to exercise chunk concatenation.
        for chunk in content.chunks(3) {
            out.push(UserCommitFilesRequest {
                user_commit_files_request_payload: Some(
                    user_commit_files_request::UserCommitFilesRequestPayload::Action(
                        UserCommitFilesAction {
                            user_commit_files_action_payload: Some(
                                user_commit_files_action::UserCommitFilesActionPayload::Content(
                                    chunk.to_vec(),
                                ),
                            ),
                        },
                    ),
                ),
            });
        }
    }
    out
}

fn files_request(
    header: UserCommitFilesRequestHeader,
    actions: Vec<Vec<UserCommitFilesRequest>>,
) -> impl tokio_stream::Stream<Item = UserCommitFilesRequest> {
    let mut msgs = vec![UserCommitFilesRequest {
        user_commit_files_request_payload: Some(
            user_commit_files_request::UserCommitFilesRequestPayload::Header(header),
        ),
    }];
    msgs.extend(actions.into_iter().flatten());
    tokio_stream::iter(msgs)
}

#[tokio::test]
async fn commit_files_applies_actions() {
    use user_commit_files_action_header::ActionType;
    let mut f = Fixture::new(common::BASIC).await;
    let main = f.rev("refs/heads/main").await.unwrap();
    let mut header = files_header(f.repo(), "edits");
    header.start_branch_name = b"main".to_vec();
    let resp = f
        .client
        .user_commit_files(files_request(
            header,
            vec![
                action(
                    ActionType::Create,
                    "new/file.txt",
                    "",
                    Some(b"new content\n"),
                ),
                action(ActionType::Update, "README.md", "", Some(b"updated\n")),
                action(ActionType::Move, "moved.txt", "b.txt", None),
                action(ActionType::Delete, "dir/a.txt", "", None),
                action(ActionType::CreateDir, "empty", "", None),
                action(ActionType::Chmod, "new/file.txt", "", None),
            ],
        ))
        .await
        .unwrap()
        .into_inner();
    let update = resp.branch_update.unwrap();
    assert!(update.branch_created);
    assert!(!update.repo_created);
    assert_eq!(f.rev("refs/heads/edits").await.unwrap(), update.commit_id);
    assert_eq!(f.rev("refs/heads/edits^").await.unwrap(), main);
    assert_eq!(f.git(&["show", "edits:new/file.txt"]).await, "new content");
    assert_eq!(f.git(&["show", "edits:README.md"]).await, "updated");
    assert_eq!(f.git(&["show", "edits:moved.txt"]).await, "three");
    assert!(f.rev("edits:b.txt").await.is_none());
    assert!(f.rev("edits:dir").await.is_none(), "empty dir is pruned");
    assert!(f.rev("edits:empty/.gitkeep").await.is_some());
    let raw = f.git(&["cat-file", "commit", "edits"]).await;
    assert!(raw.contains("author Jane Doe <jane@example.com> 1700000000 +0530"));
    assert!(raw.ends_with("Web IDE commit"));

    let pre = f
        .calls()
        .into_iter()
        .find(|c| c.hook == "pre-receive")
        .unwrap();
    assert_eq!(pre.changes[0].old, ZERO);
    assert_eq!(pre.changes[0].reference, "refs/heads/edits");
}

#[tokio::test]
async fn commit_files_index_errors() {
    use user_commit_files_action_header::ActionType;
    let mut f = Fixture::new(common::BASIC).await;
    let cases: Vec<(Vec<UserCommitFilesRequest>, Code, index_error::ErrorType)> = vec![
        (
            action(ActionType::Create, "README.md", "", Some(b"x")),
            Code::AlreadyExists,
            index_error::ErrorType::FileExists,
        ),
        (
            action(ActionType::Delete, "missing.txt", "", None),
            Code::NotFound,
            index_error::ErrorType::FileNotFound,
        ),
        (
            action(ActionType::Create, "../escape.txt", "", Some(b"x")),
            Code::InvalidArgument,
            index_error::ErrorType::DirectoryTraversal,
        ),
        (
            action(ActionType::CreateDir, "dir", "", None),
            Code::AlreadyExists,
            index_error::ErrorType::DirectoryExists,
        ),
        (
            action(ActionType::Update, "dir", "", Some(b"x")),
            Code::NotFound,
            index_error::ErrorType::FileNotFound,
        ),
    ];
    for (act, code, kind) in cases {
        let err = f
            .client
            .user_commit_files(files_request(files_header(f.repo(), "main"), vec![act]))
            .await
            .unwrap_err();
        assert_eq!(err.code(), code, "{err:?}");
        let d: UserCommitFilesError = detail(&err, "UserCommitFilesError");
        match d.error.unwrap() {
            user_commit_files_error::Error::IndexUpdate(i) => {
                assert_eq!(i.error_type, kind as i32);
            }
            other => panic!("unexpected {other:?}"),
        }
    }
}

#[tokio::test]
async fn commit_files_stale_old_oid_and_empty_repository() {
    use user_commit_files_action_header::ActionType;
    let mut f = Fixture::new(common::BASIC).await;
    let feature = f.rev("refs/heads/feature").await.unwrap();
    let mut header = files_header(f.repo(), "main");
    header.expected_old_oid = feature;
    let err = f
        .client
        .user_commit_files(files_request(
            header,
            vec![action(ActionType::Create, "x.txt", "", Some(b"x"))],
        ))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);

    // Access check denial carries an AccessCheck detail.
    f.reject("push rule");
    let err = f
        .client
        .user_commit_files(files_request(
            files_header(f.repo(), "main"),
            vec![action(ActionType::Create, "x.txt", "", Some(b"x"))],
        ))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);
    let d: UserCommitFilesError = detail(&err, "UserCommitFilesError");
    assert!(matches!(
        d.error.unwrap(),
        user_commit_files_error::Error::AccessCheck(_)
    ));

    // "Initialize with README" on an empty repository.
    *f.recorder.reject.lock().unwrap() = None;
    let empty = common::hashed_path("empty");
    common::create_repo(&f.server, &empty).await;
    let update = f
        .client
        .user_commit_files(files_request(
            files_header(common::repo(&empty), "main"),
            vec![action(
                ActionType::Create,
                "README.md",
                "",
                Some(b"# Hello\n"),
            )],
        ))
        .await
        .unwrap()
        .into_inner()
        .branch_update
        .unwrap();
    assert!(update.repo_created);
    assert!(update.branch_created);
    let open = f
        .server
        .state
        .open(Some(&common::repo(&empty)))
        .await
        .unwrap();
    let readme = open
        .read(|dir| async move { walgit_gitaly::git::run(&dir, ["show", "main:README.md"]).await })
        .await
        .unwrap();
    assert_eq!(readme, b"# Hello\n");
}

#[tokio::test]
async fn commit_files_from_another_repository() {
    use user_commit_files_action_header::ActionType;
    let mut f = Fixture::new(common::BASIC).await;
    let fork = common::hashed_path("fork");
    let fork_refs = common::seed(
        &f.server,
        &fork,
        &format!(
            "{}\necho fork > fork.txt && git add . && git commit -q -m fork",
            common::BASIC
        ),
    )
    .await;
    let fork_main = fork_refs
        .iter()
        .find(|(n, _)| n == "refs/heads/main")
        .unwrap()
        .1
        .clone();
    assert!(f.rev(&format!("{fork_main}^{{commit}}")).await.is_none());

    let mut header = files_header(f.repo(), "from-fork");
    header.start_repository = Some(common::repo(&fork));
    header.start_branch_name = b"main".to_vec();
    let update = f
        .client
        .user_commit_files(files_request(
            header,
            vec![action(ActionType::Create, "x.txt", "", Some(b"x"))],
        ))
        .await
        .unwrap()
        .into_inner()
        .branch_update
        .unwrap();
    assert_eq!(f.rev("refs/heads/from-fork^").await.unwrap(), fork_main);
    assert_eq!(f.git(&["show", "from-fork:fork.txt"]).await, "fork");
    assert_eq!(
        f.rev("refs/heads/from-fork").await.unwrap(),
        update.commit_id
    );
}

// ---------------------------------------------------------------------------------------------
// Rebase, squash
// ---------------------------------------------------------------------------------------------

async fn rebase_call(
    f: &mut Fixture,
    header: user_rebase_confirmable_request::Header,
    apply: bool,
) -> Result<(String, bool), tonic::Status> {
    let (tx, rx) = mpsc::channel(4);
    tx.send(UserRebaseConfirmableRequest {
        user_rebase_confirmable_request_payload: Some(
            user_rebase_confirmable_request::UserRebaseConfirmableRequestPayload::Header(header),
        ),
    })
    .await
    .unwrap();
    let mut stream = f
        .client
        .user_rebase_confirmable(ReceiverStream::new(rx))
        .await?
        .into_inner();
    let sha = match stream
        .message()
        .await?
        .unwrap()
        .user_rebase_confirmable_response_payload
    {
        Some(
            user_rebase_confirmable_response::UserRebaseConfirmableResponsePayload::RebaseSha(s),
        ) => s,
        other => panic!("unexpected {other:?}"),
    };
    tx.send(UserRebaseConfirmableRequest {
        user_rebase_confirmable_request_payload: Some(
            user_rebase_confirmable_request::UserRebaseConfirmableRequestPayload::Apply(apply),
        ),
    })
    .await
    .unwrap();
    drop(tx);
    let applied =
        matches!(
        stream.message().await?.and_then(|m| m.user_rebase_confirmable_response_payload),
        Some(user_rebase_confirmable_response::UserRebaseConfirmableResponsePayload::RebaseApplied(
            true
        ))
    );
    Ok((sha, applied))
}

#[tokio::test]
async fn rebase_confirmable_two_phase_and_conflict() {
    let mut f = Fixture::new(common::BASIC).await;
    let main = f.rev("refs/heads/main").await.unwrap();
    let feature = f.rev("refs/heads/feature").await.unwrap();
    let header = user_rebase_confirmable_request::Header {
        repository: Some(f.repo()),
        user: Some(user()),
        branch: b"feature".to_vec(),
        branch_sha: feature.clone(),
        remote_repository: Some(f.repo()),
        remote_branch: b"main".to_vec(),
        timestamp: ts(),
        ..Default::default()
    };
    let (sha, applied) = rebase_call(&mut f, header, true).await.unwrap();
    assert!(applied);
    assert_eq!(f.rev("refs/heads/feature").await.unwrap(), sha);
    assert_eq!(f.rev("refs/heads/feature^").await.unwrap(), main);
    let raw = f.git(&["cat-file", "commit", &sha]).await;
    assert!(raw.contains("author Jane Doe <jane@example.com> 1704067200 +0000"));
    assert!(raw.contains("committer Jane Doe <jane@example.com> 1700000000 +0530"));
    assert!(raw.ends_with("Feature commit"));

    let mut c = Fixture::new(CONFLICT).await;
    let other = c.rev("refs/heads/other").await.unwrap();
    let ours = c.rev("refs/heads/main").await.unwrap();
    let header = user_rebase_confirmable_request::Header {
        repository: Some(c.repo()),
        user: Some(user()),
        branch: b"other".to_vec(),
        branch_sha: other.clone(),
        remote_repository: Some(c.repo()),
        remote_branch: b"main".to_vec(),
        ..Default::default()
    };
    let err = rebase_call(&mut c, header, true).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    let d: UserRebaseConfirmableError = detail(&err, "UserRebaseConfirmableError");
    match d.error.unwrap() {
        user_rebase_confirmable_error::Error::RebaseConflict(m) => {
            assert_eq!(m.conflicting_files, vec![b"file.txt".to_vec()]);
            assert_eq!(m.conflicting_commit_ids, vec![ours, other]);
        }
        other => panic!("unexpected {other:?}"),
    }
}

#[tokio::test]
async fn rebase_to_ref_happy_and_conflict() {
    let mut f = Fixture::new(common::BASIC).await;
    let main = f.rev("refs/heads/main").await.unwrap();
    let feature = f.rev("refs/heads/feature").await.unwrap();
    let resp = f
        .client
        .user_rebase_to_ref(UserRebaseToRefRequest {
            repository: Some(f.repo()),
            user: Some(user()),
            source_sha: feature.clone(),
            target_ref: b"refs/merge-requests/7/train".to_vec(),
            first_parent_ref: b"refs/heads/main".to_vec(),
            timestamp: ts(),
            expected_old_oid: String::new(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        f.rev("refs/merge-requests/7/train").await.unwrap(),
        resp.commit_id
    );
    assert_eq!(f.rev(&format!("{}^", resp.commit_id)).await.unwrap(), main);
    assert_eq!(f.rev("refs/heads/feature").await.unwrap(), feature);

    let mut c = Fixture::new(CONFLICT).await;
    let other = c.rev("refs/heads/other").await.unwrap();
    let err = c
        .client
        .user_rebase_to_ref(UserRebaseToRefRequest {
            repository: Some(c.repo()),
            user: Some(user()),
            source_sha: other,
            target_ref: b"refs/merge-requests/7/train".to_vec(),
            first_parent_ref: b"refs/heads/main".to_vec(),
            ..UserRebaseToRefRequest::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert!(err.message().contains("due to conflict"));
}

#[tokio::test]
async fn squash_creates_durable_commit_and_reports_bad_revisions() {
    let mut f = Fixture::new(common::BASIC).await;
    let start = f.rev("refs/heads/main~2").await.unwrap();
    let end = f.rev("refs/heads/main").await.unwrap();
    let handle = f.server.state.open(Some(&f.repo())).await.unwrap().handle;
    let packs_before = handle.manifest().packs.len();
    let resp = f
        .client
        .user_squash(UserSquashRequest {
            repository: Some(f.repo()),
            user: Some(user()),
            start_sha: start.clone(),
            end_sha: end.clone(),
            author: Some(User {
                name: b"Ann Author".to_vec(),
                email: b"ann@example.com".to_vec(),
                timezone: "UTC".into(),
                ..User::default()
            }),
            commit_message: b"Squashed".to_vec(),
            timestamp: ts(),
            sign: false,
        })
        .await
        .unwrap()
        .into_inner();
    let sha = resp.squash_sha;
    let raw = f.git(&["cat-file", "commit", &sha]).await;
    assert!(raw.contains(&format!("parent {start}\n")));
    assert!(raw.contains("author Ann Author <ann@example.com> 1700000000 +0000"));
    assert!(raw.contains("committer Jane Doe <jane@example.com> 1700000000 +0530"));
    assert_eq!(
        f.rev(&format!("{sha}^{{tree}}")).await,
        f.rev(&format!("{end}^{{tree}}")).await
    );
    // The squash commit was published (one new pack, no ref change).
    assert_eq!(handle.manifest().packs.len(), packs_before + 1);

    let err = f
        .client
        .user_squash(UserSquashRequest {
            repository: Some(f.repo()),
            user: Some(user()),
            start_sha: "1".repeat(40),
            end_sha: end,
            author: Some(user()),
            commit_message: b"Squashed".to_vec(),
            ..UserSquashRequest::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    let d: UserSquashError = detail(&err, "UserSquashError");
    assert!(matches!(
        d.error.unwrap(),
        user_squash_error::Error::ResolveRevision(_)
    ));
}

// ---------------------------------------------------------------------------------------------
// UserApplyPatch, UserUpdateSubmodule
// ---------------------------------------------------------------------------------------------

const PATCH: &str = "From 0000000000000000000000000000000000000000 Mon Sep 17 00:00:00 2001
From: Patch Author <patch@example.com>
Date: Mon, 1 Jan 2024 12:00:00 +0200
Subject: [PATCH] Add patched file

The body of the patch.
---
 patched.txt | 1 +
 1 file changed, 1 insertion(+)
 create mode 100644 patched.txt

diff --git a/patched.txt b/patched.txt
new file mode 100644
--- /dev/null
+++ b/patched.txt
@@ -0,0 +1 @@
+patched
-- 
2.40.0

";

const BAD_PATCH: &str = "From 0000000000000000000000000000000000000000 Mon Sep 17 00:00:00 2001
From: Patch Author <patch@example.com>
Date: Mon, 1 Jan 2024 12:00:00 +0200
Subject: [PATCH] Change readme

---
diff --git a/README.md b/README.md
--- a/README.md
+++ b/README.md
@@ -1 +1 @@
-something else entirely
+bye
-- 
2.40.0

";

fn patch_stream(
    repo: Repository,
    branch: &str,
    patch: &str,
) -> impl tokio_stream::Stream<Item = UserApplyPatchRequest> {
    let mut msgs = vec![UserApplyPatchRequest {
        user_apply_patch_request_payload: Some(
            user_apply_patch_request::UserApplyPatchRequestPayload::Header(
                user_apply_patch_request::Header {
                    repository: Some(repo),
                    user: Some(user()),
                    target_branch: branch.as_bytes().to_vec(),
                    timestamp: ts(),
                    expected_old_oid: String::new(),
                },
            ),
        ),
    }];
    for chunk in patch.as_bytes().chunks(100) {
        msgs.push(UserApplyPatchRequest {
            user_apply_patch_request_payload: Some(
                user_apply_patch_request::UserApplyPatchRequestPayload::Patches(chunk.to_vec()),
            ),
        });
    }
    tokio_stream::iter(msgs)
}

#[tokio::test]
async fn apply_patch_happy_and_conflict() {
    let mut f = Fixture::new(common::BASIC).await;
    let main = f.rev("refs/heads/main").await.unwrap();
    let update = f
        .client
        .user_apply_patch(patch_stream(f.repo(), "patched", PATCH))
        .await
        .unwrap()
        .into_inner()
        .branch_update
        .unwrap();
    assert!(update.branch_created);
    assert_eq!(f.rev("refs/heads/patched").await.unwrap(), update.commit_id);
    assert_eq!(f.rev("refs/heads/patched^").await.unwrap(), main);
    assert_eq!(f.git(&["show", "patched:patched.txt"]).await, "patched");
    let raw = f.git(&["cat-file", "commit", "patched"]).await;
    assert!(raw.contains("author Patch Author <patch@example.com> 1704103200 +0200"));
    assert!(raw.ends_with("Add patched file\n\nThe body of the patch."));

    let err = f
        .client
        .user_apply_patch(patch_stream(f.repo(), "main", BAD_PATCH))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition, "{err:?}");
    assert_eq!(f.rev("refs/heads/main").await.unwrap(), main);
}

const SUBMODULE: &str = r#"
echo hello > README.md && git add . && git commit -q -m one
echo again >> README.md && git commit -qam two
git update-index --add --cacheinfo 160000,$(git rev-parse HEAD~1),sub
git commit -q -m "add submodule"
"#;

#[tokio::test]
async fn update_submodule_happy_and_errors() {
    let mut f = Fixture::new(SUBMODULE).await;
    let main = f.rev("refs/heads/main").await.unwrap();
    let two = f.rev("refs/heads/main~1").await.unwrap();
    let one = f.rev("refs/heads/main~2").await.unwrap();
    let repo = f.repo();
    let request = |sha: &str, path: &str| UserUpdateSubmoduleRequest {
        repository: Some(repo.clone()),
        user: Some(user()),
        commit_sha: sha.to_owned(),
        branch: b"main".to_vec(),
        submodule: path.as_bytes().to_vec(),
        commit_message: b"Update submodule".to_vec(),
        timestamp: ts(),
        expected_old_oid: String::new(),
    };
    let update = f
        .client
        .user_update_submodule(request(&two, "sub"))
        .await
        .unwrap()
        .into_inner()
        .branch_update
        .unwrap();
    assert_eq!(f.rev("refs/heads/main").await.unwrap(), update.commit_id);
    assert_eq!(f.rev("refs/heads/main^").await.unwrap(), main);
    assert_eq!(f.rev("refs/heads/main:sub").await.unwrap(), two);

    let err = f
        .client
        .user_update_submodule(request(&two, "sub"))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    let d: UserUpdateSubmoduleError = detail(&err, "UserUpdateSubmoduleError");
    match d.error.unwrap() {
        user_update_submodule_error::Error::PathError(p) => {
            assert_eq!(p.error_type, path_error::ErrorType::PathExists as i32);
        }
        other => panic!("unexpected {other:?}"),
    }

    let err = f
        .client
        .user_update_submodule(request(&one, "README.md"))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "Invalid submodule path");

    let mut stale = request(&one, "sub");
    stale.expected_old_oid = main;
    let err = f.client.user_update_submodule(stale).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    let d: UserUpdateSubmoduleError = detail(&err, "UserUpdateSubmoduleError");
    assert!(matches!(
        d.error.unwrap(),
        user_update_submodule_error::Error::ReferenceUpdate(_)
    ));
}
