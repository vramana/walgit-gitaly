//! `gitaly.OperationService`: user-driven writes (branches, tags, merges, rebases, cherry-picks,
//! reverts, squashes, web-editor commits, patches, submodule bumps).
//!
//! Every RPC follows Gitaly (`internal/gitaly/service/operations`): objects are created without a
//! worktree in a [`Scratch`] repository; the ref change runs GitLab's pre-receive with the scratch
//! registered as quarantine, is published with one manifest CAS against the expected old value,
//! then post-receive runs. Error codes, messages and structured details follow Gitaly because
//! GitLab's `operation_service.rb` decodes them.

use std::future::Future;
use std::sync::Arc;

use gitaly_proto::operation_service_server::OperationService;
use gitaly_proto::{
    Branch, ChangesAlreadyAppliedError, IndexError, MergeConflictError, NotAncestorError,
    OperationBranchUpdate, PathError, ReferenceExistsError, Repository, ResolveRevisionError, Tag,
    User, UserApplyPatchRequest, UserApplyPatchResponse, UserCherryPickError,
    UserCherryPickRequest, UserCherryPickResponse, UserCommitFilesError, UserCommitFilesRequest,
    UserCommitFilesResponse, UserCreateBranchRequest, UserCreateBranchResponse, UserCreateTagError,
    UserCreateTagRequest, UserCreateTagResponse, UserDeleteBranchError, UserDeleteBranchRequest,
    UserDeleteBranchResponse, UserDeleteTagRequest, UserDeleteTagResponse, UserFfBranchError,
    UserFfBranchRequest, UserFfBranchResponse, UserMergeBranchError, UserMergeBranchRequest,
    UserMergeBranchResponse, UserMergeToRefError, UserMergeToRefRequest, UserMergeToRefResponse,
    UserRebaseConfirmableError, UserRebaseConfirmableRequest, UserRebaseConfirmableResponse,
    UserRebaseToRefRequest, UserRebaseToRefResponse, UserRevertError, UserRevertRequest,
    UserRevertResponse, UserSquashError, UserSquashRequest, UserSquashResponse,
    UserUpdateBranchRequest, UserUpdateBranchResponse, UserUpdateSubmoduleError,
    UserUpdateSubmoduleRequest, UserUpdateSubmoduleResponse, index_error, path_error,
    user_apply_patch_request, user_cherry_pick_error, user_commit_files_action,
    user_commit_files_action_header, user_commit_files_error, user_commit_files_request,
    user_create_tag_error, user_delete_branch_error, user_ff_branch_error, user_merge_branch_error,
    user_merge_to_ref_error, user_rebase_confirmable_error, user_rebase_confirmable_request,
    user_rebase_confirmable_response, user_revert_error, user_squash_error,
    user_update_submodule_error,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::codegen::BoxStream;
use tonic::{Code, Request, Response, Status, Streaming};

use crate::git::{self, GitDir};
use crate::operation_common::{
    CommitSpec, MergeResult, MergeTreeOpts, RebaseError, RefChange, Signature, UpdateError,
    conflicted_files, detailed, has_branches, has_branches_in, import_commit, is_ancestor,
    merge_commit, merge_tree, object_format, quarantined, read_commit, read_object, read_ref,
    rebase, resolve_commit, resolve_commit_in, resolve_expected_old_oid, same_repository,
    signature_from_request, tz_offset, unknown, update_ref_with_hooks, update_ref_without_hooks,
    validate_hex, write_blob, write_commit, zero_oid_for,
};
use crate::operation_patch::apply_patches;
use crate::operation_tree::{Entry, Kind, TreeError, read_tree};
use crate::state::{AppState, OpenRepo};
use crate::write::{self, Scratch};

pub struct Service {
    state: Arc<AppState>,
}

impl Service {
    pub fn new(state: Arc<AppState>) -> Self {
        Self { state }
    }
}

/// Open `repo` and run `f` against its synced copy (pinned for the whole operation, including
/// the publish).
async fn with_repo<T, F, Fut>(
    state: &Arc<AppState>,
    repo: Option<&Repository>,
    f: F,
) -> Result<T, Status>
where
    F: FnOnce(Arc<AppState>, OpenRepo, GitDir) -> Fut,
    Fut: Future<Output = Result<T, Status>>,
{
    let open = state.open(repo).await?;
    let state = state.clone();
    let inner = open.clone();
    open.read(move |dir| f(state, inner, dir)).await
}

fn invalid(msg: impl Into<String>) -> Status {
    Status::invalid_argument(msg)
}

fn lossy(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

fn branch_ref(name: &[u8]) -> String {
    format!("refs/heads/{}", lossy(name))
}

/// Gitaly's `git.ValidateRevision`.
fn validate_revision(rev: &[u8]) -> Result<(), String> {
    if rev.first() == Some(&b'-') {
        return Err("revision can't start with '-'".into());
    }
    if rev.contains(&0) {
        return Err("revision can't contain NUL".into());
    }
    if rev.is_empty() {
        return Err("empty revision".into());
    }
    if rev
        .iter()
        .any(|b| matches!(b, b' ' | b'\t' | b'\n' | b'\r'))
    {
        return Err("revision can't contain whitespace".into());
    }
    if rev.contains(&b':') {
        return Err("revision can't contain ':'".into());
    }
    if rev.contains(&b'\\') {
        return Err("revision can't contain '\\'".into());
    }
    Ok(())
}

fn branch_update(
    commit_id: String,
    repo_created: bool,
    branch_created: bool,
) -> OperationBranchUpdate {
    OperationBranchUpdate {
        commit_id,
        repo_created,
        branch_created,
    }
}

/// The old value of a branch for cherry-pick/revert: `expected_old_oid`, else the branch's
/// commit, else zero (`branch_created`).
async fn old_branch_value(
    dir: &GitDir,
    format: &str,
    expected_old_oid: &str,
    branch: &[u8],
) -> Result<(String, bool), Status> {
    if !expected_old_oid.is_empty() {
        return Ok((
            resolve_expected_old_oid(dir, format, expected_old_oid, false).await?,
            false,
        ));
    }
    match resolve_commit(dir, branch_ref(branch).as_bytes()).await? {
        Some(oid) => Ok((oid, false)),
        None => Ok((zero_oid_for(format), true)),
    }
}

/// Gitaly's `fetchStartRevision`: resolve `<start branch or branch>^{commit}` in the start
/// repository (or locally) and make sure the commit is available locally.
#[allow(clippy::too_many_arguments)]
async fn fetch_start_revision(
    state: &Arc<AppState>,
    dir: &GitDir,
    scratch: &Scratch,
    repo: &Repository,
    start_repository: Option<&Repository>,
    start_branch: &[u8],
    branch: &[u8],
) -> Result<String, Status> {
    let name = if start_branch.is_empty() {
        branch
    } else {
        start_branch
    };
    let remote = start_repository.filter(|r| !same_repository(r, repo));
    let oid = match remote {
        Some(r) => resolve_commit_in(state, r, name).await?,
        None => resolve_commit(dir, name).await?,
    }
    .ok_or_else(|| invalid("resolve start ref: reference not found"))?;
    if let Some(r) = remote {
        let q = quarantined(dir, scratch);
        if resolve_commit(&q, oid.as_bytes()).await?.is_none() {
            import_commit(state, dir, scratch, r, &oid)
                .await
                .map_err(|e| Status::internal(format!("fetch start: {}", e.message())))?;
        }
    }
    Ok(oid)
}

/// The response stream of a bidirectional RPC: `run` sends messages, its error ends the stream.
fn bidi<T, F, Fut>(run: F) -> Response<BoxStream<T>>
where
    T: Send + 'static,
    F: FnOnce(mpsc::Sender<Result<T, Status>>) -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), Status>> + Send + 'static,
{
    let (tx, rx) = mpsc::channel(4);
    tokio::spawn(async move {
        if let Err(status) = run(tx.clone()).await {
            let _ = tx.send(Err(status)).await;
        }
    });
    Response::new(Box::pin(ReceiverStream::new(rx)))
}

async fn send<T>(tx: &mpsc::Sender<Result<T, Status>>, msg: T) -> Result<(), Status> {
    tx.send(Ok(msg))
        .await
        .map_err(|_| Status::cancelled("client went away"))
}

#[tonic::async_trait]
impl OperationService for Service {
    async fn user_create_branch(
        &self,
        request: Request<UserCreateBranchRequest>,
    ) -> Result<Response<UserCreateBranchResponse>, Status> {
        let req = request.into_inner();
        self.state.resolve(req.repository.as_ref())?;
        if req.branch_name.is_empty() {
            return Err(invalid("empty branch name"));
        }
        if req.user.is_none() {
            return Err(invalid("empty user"));
        }
        if req.start_point.is_empty() {
            return Err(invalid("empty start point"));
        }
        let repo = req.repository.clone().unwrap_or_default();
        let repository = req.repository.clone();
        with_repo(
            &self.state,
            repository.as_ref(),
            |state, open, dir| async move {
                let scratch = Scratch::new(&dir).await?;
                let q = quarantined(&dir, &scratch);
                let commit = read_commit(&q, &req.start_point).await?.ok_or_else(|| {
                    Status::failed_precondition(format!(
                        "revspec '{}' not found",
                        lossy(&req.start_point)
                    ))
                })?;
                let format = object_format(&q).await?;
                let change = RefChange {
                    reference: branch_ref(&req.branch_name),
                    old: zero_oid_for(&format),
                    new: commit.id.clone(),
                };
                match update_ref_with_hooks(
                    &state,
                    &open,
                    &repo,
                    req.user.as_ref(),
                    Some(&scratch),
                    change,
                    &[],
                )
                .await
                {
                    Ok(()) => {}
                    Err(e @ UpdateError::Reference { .. }) => {
                        return Err(Status::failed_precondition(e.message()));
                    }
                    Err(UpdateError::Other(s)) => return Err(s),
                    Err(e) => return Err(unknown(e.message())),
                }
                Ok(Response::new(UserCreateBranchResponse {
                    branch: Some(Branch {
                        name: req.branch_name.clone(),
                        target_commit: Some(commit.to_proto()),
                    }),
                }))
            },
        )
        .await
    }

    async fn user_update_branch(
        &self,
        request: Request<UserUpdateBranchRequest>,
    ) -> Result<Response<UserUpdateBranchResponse>, Status> {
        let req = request.into_inner();
        self.state.resolve(req.repository.as_ref())?;
        if req.user.is_none() {
            return Err(invalid("empty user"));
        }
        if req.branch_name.is_empty() {
            return Err(invalid("empty branch name"));
        }
        if req.oldrev.is_empty() {
            return Err(invalid("empty oldrev"));
        }
        if req.newrev.is_empty() {
            return Err(invalid("empty newrev"));
        }
        let repo = req.repository.clone().unwrap_or_default();
        let repository = req.repository.clone();
        with_repo(
            &self.state,
            repository.as_ref(),
            |state, open, dir| async move {
                let format = object_format(&dir).await?;
                let newrev = lossy(&req.newrev);
                let oldrev = lossy(&req.oldrev);
                validate_hex(&format, &newrev)
                    .map_err(|e| Status::internal(format!("could not parse newrev: {e}")))?;
                validate_hex(&format, &oldrev)
                    .map_err(|e| Status::internal(format!("could not parse oldrev: {e}")))?;
                let scratch = Scratch::new(&dir).await?;
                let change = RefChange {
                    reference: branch_ref(&req.branch_name),
                    old: oldrev,
                    new: newrev,
                };
                update_ref_with_hooks(
                    &state,
                    &open,
                    &repo,
                    req.user.as_ref(),
                    Some(&scratch),
                    change,
                    &[],
                )
                .await
                .map_err(|_| {
                    Status::failed_precondition(format!(
                        "Could not update {}. Please refresh and try again.",
                        lossy(&req.branch_name)
                    ))
                })?;
                Ok(Response::new(UserUpdateBranchResponse::default()))
            },
        )
        .await
    }

    async fn user_delete_branch(
        &self,
        request: Request<UserDeleteBranchRequest>,
    ) -> Result<Response<UserDeleteBranchResponse>, Status> {
        let req = request.into_inner();
        self.state.resolve(req.repository.as_ref())?;
        if req.branch_name.is_empty() {
            return Err(invalid("bad request: empty branch name"));
        }
        if req.user.is_none() {
            return Err(invalid("bad request: empty user"));
        }
        let repo = req.repository.clone().unwrap_or_default();
        let repository = req.repository.clone();
        with_repo(
            &self.state,
            repository.as_ref(),
            |state, open, dir| async move {
                let format = object_format(&dir).await?;
                let reference = branch_ref(&req.branch_name);
                let old = if req.expected_old_oid.is_empty() {
                    git::rev_parse(&dir, reference.as_bytes())
                        .await?
                        .ok_or_else(|| {
                            Status::failed_precondition(format!(
                                "branch not found: {:?}",
                                lossy(&req.branch_name)
                            ))
                        })?
                } else {
                    resolve_expected_old_oid(&dir, &format, &req.expected_old_oid, false).await?
                };
                let change = RefChange {
                    reference,
                    old,
                    new: zero_oid_for(&format),
                };
                if let Err(e) = update_ref_with_hooks(
                    &state,
                    &open,
                    &repo,
                    req.user.as_ref(),
                    None,
                    change,
                    &[],
                )
                .await
                {
                    return Err(match &e {
                        UpdateError::NotAllowed { .. } => detailed(
                            Code::PermissionDenied,
                            format!("deletion denied by access checks: {}", e.message()),
                            "UserDeleteBranchError",
                            &UserDeleteBranchError {
                                error: e
                                    .access_check()
                                    .map(user_delete_branch_error::Error::AccessCheck),
                            },
                        ),
                        UpdateError::Reference { .. } => detailed(
                            Code::FailedPrecondition,
                            format!("reference update failed: {}", e.message()),
                            "UserDeleteBranchError",
                            &UserDeleteBranchError {
                                error: e
                                    .reference_update()
                                    .map(user_delete_branch_error::Error::ReferenceUpdate),
                            },
                        ),
                        UpdateError::Other(_) => {
                            e.into_status(Code::Internal, "deleting reference: ")
                        }
                    });
                }
                Ok(Response::new(UserDeleteBranchResponse::default()))
            },
        )
        .await
    }

    async fn user_create_tag(
        &self,
        request: Request<UserCreateTagRequest>,
    ) -> Result<Response<UserCreateTagResponse>, Status> {
        let req = request.into_inner();
        if req.tag_name.is_empty() {
            return Err(invalid("empty tag name"));
        }
        validate_revision(&req.tag_name).map_err(|e| invalid(format!("invalid tag name: {e}")))?;
        if req.user.is_none() {
            return Err(invalid("empty user"));
        }
        if req.target_revision.is_empty() {
            return Err(invalid("empty target revision"));
        }
        if req.message.contains(&0) {
            return Err(invalid("tag message contains NUL byte"));
        }
        self.state.resolve(req.repository.as_ref())?;
        let tagger = signature_from_request(req.user.as_ref(), req.timestamp.as_ref())?;
        let repo = req.repository.clone().unwrap_or_default();
        let repository = req.repository.clone();
        with_repo(
            &self.state,
            repository.as_ref(),
            |state, open, dir| async move {
                let scratch = Scratch::new(&dir).await?;
                let q = quarantined(&dir, &scratch);
                let format = object_format(&q).await?;
                let (tag, ref_target) = create_tag_object(&q, &req, &tagger).await?;
                let reference = format!("refs/tags/{}", lossy(&req.tag_name));
                if let Some(existing) = read_ref(&q, reference.as_bytes()).await? {
                    return Err(detailed(
                        Code::AlreadyExists,
                        "tag reference exists already",
                        "UserCreateTagError",
                        &UserCreateTagError {
                            error: Some(user_create_tag_error::Error::ReferenceExists(
                                ReferenceExistsError {
                                    reference_name: reference.into_bytes(),
                                    oid: existing,
                                },
                            )),
                        },
                    ));
                }
                let change = RefChange {
                    reference,
                    old: zero_oid_for(&format),
                    new: ref_target,
                };
                if let Err(e) = update_ref_with_hooks(
                    &state,
                    &open,
                    &repo,
                    req.user.as_ref(),
                    Some(&scratch),
                    change,
                    &[],
                )
                .await
                {
                    return Err(match &e {
                        UpdateError::NotAllowed { .. } => detailed(
                            Code::PermissionDenied,
                            format!("reference update denied by access checks: {}", e.message()),
                            "UserCreateTagError",
                            &UserCreateTagError {
                                error: e
                                    .access_check()
                                    .map(user_create_tag_error::Error::AccessCheck),
                            },
                        ),
                        UpdateError::Reference { .. } => detailed(
                            Code::FailedPrecondition,
                            format!("reference update failed: {}", e.message()),
                            "UserCreateTagError",
                            &UserCreateTagError {
                                error: e
                                    .reference_update()
                                    .map(user_create_tag_error::Error::ReferenceUpdate),
                            },
                        ),
                        UpdateError::Other(_) => {
                            e.into_status(Code::Internal, "updating reference: ")
                        }
                    });
                }
                Ok(Response::new(UserCreateTagResponse { tag: Some(tag) }))
            },
        )
        .await
    }

    async fn user_delete_tag(
        &self,
        request: Request<UserDeleteTagRequest>,
    ) -> Result<Response<UserDeleteTagResponse>, Status> {
        let req = request.into_inner();
        self.state.resolve(req.repository.as_ref())?;
        if req.tag_name.is_empty() {
            return Err(invalid("empty tag name"));
        }
        if req.user.is_none() {
            return Err(invalid("empty user"));
        }
        let repo = req.repository.clone().unwrap_or_default();
        let repository = req.repository.clone();
        with_repo(
            &self.state,
            repository.as_ref(),
            |state, open, dir| async move {
                let format = object_format(&dir).await?;
                let reference = format!("refs/tags/{}", lossy(&req.tag_name));
                let old = if req.expected_old_oid.is_empty() {
                    read_ref(&dir, reference.as_bytes()).await?.ok_or_else(|| {
                        Status::failed_precondition(format!(
                            "tag not found: {}",
                            lossy(&req.tag_name)
                        ))
                    })?
                } else {
                    resolve_expected_old_oid(&dir, &format, &req.expected_old_oid, false).await?
                };
                let change = RefChange {
                    reference,
                    old,
                    new: zero_oid_for(&format),
                };
                match update_ref_with_hooks(
                    &state,
                    &open,
                    &repo,
                    req.user.as_ref(),
                    None,
                    change,
                    &[],
                )
                .await
                {
                    Ok(()) => Ok(Response::new(UserDeleteTagResponse::default())),
                    Err(e @ UpdateError::Reference { .. }) => {
                        Err(Status::failed_precondition(e.message()))
                    }
                    Err(e) => Err(e.into_status(Code::Internal, "")),
                }
            },
        )
        .await
    }

    async fn user_merge_to_ref(
        &self,
        request: Request<UserMergeToRefRequest>,
    ) -> Result<Response<UserMergeToRefResponse>, Status> {
        let req = request.into_inner();
        self.state.resolve(req.repository.as_ref())?;
        #[allow(deprecated)]
        let branch = req.branch.clone();
        if req.first_parent_ref.is_empty() && branch.is_empty() {
            return Err(invalid("empty first parent ref and branch name"));
        }
        if req.user.is_none() {
            return Err(invalid("empty user"));
        }
        if req.source_sha.is_empty() {
            return Err(invalid("empty source SHA"));
        }
        if req.target_ref.is_empty() {
            return Err(invalid("empty target ref"));
        }
        if !req.target_ref.starts_with(b"refs/merge-requests") {
            return Err(invalid("invalid target ref"));
        }
        let repository = req.repository.clone();
        with_repo(&self.state, repository.as_ref(), |_state, open, dir| async move {
            let format = object_format(&dir).await?;
            let revision = if req.first_parent_ref.is_empty() {
                branch
            } else {
                req.first_parent_ref.clone()
            };
            let oid = git::rev_parse(&dir, &revision)
                .await?
                .ok_or_else(|| invalid("Invalid merge source"))?;
            let source = git::rev_parse(&dir, req.source_sha.as_bytes())
                .await?
                .ok_or_else(|| invalid("Invalid merge source"))?;
            let signature = signature_from_request(req.user.as_ref(), req.timestamp.as_ref())?;
            let target_ref = lossy(&req.target_ref);
            let old = target_old_value(&dir, &format, &req.expected_old_oid, &target_ref).await?;

            let scratch = Scratch::new(&dir).await?;
            let q = quarantined(&dir, &scratch);
            let merged = merge_commit(
                &q,
                &signature,
                &signature,
                &req.message,
                &oid,
                &source,
                false,
            )
            .await;
            let commit = match merged {
                Ok(Ok(id)) => id,
                Ok(Err(files)) => {
                    return Err(detailed(
                        Code::FailedPrecondition,
                        "merging commits: merge: there are conflicting files",
                        "UserMergeToRefError",
                        &UserMergeToRefError {
                            error: Some(user_merge_to_ref_error::Error::MergeConflict(
                                MergeConflictError {
                                    conflicting_files: files,
                                    conflicting_commit_ids: vec![oid.clone(), source.clone()],
                                },
                            )),
                        },
                    ));
                }
                Err(e) => {
                    tracing::error!(error = %e.message(), "unable to create merge commit");
                    return Err(Status::failed_precondition(format!(
                        "Failed to create merge commit for source_sha {source} and target_sha {oid} at {target_ref}"
                    )));
                }
            };
            update_ref_without_hooks(
                &open,
                Some(&scratch),
                RefChange {
                    reference: target_ref.clone(),
                    old,
                    new: commit.clone(),
                },
            )
            .await
            .map_err(|_| {
                Status::failed_precondition(format!(
                    "Could not update {target_ref}. Please refresh and try again"
                ))
            })?;
            Ok(Response::new(UserMergeToRefResponse { commit_id: commit }))
        })
        .await
    }

    async fn user_rebase_to_ref(
        &self,
        request: Request<UserRebaseToRefRequest>,
    ) -> Result<Response<UserRebaseToRefResponse>, Status> {
        let req = request.into_inner();
        self.state.resolve(req.repository.as_ref())?;
        if req.first_parent_ref.is_empty() {
            return Err(invalid("empty FirstParentRef"));
        }
        if req.user.is_none() {
            return Err(invalid("empty User"));
        }
        if req.source_sha.is_empty() {
            return Err(invalid("empty SourceSha"));
        }
        if req.target_ref.is_empty() {
            return Err(invalid("empty TargetRef"));
        }
        if !req.target_ref.starts_with(b"refs/merge-requests") {
            return Err(invalid("invalid TargetRef"));
        }
        let repository = req.repository.clone();
        with_repo(&self.state, repository.as_ref(), |_state, open, dir| async move {
            let scratch = Scratch::new(&dir).await?;
            let q = quarantined(&dir, &scratch);
            let oid = git::rev_parse(&q, &req.first_parent_ref)
                .await?
                .ok_or_else(|| invalid("invalid FirstParentRef"))?;
            let source = git::rev_parse(&q, req.source_sha.as_bytes())
                .await?
                .ok_or_else(|| invalid("invalid SourceSha"))?;
            let format = object_format(&q).await?;
            let target_ref = lossy(&req.target_ref);
            let old = target_old_value(&q, &format, &req.expected_old_oid, &target_ref).await?;
            let committer = signature_from_request(req.user.as_ref(), req.timestamp.as_ref())?;
            let rebased = match rebase(&q, &oid, &source, &committer, None).await {
                Ok(id) => id,
                Err(RebaseError::Conflict { .. }) => {
                    return Err(Status::failed_precondition(format!(
                        "failed to rebase {source} on {oid} while preparing {target_ref} due to conflict"
                    )));
                }
                Err(RebaseError::Status(s)) => return Err(keep_code(s, "rebasing commits: ")),
            };
            update_ref_without_hooks(
                &open,
                Some(&scratch),
                RefChange {
                    reference: target_ref.clone(),
                    old,
                    new: rebased.clone(),
                },
            )
            .await
            .map_err(|_| {
                Status::failed_precondition(format!(
                    "could not update {target_ref}. Please refresh and try again"
                ))
            })?;
            Ok(Response::new(UserRebaseToRefResponse { commit_id: rebased }))
        })
        .await
    }

    async fn user_merge_branch(
        &self,
        request: Request<Streaming<UserMergeBranchRequest>>,
    ) -> Result<Response<BoxStream<UserMergeBranchResponse>>, Status> {
        let inbound = request.into_inner();
        let state = self.state.clone();
        Ok(bidi(move |tx| merge_branch(state, inbound, tx)))
    }

    async fn user_ff_branch(
        &self,
        request: Request<UserFfBranchRequest>,
    ) -> Result<Response<UserFfBranchResponse>, Status> {
        let req = request.into_inner();
        self.state.resolve(req.repository.as_ref())?;
        if req.branch.is_empty() {
            return Err(invalid("empty branch name"));
        }
        if req.user.is_none() {
            return Err(invalid("empty user"));
        }
        if req.commit_id.is_empty() {
            return Err(invalid("empty commit id"));
        }
        let repo = req.repository.clone().unwrap_or_default();
        let repository = req.repository.clone();
        with_repo(
            &self.state,
            repository.as_ref(),
            |state, open, dir| async move {
                let scratch = Scratch::new(&dir).await?;
                let q = quarantined(&dir, &scratch);
                let format = object_format(&q).await?;
                let reference = branch_ref(&req.branch);
                let revision = if req.expected_old_oid.is_empty() {
                    git::rev_parse(&q, reference.as_bytes())
                        .await?
                        .ok_or_else(|| invalid("reference not found"))?
                } else {
                    resolve_expected_old_oid(&q, &format, &req.expected_old_oid, false).await?
                };
                validate_hex(&format, &req.commit_id)
                    .map_err(|e| invalid(format!("cannot parse commit ID: {e}")))?;
                if !is_ancestor(&q, &revision, &req.commit_id).await? {
                    return Err(Status::failed_precondition("not fast forward"));
                }
                let change = RefChange {
                    reference,
                    old: revision.clone(),
                    new: req.commit_id.clone(),
                };
                if let Err(e) = update_ref_with_hooks(
                    &state,
                    &open,
                    &repo,
                    req.user.as_ref(),
                    Some(&scratch),
                    change,
                    &[],
                )
                .await
                {
                    return Err(match &e {
                        UpdateError::Reference { .. } => detailed(
                            Code::FailedPrecondition,
                            format!("update reference with hooks: {}", e.message()),
                            "UserFFBranchError",
                            &UserFfBranchError {
                                error: Some(user_ff_branch_error::Error::ReferenceUpdate(
                                    gitaly_proto::ReferenceUpdateError {
                                        reference_name: Vec::new(),
                                        old_oid: revision.clone(),
                                        new_oid: req.commit_id.clone(),
                                    },
                                )),
                            },
                        ),
                        _ => e.into_status(Code::Internal, "updating ref with hooks: "),
                    });
                }
                Ok(Response::new(UserFfBranchResponse {
                    branch_update: Some(branch_update(req.commit_id.clone(), false, false)),
                    pre_receive_error: String::new(),
                }))
            },
        )
        .await
    }

    async fn user_cherry_pick(
        &self,
        request: Request<UserCherryPickRequest>,
    ) -> Result<Response<UserCherryPickResponse>, Status> {
        let req = request.into_inner();
        self.state.resolve(req.repository.as_ref())?;
        validate_pick(
            req.user.as_ref(),
            req.commit.is_some(),
            &req.branch_name,
            &req.message,
        )?;
        let repo = req.repository.clone().unwrap_or_default();
        let repository = req.repository.clone();
        with_repo(
            &self.state,
            repository.as_ref(),
            |state, open, dir| async move {
                let scratch = Scratch::new(&dir).await?;
                let q = quarantined(&dir, &scratch);
                let start = fetch_start_revision(
                    &state,
                    &dir,
                    &scratch,
                    &repo,
                    req.start_repository.as_ref(),
                    &req.start_branch_name,
                    &req.branch_name,
                )
                .await?;
                let repo_had_branches = has_branches(&q).await?;
                let committer = signature_from_request(req.user.as_ref(), req.timestamp.as_ref())?;
                let commit_id = req
                    .commit
                    .as_ref()
                    .map(|c| c.id.clone())
                    .unwrap_or_default();
                let cherry = read_commit(&q, commit_id.as_bytes())
                    .await?
                    .ok_or_else(|| {
                        Status::not_found(format!(
                            "cherry-pick: commit lookup: commit not found: {commit_id:?}"
                        ))
                    })?;
                let merged = merge_tree(
                    &q,
                    &start,
                    &cherry.id,
                    MergeTreeOpts {
                        merge_base: Some(&format!("{}^", cherry.id)),
                        allow_unrelated: false,
                        name_only: true,
                    },
                )
                .await
                .map_err(|e| unknown(format!("cherry-pick command: {}", e.message())))?;
                let tree = match merged {
                    MergeResult::Clean(tree) => tree,
                    MergeResult::Conflict { entries, .. } => {
                        return Err(detailed(
                            Code::FailedPrecondition,
                            "cherry pick: merge: there are conflicting files",
                            "UserCherryPickError",
                            &UserCherryPickError {
                                error: Some(user_cherry_pick_error::Error::CherryPickConflict(
                                    MergeConflictError {
                                        conflicting_files: conflicted_files(&entries),
                                        conflicting_commit_ids: Vec::new(),
                                    },
                                )),
                            },
                        ));
                    }
                };
                let old_tree = read_commit(&q, start.as_bytes())
                    .await?
                    .map(|c| c.tree)
                    .unwrap_or_default();
                if old_tree == tree {
                    return Err(detailed(
                        Code::FailedPrecondition,
                        "cherry-pick: could not apply because the result was empty",
                        "UserCherryPickError",
                        &UserCherryPickError {
                            error: Some(user_cherry_pick_error::Error::ChangesAlreadyApplied(
                                ChangesAlreadyAppliedError {},
                            )),
                        },
                    ));
                }
                let author =
                    if !req.commit_author_name.is_empty() && !req.commit_author_email.is_empty() {
                        Signature::new(
                            lossy(&req.commit_author_name).trim().as_bytes(),
                            lossy(&req.commit_author_email).trim().as_bytes(),
                            committer.seconds,
                            committer.tz.clone(),
                        )
                    } else {
                        cherry.author_signature()
                    };
                let mut newrev = write_commit(
                    &q,
                    CommitSpec {
                        tree: &tree,
                        parents: vec![start.clone()],
                        author: &author,
                        committer: &committer,
                        message: &req.message,
                    },
                )
                .await
                .map_err(|e| unknown(format!("write commit: {}", e.message())))?;
                let format = object_format(&q).await?;
                let (oldrev, branch_created) =
                    old_branch_value(&q, &format, &req.expected_old_oid, &req.branch_name).await?;
                if req.dry_run {
                    newrev = start.clone();
                }
                if !branch_created && !is_ancestor(&q, &oldrev, &newrev).await? {
                    return Err(detailed(
                        Code::FailedPrecondition,
                        "cherry-pick: branch diverged",
                        "UserCherryPickError",
                        &UserCherryPickError {
                            error: Some(user_cherry_pick_error::Error::TargetBranchDiverged(
                                NotAncestorError {
                                    parent_revision: oldrev.clone().into_bytes(),
                                    child_revision: newrev.clone().into_bytes(),
                                },
                            )),
                        },
                    ));
                }
                let change = RefChange {
                    reference: branch_ref(&req.branch_name),
                    old: oldrev,
                    new: newrev.clone(),
                };
                if let Err(e) = update_ref_with_hooks(
                    &state,
                    &open,
                    &repo,
                    req.user.as_ref(),
                    Some(&scratch),
                    change,
                    &[],
                )
                .await
                {
                    return Err(match e {
                        UpdateError::Reference { .. } => Status::failed_precondition(format!(
                            "update reference with hooks: {}",
                            e.message()
                        )),
                        e => e.into_status(Code::Internal, "update reference with hooks: "),
                    });
                }
                Ok(Response::new(UserCherryPickResponse {
                    branch_update: Some(branch_update(newrev, !repo_had_branches, branch_created)),
                }))
            },
        )
        .await
    }

    async fn user_commit_files(
        &self,
        request: Request<Streaming<UserCommitFilesRequest>>,
    ) -> Result<Response<UserCommitFilesResponse>, Status> {
        let mut stream = request.into_inner();
        let first = stream
            .message()
            .await?
            .ok_or_else(|| invalid("empty UserCommitFilesRequestHeader"))?;
        let header = match first.user_commit_files_request_payload {
            Some(user_commit_files_request::UserCommitFilesRequestPayload::Header(h)) => h,
            _ => return Err(invalid("empty UserCommitFilesRequestHeader")),
        };
        self.state.resolve(header.repository.as_ref())?;
        let repository = header.repository.clone();
        with_repo(
            &self.state,
            repository.as_ref(),
            |state, open, dir| async move { commit_files(state, open, dir, header, stream).await },
        )
        .await
        .map(Response::new)
    }

    async fn user_rebase_confirmable(
        &self,
        request: Request<Streaming<UserRebaseConfirmableRequest>>,
    ) -> Result<Response<BoxStream<UserRebaseConfirmableResponse>>, Status> {
        let inbound = request.into_inner();
        let state = self.state.clone();
        Ok(bidi(move |tx| rebase_confirmable(state, inbound, tx)))
    }

    async fn user_revert(
        &self,
        request: Request<UserRevertRequest>,
    ) -> Result<Response<UserRevertResponse>, Status> {
        let req = request.into_inner();
        self.state.resolve(req.repository.as_ref())?;
        validate_pick(
            req.user.as_ref(),
            req.commit.is_some(),
            &req.branch_name,
            &req.message,
        )?;
        let repo = req.repository.clone().unwrap_or_default();
        let repository = req.repository.clone();
        with_repo(
            &self.state,
            repository.as_ref(),
            |state, open, dir| async move {
                let scratch = Scratch::new(&dir).await?;
                let q = quarantined(&dir, &scratch);
                let start = fetch_start_revision(
                    &state,
                    &dir,
                    &scratch,
                    &repo,
                    req.start_repository.as_ref(),
                    &req.start_branch_name,
                    &req.branch_name,
                )
                .await?;
                let repo_had_branches = has_branches(&q).await?;
                let committer = signature_from_request(req.user.as_ref(), req.timestamp.as_ref())?;
                let ours = read_commit(&q, start.as_bytes())
                    .await?
                    .ok_or_else(|| Status::not_found("ours commit lookup: commit not found"))?;
                let commit_id = req
                    .commit
                    .as_ref()
                    .map(|c| c.id.clone())
                    .unwrap_or_default();
                let revert = read_commit(&q, commit_id.as_bytes())
                    .await?
                    .ok_or_else(|| Status::not_found("revert commit lookup: commit not found"))?;
                let format = object_format(&q).await?;
                let theirs = match revert.parents.first() {
                    Some(p) => p.clone(),
                    None => crate::operation_common::empty_tree_for(&format).to_owned(),
                };
                let merged = merge_tree(
                    &q,
                    &ours.id,
                    &theirs,
                    MergeTreeOpts {
                        merge_base: Some(&revert.id),
                        allow_unrelated: false,
                        name_only: true,
                    },
                )
                .await
                .map_err(|e| Status::internal(format!("merge-tree: {}", e.message())))?;
                let tree = match merged {
                    MergeResult::Clean(tree) => tree,
                    MergeResult::Conflict { entries, .. } => {
                        return Err(detailed(
                            Code::FailedPrecondition,
                            "revert: there are conflicting files",
                            "UserRevertError",
                            &UserRevertError {
                                error: Some(user_revert_error::Error::MergeConflict(
                                    MergeConflictError {
                                        conflicting_files: conflicted_files(&entries),
                                        conflicting_commit_ids: Vec::new(),
                                    },
                                )),
                            },
                        ));
                    }
                };
                if ours.tree == tree {
                    return Err(detailed(
                        Code::FailedPrecondition,
                        "revert: could not apply because the result was empty",
                        "UserRevertError",
                        &UserRevertError {
                            error: Some(user_revert_error::Error::ChangesAlreadyApplied(
                                ChangesAlreadyAppliedError {},
                            )),
                        },
                    ));
                }
                let mut newrev = write_commit(
                    &q,
                    CommitSpec {
                        tree: &tree,
                        parents: vec![start.clone()],
                        author: &committer,
                        committer: &committer,
                        message: &req.message,
                    },
                )
                .await
                .map_err(|e| Status::internal(format!("write commit: {}", e.message())))?;
                let (oldrev, branch_created) =
                    old_branch_value(&q, &format, &req.expected_old_oid, &req.branch_name).await?;
                if req.dry_run {
                    newrev = start.clone();
                }
                if !branch_created && !is_ancestor(&q, &oldrev, &newrev).await? {
                    return Err(detailed(
                        Code::FailedPrecondition,
                        "revert: branch diverged",
                        "UserRevertError",
                        &UserRevertError {
                            error: Some(user_revert_error::Error::NotAncestor(NotAncestorError {
                                parent_revision: oldrev.clone().into_bytes(),
                                child_revision: newrev.clone().into_bytes(),
                            })),
                        },
                    ));
                }
                let change = RefChange {
                    reference: branch_ref(&req.branch_name),
                    old: oldrev,
                    new: newrev.clone(),
                };
                update_ref_with_hooks(
                    &state,
                    &open,
                    &repo,
                    req.user.as_ref(),
                    Some(&scratch),
                    change,
                    &[],
                )
                .await
                .map_err(|e| e.into_status(Code::Unknown, "update reference with hooks: "))?;
                Ok(Response::new(UserRevertResponse {
                    branch_update: Some(branch_update(newrev, !repo_had_branches, branch_created)),
                    ..UserRevertResponse::default()
                }))
            },
        )
        .await
    }

    async fn user_squash(
        &self,
        request: Request<UserSquashRequest>,
    ) -> Result<Response<UserSquashResponse>, Status> {
        let req = request.into_inner();
        self.state.resolve(req.repository.as_ref())?;
        let user = req.user.clone().ok_or_else(|| invalid("empty User"))?;
        if user.name.is_empty() {
            return Err(invalid("empty user name"));
        }
        if user.email.is_empty() {
            return Err(invalid("empty user email"));
        }
        if req.start_sha.is_empty() {
            return Err(invalid("empty StartSha"));
        }
        if req.end_sha.is_empty() {
            return Err(invalid("empty EndSha"));
        }
        if req.commit_message.is_empty() {
            return Err(invalid("empty CommitMessage"));
        }
        let author = req.author.clone().ok_or_else(|| invalid("empty Author"))?;
        if author.name.is_empty() {
            return Err(invalid("empty author name"));
        }
        if author.email.is_empty() {
            return Err(invalid("empty author email"));
        }
        let repository = req.repository.clone();
        with_repo(
            &self.state,
            repository.as_ref(),
            |_state, open, dir| async move {
                let scratch = Scratch::new(&dir).await?;
                let q = quarantined(&dir, &scratch);
                let resolve_error = |what: &str, rev: &str| {
                    detailed(
                        Code::InvalidArgument,
                        format!("resolving {what} revision: reference not found"),
                        "UserSquashError",
                        &UserSquashError {
                            error: Some(user_squash_error::Error::ResolveRevision(
                                ResolveRevisionError {
                                    revision: rev.as_bytes().to_vec(),
                                },
                            )),
                        },
                    )
                };
                let start = resolve_commit(&q, req.start_sha.as_bytes())
                    .await?
                    .ok_or_else(|| resolve_error("start", &req.start_sha))?;
                let end = resolve_commit(&q, req.end_sha.as_bytes())
                    .await?
                    .ok_or_else(|| resolve_error("end", &req.end_sha))?;
                let committer = signature_from_request(req.user.as_ref(), req.timestamp.as_ref())?;
                let author_sig = Signature::new(
                    &author.name,
                    &author.email,
                    committer.seconds,
                    tz_offset(&author.timezone, committer.seconds)?,
                );
                let mut message = req.commit_message.clone();
                if !message.ends_with(b"\n") {
                    message.push(b'\n');
                }
                let commit =
                    match merge_commit(&q, &author_sig, &committer, &message, &start, &end, true)
                        .await?
                    {
                        Ok(id) => id,
                        Err(files) => {
                            return Err(detailed(
                                Code::FailedPrecondition,
                                "squashing commits: merge: there are conflicting files",
                                "UserSquashError",
                                &UserSquashError {
                                    error: Some(user_squash_error::Error::RebaseConflict(
                                        MergeConflictError {
                                            conflicting_files: files,
                                            conflicting_commit_ids: vec![
                                                start.clone(),
                                                end.clone(),
                                            ],
                                        },
                                    )),
                                },
                            ));
                        }
                    };
                write::publish_objects(&open, &scratch).await?;
                Ok(Response::new(UserSquashResponse { squash_sha: commit }))
            },
        )
        .await
    }

    async fn user_apply_patch(
        &self,
        request: Request<Streaming<UserApplyPatchRequest>>,
    ) -> Result<Response<UserApplyPatchResponse>, Status> {
        let mut stream = request.into_inner();
        let first = stream.message().await?;
        let header = match first.and_then(|m| m.user_apply_patch_request_payload) {
            Some(user_apply_patch_request::UserApplyPatchRequestPayload::Header(h)) => h,
            _ => return Err(invalid("empty UserApplyPatch_Header")),
        };
        self.state.resolve(header.repository.as_ref())?;
        if header.user.is_none() {
            return Err(invalid("missing User"));
        }
        if header.target_branch.is_empty() {
            return Err(invalid("missing Branch"));
        }
        let repo = header.repository.clone().unwrap_or_default();
        let repository = header.repository.clone();
        with_repo(
            &self.state,
            repository.as_ref(),
            |state, open, dir| async move {
                let scratch = Scratch::new(&dir).await?;
                let q = quarantined(&dir, &scratch);
                let format = object_format(&q).await?;
                let reference = branch_ref(&header.target_branch);
                let (parent, branch_created) =
                    match resolve_commit(&q, reference.as_bytes()).await? {
                        Some(oid) => (oid, false),
                        None => {
                            let default = default_branch(&q).await?;
                            let oid = match default {
                                Some(d) => resolve_commit(&q, d.as_bytes()).await?,
                                None => None,
                            };
                            (
                                oid.ok_or_else(|| Status::internal("no default branch"))?,
                                true,
                            )
                        }
                    };
                let committer =
                    signature_from_request(header.user.as_ref(), header.timestamp.as_ref())?;
                let mut mbox = Vec::new();
                while let Some(msg) = stream.message().await? {
                    if let Some(user_apply_patch_request::UserApplyPatchRequestPayload::Patches(
                        p,
                    )) = msg.user_apply_patch_request_payload
                    {
                        mbox.extend_from_slice(&p);
                    }
                }
                let patched = apply_patches(&q, &parent, &committer, mbox)
                    .await
                    .map_err(|e| keep_code(e, ""))?;
                let mut current = if branch_created {
                    zero_oid_for(&format)
                } else {
                    parent
                };
                if !header.expected_old_oid.is_empty() {
                    validate_hex(&format, &header.expected_old_oid).map_err(|e| {
                        Status::internal(format!(
                            "expected old object id not expected SHA format: {e}"
                        ))
                    })?;
                    current = if header.expected_old_oid == zero_oid_for(&format) {
                        header.expected_old_oid.clone()
                    } else {
                        git::rev_parse(&q, header.expected_old_oid.as_bytes())
                            .await?
                            .ok_or_else(|| {
                                Status::internal(
                                    "expected old object cannot be resolved: reference not found",
                                )
                            })?
                    };
                }
                let change = RefChange {
                    reference,
                    old: current,
                    new: patched.clone(),
                };
                update_ref_with_hooks(
                    &state,
                    &open,
                    &repo,
                    header.user.as_ref(),
                    Some(&scratch),
                    change,
                    &[],
                )
                .await
                .map_err(|e| e.into_status(Code::Internal, "update reference: "))?;
                Ok(Response::new(UserApplyPatchResponse {
                    branch_update: Some(branch_update(patched, false, branch_created)),
                }))
            },
        )
        .await
    }

    async fn user_update_submodule(
        &self,
        request: Request<UserUpdateSubmoduleRequest>,
    ) -> Result<Response<UserUpdateSubmoduleResponse>, Status> {
        let req = request.into_inner();
        self.state.resolve(req.repository.as_ref())?;
        let repo = req.repository.clone().unwrap_or_default();
        let repository = req.repository.clone();
        with_repo(
            &self.state,
            repository.as_ref(),
            |state, open, dir| async move {
                let scratch = Scratch::new(&dir).await?;
                let q = quarantined(&dir, &scratch);
                let format = object_format(&q).await?;
                if req.user.is_none() {
                    return Err(invalid("empty User"));
                }
                if req.commit_sha.is_empty() {
                    return Err(invalid("empty CommitSha"));
                }
                if validate_hex(&format, &req.commit_sha).is_err() {
                    return Err(invalid("invalid CommitSha"));
                }
                if req.branch.is_empty() {
                    return Err(invalid("empty Branch"));
                }
                if req.submodule.is_empty() {
                    return Err(invalid("empty Submodule"));
                }
                if req.commit_message.is_empty() {
                    return Err(invalid("empty CommitMessage"));
                }
                if !has_branches(&q).await? {
                    return Err(Status::failed_precondition("Repository is empty"));
                }
                let reference = branch_ref(&req.branch);
                let old = if req.expected_old_oid.is_empty() {
                    git::rev_parse(&q, reference.as_bytes())
                        .await?
                        .ok_or_else(|| invalid("Cannot find branch"))?
                } else {
                    resolve_expected_old_oid(&q, &format, &req.expected_old_oid, false).await?
                };
                let commit = match update_submodule(&q, &req).await {
                    Ok(id) => id,
                    Err(SubmoduleError::InvalidPath) => {
                        return Err(detailed(
                            Code::InvalidArgument,
                            "Invalid submodule path",
                            "UserUpdateSubmoduleError",
                            &UserUpdateSubmoduleError {
                                error: Some(user_update_submodule_error::Error::PathError(
                                    PathError {
                                        path: req.submodule.clone(),
                                        error_type: path_error::ErrorType::InvalidPath as i32,
                                    },
                                )),
                            },
                        ));
                    }
                    Err(SubmoduleError::AlreadyAt) => {
                        return Err(detailed(
                            Code::InvalidArgument,
                            format!(
                                "The submodule {} is already at {}",
                                lossy(&req.submodule),
                                req.commit_sha
                            ),
                            "UserUpdateSubmoduleError",
                            &UserUpdateSubmoduleError {
                                error: Some(user_update_submodule_error::Error::PathError(
                                    PathError {
                                        path: req.submodule.clone(),
                                        error_type: path_error::ErrorType::PathExists as i32,
                                    },
                                )),
                            },
                        ));
                    }
                    Err(SubmoduleError::Status(s)) => {
                        return Err(keep_code(s, "submodule subcommand: "));
                    }
                };
                let change = RefChange {
                    reference,
                    old,
                    new: commit.clone(),
                };
                if let Err(e) = update_ref_with_hooks(
                    &state,
                    &open,
                    &repo,
                    req.user.as_ref(),
                    Some(&scratch),
                    change,
                    &[],
                )
                .await
                {
                    return Err(match &e {
                        UpdateError::Reference { .. } => detailed(
                            Code::FailedPrecondition,
                            e.message(),
                            "UserUpdateSubmoduleError",
                            &UserUpdateSubmoduleError {
                                error: e
                                    .reference_update()
                                    .map(user_update_submodule_error::Error::ReferenceUpdate),
                            },
                        ),
                        _ => e.into_status(Code::Internal, "updating ref with hooks: "),
                    });
                }
                Ok(Response::new(UserUpdateSubmoduleResponse {
                    branch_update: Some(branch_update(commit, false, false)),
                    ..UserUpdateSubmoduleResponse::default()
                }))
            },
        )
        .await
    }
}

/// Wrap a status like Go's `structerr.NewInternal("prefix%w", err)`: an inner code other than
/// `Unknown` wins.
fn keep_code(s: Status, prefix: &str) -> Status {
    let code = if s.code() == Code::Unknown {
        Code::Internal
    } else {
        s.code()
    };
    Status::new(code, format!("{prefix}{}", s.message()))
}

fn validate_pick(
    user: Option<&User>,
    has_commit: bool,
    branch: &[u8],
    message: &[u8],
) -> Result<(), Status> {
    if user.is_none() {
        return Err(invalid("empty User"));
    }
    if !has_commit {
        return Err(invalid("empty Commit"));
    }
    if branch.is_empty() {
        return Err(invalid("empty BranchName"));
    }
    if message.is_empty() {
        return Err(invalid("empty Message"));
    }
    Ok(())
}

/// The current value of a `refs/merge-requests/*` target (`expected_old_oid` may be zero).
async fn target_old_value(
    dir: &GitDir,
    format: &str,
    expected_old_oid: &str,
    target_ref: &str,
) -> Result<String, Status> {
    if !expected_old_oid.is_empty() {
        return resolve_expected_old_oid(dir, format, expected_old_oid, true).await;
    }
    let symbolic = git::run_raw(dir, ["symbolic-ref", "-q", target_ref], None).await?;
    if symbolic.success() {
        return Err(Status::failed_precondition(format!(
            "target reference is symbolic: {target_ref:?}"
        )));
    }
    Ok(read_ref(dir, target_ref.as_bytes())
        .await?
        .unwrap_or_else(|| zero_oid_for(format)))
}

/// Gitaly's `GetDefaultBranch`: HEAD's target, `main`, `master`, else the first branch.
async fn default_branch(dir: &GitDir) -> Result<Option<String>, Status> {
    let head = git::run_raw(dir, ["symbolic-ref", "-q", "HEAD"], None).await?;
    let mut candidates = Vec::new();
    if head.success() {
        candidates.push(head.stdout_str().trim().to_owned());
    }
    candidates.push("refs/heads/main".into());
    candidates.push("refs/heads/master".into());
    for c in candidates {
        if git::rev_parse(dir, c.as_bytes()).await?.is_some() {
            return Ok(Some(c));
        }
    }
    let first = git::run(
        dir,
        [
            "for-each-ref",
            "--count=1",
            "--format=%(refname)",
            "refs/heads/",
        ],
    )
    .await?;
    let first = String::from_utf8_lossy(&first).trim().to_owned();
    Ok((!first.is_empty()).then_some(first))
}

// ---------------------------------------------------------------------------------------------
// UserCreateTag
// ---------------------------------------------------------------------------------------------

/// Gitaly's `createTag`: the `Tag` to return and the object the reference must point at.
async fn create_tag_object(
    q: &GitDir,
    req: &UserCreateTagRequest,
    tagger: &Signature,
) -> Result<(Tag, String), Status> {
    let not_found = || {
        Status::failed_precondition(format!(
            "revspec '{}' not found",
            lossy(&req.target_revision)
        ))
    };
    let target_type = crate::operation_common::object_type(q, &req.target_revision)
        .await?
        .ok_or_else(not_found)?;
    let mut target_oid = git::rev_parse(q, &req.target_revision)
        .await?
        .ok_or_else(not_found)?;
    let making_tag = req
        .message
        .iter()
        .any(|b| !matches!(b, b'\t' | b'\n' | b'\x0c' | b'\r' | b' '));
    let (mut peeled_oid, mut peeled_type) = (target_oid.clone(), target_type.clone());
    if target_type == "tag" {
        let mut spec = req.target_revision.clone();
        spec.extend_from_slice(b"^{}");
        peeled_oid = git::rev_parse(q, &spec)
            .await?
            .ok_or_else(|| Status::internal("reading object info: peeling tag"))?;
        peeled_type = crate::operation_common::object_type(q, peeled_oid.as_bytes())
            .await?
            .unwrap_or_default();
        if !making_tag {
            target_oid = peeled_oid.clone();
        }
    }

    let (mut tag, ref_target) = if making_tag {
        let header = format!(
            "object {target_oid}\ntype {target_type}\ntag {}\ntagger {}\n",
            lossy(&req.tag_name),
            tagger.ident()
        );
        let lines = header.matches('\n').count();
        if lines != 4 {
            return Err(invalid(format!(
                "formatting tag: incorrect number of header lines: expected 4, got {lines}"
            )));
        }
        let mut buf = header.into_bytes();
        buf.push(b'\n');
        buf.extend_from_slice(&req.message);
        let cmd = git::command(q, ["mktag"]);
        let out = crate::operation_common::run_cmd(cmd, Some(buf)).await?;
        if !out.success() {
            return Err(Status::not_found(format!(
                "Gitlab::Git::CommitError: Could not update refs/tags/{}. Please refresh and try again.",
                lossy(&req.tag_name)
            )));
        }
        let tag_id = out.stdout_str().trim().to_owned();
        let raw = read_object(q, "tag", tag_id.as_bytes())
            .await?
            .ok_or_else(|| Status::internal("getting tag: tag not found"))?;
        let message = raw
            .windows(2)
            .position(|w| w == b"\n\n")
            .map(|i| raw[i + 2..].to_vec())
            .unwrap_or_default();
        let tag = Tag {
            name: req.tag_name.clone(),
            id: tag_id.clone(),
            message_size: message.len() as i64,
            message: message[..message.len().min(crate::operation_common::MAX_MESSAGE_SIZE)]
                .to_vec(),
            ..Tag::default()
        };
        (tag, tag_id)
    } else {
        (
            Tag {
                name: req.tag_name.clone(),
                id: peeled_oid.clone(),
                ..Tag::default()
            },
            target_oid,
        )
    };
    if peeled_type == "commit" {
        tag.target_commit = read_commit(q, peeled_oid.as_bytes())
            .await?
            .map(|c| c.to_proto());
    }
    Ok((tag, ref_target))
}

// ---------------------------------------------------------------------------------------------
// UserMergeBranch
// ---------------------------------------------------------------------------------------------

async fn merge_branch(
    state: Arc<AppState>,
    mut inbound: Streaming<UserMergeBranchRequest>,
    tx: mpsc::Sender<Result<UserMergeBranchResponse, Status>>,
) -> Result<(), Status> {
    let first = inbound
        .message()
        .await?
        .ok_or_else(|| invalid("empty request"))?;
    state.resolve(first.repository.as_ref())?;
    let user = first.user.clone().ok_or_else(|| invalid("empty user"))?;
    if user.email.is_empty() {
        return Err(invalid("empty user email"));
    }
    if user.name.is_empty() {
        return Err(invalid("empty user name"));
    }
    if first.branch.is_empty() {
        return Err(invalid("empty branch name"));
    }
    if first.commit_id.is_empty() {
        return Err(invalid("empty commit ID"));
    }
    if first.message.is_empty() {
        return Err(invalid("empty message"));
    }
    let repo = first.repository.clone().unwrap_or_default();
    let repository = first.repository.clone();
    let inbound = &mut inbound;
    let tx = &tx;
    with_repo(&state, repository.as_ref(), |state, open, dir| async move {
        let scratch = Scratch::new(&dir).await?;
        let q = quarantined(&dir, &scratch);
        let format = object_format(&q).await?;
        let reference = branch_ref(&first.branch);
        let revision = if first.expected_old_oid.is_empty() {
            git::rev_parse(&q, reference.as_bytes())
                .await?
                .ok_or_else(|| Status::not_found("reference not found"))?
        } else {
            resolve_expected_old_oid(&q, &format, &first.expected_old_oid, false).await?
        };
        let signature = signature_from_request(first.user.as_ref(), first.timestamp.as_ref())?;
        let merged = merge_commit(
            &q,
            &signature,
            &signature,
            &first.message,
            &revision,
            &first.commit_id,
            first.squash,
        )
        .await
        .map_err(|e| Status::internal(format!("merge: {}", e.message())))?;
        let merge_id = match merged {
            Ok(id) => id,
            Err(files) => {
                return Err(detailed(
                    Code::FailedPrecondition,
                    "merging commits: merge: there are conflicting files",
                    "UserMergeBranchError",
                    &UserMergeBranchError {
                        error: Some(user_merge_branch_error::Error::MergeConflict(
                            MergeConflictError {
                                conflicting_files: files,
                                conflicting_commit_ids: vec![
                                    revision.clone(),
                                    first.commit_id.clone(),
                                ],
                            },
                        )),
                    },
                ));
            }
        };
        send(
            tx,
            UserMergeBranchResponse {
                commit_id: merge_id.clone(),
                ..UserMergeBranchResponse::default()
            },
        )
        .await?;
        let second = inbound.message().await?.ok_or_else(|| unknown("EOF"))?;
        if !second.apply {
            return Err(Status::failed_precondition("merge aborted by client"));
        }
        let change = RefChange {
            reference,
            old: revision,
            new: merge_id.clone(),
        };
        if let Err(e) = update_ref_with_hooks(
            &state,
            &open,
            &repo,
            first.user.as_ref(),
            Some(&scratch),
            change,
            &[],
        )
        .await
        {
            return Err(match &e {
                UpdateError::NotAllowed { message, .. } => detailed(
                    Code::PermissionDenied,
                    format!("GitLab: {message}"),
                    "UserMergeBranchError",
                    &UserMergeBranchError {
                        error: e
                            .access_check()
                            .map(user_merge_branch_error::Error::AccessCheck),
                    },
                ),
                UpdateError::Reference { .. } => detailed(
                    Code::FailedPrecondition,
                    e.message(),
                    "UserMergeBranchError",
                    &UserMergeBranchError {
                        error: e
                            .reference_update()
                            .map(user_merge_branch_error::Error::ReferenceUpdate),
                    },
                ),
                UpdateError::Other(_) => e.into_status(Code::Internal, "target update: "),
            });
        }
        send(
            tx,
            UserMergeBranchResponse {
                branch_update: Some(branch_update(merge_id, false, false)),
                ..UserMergeBranchResponse::default()
            },
        )
        .await
    })
    .await
}

// ---------------------------------------------------------------------------------------------
// UserRebaseConfirmable
// ---------------------------------------------------------------------------------------------

async fn rebase_confirmable(
    state: Arc<AppState>,
    mut inbound: Streaming<UserRebaseConfirmableRequest>,
    tx: mpsc::Sender<Result<UserRebaseConfirmableResponse, Status>>,
) -> Result<(), Status> {
    let first = inbound.message().await?;
    let header = match first.and_then(|m| m.user_rebase_confirmable_request_payload) {
        Some(user_rebase_confirmable_request::UserRebaseConfirmableRequestPayload::Header(h)) => h,
        _ => return Err(invalid("empty UserRebaseConfirmableRequest.Header")),
    };
    state.resolve(header.repository.as_ref())?;
    if header.user.is_none() {
        return Err(invalid("empty User"));
    }
    if header.branch.is_empty() {
        return Err(invalid("empty Branch"));
    }
    if header.branch_sha.is_empty() {
        return Err(invalid("empty BranchSha"));
    }
    let Some(remote) = header.remote_repository.clone() else {
        return Err(invalid("empty RemoteRepository"));
    };
    if header.remote_branch.is_empty() {
        return Err(invalid("empty RemoteBranch"));
    }
    if validate_revision(&header.remote_branch).is_err() {
        return Err(invalid("invalid branch name"));
    }
    let repo = header.repository.clone().unwrap_or_default();
    let repository = header.repository.clone();
    let inbound = &mut inbound;
    let tx = &tx;
    with_repo(&state, repository.as_ref(), |state, open, dir| async move {
        let scratch = Scratch::new(&dir).await?;
        let q = quarantined(&dir, &scratch);
        let format = object_format(&q).await?;
        validate_hex(&format, &header.branch_sha).map_err(Status::not_found)?;
        let oldrev = header.branch_sha.clone();
        let start = fetch_start_revision(
            &state,
            &dir,
            &scratch,
            &repo,
            Some(&remote),
            &header.remote_branch,
            &header.branch,
        )
        .await
        .map_err(|e| keep_code(e, ""))?;
        let committer = signature_from_request(header.user.as_ref(), header.timestamp.as_ref())?;
        let base = if header.base_commit_id.is_empty() {
            None
        } else {
            validate_hex(&format, &header.base_commit_id)
                .map_err(|e| invalid(format!("invalid BaseCommitId: {e}")))?;
            Some(header.base_commit_id.as_str())
        };
        let newrev = match rebase(&q, &start, &oldrev, &committer, base).await {
            Ok(id) => id,
            Err(RebaseError::Conflict { commit, files }) => {
                return Err(detailed(
                    Code::FailedPrecondition,
                    format!("rebasing commits: rebase: commit {commit:?}: there are conflicting files"),
                    "UserRebaseConfirmableError",
                    &UserRebaseConfirmableError {
                        error: Some(user_rebase_confirmable_error::Error::RebaseConflict(
                            MergeConflictError {
                                conflicting_files: files,
                                conflicting_commit_ids: vec![start.clone(), oldrev.clone()],
                            },
                        )),
                    },
                ));
            }
            Err(RebaseError::Status(s)) => return Err(keep_code(s, "rebasing commits: ")),
        };
        send(
            tx,
            UserRebaseConfirmableResponse {
                user_rebase_confirmable_response_payload: Some(
                    user_rebase_confirmable_response::UserRebaseConfirmableResponsePayload::RebaseSha(
                        newrev.clone(),
                    ),
                ),
            },
        )
        .await?;
        let second = inbound
            .message()
            .await
            .map_err(|e| Status::internal(format!("recv: {}", e.message())))?
            .ok_or_else(|| Status::internal("recv: EOF"))?;
        let apply = matches!(
            second.user_rebase_confirmable_request_payload,
            Some(user_rebase_confirmable_request::UserRebaseConfirmableRequestPayload::Apply(true))
        );
        if !apply {
            return Err(Status::failed_precondition("rebase aborted by client"));
        }
        let change = RefChange {
            reference: branch_ref(&header.branch),
            old: oldrev,
            new: newrev,
        };
        update_ref_with_hooks(
            &state,
            &open,
            &repo,
            header.user.as_ref(),
            Some(&scratch),
            change,
            &header.git_push_options,
        )
        .await
        .map_err(|e| e.into_status(Code::Internal, "updating ref with hooks: "))?;
        send(
            tx,
            UserRebaseConfirmableResponse {
                user_rebase_confirmable_response_payload: Some(
                    user_rebase_confirmable_response::UserRebaseConfirmableResponsePayload::RebaseApplied(
                        true,
                    ),
                ),
            },
        )
        .await
    })
    .await
}

// ---------------------------------------------------------------------------------------------
// UserCommitFiles
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Copy)]
enum IndexKind {
    DirectoryExists,
    DirectoryTraversal,
    EmptyPath,
    FileExists,
    FileNotFound,
    InvalidPath,
}

/// A `UserCommitFiles` failure: a structured index error or a plain one.
enum CommitFilesError {
    Index(IndexKind, Vec<u8>),
    /// `unknownIndexError`: returned as-is (`Unknown`).
    UnknownIndex(String),
    Status(Status),
}

impl From<Status> for CommitFilesError {
    fn from(s: Status) -> Self {
        CommitFilesError::Status(s)
    }
}

fn index_status(kind: IndexKind, path: &[u8]) -> Status {
    let (code, message, error_type) = match kind {
        IndexKind::DirectoryExists => (
            Code::AlreadyExists,
            "A directory with this name already exists".to_owned(),
            index_error::ErrorType::DirectoryExists,
        ),
        IndexKind::DirectoryTraversal => (
            Code::InvalidArgument,
            "Path cannot include directory traversal".to_owned(),
            index_error::ErrorType::DirectoryTraversal,
        ),
        IndexKind::EmptyPath => (
            Code::InvalidArgument,
            "You must provide a file path".to_owned(),
            index_error::ErrorType::EmptyPath,
        ),
        IndexKind::FileExists => (
            Code::AlreadyExists,
            "A file with this name already exists".to_owned(),
            index_error::ErrorType::FileExists,
        ),
        IndexKind::FileNotFound => (
            Code::NotFound,
            "A file with this name doesn't exist".to_owned(),
            index_error::ErrorType::FileNotFound,
        ),
        IndexKind::InvalidPath => (
            Code::InvalidArgument,
            format!("invalid path: {:?}", lossy(path)),
            index_error::ErrorType::InvalidPath,
        ),
    };
    detailed(
        code,
        message,
        "UserCommitFilesError",
        &UserCommitFilesError {
            error: Some(user_commit_files_error::Error::IndexUpdate(IndexError {
                path: path.to_vec(),
                error_type: error_type as i32,
            })),
        },
    )
}

/// `validatePath`: the path relative to the repository root, cleaned.
fn validate_action_path(rel: &[u8]) -> Result<Vec<u8>, CommitFilesError> {
    if rel.is_empty() {
        return Err(CommitFilesError::Index(IndexKind::EmptyPath, Vec::new()));
    }
    if rel.windows(2).any(|w| w == b"//") {
        return Err(CommitFilesError::Index(
            IndexKind::InvalidPath,
            rel.to_vec(),
        ));
    }
    let mut stack: Vec<&[u8]> = Vec::new();
    for comp in rel.split(|&b| b == b'/') {
        match comp {
            b"" | b"." => {}
            b".." => {
                if stack.pop().is_none() {
                    return Err(CommitFilesError::Index(
                        IndexKind::DirectoryTraversal,
                        rel.to_vec(),
                    ));
                }
            }
            c => stack.push(c),
        }
    }
    if stack.is_empty() {
        return Ok(b".".to_vec());
    }
    Ok(stack.join(&b'/'))
}

fn translate_tree_error(e: TreeError, path: &[u8]) -> CommitFilesError {
    match e {
        TreeError::NotFound => CommitFilesError::Index(IndexKind::FileNotFound, path.to_vec()),
        TreeError::Exists => CommitFilesError::Index(IndexKind::FileExists, path.to_vec()),
        TreeError::EmptyPath
        | TreeError::Traversal
        | TreeError::Absolute
        | TreeError::Disallowed => {
            CommitFilesError::UnknownIndex(format!("invalid path: '{}'", lossy(path)))
        }
    }
}

struct PendingAction {
    header: gitaly_proto::UserCommitFilesActionHeader,
    content: Vec<u8>,
}

async fn commit_files(
    state: Arc<AppState>,
    open: OpenRepo,
    dir: GitDir,
    header: gitaly_proto::UserCommitFilesRequestHeader,
    stream: Streaming<UserCommitFilesRequest>,
) -> Result<UserCommitFilesResponse, Status> {
    let format = object_format(&dir).await?;
    if header.user.is_none() {
        return Err(invalid("empty User"));
    }
    if header.commit_message.is_empty() {
        return Err(invalid("empty CommitMessage"));
    }
    if header.branch_name.is_empty() {
        return Err(invalid("empty BranchName"));
    }
    if !header.start_sha.is_empty() {
        validate_hex(&format, &header.start_sha).map_err(invalid)?;
    }
    match commit_files_inner(&state, &open, &dir, &format, &header, stream).await {
        Ok(resp) => Ok(resp),
        Err(CommitFilesError::Index(kind, path)) => Err(index_status(kind, &path)),
        Err(CommitFilesError::UnknownIndex(m)) => Err(unknown(m)),
        Err(CommitFilesError::Status(s)) => Err(s),
    }
}

async fn commit_files_inner(
    state: &Arc<AppState>,
    open: &OpenRepo,
    dir: &GitDir,
    format: &str,
    header: &gitaly_proto::UserCommitFilesRequestHeader,
    mut stream: Streaming<UserCommitFilesRequest>,
) -> Result<UserCommitFilesResponse, CommitFilesError> {
    let repo = header.repository.clone().unwrap_or_default();
    let scratch = Scratch::new(dir).await?;
    let q = quarantined(dir, &scratch);
    let remote = header
        .start_repository
        .as_ref()
        .filter(|r| !same_repository(r, &repo));
    let target_ref = branch_ref(&header.branch_name);
    let target_commit = resolve_commit(&q, target_ref.as_bytes()).await?;

    let parent: Option<String> = if header.start_sha.is_empty() {
        resolve_parent_commit(
            state,
            &q,
            remote,
            &target_ref,
            target_commit.as_deref(),
            &header.start_branch_name,
        )
        .await?
    } else {
        Some(header.start_sha.clone())
    };
    if let Some(p) = &parent
        && Some(p) != target_commit.as_ref()
        && resolve_commit(&q, p.as_bytes()).await?.is_none()
    {
        match remote {
            None => {
                return Err(unknown(
                    "fetch missing commit: lookup parent commit: reference not found",
                )
                .into());
            }
            Some(r) => import_commit(state, dir, &scratch, r, p)
                .await
                .map_err(|e| {
                    unknown(format!(
                        "fetch missing commit: fetch parent commit: {}",
                        e.message()
                    ))
                })?,
        }
    }

    let mut actions: Vec<PendingAction> = Vec::new();
    while let Some(msg) = stream
        .message()
        .await
        .map_err(|e| unknown(format!("receive request: {}", e.message())))?
    {
        let payload = msg.user_commit_files_request_payload.and_then(|p| match p {
            user_commit_files_request::UserCommitFilesRequestPayload::Action(a) => {
                a.user_commit_files_action_payload
            }
            user_commit_files_request::UserCommitFilesRequestPayload::Header(_) => None,
        });
        match payload {
            Some(user_commit_files_action::UserCommitFilesActionPayload::Header(h)) => {
                actions.push(PendingAction {
                    header: h,
                    content: Vec::new(),
                });
            }
            Some(user_commit_files_action::UserCommitFilesActionPayload::Content(c)) => {
                let Some(last) = actions.last_mut() else {
                    return Err(unknown("content sent before action").into());
                };
                last.content.extend_from_slice(&c);
            }
            None => return Err(unknown("unhandled action payload type").into()),
        }
    }

    let parent_tree = parent.as_ref().map(|p| format!("{p}^{{tree}}"));
    let mut root = read_tree(&q, parent_tree.as_deref()).await?;
    use user_commit_files_action_header::ActionType;
    for action in actions {
        let h = &action.header;
        let Ok(kind) = ActionType::try_from(h.action) else {
            return Err(invalid(format!(
                "NoMethodError: undefined method `downcase' for {}:Integer",
                h.action
            ))
            .into());
        };
        let path = validate_action_path(&h.file_path)?;
        let content = if h.base64_content {
            use base64::Engine;
            let cleaned: Vec<u8> = action
                .content
                .iter()
                .copied()
                .filter(|b| *b != b'\n' && *b != b'\r')
                .collect();
            base64::engine::general_purpose::STANDARD
                .decode(cleaned)
                .map_err(|e| unknown(format!("write blob: illegal base64 data: {e}")))?
        } else {
            action.content
        };
        match kind {
            ActionType::Create => {
                let oid = write_blob(&q, content).await?;
                let mode = if h.execute_filemode {
                    "100755"
                } else {
                    "100644"
                };
                root.add(&path, Entry::blob(b"", mode, &oid), true, false)
                    .map_err(|e| translate_tree_error(e, &path))?;
            }
            ActionType::Chmod => {
                let exec = h.execute_filemode;
                root.modify(&path, |e| {
                    if exec {
                        e.mode = "100755".into();
                    } else if e.mode == "100755" {
                        e.mode = "100644".into();
                    }
                    Ok::<(), ()>(())
                })
                .map_err(|e| translate_tree_error(e, &path))?
                .ok();
            }
            ActionType::Move => {
                let prev = validate_action_path(&h.previous_path)?;
                let oid = if h.infer_content {
                    None
                } else {
                    Some(write_blob(&q, content).await?)
                };
                let entry = root
                    .get(&prev)
                    .map_err(|e| translate_tree_error(e, &prev))?;
                if entry.kind != Kind::Blob {
                    return Err(CommitFilesError::Index(IndexKind::FileNotFound, prev));
                }
                let mode = entry.mode.clone();
                let oid = oid.unwrap_or_else(|| entry.oid.clone());
                root.delete(&prev)
                    .map_err(|e| translate_tree_error(e, &prev))?;
                root.add(&path, Entry::blob(b"", &mode, &oid), true, false)
                    .map_err(|e| translate_tree_error(e, &path))?;
            }
            ActionType::Update => {
                let oid = write_blob(&q, content).await?;
                let not_blob = root
                    .modify(&path, |e| {
                        if e.kind != Kind::Blob {
                            return Err(());
                        }
                        e.oid = oid;
                        Ok(())
                    })
                    .map_err(|e| translate_tree_error(e, &path))?;
                if not_blob.is_err() {
                    return Err(CommitFilesError::Index(IndexKind::FileNotFound, path));
                }
            }
            ActionType::Delete => {
                root.delete(&path)
                    .map_err(|e| translate_tree_error(e, &path))?;
            }
            ActionType::CreateDir => {
                if let Ok(existing) = root.get(&path) {
                    let kind = match existing.kind {
                        Kind::Tree | Kind::Commit => IndexKind::DirectoryExists,
                        Kind::Blob => IndexKind::FileExists,
                    };
                    return Err(CommitFilesError::Index(kind, path));
                }
                let oid = write_blob(&q, Vec::new()).await?;
                let mut keep = path.clone();
                keep.extend_from_slice(b"/.gitkeep");
                match root.add(&keep, Entry::blob(b"", "100644", &oid), false, false) {
                    Ok(()) => {}
                    Err(TreeError::Exists) => {
                        return Err(CommitFilesError::Index(IndexKind::DirectoryExists, path));
                    }
                    Err(e) => return Err(translate_tree_error(e, &path)),
                }
            }
        }
    }
    let tree = root.write(&q).await?;

    let committer = signature_from_request(header.user.as_ref(), header.timestamp.as_ref())?;
    let mut author_name = lossy(&header.commit_author_name).trim().to_owned();
    let mut author_email = lossy(&header.commit_author_email).trim().to_owned();
    if author_name.is_empty() {
        author_name = committer.name.clone();
    }
    if author_email.is_empty() {
        author_email = committer.email.clone();
    }
    let missing = || {
        invalid("commit: failed to parse signature - Signature cannot have an empty name or email")
    };
    if author_name.is_empty() || author_email.is_empty() {
        return Err(missing().into());
    }
    let author = Signature::new(
        author_name.as_bytes(),
        author_email.as_bytes(),
        committer.seconds,
        committer.tz.clone(),
    );
    let commit = write_commit(
        &q,
        CommitSpec {
            tree: &tree,
            parents: parent.iter().cloned().collect(),
            author: &author,
            committer: &committer,
            message: &header.commit_message,
        },
    )
    .await
    .map_err(|e| {
        if e.message().contains("disallowed characters") || e.message().contains("empty ident") {
            missing()
        } else {
            e
        }
    })?;

    let had_branches = has_branches(&q).await?;
    let old = if !header.expected_old_oid.is_empty() {
        resolve_expected_old_oid(dir, format, &header.expected_old_oid, true).await?
    } else {
        match (&target_commit, &parent) {
            (None, _) => zero_oid_for(format),
            (Some(t), _) if header.force => t.clone(),
            (Some(_), Some(p)) => p.clone(),
            (Some(_), None) => zero_oid_for(format),
        }
    };
    let branch_created = old == zero_oid_for(format);
    let change = RefChange {
        reference: target_ref,
        old,
        new: commit.clone(),
    };
    if let Err(e) = update_ref_with_hooks(
        state,
        open,
        &repo,
        header.user.as_ref(),
        Some(&scratch),
        change,
        &[],
    )
    .await
    {
        return Err(match &e {
            UpdateError::NotAllowed { .. } => detailed(
                Code::PermissionDenied,
                format!("denied by access checks: {}", e.message()),
                "UserCommitFilesError",
                &UserCommitFilesError {
                    error: e
                        .access_check()
                        .map(user_commit_files_error::Error::AccessCheck),
                },
            ),
            UpdateError::Reference { .. } => Status::failed_precondition(e.message()),
            UpdateError::Other(_) => e.into_status(Code::Unknown, "update reference: "),
        }
        .into());
    }
    Ok(UserCommitFilesResponse {
        branch_update: Some(branch_update(commit, !had_branches, branch_created)),
        ..UserCommitFilesResponse::default()
    })
}

/// Gitaly's `resolveParentCommit`.
async fn resolve_parent_commit(
    state: &Arc<AppState>,
    local: &GitDir,
    remote: Option<&Repository>,
    target_ref: &str,
    target_commit: Option<&str>,
    start_branch: &[u8],
) -> Result<Option<String>, Status> {
    if remote.is_none() && start_branch.is_empty() {
        return Ok(target_commit.map(str::to_owned));
    }
    let has = match remote {
        Some(r) => has_branches_in(state, r).await?,
        None => has_branches(local).await?,
    };
    if !has {
        return Ok(target_commit.map(str::to_owned));
    }
    let branch = if start_branch.is_empty() {
        target_ref.to_owned()
    } else {
        branch_ref(start_branch)
    };
    let found = match remote {
        Some(r) => resolve_commit_in(state, r, branch.as_bytes()).await?,
        None => resolve_commit(local, branch.as_bytes()).await?,
    };
    found.map(Some).ok_or_else(|| {
        unknown(format!(
            "resolve parent commit: resolving refish \"{branch}^{{commit}}\": reference not found"
        ))
    })
}

// ---------------------------------------------------------------------------------------------
// UserUpdateSubmodule
// ---------------------------------------------------------------------------------------------

enum SubmoduleError {
    InvalidPath,
    AlreadyAt,
    Status(Status),
}

impl From<Status> for SubmoduleError {
    fn from(s: Status) -> Self {
        SubmoduleError::Status(s)
    }
}

async fn update_submodule(
    q: &GitDir,
    req: &UserUpdateSubmoduleRequest,
) -> Result<String, SubmoduleError> {
    let reference = branch_ref(&req.branch);
    let Some(branch_commit) = resolve_commit(q, reference.as_bytes()).await? else {
        return Err(SubmoduleError::InvalidPath);
    };
    let mut root = read_tree(q, Some(&branch_commit)).await?;
    let target = req.commit_sha.clone();
    let modified = root.modify(&req.submodule, |e| {
        if e.kind != Kind::Commit {
            return Err(SubmoduleError::InvalidPath);
        }
        if e.oid == target {
            return Err(SubmoduleError::AlreadyAt);
        }
        e.oid = target;
        Ok(())
    });
    match modified {
        Ok(Ok(())) => {}
        Ok(Err(e)) => return Err(e),
        Err(TreeError::NotFound | TreeError::Traversal) => {
            return Err(SubmoduleError::InvalidPath);
        }
        Err(e) => {
            return Err(SubmoduleError::Status(Status::internal(format!(
                "modifying tree: {e:?}"
            ))));
        }
    }
    let tree = root.write(q).await?;
    let current = git::rev_parse(q, &req.branch)
        .await?
        .ok_or_else(|| Status::internal("resolving submodule branch: reference not found"))?;
    let signature = signature_from_request(req.user.as_ref(), req.timestamp.as_ref())?;
    let commit = write_commit(
        q,
        CommitSpec {
            tree: &tree,
            parents: vec![current],
            author: &signature,
            committer: &signature,
            message: &req.commit_message,
        },
    )
    .await
    .map_err(|e| Status::internal(format!("creating commit {}", e.message())))?;
    Ok(commit)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn action_paths_follow_gitaly() {
        assert!(matches!(
            validate_action_path(b""),
            Err(CommitFilesError::Index(IndexKind::EmptyPath, _))
        ));
        assert!(matches!(
            validate_action_path(b"invalid://file"),
            Err(CommitFilesError::Index(IndexKind::InvalidPath, _))
        ));
        assert!(matches!(
            validate_action_path(b"../x"),
            Err(CommitFilesError::Index(IndexKind::DirectoryTraversal, _))
        ));
        assert_eq!(validate_action_path(b"/a/./b").ok().unwrap(), b"a/b");
        assert_eq!(validate_action_path(b"a/..").ok().unwrap(), b".");
    }

    #[test]
    fn revisions_are_validated() {
        assert!(validate_revision(b"v1.0").is_ok());
        assert!(validate_revision(b"-x").is_err());
        assert!(validate_revision(b"a b").is_err());
        assert!(validate_revision(b"a:b").is_err());
    }
}
