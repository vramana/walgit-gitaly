//! `gitaly.RefService`, following Gitaly's `internal/gitaly/service/ref`.
//!
//! RPCs that only look at reference names and object ids (FindDefaultBranchName, RefExists and
//! the common ListRefs shapes) answer from the synced ref snapshot (`OpenRepo::read_refs`), which
//! needs no pack download. Everything that sorts by or parses objects runs git against the fully
//! synced repository (`OpenRepo::read`), like Gitaly. UpdateReferences and DeleteRefs publish
//! through [`crate::write::publish`] without GitLab hooks (Gitaly's plain `updateref`).

mod matching;

use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::future::Future;
use std::os::unix::ffi::OsStringExt;
use std::sync::Arc;

use gitaly_proto::find_all_tags_request::sort_by::Key as TagSortKey;
use gitaly_proto::find_local_branches_request::SortBy as LocalSortBy;
use gitaly_proto::list_refs_request::sort_by::Key as ListRefsSortKey;
use gitaly_proto::list_refs_response::Reference;
use gitaly_proto::ref_service_server::RefService;
use gitaly_proto::{
    Branch, DeleteRefsError, DeleteRefsRequest, DeleteRefsResponse, FindAllBranchesRequest,
    FindAllBranchesResponse, FindAllRemoteBranchesRequest, FindAllRemoteBranchesResponse,
    FindAllTagsRequest, FindAllTagsResponse, FindBranchRequest, FindBranchResponse,
    FindDefaultBranchNameRequest, FindDefaultBranchNameResponse, FindLocalBranchesRequest,
    FindLocalBranchesResponse, FindRefsByOidRequest, FindRefsByOidResponse, FindTagError,
    FindTagRequest, FindTagResponse, GetTagMessagesRequest, GetTagMessagesResponse,
    GetTagSignaturesRequest, GetTagSignaturesResponse, InvalidRefFormatError,
    ListBranchNamesContainingCommitRequest, ListBranchNamesContainingCommitResponse,
    ListRefsRequest, ListRefsResponse, ListTagNamesContainingCommitRequest,
    ListTagNamesContainingCommitResponse, PaginationCursor, PaginationParameter, RefExistsRequest,
    RefExistsResponse, ReferenceNotFoundError, ReferenceStateMismatchError, ReferencesLockedError,
    SortDirection, Tag, UpdateReferencesError, UpdateReferencesRequest, UpdateReferencesResponse,
    delete_refs_error, find_all_branches_response, find_tag_error,
    get_tag_signatures_response::TagSignature, update_references_error,
};
use prost::Message;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::codegen::BoxStream;
use tonic::{Code, Request, Response, Status, Streaming};
use walgit_git::RefSnapshotData;

use crate::commit_parse::{self, ObjectReader};
use crate::git;
use crate::state::damaged_as_absent;
use crate::state::{AppState, OpenRepo};
use crate::write::{self, PublishError, Update};

/// Gitaly's `lines.ItemsPerMessage`: references per message for line-based streams.
const ITEMS_PER_MESSAGE: usize = 20;
/// Gitaly's `chunk` package message budget.
const MAX_CHUNK_BYTES: usize = 1024 * 1024;
/// Gitaly's `streamio.WriteBufferSize`.
const STREAM_WRITE_SIZE: usize = 128 * 1024;
/// The message Gitaly's error interceptor puts on every `Aborted` status.
const ABORTED_MESSAGE: &str = "The operation could not be completed. Please try again.";
const INVALID_PAGE_TOKEN: &str = "invalid page token: sending lines: could not find page token";

pub struct Service {
    state: Arc<AppState>,
}

impl Service {
    pub fn new(state: Arc<AppState>) -> Self {
        Self { state }
    }
}

#[tonic::async_trait]
impl RefService for Service {
    async fn find_default_branch_name(
        &self,
        request: Request<FindDefaultBranchNameRequest>,
    ) -> Result<Response<FindDefaultBranchNameResponse>, Status> {
        let req = request.into_inner();
        // GitLab's project list reads this through its repository cache: see `damaged_as_absent`.
        let open = self
            .state
            .open(req.repository.as_ref())
            .await
            .map_err(damaged_as_absent)?;
        let snap = snapshot(&open).await.map_err(damaged_as_absent)?;
        let name = if req.head_only {
            if snap.head_target.is_empty() {
                return Err(Status::internal(
                    "head reference: HEAD is not a symbolic reference",
                ));
            }
            snap.head_target.clone()
        } else {
            default_branch(&snap)
                .map_err(|e| Status::internal(format!("get default branch: {e}")))?
        };
        Ok(Response::new(FindDefaultBranchNameResponse {
            name: name.into_bytes(),
        }))
    }

    async fn find_local_branches(
        &self,
        request: Request<FindLocalBranchesRequest>,
    ) -> Result<Response<BoxStream<FindLocalBranchesResponse>>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        for p in &req.exclude_patterns {
            validate_exclude_pattern(p, "refs/heads/")?;
        }
        let sort = match LocalSortBy::try_from(req.sort_by).unwrap_or(LocalSortBy::Name) {
            LocalSortBy::Name => "refname",
            LocalSortBy::UpdatedAsc => "committerdate",
            LocalSortBy::UpdatedDesc => "-committerdate",
        };
        let pagination = Pagination::new(req.pagination_params.as_ref());
        let mut args = vec![
            arg("for-each-ref"),
            arg("--format=%(refname)%00%(objectname)"),
            arg(format!("--sort={sort}")),
        ];
        args.extend(exclude_args(&req.exclude_patterns));
        args.push(arg("refs/heads"));

        Ok(stream(move |tx| async move {
            open.read(|dir| async move {
                let out = git::run(&dir, &args)
                    .await
                    .map_err(|e| Status::internal(format!("finding refs: {}", e.message())))?;
                let refs = parse_records(&out, 2)?;
                let (page, _) = pagination.apply(refs, |r| &r[0], INVALID_PAGE_TOKEN)?;
                let mut reader = ObjectReader::spawn(&dir)?;
                for batch in page.chunks(ITEMS_PER_MESSAGE) {
                    let mut branches = Vec::with_capacity(batch.len());
                    for r in batch {
                        branches.push(Branch {
                            name: r[0].clone(),
                            target_commit: Some(read_commit(&mut reader, &r[1]).await?),
                        });
                    }
                    tx.send(FindLocalBranchesResponse {
                        local_branches: branches,
                    })
                    .await?;
                }
                Ok(())
            })
            .await
        }))
    }

    async fn find_all_branches(
        &self,
        request: Request<FindAllBranchesRequest>,
    ) -> Result<Response<BoxStream<FindAllBranchesResponse>>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        Ok(stream(move |tx| async move {
            let o = open.clone();
            open.read(|dir| async move {
                let mut args = vec![
                    arg("for-each-ref"),
                    arg("--format=%(refname)%00%(objectname)"),
                ];
                let mut patterns = vec![arg("refs/heads"), arg("refs/remotes")];
                if req.merged_only {
                    let snap = local_snapshot(&o)?;
                    let default = default_branch(&snap)
                        .map_err(|e| Status::internal(format!("default branch name: {e}")))?;
                    args.push(arg(format!("--merged={default}")));
                    if !req.merged_branches.is_empty() {
                        patterns = req.merged_branches.iter().map(arg).collect();
                    }
                }
                args.extend(patterns);
                let out = git::run(&dir, &args).await?;
                let refs = parse_records(&out, 2)?;
                let mut reader = ObjectReader::spawn(&dir)?;
                for batch in refs.chunks(ITEMS_PER_MESSAGE) {
                    let mut branches = Vec::with_capacity(batch.len());
                    for r in batch {
                        branches.push(find_all_branches_response::Branch {
                            name: r[0].clone(),
                            target: Some(read_commit(&mut reader, &r[1]).await?),
                        });
                    }
                    tx.send(FindAllBranchesResponse { branches }).await?;
                }
                Ok(())
            })
            .await
        }))
    }

    async fn find_all_tags(
        &self,
        request: Request<FindAllTagsRequest>,
    ) -> Result<Response<BoxStream<FindAllTagsResponse>>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        let sort = match req.sort_by {
            None => None,
            Some(s) => {
                let dir = match SortDirection::try_from(s.direction) {
                    Ok(SortDirection::Ascending) => "",
                    Ok(SortDirection::Descending) => "-",
                    Err(_) => {
                        return Err(Status::invalid_argument(format!(
                            "unsupported sorting direction: {}",
                            s.direction
                        )));
                    }
                };
                let key = match TagSortKey::try_from(s.key) {
                    Ok(TagSortKey::Refname) => "refname",
                    Ok(TagSortKey::Creatordate) => "creatordate",
                    Ok(TagSortKey::VersionRefname) => "version:refname",
                    Err(_) => {
                        return Err(Status::invalid_argument(format!(
                            "unsupported sorting key: {}",
                            s.key
                        )));
                    }
                };
                Some(format!("--sort={dir}{key}"))
            }
        };
        let pagination = Pagination::new(req.pagination_params.as_ref());

        Ok(stream(move |tx| async move {
            open.read(|dir| async move {
                let mut args = vec![
                    arg("for-each-ref"),
                    arg("--format=%(objectname) %(refname)"),
                ];
                args.extend(sort.as_deref().map(arg));
                args.push(arg("refs/tags/"));
                let out = git::run(&dir, &args).await?;
                let mut reader = ObjectReader::spawn(&dir)?;
                let mut chunker = Chunker::default();
                let mut past_token = pagination.token.is_none();
                let mut sent = 0usize;
                for line in out.split(|&b| b == b'\n').filter(|l| !l.is_empty()) {
                    if sent >= pagination.limit {
                        break;
                    }
                    let (oid, refname) = cut(line, b' ').ok_or_else(|| {
                        Status::internal(format!(
                            "invalid for-each-ref format: {:?}",
                            String::from_utf8_lossy(line)
                        ))
                    })?;
                    if !past_token {
                        past_token = pagination.token.as_deref() == Some(refname);
                        continue;
                    }
                    let mut tag = build_tag(&mut reader, oid).await?;
                    if let Some(name) = refname.strip_prefix(b"refs/tags/")
                        && !name.is_empty()
                    {
                        tag.name = name.to_vec();
                    }
                    if let Some(tags) = chunker.push(tag) {
                        tx.send(FindAllTagsResponse { tags }).await?;
                    }
                    sent += 1;
                }
                if !past_token {
                    return Err(Status::invalid_argument("could not find page token"));
                }
                if let Some(tags) = chunker.finish() {
                    tx.send(FindAllTagsResponse { tags }).await?;
                }
                Ok(())
            })
            .await
        }))
    }

    async fn find_tag(
        &self,
        request: Request<FindTagRequest>,
    ) -> Result<Response<FindTagResponse>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        if req.tag_name.is_empty() {
            return Err(Status::invalid_argument("tag name is empty"));
        }
        let name = req.tag_name;
        let tag = open
            .read(|dir| async move {
                let out = git::run(
                    &dir,
                    [
                        arg("tag"),
                        arg("-l"),
                        arg("--format=%(objectname) %(objecttype) %(refname:lstrip=2)"),
                        arg("--"),
                        arg(&name),
                    ],
                )
                .await?;
                let Some(line) = out.split(|&b| b == b'\n').find(|l| !l.is_empty()) else {
                    let mut ref_name = b"refs/tags/".to_vec();
                    ref_name.extend_from_slice(&name);
                    return Err(detailed(
                        Code::NotFound,
                        "tag does not exist",
                        "FindTagError",
                        &FindTagError {
                            error: Some(find_tag_error::Error::TagNotFound(
                                ReferenceNotFoundError {
                                    reference_name: ref_name,
                                },
                            )),
                        },
                    ));
                };
                let mut fields = line.splitn(3, |&b| b == b' ');
                let (Some(oid), Some(kind), Some(ref_name)) =
                    (fields.next(), fields.next(), fields.next())
                else {
                    return Err(Status::internal(format!(
                        "parsing tag: invalid output from for-each-ref command: {}",
                        String::from_utf8_lossy(line)
                    )));
                };
                let mut reader = ObjectReader::spawn(&dir)?;
                match kind {
                    b"tag" => {
                        let mut tag = commit_parse::get_tag(&mut reader, oid, ref_name)
                            .await
                            .map_err(|e| {
                                Status::internal(format!(
                                    "parsing tag: getting annotated tag: {}",
                                    e.message()
                                ))
                            })?;
                        commit_parse::trim_tag_message(&mut tag);
                        Ok(tag)
                    }
                    b"commit" => Ok(Tag {
                        id: lossy(oid),
                        name: ref_name.to_vec(),
                        target_commit: Some(read_commit(&mut reader, oid).await?),
                        ..Tag::default()
                    }),
                    _ => Ok(Tag {
                        id: lossy(oid),
                        name: ref_name.to_vec(),
                        ..Tag::default()
                    }),
                }
            })
            .await?;
        Ok(Response::new(FindTagResponse { tag: Some(tag) }))
    }

    async fn find_all_remote_branches(
        &self,
        request: Request<FindAllRemoteBranchesRequest>,
    ) -> Result<Response<BoxStream<FindAllRemoteBranchesResponse>>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        if req.remote_name.is_empty() {
            return Err(Status::invalid_argument("empty RemoteName"));
        }
        let pattern = format!("refs/remotes/{}", req.remote_name);
        Ok(stream(move |tx| async move {
            open.read(|dir| async move {
                let out = git::run(
                    &dir,
                    [
                        "for-each-ref",
                        "--format=%(refname)%00%(objectname)",
                        &pattern,
                    ],
                )
                .await?;
                let refs = parse_records(&out, 2)?;
                let mut reader = ObjectReader::spawn(&dir)?;
                for batch in refs.chunks(ITEMS_PER_MESSAGE) {
                    let mut branches = Vec::with_capacity(batch.len());
                    for r in batch {
                        branches.push(Branch {
                            name: r[0].clone(),
                            target_commit: Some(read_commit(&mut reader, &r[1]).await?),
                        });
                    }
                    tx.send(FindAllRemoteBranchesResponse { branches }).await?;
                }
                Ok(())
            })
            .await
        }))
    }

    async fn ref_exists(
        &self,
        request: Request<RefExistsRequest>,
    ) -> Result<Response<RefExistsResponse>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        if !req.r#ref.starts_with(b"refs/") {
            return Err(Status::invalid_argument("invalid refname"));
        }
        let snap = snapshot(&open).await?;
        let value = snap
            .refs
            .binary_search_by(|r| r.name.as_bytes().cmp(&req.r#ref))
            .is_ok();
        Ok(Response::new(RefExistsResponse { value }))
    }

    async fn find_branch(
        &self,
        request: Request<FindBranchRequest>,
    ) -> Result<Response<FindBranchResponse>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        if req.name.is_empty() {
            return Err(Status::invalid_argument("Branch name cannot be empty"));
        }
        let mut full = b"refs/heads/".to_vec();
        full.extend_from_slice(&req.name);
        let o = open.clone();
        let branch = open
            .read(|dir| async move {
                let snap = local_snapshot(&o)?;
                // `GetReference`: the first ref `for-each-ref <name>` lists must be the name.
                let Some(found) = snap
                    .refs
                    .iter()
                    .find(|r| matching::match_as_path(&full, r.name.as_bytes(), false))
                else {
                    return Ok(None);
                };
                if found.name.as_bytes() != full.as_slice() {
                    return Err(Status::invalid_argument(format!(
                        "target reference is ambiguous: reference is ambiguous: conflicts with {:?}",
                        found.name
                    )));
                }
                let mut reader = ObjectReader::spawn(&dir)?;
                let commit = read_commit(&mut reader, found.oid.as_bytes()).await?;
                Ok(Some(Branch {
                    name: req.name,
                    target_commit: Some(commit),
                }))
            })
            .await?;
        Ok(Response::new(FindBranchResponse { branch }))
    }

    async fn update_references(
        &self,
        request: Request<Streaming<UpdateReferencesRequest>>,
    ) -> Result<Response<UpdateReferencesResponse>, Status> {
        let mut incoming = request.into_inner();
        let first = incoming
            .message()
            .await?
            .ok_or_else(|| Status::internal("receiving initial request: EOF"))?;
        let open = self.state.open(first.repository.as_ref()).await?;
        let zero = write::zero_oid(&open).await?;

        let mut updates: Vec<(String, Option<String>, String)> = Vec::new();
        let mut request = Some(UpdateReferencesRequest {
            repository: None,
            ..first
        });
        while let Some(req) = request {
            if req.repository.is_some() {
                return Err(Status::invalid_argument(
                    "repository set in subsequent request",
                ));
            }
            if req.updates.is_empty() {
                return Err(Status::invalid_argument("no updates specified"));
            }
            for u in req.updates {
                let reference = validate_reference(&u.reference).map_err(|e| {
                    detailed(
                        Code::InvalidArgument,
                        format!("validating reference: {e}"),
                        "UpdateReferencesError",
                        &UpdateReferencesError {
                            error: Some(update_references_error::Error::InvalidFormat(
                                InvalidRefFormatError {
                                    refs: vec![u.reference.clone()],
                                },
                            )),
                        },
                    )
                })?;
                let old = String::from_utf8_lossy(&u.old_object_id).into_owned();
                if !old.is_empty() {
                    validate_hex(&old, zero.len()).map_err(|e| {
                        Status::invalid_argument(format!("validating old object ID: {e}"))
                    })?;
                }
                let new = String::from_utf8_lossy(&u.new_object_id).into_owned();
                validate_hex(&new, zero.len()).map_err(|e| {
                    Status::invalid_argument(format!("validating new object ID: {e}"))
                })?;
                updates.push((reference, (!old.is_empty()).then_some(old), new));
            }
            request = incoming.message().await?;
        }

        let mut seen = HashSet::new();
        for (name, _, _) in &updates {
            if !seen.insert(name.as_str()) {
                return Err(Status::internal(format!(
                    "committing update: reference has been updated multiple times within a transaction: {name}"
                )));
            }
        }

        // Every new target must exist (`NonExistentObjectError`).
        let wanted: Vec<String> = updates
            .iter()
            .filter(|(_, _, new)| *new != zero)
            .map(|(_, _, new)| new.clone())
            .collect();
        if !wanted.is_empty() {
            let mut input = wanted.join("\n");
            input.push('\n');
            let out = open
                .read(|dir| async move {
                    git::run_raw(
                        &dir,
                        ["cat-file", "--batch-check=%(objectname) %(objecttype)"],
                        Some(input.as_bytes()),
                    )
                    .await
                })
                .await?;
            if !out.success() {
                return Err(Status::internal(format!("cat-file: {}", out.stderr_str())));
            }
            let missing: HashSet<String> = out
                .stdout_str()
                .lines()
                .filter_map(|l| l.strip_suffix(" missing"))
                .map(str::to_owned)
                .collect();
            if updates.iter().any(|(_, _, new)| missing.contains(new)) {
                return Err(Status::not_found("target object missing"));
            }
        }

        let current = write::current_refs(&open).await?;
        let mut publish = Vec::with_capacity(updates.len());
        for (name, old, new) in updates {
            let actual = current.get(&name).cloned().unwrap_or_else(|| zero.clone());
            if let Some(expected) = &old
                && *expected != actual
            {
                return Err(state_mismatch(&name, expected, &actual));
            }
            if new == zero && actual == zero {
                continue;
            }
            publish.push(Update { name, old, new });
        }
        if publish.is_empty() {
            return Ok(Response::new(UpdateReferencesResponse {}));
        }
        let expected: HashMap<String, String> = publish
            .iter()
            .map(|u| (u.name.clone(), u.old.clone().unwrap_or_default()))
            .collect();
        match write::publish(&open, None, publish, Vec::new()).await {
            Ok(_) => Ok(Response::new(UpdateReferencesResponse {})),
            Err(PublishError::Conflict { name, .. }) => {
                let current = write::current_refs(&open).await?;
                let actual = current.get(&name).cloned().unwrap_or(zero);
                let expected = expected.get(&name).cloned().unwrap_or_default();
                Err(state_mismatch(&name, &expected, &actual))
            }
            Err(PublishError::Other(s)) => Err(s),
        }
    }

    async fn delete_refs(
        &self,
        request: Request<DeleteRefsRequest>,
    ) -> Result<Response<DeleteRefsResponse>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        if !req.except_with_prefix.is_empty() && !req.refs.is_empty() {
            return Err(Status::invalid_argument(
                "ExceptWithPrefix and Refs are mutually exclusive",
            ));
        }
        if req.except_with_prefix.is_empty() && req.refs.is_empty() {
            return Err(Status::invalid_argument("empty ExceptWithPrefix and Refs"));
        }
        if req.except_with_prefix.iter().any(Vec::is_empty) {
            return Err(Status::invalid_argument("empty prefix for exclusion"));
        }
        if req.refs.iter().any(Vec::is_empty) {
            return Err(Status::invalid_argument("empty ref"));
        }

        let current = write::current_refs(&open).await?;
        let names: Vec<Vec<u8>> = if req.refs.is_empty() {
            let mut all: Vec<&String> = current
                .keys()
                .filter(|name| {
                    !req.except_with_prefix
                        .iter()
                        .any(|p| name.as_bytes().starts_with(p))
                })
                .collect();
            all.sort();
            all.into_iter().map(|n| n.as_bytes().to_vec()).collect()
        } else {
            req.refs
        };

        let invalid: Vec<Vec<u8>> = names
            .iter()
            .filter(|n| validate_revision(n, false).is_err())
            .cloned()
            .collect();
        if !invalid.is_empty() {
            return Err(detailed(
                Code::InvalidArgument,
                "invalid references",
                "DeleteRefsError",
                &DeleteRefsError {
                    error: Some(delete_refs_error::Error::InvalidFormat(
                        InvalidRefFormatError { refs: invalid },
                    )),
                },
            ));
        }

        let zero = write::zero_oid(&open).await?;
        let mut seen = HashSet::new();
        let updates: Vec<Update> = names
            .iter()
            .filter_map(|n| std::str::from_utf8(n).ok())
            .filter(|n| current.contains_key(*n) && seen.insert(n.to_owned()))
            .map(|n| Update {
                name: n.to_owned(),
                old: None,
                new: zero.clone(),
            })
            .collect();
        if updates.is_empty() {
            return Ok(Response::new(DeleteRefsResponse::default()));
        }
        match write::publish(&open, None, updates, Vec::new()).await {
            Ok(_) => Ok(Response::new(DeleteRefsResponse::default())),
            Err(PublishError::Conflict { name, .. }) => Err(detailed(
                Code::Aborted,
                ABORTED_MESSAGE,
                "DeleteRefsError",
                &DeleteRefsError {
                    error: Some(delete_refs_error::Error::ReferencesLocked(
                        ReferencesLockedError {
                            refs: vec![name.into_bytes()],
                        },
                    )),
                },
            )),
            Err(PublishError::Other(s)) => Err(s),
        }
    }

    async fn list_branch_names_containing_commit(
        &self,
        request: Request<ListBranchNamesContainingCommitRequest>,
    ) -> Result<Response<BoxStream<ListBranchNamesContainingCommitResponse>>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        let zero = write::zero_oid(&open).await?;
        validate_hex(&req.commit_id, zero.len()).map_err(Status::invalid_argument)?;
        Ok(stream(move |tx| async move {
            list_containing(&open, "refs/heads", &req.commit_id, req.limit, |names| {
                let tx = tx.clone();
                async move {
                    tx.send(ListBranchNamesContainingCommitResponse {
                        branch_names: names,
                    })
                    .await
                }
            })
            .await
        }))
    }

    async fn list_tag_names_containing_commit(
        &self,
        request: Request<ListTagNamesContainingCommitRequest>,
    ) -> Result<Response<BoxStream<ListTagNamesContainingCommitResponse>>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        let zero = write::zero_oid(&open).await?;
        validate_hex(&req.commit_id, zero.len()).map_err(Status::invalid_argument)?;
        Ok(stream(move |tx| async move {
            list_containing(&open, "refs/tags", &req.commit_id, req.limit, |names| {
                let tx = tx.clone();
                async move {
                    tx.send(ListTagNamesContainingCommitResponse { tag_names: names })
                        .await
                }
            })
            .await
        }))
    }

    async fn get_tag_signatures(
        &self,
        request: Request<GetTagSignaturesRequest>,
    ) -> Result<Response<BoxStream<GetTagSignaturesResponse>>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        if req.tag_revisions.is_empty() {
            return Err(Status::invalid_argument("missing revisions"));
        }
        for rev in &req.tag_revisions {
            validate_revision(rev.as_bytes(), true)
                .map_err(|e| Status::invalid_argument(format!("invalid revision: {e}")))?;
        }
        let mut input = req.tag_revisions.join("\n");
        input.push('\n');
        Ok(stream(move |tx| async move {
            open.read(|dir| async move {
                let out = git::run_raw(
                    &dir,
                    [
                        "rev-list",
                        "--stdin",
                        "--in-commit-order",
                        "--objects",
                        "--object-names",
                        "--filter=object:type=tag",
                        "--filter-provided-objects",
                    ],
                    Some(input.as_bytes()),
                )
                .await?;
                if !out.success() {
                    return Err(Status::internal(format!(
                        "cat-file iterator stop: rev-list pipeline command: {}",
                        out.stderr_str()
                    )));
                }
                let mut reader = ObjectReader::spawn(&dir)?;
                let mut chunker = Chunker::default();
                for line in out.stdout.split(|&b| b == b'\n').filter(|l| !l.is_empty()) {
                    let oid = cut(line, b' ').map_or(line, |(oid, _)| oid);
                    let object = reader.object(oid).await?.ok_or_else(|| {
                        Status::internal(format!("reading tag: object not found: {}", lossy(oid)))
                    })?;
                    let (signature, content) = commit_parse::extract_tag_signature(&object.data);
                    let sig = TagSignature {
                        tag_id: object.oid.clone(),
                        signature: signature.map(<[u8]>::to_vec).unwrap_or_default(),
                        content: content.to_vec(),
                    };
                    if let Some(signatures) = chunker.push(sig) {
                        tx.send(GetTagSignaturesResponse { signatures }).await?;
                    }
                }
                if let Some(signatures) = chunker.finish() {
                    tx.send(GetTagSignaturesResponse { signatures }).await?;
                }
                Ok(())
            })
            .await
        }))
    }

    async fn get_tag_messages(
        &self,
        request: Request<GetTagMessagesRequest>,
    ) -> Result<Response<BoxStream<GetTagMessagesResponse>>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        Ok(stream(move |tx| async move {
            open.read(|dir| async move {
                let mut reader = ObjectReader::spawn(&dir)?;
                for tag_id in req.tag_ids {
                    let object = reader.object(tag_id.as_bytes()).await?.ok_or_else(|| {
                        Status::internal(format!("getting tag: object not found: {tag_id}"))
                    })?;
                    if object.kind != "tag" {
                        return Err(Status::internal(format!(
                            "getting tag: expected tag, got {}",
                            object.kind
                        )));
                    }
                    let (tag, _) = commit_parse::parse_tag(&object.oid, None, &object.data);
                    tx.send(GetTagMessagesResponse {
                        tag_id,
                        message: Vec::new(),
                    })
                    .await?;
                    for chunk in tag.message.chunks(STREAM_WRITE_SIZE) {
                        tx.send(GetTagMessagesResponse {
                            tag_id: String::new(),
                            message: chunk.to_vec(),
                        })
                        .await?;
                    }
                }
                Ok(())
            })
            .await
        }))
    }

    async fn list_refs(
        &self,
        request: Request<ListRefsRequest>,
    ) -> Result<Response<BoxStream<ListRefsResponse>>, Status> {
        let mut req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        if req.patterns.is_empty() {
            return Err(Status::invalid_argument(
                "patterns must have at least one entry",
            ));
        }
        let (key, descending) = match req.sort_by {
            None => (ListRefsSortKey::Refname, false),
            Some(s) => {
                let key = ListRefsSortKey::try_from(s.key).map_err(|_| {
                    Status::invalid_argument(format!("sorting key \"{}\" is not supported", s.key))
                })?;
                let dir = SortDirection::try_from(s.direction)
                    .map_err(|_| Status::invalid_argument("sorting direction is not supported"))?;
                (key, dir == SortDirection::Descending)
            }
        };
        for p in &req.exclude_patterns {
            validate_exclude_pattern(p, "refs/")?;
        }
        if let Some(p) = req.pagination_params.as_mut()
            && !p.page_token.is_empty()
        {
            p.page_token = decode_list_refs_page_token(&p.page_token);
        }
        let pagination = Pagination::new(req.pagination_params.as_ref());

        // The ref snapshot answers the common shapes; anything needing objects runs git.
        let from_snapshot = key == ListRefsSortKey::Refname
            && !req.peel_tags
            && !req.include_tagger_date
            && !req.ignore_case
            && req.pointing_at_oids.is_empty();
        if from_snapshot {
            let snap = snapshot(&open).await?;
            if !req.head || !snap.head_target.is_empty() {
                let head = if req.head {
                    snap.refs
                        .iter()
                        .find(|r| r.name == snap.head_target)
                        .map(|r| r.oid.clone())
                } else {
                    None
                };
                let mut refs: Vec<Vec<Vec<u8>>> = snap
                    .refs
                    .iter()
                    .filter(|r| {
                        let name = r.name.as_bytes();
                        matching::match_any(&req.patterns, name, false)
                            && !matching::match_any(&req.exclude_patterns, name, false)
                    })
                    .map(|r| vec![r.name.as_bytes().to_vec(), r.oid.as_bytes().to_vec()])
                    .collect();
                if descending {
                    refs.reverse();
                }
                let (page, has_next) = pagination.apply(refs, |r| &r[0], INVALID_PAGE_TOKEN)?;
                return Ok(stream(move |tx| async move {
                    send_list_refs(&tx, page, head, false, false, has_next).await
                }));
            }
        }

        let sort_key = match key {
            ListRefsSortKey::Refname => "refname",
            ListRefsSortKey::Creatordate => "creatordate",
            ListRefsSortKey::Authordate => "authordate",
            ListRefsSortKey::Committerdate => "committerdate",
        };
        let mut format = String::from("%(refname)%00%(objectname)");
        let mut fields = 2;
        if req.peel_tags {
            format.push_str("%00%(*objectname)");
            fields += 1;
        }
        if req.include_tagger_date {
            format.push_str("%00%(taggerdate:unix)");
            fields += 1;
        }
        let mut args = vec![
            arg("for-each-ref"),
            arg(format!("--format={format}")),
            arg(format!(
                "--sort={}{sort_key}",
                if descending { "-" } else { "" }
            )),
        ];
        for oid in &req.pointing_at_oids {
            let mut a = b"--points-at=".to_vec();
            a.extend_from_slice(oid);
            args.push(OsString::from_vec(a));
        }
        if req.ignore_case {
            args.push(arg("--ignore-case"));
        }
        args.extend(exclude_args(&req.exclude_patterns));
        args.extend(req.patterns.iter().map(arg));
        let (peel, tagger_date, want_head) = (req.peel_tags, req.include_tagger_date, req.head);

        Ok(stream(move |tx| async move {
            open.read(|dir| async move {
                let head = if want_head {
                    git::rev_parse(&dir, b"HEAD").await?
                } else {
                    None
                };
                let out = git::run(&dir, &args).await?;
                let refs = parse_records(&out, fields)?;
                let (page, has_next) = pagination.apply(refs, |r| &r[0], INVALID_PAGE_TOKEN)?;
                send_list_refs(&tx, page, head, peel, tagger_date, has_next).await
            })
            .await
        }))
    }

    async fn find_refs_by_oid(
        &self,
        request: Request<FindRefsByOidRequest>,
    ) -> Result<Response<FindRefsByOidResponse>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        if req.oid.is_empty() {
            return Err(Status::invalid_argument("empty Oid"));
        }
        let mut args = vec![
            arg("for-each-ref"),
            arg("--format=%(objectname) %(refname)"),
        ];
        if !req.sort_field.is_empty() {
            args.push(arg(format!("--sort={}", req.sort_field)));
        }
        args.push(arg(format!("--points-at={}", req.oid)));
        if req.limit > 0 {
            args.push(arg(format!("--count={}", req.limit)));
        }
        if req.ref_patterns.is_empty() {
            args.extend([arg("refs/tags/"), arg("refs/heads/")]);
        } else {
            args.extend(req.ref_patterns.iter().map(arg));
        }
        let out = open
            .read(|dir| async move { git::run_raw(&dir, &args, None).await })
            .await?;
        if !out.success() {
            let msg = format!(
                "for-each-ref pipeline command: exit status {}: {}",
                out.status.code().unwrap_or(-1),
                out.stderr_str()
            );
            return Err(if out.status.code() == Some(129) {
                Status::invalid_argument(msg)
            } else {
                Status::internal(msg)
            });
        }
        let refs = out
            .stdout_str()
            .lines()
            .filter_map(|l| l.split_once(' ').map(|(_, name)| name.to_owned()))
            .collect();
        Ok(Response::new(FindRefsByOidResponse { refs }))
    }
}

/// Server-streaming plumbing: run `f` in a task, forwarding its messages and its error.
fn stream<T, F, Fut>(f: F) -> Response<BoxStream<T>>
where
    T: Send + 'static,
    F: FnOnce(Sender<T>) -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), Status>> + Send + 'static,
{
    let (tx, rx) = mpsc::channel(16);
    let sender = Sender { tx: tx.clone() };
    tokio::spawn(async move {
        if let Err(status) = f(sender).await {
            let _ = tx.send(Err(status)).await;
        }
    });
    Response::new(Box::pin(ReceiverStream::new(rx)))
}

struct Sender<T> {
    tx: mpsc::Sender<Result<T, Status>>,
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
        }
    }
}

impl<T> Sender<T> {
    async fn send(&self, msg: T) -> Result<(), Status> {
        self.tx
            .send(Ok(msg))
            .await
            .map_err(|_| Status::cancelled("client went away"))
    }
}

/// Gitaly's `chunk.Chunker`: batch messages up to ~1 MiB.
struct Chunker<T> {
    items: Vec<T>,
    size: usize,
}

impl<T> Default for Chunker<T> {
    fn default() -> Self {
        Self {
            items: Vec::new(),
            size: 0,
        }
    }
}

impl<T: Message> Chunker<T> {
    /// Add `item`; returns a full batch to send first, if the budget would overflow.
    fn push(&mut self, item: T) -> Option<Vec<T>> {
        let len = item.encoded_len() + 8;
        let full = (self.size + len >= MAX_CHUNK_BYTES && !self.items.is_empty())
            .then(|| std::mem::take(&mut self.items));
        if full.is_some() {
            self.size = 0;
        }
        self.items.push(item);
        self.size += len;
        full
    }

    fn finish(&mut self) -> Option<Vec<T>> {
        (!self.items.is_empty()).then(|| std::mem::take(&mut self.items))
    }
}

/// `buildPaginationOpts` + `lines.Send` semantics.
#[derive(Clone)]
struct Pagination {
    limit: usize,
    token: Option<Vec<u8>>,
}

impl Pagination {
    fn new(p: Option<&PaginationParameter>) -> Self {
        let limit = match p {
            Some(p) if p.limit >= 0 => usize::try_from(p.limit).unwrap_or(0),
            _ => usize::try_from(i32::MAX).unwrap_or(usize::MAX),
        };
        let token = p
            .filter(|p| !p.page_token.is_empty())
            .map(|p| p.page_token.clone().into_bytes());
        Self { limit, token }
    }

    /// Skip up to and including the page token, then take `limit` items. Returns the page and
    /// whether more items follow it.
    fn apply<T>(
        &self,
        items: Vec<T>,
        key: impl Fn(&T) -> &[u8],
        token_error: &str,
    ) -> Result<(Vec<T>, bool), Status> {
        if self.limit == 0 {
            if self.token.is_some() {
                return Err(Status::invalid_argument(token_error));
            }
            return Ok((Vec::new(), false));
        }
        let mut iter = items.into_iter();
        if let Some(token) = &self.token
            && !iter.by_ref().any(|item| key(&item) == token.as_slice())
        {
            return Err(Status::invalid_argument(token_error));
        }
        let page: Vec<T> = iter.by_ref().take(self.limit).collect();
        let has_next = page.len() == self.limit && iter.next().is_some();
        Ok((page, has_next))
    }
}

async fn send_list_refs(
    tx: &Sender<ListRefsResponse>,
    page: Vec<Vec<Vec<u8>>>,
    mut head: Option<String>,
    peel: bool,
    tagger_date: bool,
    has_next: bool,
) -> Result<(), Status> {
    let batches = page.chunks(ITEMS_PER_MESSAGE).count();
    for (i, batch) in page.chunks(ITEMS_PER_MESSAGE).enumerate() {
        let mut references = Vec::with_capacity(batch.len() + 1);
        if let Some(oid) = head.take() {
            references.push(Reference {
                name: b"HEAD".to_vec(),
                target: oid,
                ..Reference::default()
            });
        }
        for r in batch {
            let mut reference = Reference {
                name: r[0].clone(),
                target: lossy(&r[1]),
                ..Reference::default()
            };
            if peel {
                reference.peeled_target = lossy(&r[2]);
            }
            if tagger_date && let Some(date) = r.last().filter(|d| !d.is_empty()) {
                reference.tagger_date = Some(prost_types::Timestamp {
                    seconds: commit_parse::parse_date_seconds(date),
                    nanos: 0,
                });
            }
            references.push(reference);
        }
        let pagination_cursor = (has_next && i + 1 == batches)
            .then(|| references.last())
            .flatten()
            .map(|last| PaginationCursor {
                next_cursor: encode_list_refs_page_token(&last.name),
            });
        tx.send(ListRefsResponse {
            references,
            pagination_cursor,
        })
        .await?;
    }
    Ok(())
}

/// `listRefNames` with `--contains`.
async fn list_containing<F, Fut>(
    open: &OpenRepo,
    prefix: &'static str,
    commit_id: &str,
    limit: u32,
    send: F,
) -> Result<(), Status>
where
    F: Fn(Vec<Vec<u8>>) -> Fut + Send,
    Fut: Future<Output = Result<(), Status>> + Send,
{
    let mut args = vec![
        "for-each-ref".to_owned(),
        "--format=%(refname)".to_owned(),
        format!("--contains={commit_id}"),
    ];
    if limit != 0 {
        args.push(format!("--count={limit}"));
    }
    args.push(prefix.to_owned());
    let out = open
        .read(|dir| async move { git::run(&dir, &args).await })
        .await?;
    let strip = format!("{prefix}/");
    let mut batch = Vec::new();
    let mut size = 0usize;
    for line in out.split(|&b| b == b'\n').filter(|l| !l.is_empty()) {
        let len = line.len() + 4;
        if size + len >= MAX_CHUNK_BYTES && !batch.is_empty() {
            send(std::mem::take(&mut batch)).await?;
            size = 0;
        }
        batch.push(line.strip_prefix(strip.as_bytes()).unwrap_or(line).to_vec());
        size += len;
    }
    if !batch.is_empty() {
        send(batch).await?;
    }
    Ok(())
}

/// One entry of FindAllTags: annotated tags with their (peeled) target commit, lightweight tags
/// pointing at commits with that commit, anything else with just its id.
async fn build_tag(reader: &mut ObjectReader, oid: &[u8]) -> Result<Tag, Status> {
    let object = reader
        .object(oid)
        .await?
        .ok_or_else(|| Status::internal(format!("object not found: {}", lossy(oid))))?;
    match object.kind.as_str() {
        "tag" => {
            let (mut tag, _) = commit_parse::parse_tag(&object.oid, None, &object.data);
            commit_parse::trim_tag_message(&mut tag);
            let mut peel = oid.to_vec();
            peel.extend_from_slice(b"^{}");
            if let Some(peeled) = reader.object(&peel).await?
                && peeled.kind == "commit"
            {
                tag.target_commit =
                    Some(commit_parse::parse_commit(&peeled.oid, &peeled.data).commit);
            }
            Ok(tag)
        }
        "commit" => Ok(Tag {
            id: object.oid.clone(),
            target_commit: Some(commit_parse::parse_commit(&object.oid, &object.data).commit),
            ..Tag::default()
        }),
        _ => Ok(Tag {
            id: object.oid,
            ..Tag::default()
        }),
    }
}

async fn read_commit(
    reader: &mut ObjectReader,
    rev: &[u8],
) -> Result<gitaly_proto::GitCommit, Status> {
    commit_parse::get_commit(reader, rev)
        .await?
        .map(|c| c.commit)
        .ok_or_else(|| Status::internal(format!("object not found: {}", lossy(rev))))
}

/// The ref snapshot after a refs-only sync.
async fn snapshot(open: &OpenRepo) -> Result<Arc<RefSnapshotData>, Status> {
    let o = open.clone();
    open.read_refs(|_| async move { local_snapshot(&o) }).await
}

/// The ref snapshot of the local copy; call while a sync guard is held.
fn local_snapshot(open: &OpenRepo) -> Result<Arc<RefSnapshotData>, Status> {
    open.handle
        .local()
        .refs_arc()
        .map_err(|e| Status::internal(format!("reading refs: {e}")))
}

/// `localrepo.GetDefaultBranch`: HEAD's target, `main`, `master` (whichever exists first), else
/// the first branch, else empty.
fn default_branch(snap: &RefSnapshotData) -> Result<String, String> {
    if snap.head_target.is_empty() {
        return Err("head reference: HEAD is not a symbolic reference".to_owned());
    }
    let exists = |name: &str| {
        snap.refs
            .binary_search_by(|r| r.name.as_str().cmp(name))
            .is_ok()
    };
    for candidate in [
        snap.head_target.as_str(),
        "refs/heads/main",
        "refs/heads/master",
    ] {
        if exists(candidate) {
            return Ok(candidate.to_owned());
        }
    }
    Ok(snap
        .refs
        .iter()
        .find(|r| r.name.starts_with("refs/heads/"))
        .map(|r| r.name.clone())
        .unwrap_or_default())
}

fn state_mismatch(name: &str, expected: &str, actual: &str) -> Status {
    detailed(
        Code::Aborted,
        ABORTED_MESSAGE,
        "UpdateReferencesError",
        &UpdateReferencesError {
            error: Some(update_references_error::Error::ReferenceStateMismatch(
                ReferenceStateMismatchError {
                    reference_name: name.as_bytes().to_vec(),
                    expected_object_id: expected.as_bytes().to_vec(),
                    actual_object_id: actual.as_bytes().to_vec(),
                },
            )),
        },
    )
}

/// `google.rpc.Status`, the payload of `grpc-status-details-bin`.
#[derive(Clone, PartialEq, Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<prost_types::Any>,
}

/// A status carrying one Gitaly error detail (`structerr.WithDetail`), which GitLab decodes with
/// `GitalyClient.decode_detailed_error`.
fn detailed(
    code: Code,
    message: impl Into<String>,
    type_name: &str,
    detail: &impl Message,
) -> Status {
    let message = message.into();
    let status = RpcStatus {
        code: code as i32,
        message: message.clone(),
        details: vec![prost_types::Any {
            type_url: format!("type.googleapis.com/gitaly.{type_name}"),
            value: detail.encode_to_vec(),
        }],
    };
    Status::with_details(code, message, status.encode_to_vec().into())
}

/// `git.ValidateReference` (UpdateReferences).
fn validate_reference(name: &[u8]) -> Result<String, &'static str> {
    let name = std::str::from_utf8(name).map_err(|_| "reference must be valid UTF-8")?;
    if name == "HEAD" {
        return Err("HEAD reference not allowed");
    }
    let Some(rest) = name.strip_prefix("refs/") else {
        return Err("reference is not fully qualified");
    };
    if rest.is_empty() {
        return Err("refs/ is not a valid reference");
    }
    if rest.ends_with('/') {
        return Err("reference must not end with slash");
    }
    if rest.ends_with('.') {
        return Err("reference must not end with dot");
    }
    if rest.contains("@{") {
        return Err("reference must not contain @{");
    }
    if rest.contains("..") {
        return Err("reference must not contain double dots");
    }
    for c in rest.chars() {
        match c {
            ' ' | '\t' | '\n' => return Err("reference must not contain space characters"),
            ':' | '?' | '[' | '\\' | '^' | '~' | '*' | '\x7f' => {
                return Err("reference must not contain special characters");
            }
            c if (c as u32) < 32 => return Err("reference must not contain control characters"),
            _ => {}
        }
    }
    for component in rest.split('/') {
        if component.is_empty() {
            return Err("empty component is not allowed");
        }
        if component.starts_with('.') {
            return Err("component must not start with dot");
        }
        if component.ends_with(".lock") {
            return Err("component must not end with .lock");
        }
    }
    Ok(name.to_owned())
}

/// `git.ValidateRevision` (optionally `AllowPseudoRevision`).
fn validate_revision(rev: &[u8], allow_pseudo: bool) -> Result<(), &'static str> {
    if allow_pseudo {
        let exact: [&[u8]; 5] = [
            b"--all",
            b"--not",
            b"--branches",
            b"--tags",
            b"--alternate-refs",
        ];
        let prefixes: [&[u8]; 3] = [b"--branches=", b"--tags=", b"--glob="];
        if exact.contains(&rev) || prefixes.iter().any(|p| rev.starts_with(p)) {
            return Ok(());
        }
    }
    if rev.starts_with(b"-") {
        return Err("revision can't start with '-'");
    }
    if rev.contains(&0) {
        return Err("revision can't contain NUL");
    }
    if rev.is_empty() {
        return Err("empty revision");
    }
    if rev.iter().any(|b| b" \t\n\r".contains(b)) {
        return Err("revision can't contain whitespace");
    }
    if rev.contains(&b':') {
        return Err("revision can't contain ':'");
    }
    if rev.contains(&b'\\') {
        return Err("revision can't contain '\\'");
    }
    Ok(())
}

/// `ObjectHash.ValidateHex`.
fn validate_hex(hex: &str, len: usize) -> Result<(), String> {
    if hex.len() != len {
        return Err(format!(
            "invalid object ID: {hex:?}, expected length {len}, got {}",
            hex.len()
        ));
    }
    if let Some(c) = hex.chars().find(|c| !matches!(c, '0'..='9' | 'a'..='f')) {
        return Err(format!(
            "invalid object ID: {hex:?}, invalid character {c:?}"
        ));
    }
    Ok(())
}

fn validate_exclude_pattern(p: &[u8], prefix: &str) -> Result<(), Status> {
    let shown = String::from_utf8_lossy(p);
    if p.is_empty() {
        return Err(Status::invalid_argument("empty exclude pattern"));
    }
    if p.contains(&0) {
        return Err(Status::invalid_argument(format!(
            "exclude pattern contains null byte: {shown:?}"
        )));
    }
    if !p.starts_with(prefix.as_bytes()) {
        return Err(Status::invalid_argument(format!(
            "exclude pattern must start with {prefix:?}: {shown:?}"
        )));
    }
    Ok(())
}

fn exclude_args(patterns: &[Vec<u8>]) -> Vec<OsString> {
    patterns
        .iter()
        .map(|p| {
            let mut a = b"--exclude=".to_vec();
            a.extend_from_slice(p);
            OsString::from_vec(a)
        })
        .collect()
}

/// Split `for-each-ref` output into NUL-separated records of `fields` fields (`parseRef`).
fn parse_records(out: &[u8], fields: usize) -> Result<Vec<Vec<Vec<u8>>>, Status> {
    out.split(|&b| b == b'\n')
        .filter(|l| !l.is_empty())
        .map(|line| {
            let record: Vec<Vec<u8>> = line.split(|&b| b == 0).map(<[u8]>::to_vec).collect();
            if record.len() == fields {
                Ok(record)
            } else {
                Err(Status::internal(format!(
                    "error parsing ref {:?}",
                    String::from_utf8_lossy(line)
                )))
            }
        })
        .collect()
}

/// ListRefs page tokens: base64 of `{"ref_name": ...}`, raw ref names accepted too.
fn decode_list_refs_page_token(token: &str) -> String {
    #[derive(serde::Deserialize)]
    struct PageToken {
        #[serde(default)]
        ref_name: String,
    }
    base64_decode(token)
        .and_then(|json| serde_json::from_slice::<PageToken>(&json).ok())
        .map(|t| t.ref_name)
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| token.to_owned())
}

fn encode_list_refs_page_token(ref_name: &[u8]) -> String {
    let name = String::from_utf8_lossy(ref_name);
    let json = serde_json::json!({ "ref_name": name }).to_string();
    // Go's encoding/json escapes HTML-sensitive characters.
    let json = json
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace('&', "\\u0026")
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029");
    base64_encode(json.as_bytes())
}

const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn base64_encode(data: &[u8]) -> String {
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b = [
            chunk[0],
            chunk.get(1).copied().unwrap_or(0),
            chunk.get(2).copied().unwrap_or(0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(char::from(B64[((n >> (18 - 6 * i)) & 63) as usize]));
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// Strict standard base64 (padding required), like Go's `base64.StdEncoding`.
fn base64_decode(s: &str) -> Option<Vec<u8>> {
    let bytes = s.as_bytes();
    if bytes.is_empty() || !bytes.len().is_multiple_of(4) {
        return None;
    }
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    for (ci, chunk) in bytes.chunks(4).enumerate() {
        let last = ci + 1 == bytes.len() / 4;
        let pad = chunk.iter().rev().take_while(|&&c| c == b'=').count();
        if pad > 2 || (pad > 0 && !last) {
            return None;
        }
        let mut n = 0u32;
        for &c in &chunk[..4 - pad] {
            let v = B64.iter().position(|&x| x == c)?;
            n = (n << 6) | u32::try_from(v).ok()?;
        }
        n <<= 6 * u32::try_from(pad).ok()?;
        let decoded = [(n >> 16) as u8, (n >> 8) as u8, n as u8];
        out.extend_from_slice(&decoded[..3 - pad]);
    }
    Some(out)
}

fn cut(s: &[u8], sep: u8) -> Option<(&[u8], &[u8])> {
    let i = s.iter().position(|&b| b == sep)?;
    Some((&s[..i], &s[i + 1..]))
}

fn arg(s: impl AsRef<[u8]>) -> OsString {
    OsString::from_vec(s.as_ref().to_vec())
}

fn lossy(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[test]
    fn page_tokens_round_trip() {
        let token = encode_list_refs_page_token(b"refs/tags/v<1>");
        assert_eq!(decode_list_refs_page_token(&token), "refs/tags/v<1>");
        assert_eq!(
            decode_list_refs_page_token("refs/heads/main"),
            "refs/heads/main"
        );
        assert_eq!(base64_encode(b"ab"), "YWI=");
        assert_eq!(base64_decode("YWI=").unwrap(), b"ab");
        assert_eq!(base64_decode("YWJj").unwrap(), b"abc");
        assert!(base64_decode("YW=I").is_none());
    }

    #[test]
    fn pagination_follows_gitaly() {
        let items = vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()];
        let p = |limit, token: Option<&str>| Pagination {
            limit,
            token: token.map(|t| t.as_bytes().to_vec()),
        };
        fn key(v: &Vec<u8>) -> &[u8] {
            v
        }
        assert_eq!(
            p(2, None).apply(items.clone(), key, "e").unwrap(),
            (vec![b"a".to_vec(), b"b".to_vec()], true)
        );
        assert_eq!(
            p(2, Some("a")).apply(items.clone(), key, "e").unwrap(),
            (vec![b"b".to_vec(), b"c".to_vec()], false)
        );
        assert_eq!(
            p(2, Some("c")).apply(items.clone(), key, "e").unwrap(),
            (vec![], false)
        );
        assert!(p(2, Some("x")).apply(items.clone(), key, "e").is_err());
        assert!(p(0, Some("a")).apply(items, key, "e").is_err());
    }

    #[test]
    fn validates_references() {
        assert!(validate_reference(b"refs/heads/main").is_ok());
        assert_eq!(
            validate_reference(b"main"),
            Err("reference is not fully qualified")
        );
        assert_eq!(
            validate_reference(b"HEAD"),
            Err("HEAD reference not allowed")
        );
        assert!(validate_reference(b"refs/heads/a..b").is_err());
        assert!(validate_reference(b"refs/heads/a.lock").is_err());
        assert_eq!(
            validate_hex("invalid-hex", 40).unwrap_err(),
            "invalid object ID: \"invalid-hex\", expected length 40, got 11"
        );
    }
}
