//! `gitaly.CommitService`: every RPC GitLab calls. The RPC bodies live in
//! `commit_service_log` (commits/history), `commit_service_tree` (trees/paths/blame) and
//! `commit_service_languages`; commit parsing and the cat-file reader in `commit_service_parse`.

use std::sync::Arc;

use gitaly_proto::commit_service_server::CommitService;
use gitaly_proto::*;
use tonic::codegen::BoxStream;
use tonic::{Request, Response, Status, Streaming};

use crate::commit_service_languages as languages;
use crate::commit_service_log as log;
use crate::commit_service_tree as tree;
use crate::state::AppState;

pub struct Service {
    state: Arc<AppState>,
}

impl Service {
    pub fn new(state: Arc<AppState>) -> Self {
        Self { state }
    }
}

type Streamed<T> = Result<Response<BoxStream<T>>, Status>;

#[tonic::async_trait]
impl CommitService for Service {
    async fn list_commits(
        &self,
        request: Request<ListCommitsRequest>,
    ) -> Streamed<ListCommitsResponse> {
        log::list_commits(&self.state, request.into_inner()).await
    }

    async fn list_all_commits(
        &self,
        request: Request<ListAllCommitsRequest>,
    ) -> Streamed<ListAllCommitsResponse> {
        log::list_all_commits(&self.state, request.into_inner()).await
    }

    async fn commit_is_ancestor(
        &self,
        request: Request<CommitIsAncestorRequest>,
    ) -> Result<Response<CommitIsAncestorResponse>, Status> {
        log::commit_is_ancestor(&self.state, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn tree_entry(&self, request: Request<TreeEntryRequest>) -> Streamed<TreeEntryResponse> {
        tree::tree_entry(&self.state, request.into_inner()).await
    }

    async fn count_commits(
        &self,
        request: Request<CountCommitsRequest>,
    ) -> Result<Response<CountCommitsResponse>, Status> {
        log::count_commits(&self.state, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn count_diverging_commits(
        &self,
        request: Request<CountDivergingCommitsRequest>,
    ) -> Result<Response<CountDivergingCommitsResponse>, Status> {
        log::count_diverging_commits(&self.state, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn get_tree_entries(
        &self,
        request: Request<GetTreeEntriesRequest>,
    ) -> Streamed<GetTreeEntriesResponse> {
        tree::get_tree_entries(&self.state, request.into_inner()).await
    }

    async fn list_files(&self, request: Request<ListFilesRequest>) -> Streamed<ListFilesResponse> {
        tree::list_files(&self.state, request.into_inner()).await
    }

    async fn find_commit(
        &self,
        request: Request<FindCommitRequest>,
    ) -> Result<Response<FindCommitResponse>, Status> {
        log::find_commit(&self.state, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn commit_stats(
        &self,
        request: Request<CommitStatsRequest>,
    ) -> Result<Response<CommitStatsResponse>, Status> {
        log::commit_stats(&self.state, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn find_commits(
        &self,
        request: Request<FindCommitsRequest>,
    ) -> Streamed<FindCommitsResponse> {
        log::find_commits(&self.state, request.into_inner()).await
    }

    async fn commit_languages(
        &self,
        request: Request<CommitLanguagesRequest>,
    ) -> Result<Response<CommitLanguagesResponse>, Status> {
        languages::commit_languages(&self.state, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn raw_blame(&self, request: Request<RawBlameRequest>) -> Streamed<RawBlameResponse> {
        tree::raw_blame(&self.state, request.into_inner()).await
    }

    async fn last_commit_for_path(
        &self,
        request: Request<LastCommitForPathRequest>,
    ) -> Result<Response<LastCommitForPathResponse>, Status> {
        tree::last_commit_for_path(&self.state, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn list_last_commits_for_tree(
        &self,
        request: Request<ListLastCommitsForTreeRequest>,
    ) -> Streamed<ListLastCommitsForTreeResponse> {
        tree::list_last_commits_for_tree(&self.state, request.into_inner()).await
    }

    async fn commits_by_message(
        &self,
        request: Request<CommitsByMessageRequest>,
    ) -> Streamed<CommitsByMessageResponse> {
        log::commits_by_message(&self.state, request.into_inner()).await
    }

    async fn list_commits_by_oid(
        &self,
        request: Request<ListCommitsByOidRequest>,
    ) -> Streamed<ListCommitsByOidResponse> {
        log::list_commits_by_oid(&self.state, request.into_inner()).await
    }

    async fn list_commits_by_ref_name(
        &self,
        request: Request<ListCommitsByRefNameRequest>,
    ) -> Streamed<ListCommitsByRefNameResponse> {
        log::list_commits_by_ref_name(&self.state, request.into_inner()).await
    }

    async fn filter_shas_with_signatures(
        &self,
        request: Request<Streaming<FilterShasWithSignaturesRequest>>,
    ) -> Streamed<FilterShasWithSignaturesResponse> {
        log::filter_shas_with_signatures(&self.state, request).await
    }

    async fn get_commit_signatures(
        &self,
        request: Request<GetCommitSignaturesRequest>,
    ) -> Streamed<GetCommitSignaturesResponse> {
        log::get_commit_signatures(&self.state, request.into_inner()).await
    }

    async fn get_commit_messages(
        &self,
        request: Request<GetCommitMessagesRequest>,
    ) -> Streamed<GetCommitMessagesResponse> {
        log::get_commit_messages(&self.state, request.into_inner()).await
    }

    async fn check_objects_exist(
        &self,
        request: Request<Streaming<CheckObjectsExistRequest>>,
    ) -> Streamed<CheckObjectsExistResponse> {
        log::check_objects_exist(&self.state, request).await
    }
}
